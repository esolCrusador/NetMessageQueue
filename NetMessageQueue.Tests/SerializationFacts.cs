using FluentAssertions;
using Microsoft.Extensions.Logging.Abstractions;
using System;
using System.Collections.Generic;
using System.Text;
using Xunit;
using CoreMessageSerializer = NetMessageQueue.Serialization.MessageSerializer;
using RabbitMessageSerializer = NetMessageQueue.RabbitMQ.Serialization.MessageSerializer;

namespace NetMessageQueue.Tests
{
    [Trait("Category", "Fast")]
    public class SerializationFacts
    {
        public class NestedChild
        {
            public string Name { get; set; } = string.Empty;
            public int[] Values { get; set; } = Array.Empty<int>();
        }

        public enum Priority
        {
            Low,
            Normal,
            High
        }

        public class ComplexPayload
        {
            public string Text { get; set; } = string.Empty;
            public int Count { get; set; }
            public bool Flag { get; set; }
            public decimal Price { get; set; }
            public Guid Id { get; set; }
            public DateTimeOffset When { get; set; }
            public Priority PriorityValue { get; set; }
            public List<string> Tags { get; set; } = new List<string>();
            public Dictionary<string, int> Scores { get; set; } = new Dictionary<string, int>();
            public NestedChild Child { get; set; } = new NestedChild();
            public string? Optional { get; set; }
            public double? Ratio { get; set; }
        }

        private static byte[] Serialize(string kind, Message message)
        {
            return kind switch
            {
                "core" => new CoreMessageSerializer(NullLogger<CoreMessageSerializer>.Instance).Serialize(message),
                "rabbit" => new RabbitMessageSerializer(NullLogger<RabbitMessageSerializer>.Instance).Serialize(message),
                _ => throw new ArgumentOutOfRangeException(nameof(kind))
            };
        }

        private static Message Deserialize(string kind, byte[] bytes)
        {
            return kind switch
            {
                "core" => new CoreMessageSerializer(NullLogger<CoreMessageSerializer>.Instance).Deserialize(bytes),
                "rabbit" => new RabbitMessageSerializer(NullLogger<RabbitMessageSerializer>.Instance).Deserialize(bytes),
                _ => throw new ArgumentOutOfRangeException(nameof(kind))
            };
        }

        private static bool TryDeserialize(string kind, byte[] bytes, out Message? message)
        {
            switch (kind)
            {
                case "core":
                    return new CoreMessageSerializer(NullLogger<CoreMessageSerializer>.Instance).TryDeserialize(bytes, out message);
                case "rabbit":
                    return new RabbitMessageSerializer(NullLogger<RabbitMessageSerializer>.Instance).TryDeserialize(bytes, out message);
                default:
                    throw new ArgumentOutOfRangeException(nameof(kind));
            }
        }

        private static ComplexPayload CreatePayload()
        {
            return new ComplexPayload
            {
                Text = "hello",
                Count = 42,
                Flag = true,
                Price = 12.34m,
                Id = Guid.NewGuid(),
                When = new DateTimeOffset(2024, 5, 4, 3, 2, 1, TimeSpan.FromHours(2)),
                PriorityValue = Priority.High,
                Tags = new List<string> { "a", "b" },
                Scores = new Dictionary<string, int> { { "x", 1 }, { "y", 2 } },
                Child = new NestedChild { Name = "kid", Values = new[] { 1, 2, 3 } },
                Optional = null,
                Ratio = 0.5
            };
        }

        [Theory]
        [InlineData("core")]
        [InlineData("rabbit")]
        public void RoundTrip_Preserves_Payload_Headers_And_MessageId(string kind)
        {
            var payload = CreatePayload();
            var message = new Message
            {
                MessageId = "message-123",
                Headers = new Dictionary<string, string> { { "trace", "abc" }, { "kind", "test" } },
                Payload = payload
            };

            var before = DateTime.UtcNow.Ticks;
            var bytes = Serialize(kind, message);
            var after = DateTime.UtcNow.Ticks;

            var result = Deserialize(kind, bytes);

            // Regression: MessageId used to be written by neither converter and always came back null.
            result.MessageId.Should().Be("message-123");
            result.Headers.Should().BeEquivalentTo(message.Headers);
            result.Payload.Should().BeEquivalentTo(payload);
            result.PayloadTypeName.Should().Be(typeof(ComplexPayload).AssemblyQualifiedName);
            result.TimestampInTicks.Should().BeInRange(before, after);
        }

        [Fact]
        public void SerializeToString_And_Deserialize_RoundTrip()
        {
            var payload = CreatePayload();
            var message = new Message
            {
                MessageId = "message-456",
                Headers = new Dictionary<string, string> { { "trace", "xyz" } },
                Payload = payload
            };
            var serializer = new CoreMessageSerializer(NullLogger<CoreMessageSerializer>.Instance);

            var json = serializer.SerializeToString(message, typeof(Message));
            var result = serializer.Deserialize(Encoding.UTF8.GetBytes(json));

            result.MessageId.Should().Be("message-456");
            result.Headers.Should().BeEquivalentTo(message.Headers);
            result.Payload.Should().BeEquivalentTo(payload);
        }

        [Theory]
        [InlineData("core")]
        [InlineData("rabbit")]
        public void Deserialize_Garbage_Throws(string kind)
        {
            var bytes = Encoding.UTF8.GetBytes("this is not json");

            Action act = () => Deserialize(kind, bytes);

            act.Should().Throw<System.Text.Json.JsonException>();
        }

        [Theory]
        [InlineData("core")]
        [InlineData("rabbit")]
        public void Deserialize_NullJson_ThrowsArgumentException(string kind)
        {
            var bytes = Encoding.UTF8.GetBytes("null");

            Action act = () => Deserialize(kind, bytes);

            act.Should().Throw<ArgumentException>().WithMessage("Could not deserialize (Parameter 'bytes')");
        }

        [Theory]
        [InlineData("core")]
        [InlineData("rabbit")]
        public void TryDeserialize_Garbage_ReturnsFalse(string kind)
        {
            var bytes = Encoding.UTF8.GetBytes("this is not json");

            var result = TryDeserialize(kind, bytes, out var message);

            result.Should().BeFalse();
            message.Should().BeNull();
        }

        [Theory]
        [InlineData("core")]
        [InlineData("rabbit")]
        public void Deserialize_WrongFirstPropertyName_ThrowsArgumentException(string kind)
        {
            // Regression: the property-name validation used && instead of ||, so a wrong name
            // with the right token type slipped through and the envelope was misparsed silently.
            var payloadTypeName = typeof(string).AssemblyQualifiedName;
            var json = "{\"Wrong\":\"" + payloadTypeName + "\",\"MessageId\":\"m1\",\"Headers\":{},\"TimestampInTicks\":1,\"Payload\":\"hello\"}";

            Action act = () => Deserialize(kind, Encoding.UTF8.GetBytes(json));

            act.Should().Throw<ArgumentException>().WithMessage("*Message was not properly serialized*");
        }

        [Theory]
        [InlineData("core")]
        [InlineData("rabbit")]
        public void Deserialize_ReorderedProperties_ThrowsArgumentException(string kind)
        {
            var payloadTypeName = typeof(string).AssemblyQualifiedName;
            var json = "{\"Payload\":\"hello\",\"PayloadTypeName\":\"" + payloadTypeName + "\",\"MessageId\":\"m1\",\"Headers\":{},\"TimestampInTicks\":1}";

            Action act = () => Deserialize(kind, Encoding.UTF8.GetBytes(json));

            act.Should().Throw<ArgumentException>().WithMessage("*Message was not properly serialized*");
        }
    }
}
