using FluentAssertions;
using Microsoft.Extensions.Options;
using NetMessageQueue.Abstractions.Attributes;
using NetMessageQueue.AzureServiceBus;
using NetMessageQueue.RabbitMQ;
using System;
using System.Collections.Generic;
using System.Reflection;
using System.Reflection.Emit;
using System.Security.Cryptography;
using System.Text;
using Xunit;

namespace NetMessageQueue.Tests
{
    [Trait("Category", "Fast")]
    public class NamingConventionFacts
    {
        public class SampleMessage
        {
            public string Text { get; set; } = string.Empty;
        }

        public class PlainHandler
        {
        }

        [Subscription(Name = "MyQueue")]
        public class NamedHandler
        {
        }

        [Subscription(Prefix = "pre", Postfix = "post")]
        public class PrefixedHandler
        {
        }

        [Broadcast]
        public class BroadcastHandler
        {
        }

        private static string ExpectedHash(string input)
        {
            return Convert.ToBase64String(MD5.HashData(Encoding.ASCII.GetBytes(input)));
        }

        private static NamingConvention CreateRabbitNaming(string? instanceId = null, Dictionary<string, string>? remap = null)
        {
            var configuration = new RabbitMQConfiguration
            {
                InstanceId = instanceId,
                ServicesRemap = remap ?? new Dictionary<string, string>()
            };
            return new NamingConvention(new HashFunction(), Options.Create(configuration));
        }

        private static AzureServiceBusNamingConvention CreateAzureNaming(Dictionary<string, string>? remap = null)
        {
            var configuration = new AzureServiceBusConfiguration
            {
                ServicesRemap = remap ?? new Dictionary<string, string>()
            };
            return new AzureServiceBusNamingConvention(new HashFunction(), Options.Create(configuration));
        }

        // The test assembly is NetMessageQueue.Tests, so the service name is the second
        // dot-separated segment lowercased: "tests".

        [Fact]
        public void Rabbit_TopicName_Uses_Second_Assembly_Segment_Lowercased()
        {
            CreateRabbitNaming().GetTopicName(typeof(SampleMessage)).Should().Be("tests");
        }

        [Fact]
        public void Rabbit_QueueName_Appends_commands()
        {
            CreateRabbitNaming().GetQueueName(typeof(SampleMessage)).Should().Be("testscommands");
        }

        [Fact]
        public void Rabbit_RoutingKey_Uses_Message_Type_Name()
        {
            CreateRabbitNaming().GetRoutingKey(typeof(SampleMessage)).Should().Be("SampleMessage");
        }

        [Fact]
        public void Rabbit_RoutingKey_For_Generic_Uses_Dashed_Format()
        {
            CreateRabbitNaming().GetRoutingKey(typeof(List<int>)).Should().Be("List-Int32");
        }

        [Fact]
        public void Rabbit_RoutingKey_Longer_Than_255_Is_Truncated_With_Hash_Suffix()
        {
            var assemblyBuilder = AssemblyBuilder.DefineDynamicAssembly(new AssemblyName("LongTypeNames"), AssemblyBuilderAccess.Run);
            var moduleBuilder = assemblyBuilder.DefineDynamicModule("LongTypeNames");
            var typeBuilder = moduleBuilder.DefineType(new string('A', 300), TypeAttributes.Public);
            var longType = typeBuilder.CreateType()!;

            var result = CreateRabbitNaming().GetRoutingKey(longType);

            result.Should().HaveLength(255);
            result.Should().StartWith(new string('A', 230));
            result.Should().Be($"{new string('A', 230)}-{ExpectedHash(longType.FullName!)}");
        }

        [Fact]
        public void Rabbit_SubscriptionName_Without_Attribute_Uses_Service_Name()
        {
            CreateRabbitNaming().GetSubscriptionName(typeof(PlainHandler)).Should().Be("tests");
        }

        [Fact]
        public void Rabbit_SubscriptionName_With_Name_Attribute_Uses_Lowercased_Name()
        {
            CreateRabbitNaming().GetSubscriptionName(typeof(NamedHandler)).Should().Be("myqueue");
        }

        [Fact]
        public void Rabbit_SubscriptionName_With_Prefix_And_Postfix()
        {
            CreateRabbitNaming().GetSubscriptionName(typeof(PrefixedHandler)).Should().Be("pre.tests.post");
        }

        [Fact]
        public void Rabbit_Broadcast_SubscriptionName_Appends_InstanceId()
        {
            var naming = CreateRabbitNaming(instanceId: "Inst1");

            naming.IsBroadcast(typeof(BroadcastHandler)).Should().BeTrue();
            naming.IsBroadcast(typeof(PlainHandler)).Should().BeFalse();
            naming.GetSubscriptionName(typeof(BroadcastHandler)).Should().Be("tests.inst1");
            naming.GetBroadcastQueueName(typeof(SampleMessage)).Should().Be("testscommands.inst1");
        }

        [Fact]
        public void Rabbit_TopicSubscriptionNames()
        {
            var naming = CreateRabbitNaming(instanceId: "inst1");

            naming.GetTopicSubscriptionName("topic", "sub").Should().Be("topic-sub");
            naming.GetBroadcastTopicSubscriptionName("topic", "sub").Should().Be("topic-sub-inst1");
        }

        [Fact]
        public void Rabbit_ServicesRemap_Overrides_Service_Name()
        {
            var naming = CreateRabbitNaming(remap: new Dictionary<string, string> { { "tests", "renamedsvc" } });

            naming.GetTopicName(typeof(SampleMessage)).Should().Be("renamedsvc");
            naming.GetQueueName(typeof(SampleMessage)).Should().Be("renamedsvccommands");
        }

        [Fact]
        public void Azure_TopicAndQueueNames_Match_Rabbit_Convention()
        {
            var naming = CreateAzureNaming();

            naming.GetTopicName(typeof(SampleMessage)).Should().Be("tests");
            naming.GetQueueName(typeof(SampleMessage)).Should().Be("testscommands");
            naming.GetSubscriptionName(typeof(SampleMessage), typeof(PlainHandler)).Should().Be("tests");
        }

        [Fact]
        public void Azure_SubscriptionFilterValue_Is_Md5_Base64_Of_Full_Type_Name()
        {
            CreateAzureNaming()
                .GetSubscriptionFilterValue(typeof(SampleMessage))
                .Should().Be(ExpectedHash(typeof(SampleMessage).FullName!));
        }

        [Fact]
        public void Azure_SubscriptionFilterName_Truncates_To_Max_Length()
        {
            var naming = CreateAzureNaming();

            naming.GetSubscriptionFilterName(typeof(SampleMessage), 3).Should().Be("Sam");
            naming.GetSubscriptionFilterName(typeof(SampleMessage), 100).Should().Be("SampleMessage");
        }

        [Fact]
        public void Azure_SubscriptionFilterName_For_Generic_Uses_Dashed_Format()
        {
            CreateAzureNaming().GetSubscriptionFilterName(typeof(List<int>), 100).Should().Be("List-Int32");
        }

        [Fact]
        public void Azure_ServicesRemap_Overrides_Service_Name()
        {
            var naming = CreateAzureNaming(new Dictionary<string, string> { { "tests", "renamedsvc" } });

            naming.GetTopicName(typeof(SampleMessage)).Should().Be("renamedsvc");
        }

        [Fact]
        public void HashFunction_Matches_Known_Md5_Base64_Vectors()
        {
            var hashFunction = new HashFunction();

            hashFunction.GetHash(string.Empty).Should().Be("1B2M2Y8AsgTpgAmY7PhCfg==");
            hashFunction.GetHash("test").Should().Be("CY9rzUYh03PK3k6DJie09g==");
        }

        [Fact]
        public void HashFunction_Is_Deterministic_Across_Instances_And_Input_Sensitive()
        {
            new HashFunction().GetHash("abc").Should().Be(new HashFunction().GetHash("abc"));
            new HashFunction().GetHash("abc").Should().NotBe(new HashFunction().GetHash("abd"));
        }
    }
}
