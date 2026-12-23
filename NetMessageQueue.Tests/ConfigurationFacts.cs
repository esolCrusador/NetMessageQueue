using FluentAssertions;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using NetMessageQueue.Abstractions;
using NetMessageQueue.RabbitMQ;
using System;
using System.Collections.Generic;
using Xunit;

namespace NetMessageQueue.Tests
{
    [Trait("Category", "Fast")]
    public class ConfigurationFacts
    {
        [Fact]
        public void MessageQueue_Default_Options()
        {
            var services = new ServiceCollection();
            services.AddMessageQueue();
            using var provider = services.BuildServiceProvider();

            var options = provider.GetRequiredService<IOptions<MessageQueueConfiguration>>().Value;

            options.AckTimeout.Should().Be(TimeSpan.FromSeconds(30));
            options.HandleRealtime.Should().BeTrue();
            options.PrefechCount.Should().Be(20);
            options.MaxConcurrentMessages.Should().Be(100);
        }

        [Fact]
        public void RabbitMq_Configuration_Binds_From_Section()
        {
            var configuration = new ConfigurationBuilder()
                .AddInMemoryCollection(new Dictionary<string, string?>
                {
                    { "RabbitMQ:Connection:Host", "mq.local" },
                    { "RabbitMQ:Connection:Port", "5673" },
                    { "RabbitMQ:Connection:VirtualHost", "/vh" },
                    { "RabbitMQ:SendersPool", "7" },
                    { "RabbitMQ:SendingRetries:0", "00:00:00.2000000" },
                    { "RabbitMQ:SendingRetries:1", "00:00:02" },
                    { "RabbitMQ:SendingRetries:2", "00:00:04" }
                })
                .Build();

            var services = new ServiceCollection();
            services.AddSingleton<IConfiguration>(configuration);
            services.AddLogging();
            services.AddRabbitMq("RabbitMQ");
            using var provider = services.BuildServiceProvider();

            var options = provider.GetRequiredService<IOptions<RabbitMQConfiguration>>().Value;

            options.Connection.Host.Should().Be("mq.local");
            options.Connection.Port.Should().Be(5673);
            options.Connection.VirtualHost.Should().Be("/vh");
            options.SendersPool.Should().Be(7);
            options.SendingRetries.Should().Equal(new[]
            {
                TimeSpan.FromMilliseconds(200),
                TimeSpan.FromSeconds(2),
                TimeSpan.FromSeconds(4)
            });
        }

        [Fact]
        public void RabbitMq_Defaults()
        {
            var options = new RabbitMQConfiguration();

            options.Connection.Port.Should().Be(5672);
            options.Connection.ManagementPort.Should().Be(15672);
            options.Connection.VirtualHost.Should().Be("/");
            // Null means the publisher falls back to its built-in retry delays
            // (100ms, 1s, 3s). The property must stay null by default so that
            // ConfigurationBinder *replaces* rather than appends to it.
            options.SendingRetries.Should().BeNull();
            options.MaxDeliveryCount.Should().Be(20);
        }
    }
}
