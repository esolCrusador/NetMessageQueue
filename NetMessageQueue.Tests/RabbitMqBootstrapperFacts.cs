using FluentAssertions;
using Microsoft.Extensions.DependencyInjection;
using NetMessageQueue.Abstractions;
using NetMessageQueue.RabbitMQ;
using NetMessageQueue.Testing;
using System.Linq;
using Xunit;

namespace NetMessageQueue.Tests
{
    [Trait("Category", "Fast")]
    public class RabbitMqBootstrapperFacts
    {
        [Fact]
        public void PreRegisteredFake_Wins_For_Queue_And_Consumer()
        {
            var fake = new FakeMessageQueue(automaticPolling: false);
            var services = new ServiceCollection();
            services.AddSingleton<IMessageQueue>(fake);
            services.AddSingleton<IMessageConsumer>(fake);

            services.AddRabbitMq((options, configuration) => { });

            using var provider = services.BuildServiceProvider();
            provider.GetRequiredService<IMessageQueue>().Should().BeSameAs(fake);
            provider.GetRequiredService<IMessageConsumer>().Should().BeSameAs(fake);
        }

        [Fact]
        public void RealImplementations_AreRegistered_When_Nothing_PreRegistered()
        {
            var services = new ServiceCollection();

            services.AddRabbitMq((options, configuration) => { });

            services.Count(d => d.ServiceType == typeof(IMessageQueue)).Should().Be(1);
            services.Count(d => d.ServiceType == typeof(IMessageConsumer)).Should().Be(1);
        }
    }
}
