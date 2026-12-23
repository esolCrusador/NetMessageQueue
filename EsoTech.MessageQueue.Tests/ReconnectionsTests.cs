using EsoTech.MessageQueue.Abstractions;
using EsoTech.MessageQueue.RabbitMQ;
using EsoTech.MessageQueue.RabbitMQ.Services;
using FluentAssertions;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using System;
using System.Threading.Tasks;
using Xunit;

namespace EsoTech.MessageQueue.Tests
{
    [Trait("Category", "Slow")]
    [Collection(nameof(RabbitMqCollectionCollection))]
    public class ReconnectionsTests : IAsyncLifetime
    {
        private const int MaxConnections = 5;

        private readonly ServiceProvider _serviceProvider;
        private RabbitMQClient? _client;

        public ReconnectionsTests(RabbitMqTestFixture rabbitMqTestFixture)
        {
            _serviceProvider = new ServiceCollection()
                .AddLogging()
                .AddSingleton<IConfiguration>(new ConfigurationBuilder().AddEnvironmentVariables().Build())
                .AddMessageQueue()
                .AddRabbitMq(rabbitMqTestFixture.Configure)
                .BuildServiceProvider();
        }

        public Task InitializeAsync() => Task.CompletedTask;

        public async Task DisposeAsync()
        {
            if (_client != null)
                await _client.DisposeAsync();

            await _serviceProvider.DisposeAsync();
        }

        [Fact]
        public async Task Reconnecting_Repeatedly_Should_Not_Exhaust_Connection_Pool()
        {
            var management = _serviceProvider.GetRequiredService<RabbitMqManagement>();

            // Create the vhost up front (as in production) before the client opens its first connection,
            // so the initial connection does not race vhost creation.
            await management.CreateVirtualHost(default);

            _client = _serviceProvider.GetRequiredService<RabbitMQClient>();

            // Open the initial connection - a correct client holds exactly one shared connection.
            await _client.GetConnection();

            // Reconnect several times. Each RecreateConnection must replace the shared connection.
            var reconnects = MaxConnections * 2;
            for (int i = 0; i < reconnects; i++)
            {
                await _client.RecreateConnection();
                await Task.Delay(TimeSpan.FromMilliseconds(600)); // let broker stats register the connection
            }

            var openConnections = await management.GetOpenConnectionsCount(default);
            openConnections.Should().BeLessThanOrEqualTo(1,
                "after {0} reconnects the vhost holds {1} open connections (expected at most 1) - " +
                "RecreateConnection is leaking connections and will exhaust the broker's connection limit (FC-31972)", reconnects, openConnections);
        }
    }
}
