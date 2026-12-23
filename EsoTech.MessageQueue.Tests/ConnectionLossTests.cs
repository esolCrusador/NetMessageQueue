using EsoTech.MessageQueue.Abstractions;
using EsoTech.MessageQueue.Abstractions.Attributes;
using EsoTech.MessageQueue.RabbitMQ;
using EsoTech.MessageQueue.RabbitMQ.Services;
using FluentAssertions;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using RabbitMQ.Client;
using System;
using System.Collections.Generic;
using System.Linq;
using System.Net.Http;
using System.Net.Http.Headers;
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Testcontainers.RabbitMq;
using Xunit;
using Xunit.Abstractions;

namespace EsoTech.MessageQueue.Tests
{
    /// <summary>
    /// Reproduces "number of channels opened on node has reached the maximum allowed limit" for CONSUMERS.
    /// A service with many subscriptions runs one consumer loop per subscription, and after a connection loss every
    /// loop asks the shared <see cref="RabbitMQClient"/> for a connection at the same moment. The broker is started with a
    /// tiny node-wide channel limit and its connections are dropped repeatedly (as a broker restart / network blip would).
    /// A healthy client ends up with exactly one connection, one channel and one consumer per subscription.
    /// Ported from Sportifier.Messaging.RabbitMQ ConnectionLossTests (FC-35257), adapted to the local
    /// handler-based subscription model: eight handlers with distinct [Subscription] names on one message type
    /// produce eight independent consumer loops (NamingConvention derives subscription names from the handler).
    /// </summary>
    [Trait("Category", "Slow")]
    public class ConnectionLossTests : IAsyncLifetime
    {
        private const int Consumers = 8;
        private const int ChannelLimit = Consumers + 4;

        private readonly string _virtualHost = Guid.NewGuid().ToString("n");
        private readonly ITestOutputHelper _output;
        private readonly RabbitMqContainer _container;

        private ServiceProvider? _serviceProvider;
        private IMessageConsumer? _consumer;
        private HttpClient? _managementHttpClient;

        public ConnectionLossTests(ITestOutputHelper output)
        {
            _output = output;
            _container = new RabbitMqBuilder("rabbitmq:management")
                .WithPortBinding(5672, true)
                .WithPortBinding(15672, true)
                .WithResourceMapping(
                    Encoding.UTF8.GetBytes($"channel_max_per_node = {ChannelLimit}\ncollect_statistics_interval = 500\n"),
                    "/etc/rabbitmq/conf.d/90-connection-loss-tests.conf")
                .Build();
        }

        public async Task InitializeAsync()
        {
            await _container.StartAsync();

            // Create the vhost up front (as in production) so the startup vhost-creation path doesn't add noise.
            var factory = new ConnectionFactory { Uri = new Uri(_container.GetConnectionString()) };
            _managementHttpClient = new HttpClient
            {
                BaseAddress = new Uri($"http://{factory.HostName}:{_container.GetMappedPublicPort(15672)}"),
                DefaultRequestHeaders =
                {
                    Authorization = new AuthenticationHeaderValue("Basic",
                        Convert.ToBase64String(Encoding.ASCII.GetBytes($"{factory.UserName}:{factory.Password}")))
                }
            };
            (await _managementHttpClient.PutAsync($"api/vhosts/{_virtualHost}", null)).EnsureSuccessStatusCode();
            using (var permissions = new StringContent("{\"configure\":\".*\",\"write\":\".*\",\"read\":\".*\"}", Encoding.UTF8, "application/json"))
            {
                (await _managementHttpClient.PutAsync($"api/permissions/{_virtualHost}/{factory.UserName}", permissions)).EnsureSuccessStatusCode();
            }

            _serviceProvider = new ServiceCollection()
                .AddLogging()
                .AddSingleton<IConfiguration>(new ConfigurationBuilder().AddEnvironmentVariables().Build())
                .AddMessageQueue()
                .AddRabbitMq((opts, _) => ConfigureSettings(opts))
                .AddEventMessageHandler<Consumer1Handler>()
                .AddEventMessageHandler<Consumer2Handler>()
                .AddEventMessageHandler<Consumer3Handler>()
                .AddEventMessageHandler<Consumer4Handler>()
                .AddEventMessageHandler<Consumer5Handler>()
                .AddEventMessageHandler<Consumer6Handler>()
                .AddEventMessageHandler<Consumer7Handler>()
                .AddEventMessageHandler<Consumer8Handler>()
                .BuildServiceProvider();

            _consumer = _serviceProvider.GetRequiredService<IMessageConsumer>();
            await _consumer.Initialize(default);
        }

        public async Task DisposeAsync()
        {
            // Disposing the consumer explicitly (as the other facts do) cancels the consumer loops.
            // The provider is intentionally not disposed: it would dispose the same IMessageConsumer
            // singleton a second time, and RabbitMqConsumer.DisposeAsync is not idempotent.
            if (_consumer != null)
                await _consumer.DisposeAsync();

            _managementHttpClient?.Dispose();

            await _container.StopAsync();
        }

        private void ConfigureSettings(RabbitMQConfiguration settings)
        {
            var connectionFactory = new ConnectionFactory { Uri = new Uri(_container.GetConnectionString()) };

            settings.Connection.Host = connectionFactory.HostName;
            settings.Connection.Port = connectionFactory.Port;
            settings.Connection.ManagementPort = _container.GetMappedPublicPort(15672);
            settings.Connection.VirtualHost = _virtualHost;
            settings.Connection.User = connectionFactory.UserName;
            settings.Connection.Password = connectionFactory.Password;
            settings.Connection.UseSsl = false;
            settings.ReconnectTimeout = TimeSpan.FromMilliseconds(200);
        }

        [Fact]
        public async Task Consumers_Should_Share_One_Connection_After_Connection_Drops()
        {
            const int Drops = 5;
            // The client's default network recovery interval is 5s: keep watching longer than that so connections
            // that come back to life in the background are seen too.
            var observation = TimeSpan.FromSeconds(15);

            await WaitFor(async () => (await GetSnapshot()).Consumers == Consumers, "all consumers to be visible in management");
            await Task.Delay(TimeSpan.FromSeconds(1.5));
            var baseline = await GetSnapshot();
            _output.WriteLine($"baseline: {baseline}");
            baseline.Should().Be(new Snapshot(Connections: 1, Channels: Consumers, Consumers: Consumers, MaxConsumersPerQueue: 1));

            for (int drop = 1; drop <= Drops; drop++)
            {
                await DropAllConnections();

                var maxConnections = 0;
                var maxChannels = 0;
                var maxConsumersPerQueue = 0;
                var deadline = DateTimeOffset.UtcNow + observation;
                while (DateTimeOffset.UtcNow < deadline)
                {
                    await Task.Delay(500);
                    var snapshot = await GetSnapshot();
                    maxConnections = Math.Max(maxConnections, snapshot.Connections);
                    maxChannels = Math.Max(maxChannels, snapshot.Channels);
                    maxConsumersPerQueue = Math.Max(maxConsumersPerQueue, snapshot.MaxConsumersPerQueue);
                }

                var settled = await GetSnapshot();
                _output.WriteLine($"after drop {drop}: settled={settled} max(connections={maxConnections}, channels={maxChannels}, consumersPerQueue={maxConsumersPerQueue})");
                _output.WriteLine($"  broker (real time): {await BrokerConnections()}");
            }

            var final = await GetSnapshot();
            _output.WriteLine($"final: {final}");
            await DumpConnections();

            final.Connections.Should().Be(1, "all consumer loops must share a single connection");
            final.Channels.Should().Be(Consumers, "exactly one channel per consumer");
            final.Consumers.Should().Be(Consumers, "every subscription must be consumed");
            final.MaxConsumersPerQueue.Should().Be(1, "a queue must not be consumed twice (a recovered duplicate connection brings its consumers back)");
        }

        private async Task DropAllConnections()
        {
            var managementClient = _serviceProvider!.GetRequiredService<RabbitMqManagement>();
            await WaitFor(async () => (await managementClient.GetOpenConnectionNames(default)).Count > 0, "connections to be visible in management");

            var names = await managementClient.GetOpenConnectionNames(default);
            _output.WriteLine($"[{DateTime.UtcNow:HH:mm:ss.fff}] dropping {names.Count} connection(s); broker has: {await BrokerConnections()}");
            foreach (var name in names)
            {
                using var response = await _managementHttpClient!.DeleteAsync($"api/connections/{Uri.EscapeDataString(name)}");
                _output.WriteLine($"  DELETE '{name}' -> {(int)response.StatusCode}");
                if (!response.IsSuccessStatusCode && response.StatusCode != System.Net.HttpStatusCode.NotFound)
                    throw new InvalidOperationException($"Failed to close connection {name}: {response.StatusCode}");
            }
        }

        /// <summary>Real-time view straight from the broker (the management statistics lag behind).</summary>
        private async Task<string> BrokerConnections()
        {
            var result = await _container.ExecAsync(["rabbitmqctl", "list_connections", "vhost", "channels", "connected_at", "--quiet", "--no-table-headers"]);
            var lines = result.Stdout.Split('\n', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries)
                .Where(l => l.StartsWith(_virtualHost))
                .Select(l => string.Join(' ', l.Split('\t').Skip(1)))
                .ToList();
            return $"{lines.Count} [{string.Join("; ", lines.Select(l => "channels/connected_at=" + l))}]";
        }

        private async Task<Snapshot> GetSnapshot()
        {
            var managementClient = _serviceProvider!.GetRequiredService<RabbitMqManagement>();
            var connections = (await managementClient.GetOpenConnectionNames(default)).Count;

            using var response = await _managementHttpClient!.GetAsync("api/channels");
            response.EnsureSuccessStatusCode();
            using var document = await JsonDocument.ParseAsync(await response.Content.ReadAsStreamAsync());
            var channels = document.RootElement.GetArrayLength();

            var queues = await managementClient.GetQueueStats(".*", default);
            var consumerCounts = queues.Select(q => q.ConsumersCount).ToList();

            return new Snapshot(connections, channels, consumerCounts.Sum(), consumerCounts.DefaultIfEmpty(0).Max());
        }

        private async Task DumpConnections()
        {
            using var response = await _managementHttpClient!.GetAsync("api/connections");
            using var document = await JsonDocument.ParseAsync(await response.Content.ReadAsStreamAsync());
            foreach (var connection in document.RootElement.EnumerateArray())
            {
                _output.WriteLine(
                    $"  connection '{connection.GetProperty("name").GetString()}' vhost={connection.GetProperty("vhost").GetString()} " +
                    $"channels={connection.GetProperty("channels").GetInt32()} connected_at={connection.GetProperty("connected_at").GetInt64()}");
            }
        }

        private async Task WaitFor(Func<Task<bool>> condition, string description)
        {
            var deadline = DateTimeOffset.UtcNow + TimeSpan.FromSeconds(60);
            while (!await condition())
            {
                if (DateTimeOffset.UtcNow > deadline)
                    throw new TimeoutException($"Timed out waiting for {description}");
                await Task.Delay(100);
            }
        }

        private record Snapshot(int Connections, int Channels, int Consumers, int MaxConsumersPerQueue);

        public class ConnectionLossMessage
        {
        }

        public abstract class ConnectionLossHandlerBase : IEventMessageHandler<ConnectionLossMessage>
        {
            public Task Handle(ConnectionLossMessage message, CancellationToken cancellationToken) => Task.CompletedTask;
        }

        [Subscription(Name = "consumer1")]
        public class Consumer1Handler : ConnectionLossHandlerBase { }

        [Subscription(Name = "consumer2")]
        public class Consumer2Handler : ConnectionLossHandlerBase { }

        [Subscription(Name = "consumer3")]
        public class Consumer3Handler : ConnectionLossHandlerBase { }

        [Subscription(Name = "consumer4")]
        public class Consumer4Handler : ConnectionLossHandlerBase { }

        [Subscription(Name = "consumer5")]
        public class Consumer5Handler : ConnectionLossHandlerBase { }

        [Subscription(Name = "consumer6")]
        public class Consumer6Handler : ConnectionLossHandlerBase { }

        [Subscription(Name = "consumer7")]
        public class Consumer7Handler : ConnectionLossHandlerBase { }

        [Subscription(Name = "consumer8")]
        public class Consumer8Handler : ConnectionLossHandlerBase { }
    }
}
