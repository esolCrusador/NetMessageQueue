using Microsoft.Extensions.Options;
using RabbitMQ.Client.Exceptions;
using RabbitMQ.Client;
using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using System.Threading;
using System.Net.Security;
using Microsoft.Extensions.Logging;

namespace NetMessageQueue.RabbitMQ.Services
{
    public class RabbitMQClient : IAsyncDisposable
    {
        private readonly RabbitMQConnectionConfiguration _connectionConfiguration;
        private readonly string _virtualHost;
        private readonly ConnectionFactory _factory;
        private readonly RabbitMqManagement _rabbitMqManager;
        private readonly ChannelsPool _channelsPool;
        private readonly TimeSpan _broadcastQueueExpiration;
        private readonly ILogger<RabbitMQClient> _logger;

        private IConnection? _connection;
        private readonly SemaphoreSlim _recreateConnectionLock = new SemaphoreSlim(1);
        private Task<IConnection> _connectionTask;

        public RabbitMQClient(RabbitMqManagement rabbitMqManager, IOptions<RabbitMQConfiguration> options, ILogger<RabbitMQClient> logger, ILoggerFactory loggerFactory)
        {
            _connectionConfiguration = options.Value.Connection;
            _virtualHost = _connectionConfiguration.VirtualHost;
            _rabbitMqManager = rabbitMqManager;
            _channelsPool = new ChannelsPool(options.Value.SendersPool, loggerFactory.CreateLogger<ChannelsPool>());
            _broadcastQueueExpiration = options.Value.BroadcastQueueExpiration;
            _logger = logger;

            _factory = new ConnectionFactory
            {
                HostName = _connectionConfiguration.Host ?? throw new ArgumentException($"{nameof(options.Value.Connection)}.{nameof(_connectionConfiguration.Host)} is not configured"),
                Port = _connectionConfiguration.Port,
                UserName = _connectionConfiguration.User ?? throw new ArgumentException($"{nameof(options.Value.Connection)}.{nameof(_connectionConfiguration.User)} is not configured"),
                Password = _connectionConfiguration.Password ?? throw new ArgumentException($"{nameof(options.Value.Connection)}.{nameof(_connectionConfiguration.Password)} is not configured"),
                VirtualHost = _connectionConfiguration.VirtualHost,
                // We have own recovery mechanism
                AutomaticRecoveryEnabled = false,
                TopologyRecoveryEnabled = false,
            };
            if (_connectionConfiguration.UseSsl)
            {
                _factory.Ssl = new SslOption
                {
                    ServerName = _connectionConfiguration.Host,
                    Enabled = true,
                };
                if (_connectionConfiguration.IgnoreSslErrors)
                {
                    _factory.Ssl.AcceptablePolicyErrors = SslPolicyErrors.RemoteCertificateChainErrors | SslPolicyErrors.RemoteCertificateNameMismatch;
                    _factory.Ssl.CertificateValidationCallback = (sender, certificate, chain, sslPolicyErrors) =>
                    {
                        if (sslPolicyErrors != SslPolicyErrors.None)
                            _logger.LogWarning($"Error during RabbitMQ certificate validation");

                        return true;
                    };
                }
            }

            _connectionTask = CreateConnection();
        }

        internal async Task<IConnection> GetConnection()
        {
            var connection = _connection;
            if (connection?.IsOpen == true)
                return connection;

            var connectionTask = _connectionTask;
            try
            {
                connection = await connectionTask;
            }
            catch
            {
                var _ = RecreateConnection(connectionTask);
                throw;
            }

            if (!connection.IsOpen)
            {
                connection = await RecreateConnection(connectionTask);
            }

            return connection;
        }

        internal Task<IConnection> RecreateConnection() => RecreateConnection(_connectionTask);

        private async Task<IConnection> CreateConnection()
        {
            _connection = await _factory.CreateConnectionAsync();
            return _connection;
        }

        private async Task<IConnection> RecreateConnection(Task<IConnection> connectionTask)
        {
            await _recreateConnectionLock.WaitAsync();
            try
            {
                if (connectionTask == _connectionTask)
                {
                    var cleanupTask = _connection?.DisposeAsync().AsTask() ?? Task.CompletedTask;
                    _connectionTask = CreateConnection();
                    await cleanupTask;
                }

                return await _connectionTask;
            }
            finally
            {
                _recreateConnectionLock.Release();
            }
        }

        public async Task<IChannel> CreateChannel()
        {
            try
            {
                return await (await GetConnection()).CreateChannelAsync();
            }
            catch (OperationInterruptedException ex) when (ex.Message.Contains($"NOT_ALLOWED - vhost {_virtualHost} not found"))
            {
                _logger.LogWarning(ex, "Virtual host {VirtualHost} not found, creating it", _virtualHost);
                await _rabbitMqManager.CreateVirtualHost(default);
                return await CreateChannel();
            }
        }

        public Task<ChannelsPool.ChannelLock> CaptureSenderChannel() => _channelsPool.CaptureChannel(CreateChannel, default);

        public async ValueTask DisposeAsync()
        {
            try
            {
                await _channelsPool.DisposeAsync();
                var connection = await _connectionTask;
                await connection.DisposeAsync();
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Error during getting connection from disposal");
            }
            finally
            {
                _recreateConnectionLock.Dispose();
            }
        }

        public Task CreateTopic(IChannel channel, string topicName, CancellationToken cancellationToken) =>
            channel.ExchangeDeclareAsync(topicName, ExchangeType.Topic, true, cancellationToken: cancellationToken);

        public Task CreateEventSubscription(IChannel channel, bool isBroadcast, string topicName, string subscriptionName, IEnumerable<string> rotingKeys, CancellationToken cancellationToken)
        {
            return isBroadcast
                ? CreateBroadcastEventSubscription(channel, topicName, subscriptionName, rotingKeys, cancellationToken)
                : CreateEventSubscription(channel, topicName, subscriptionName, rotingKeys, cancellationToken);
        }

        private async Task CreateEventSubscription(IChannel channel, string topicName, string subscriptionName, IEnumerable<string> rotingKeys, CancellationToken cancellationToken)
        {
            await CreateTopic(channel, topicName, cancellationToken);

            await channel.ExchangeDeclareAsync(subscriptionName, ExchangeType.Direct, true, false, cancellationToken: cancellationToken);
            await Task.WhenAll(rotingKeys.Select(rk => channel.ExchangeBindAsync(subscriptionName, topicName, rk, cancellationToken: cancellationToken)));

            await channel.QueueDeclareAsync(subscriptionName, durable: true, exclusive: false, autoDelete: false, cancellationToken: cancellationToken);

            await Task.WhenAll(rotingKeys.Select(rk => BindRotingKey(channel, subscriptionName, rk, cancellationToken)));
        }

        private async Task CreateBroadcastEventSubscription(IChannel channel, string topicName, string subscriptionName, IEnumerable<string> rotingKeys, CancellationToken cancellationToken)
        {
            await CreateTopic(channel, topicName, cancellationToken);

            await channel.ExchangeDeclareAsync(subscriptionName, ExchangeType.Direct, durable: true, autoDelete: true, cancellationToken: cancellationToken);
            await Task.WhenAll(rotingKeys.Select(rk => channel.ExchangeBindAsync(subscriptionName, topicName, rk, cancellationToken: cancellationToken)));

            // Durable (not transient): RabbitMQ 4.x rejects non-durable non-exclusive
            // queues unless the deprecated transient_nonexcl_queues flag is enabled.
            await channel.QueueDeclareAsync(subscriptionName, durable: true, exclusive: false, autoDelete: true,
                arguments: new Dictionary<string, object?> { ["x-expires"] = (long)_broadcastQueueExpiration.TotalMilliseconds },
                cancellationToken: cancellationToken);

            await Task.WhenAll(rotingKeys.Select(rk => BindRotingKey(channel, subscriptionName, rk, cancellationToken)));
        }

        public async Task RemoveEventSubscription(IChannel channel, string topicName, string subscriptionName, string rotingKey, CancellationToken cancellationToken)
        {
            await channel.ExchangeUnbindAsync(subscriptionName, topicName, rotingKey, cancellationToken: cancellationToken);
        }

        public Task CreateQueue(IChannel channel, string queueName, CancellationToken cancellationToken) =>
            channel.ExchangeDeclareAsync(queueName, ExchangeType.Direct, true, false, cancellationToken: cancellationToken);

        public Task CreateCommandSubscription(IChannel channel, bool isBroadcast, string queueName, string commandExchangeName, IEnumerable<string> rotingKeys, CancellationToken cancellationToken)
        {
            return isBroadcast
                ? CreateBroadcastCommandSubscription(channel, queueName, commandExchangeName, rotingKeys, cancellationToken)
                : CreateCommandSubscription(channel, queueName, rotingKeys, cancellationToken);
        }

        private async Task CreateCommandSubscription(IChannel channel, string queueName, IEnumerable<string> rotingKeys, CancellationToken cancellationToken)
        {
            await CreateQueue(channel, queueName, cancellationToken);

            await channel.QueueDeclareAsync(queueName, durable: true, exclusive: false, autoDelete: false, cancellationToken: cancellationToken);
            await Task.WhenAll(rotingKeys.Select(rk => BindRotingKey(channel, queueName, rk, cancellationToken)));
        }

        private async Task CreateBroadcastCommandSubscription(IChannel channel, string queueName, string commandExchangeName, IEnumerable<string> rotingKeys, CancellationToken cancellationToken)
        {
            await CreateQueue(channel, commandExchangeName, cancellationToken);

            await channel.ExchangeDeclareAsync(queueName, ExchangeType.Direct, durable: true, autoDelete: true, cancellationToken: cancellationToken);
            await Task.WhenAll(rotingKeys.Select(rk => channel.ExchangeBindAsync(queueName, commandExchangeName, rk, cancellationToken: cancellationToken)));

            await channel.QueueDeclareAsync(queueName, durable: true, exclusive: false, autoDelete: true,
                arguments: new Dictionary<string, object?> { ["x-expires"] = (long)_broadcastQueueExpiration.TotalMilliseconds },
                cancellationToken: cancellationToken);

            await Task.WhenAll(rotingKeys.Select(rk => BindRotingKey(channel, queueName, rk, cancellationToken)));
        }

        public Task RemoveCommandSubscription(IChannel channel, string subscriptionName, string routingKey, CancellationToken cancellationToken)
        {
            return channel.QueueUnbindAsync(subscriptionName, subscriptionName, routingKey, cancellationToken: cancellationToken);
        }

        public async Task<string> CreateDeadletterQueue(IChannel channel, string queueName, CancellationToken cancellationToken)
        {
            var deadletterQueueName = $"{queueName}{NamingConvention.DeadletterQueuePostfix}";

            await CreateQueue(channel, deadletterQueueName, cancellationToken);
            await channel.QueueDeclareAsync(deadletterQueueName, durable: true, exclusive: false, autoDelete: false, cancellationToken: cancellationToken);
            await channel.QueueBindAsync(deadletterQueueName, deadletterQueueName, "", cancellationToken: cancellationToken);

            return deadletterQueueName;
        }

        private Task BindRotingKey(IChannel channel, string subscriptionName, string rotingKey, CancellationToken cancellationToken)
        {
            return channel.QueueBindAsync(subscriptionName, subscriptionName, rotingKey, cancellationToken: cancellationToken);
        }
    }
}
