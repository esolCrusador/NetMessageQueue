using Microsoft.Extensions.Logging;
using RabbitMQ.Client;
using System;
using System.Collections.Concurrent;
using System.Threading;
using System.Threading.Tasks;

namespace EsoTech.MessageQueue.RabbitMQ.Services
{
    public class ChannelsPool : IAsyncDisposable
    {
        private readonly int _senderPool;
        private readonly ConcurrentBag<ChannelLock> _channels;
        private readonly SemaphoreSlim _channelsLock;
        private readonly ILogger<ChannelsPool>? _logger;
        private bool _disposed;
        private int _createdChannels;

        public ChannelsPool(int sendersPoolSize, ILogger<ChannelsPool>? logger = null)
        {
            _channels = [];
            _channelsLock = new(sendersPoolSize);
            _senderPool = sendersPoolSize;
            _logger = logger;
        }

        public async ValueTask DisposeAsync()
        {
            _disposed = true;
            _channelsLock.Dispose();

            foreach (var channel in _channels)
                await channel.DisposeAsync();
        }

        public async Task<ChannelLock> CaptureChannel(Func<Task<IChannel>> createChannel, CancellationToken cancellationToken)
        {
            await _channelsLock.WaitAsync(cancellationToken);
            while (true)
            {
                if (_channels.TryTake(out var channel))
                {
                    if (!channel.Channel.IsOpen)
                    {
                        // Evict the dead channel directly: disposing the ChannelLock would go through
                        // ReleaseChannel and release the permit this capture still owns (Tipster #33 pool semantics).
                        Interlocked.Decrement(ref _createdChannels);
                        try
                        {
                            await channel.Channel.DisposeAsync();
                        }
                        catch (Exception ex)
                        {
                            // Evicting a dead channel must not fail the capture.
                            _logger?.LogWarning(ex, "Failed to dispose closed sender channel while evicting it from the pool");
                        }
                    }
                    else
                    {
                        return channel;
                    }
                }

                if (_createdChannels < _senderPool)
                {
                    if (Interlocked.Increment(ref _createdChannels) > _senderPool)
                        Interlocked.Decrement(ref _createdChannels);
                    else
                        try
                        {
                            return new ChannelLock(await createChannel(), this);
                        }
                        catch
                        {
                            Interlocked.Decrement(ref _createdChannels);
                            // No channel was handed out, so the permit taken above must go back to the pool.
                            if (!_disposed)
                                _channelsLock.Release();
                            throw;
                        }
                }
            }
        }

        private async ValueTask ReleaseChannel(ChannelLock channelLock)
        {
            if (_disposed)
            {
                await channelLock.Channel.DisposeAsync();
                return;
            }

            if (channelLock.Channel.IsClosed)
            {
                Interlocked.Decrement(ref _createdChannels);
                await channelLock.Channel.DisposeAsync();
            }
            else
            {
                _channels.Add(channelLock);
            }

            _channelsLock.Release();
        }

        public class ChannelLock : IAsyncDisposable
        {
            private readonly ChannelsPool _channelsPool;
            public IChannel Channel { get; }

            public ChannelLock(IChannel channel, ChannelsPool channelsPool)
            {
                Channel = channel;
                _channelsPool = channelsPool;
            }
            public ValueTask DisposeAsync() => _channelsPool.ReleaseChannel(this);
        }
    }
}
