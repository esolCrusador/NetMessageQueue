using FluentAssertions;
using NetMessageQueue.RabbitMQ.Services;
using RabbitMQ.Client;
using System;
using System.Collections.Generic;
using System.Reflection;
using System.Threading;
using System.Threading.Tasks;
using Xunit;

namespace NetMessageQueue.Tests
{
    [Trait("Category", "Fast")]
    public class ChannelsPoolTests
    {
        private const int PoolSize = 2;
        private int _attempts;

        [Fact]
        public async Task Failed_Channel_Creation_Should_Give_Its_Slot_Back()
        {
            var pool = new ChannelsPool(PoolSize);

            // Every creation fails, like a broker refusing channels at its limit.
            for (int i = 0; i < PoolSize; i++)
            {
                await Assert.ThrowsAsync<InvalidOperationException>(() => pool.CaptureChannel(RefuseChannel, default));
            }

            // The pool must still hand out a slot and try to create a channel. Without the fix the slots are gone and
            // this capture waits until the token fires instead.
            using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(2));
            await Assert.ThrowsAsync<InvalidOperationException>(() => pool.CaptureChannel(RefuseChannel, cts.Token));

            Assert.Equal(PoolSize + 1, _attempts);

            await pool.DisposeAsync();
        }

        [Fact]
        public async Task Closed_Pooled_Channel_Is_Evicted_And_Replaced_On_Capture()
        {
            var pool = new ChannelsPool(1);
            var createdChannels = new List<FakeChannelProxy>();

            Task<IChannel> CreateOpenChannel()
            {
                var channel = FakeChannelProxy.Create(out var proxy);
                createdChannels.Add(proxy);
                return Task.FromResult(channel);
            }

            var firstLock = await pool.CaptureChannel(CreateOpenChannel, default);
            var firstChannel = firstLock.Channel;
            await firstLock.DisposeAsync();

            // The pooled channel dies while sitting in the pool.
            createdChannels[0].IsOpened = false;
            createdChannels[0].IsClosedValue = true;

            using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(2));
            var secondLock = await pool.CaptureChannel(CreateOpenChannel, cts.Token);

            createdChannels.Should().HaveCount(2);
            createdChannels[0].DisposeCallCount.Should().Be(1);
            secondLock.Channel.Should().NotBeSameAs(firstChannel);

            // The permit must not have been corrupted by the eviction: with a pool of 1
            // and the replacement channel checked out, another capture has to wait.
            using var blockedCts = new CancellationTokenSource(TimeSpan.FromMilliseconds(300));
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => pool.CaptureChannel(CreateOpenChannel, blockedCts.Token));
            createdChannels.Should().HaveCount(2);

            await secondLock.DisposeAsync();

            // The replacement channel is pooled and reused.
            var thirdLock = await pool.CaptureChannel(CreateOpenChannel, default);
            thirdLock.Channel.Should().BeSameAs(secondLock.Channel);
            createdChannels.Should().HaveCount(2);
            await thirdLock.DisposeAsync();

            await pool.DisposeAsync();
        }

        [Fact]
        public async Task Closed_Channel_On_Release_Is_Disposed_And_Not_Returned_To_Pool()
        {
            var pool = new ChannelsPool(1);
            var createdChannels = new List<FakeChannelProxy>();

            Task<IChannel> CreateOpenChannel()
            {
                var channel = FakeChannelProxy.Create(out var proxy);
                createdChannels.Add(proxy);
                return Task.FromResult(channel);
            }

            var firstLock = await pool.CaptureChannel(CreateOpenChannel, default);
            var firstChannel = firstLock.Channel;

            createdChannels[0].IsOpened = false;
            createdChannels[0].IsClosedValue = true;
            await firstLock.DisposeAsync();

            createdChannels[0].DisposeCallCount.Should().Be(1);

            var secondLock = await pool.CaptureChannel(CreateOpenChannel, default);
            secondLock.Channel.Should().NotBeSameAs(firstChannel);
            createdChannels.Should().HaveCount(2);

            await secondLock.DisposeAsync();
            await pool.DisposeAsync();
        }

        private Task<IChannel> RefuseChannel()
        {
            Interlocked.Increment(ref _attempts);
            throw new InvalidOperationException("broker refused channel");
        }

        public class FakeChannelProxy : DispatchProxy
        {
            public bool IsOpened { get; set; } = true;
            public bool IsClosedValue { get; set; }
            public int DisposeCallCount { get; private set; }

            public static IChannel Create(out FakeChannelProxy proxy)
            {
                var channel = DispatchProxy.Create<IChannel, FakeChannelProxy>();
                proxy = (FakeChannelProxy)(object)channel;
                return channel;
            }

            protected override object? Invoke(MethodInfo? targetMethod, object?[]? args)
            {
                switch (targetMethod!.Name)
                {
                    case "get_IsOpen":
                        return IsOpened;
                    case "get_IsClosed":
                        return IsClosedValue;
                    case "get_IsClosing":
                        return false;
                    case "DisposeAsync":
                        DisposeCallCount++;
                        return new ValueTask(Task.CompletedTask);
                    case "ToString":
                        return "FakeChannel";
                    default:
                        return DefaultValue(targetMethod.ReturnType);
                }
            }

            private static object? DefaultValue(Type type)
            {
                if (type == typeof(void))
                    return null;
                if (type == typeof(Task))
                    return Task.CompletedTask;
                if (type == typeof(ValueTask))
                    return new ValueTask();
                return type.IsValueType ? Activator.CreateInstance(type) : null;
            }
        }
    }
}
