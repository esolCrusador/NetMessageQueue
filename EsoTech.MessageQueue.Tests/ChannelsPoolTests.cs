using EsoTech.MessageQueue.RabbitMQ.Services;
using RabbitMQ.Client;
using System;
using System.Threading;
using System.Threading.Tasks;
using Xunit;

namespace EsoTech.MessageQueue.Tests
{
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

        private Task<IChannel> RefuseChannel()
        {
            Interlocked.Increment(ref _attempts);
            throw new InvalidOperationException("broker refused channel");
        }
    }
}
