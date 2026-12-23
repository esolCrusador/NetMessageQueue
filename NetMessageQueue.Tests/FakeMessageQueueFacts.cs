using FluentAssertions;
using Microsoft.Extensions.DependencyInjection;
using NetMessageQueue.Abstractions;
using NetMessageQueue.Testing;
using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Xunit;

namespace NetMessageQueue.Tests
{
    [Trait("Category", "Fast")]
    public class FakeMessageQueueFacts
    {
        public class AutoMessage
        {
            public string Text { get; set; } = string.Empty;
        }

        public class CountingHandler : IEventMessageHandler<AutoMessage>
        {
            public List<AutoMessage> Log { get; } = new List<AutoMessage>();

            public Task Handle(AutoMessage eventMessage, CancellationToken cancellationToken)
            {
                Log.Add(eventMessage);
                return Task.CompletedTask;
            }
        }

        public class FlakyMessage
        {
            public string Text { get; set; } = string.Empty;
        }

        public class FlakyHandler : IEventMessageHandler<FlakyMessage>
        {
            public int Attempts { get; private set; }
            public List<FlakyMessage> Log { get; } = new List<FlakyMessage>();

            public Task Handle(FlakyMessage eventMessage, CancellationToken cancellationToken)
            {
                Attempts++;
                if (Attempts == 1)
                    throw new InvalidOperationException("transient failure");

                Log.Add(eventMessage);
                return Task.CompletedTask;
            }
        }

        public class RetryMessage
        {
            public string Text { get; set; } = string.Empty;
        }

        public class AlwaysOkHandler : IEventMessageHandler<RetryMessage>
        {
            public List<RetryMessage> Log { get; } = new List<RetryMessage>();

            public Task Handle(RetryMessage eventMessage, CancellationToken cancellationToken)
            {
                Log.Add(eventMessage);
                return Task.CompletedTask;
            }
        }

        public class FailOnceHandler : IEventMessageHandler<RetryMessage>
        {
            public int Attempts { get; private set; }
            public List<RetryMessage> Log { get; } = new List<RetryMessage>();

            public Task Handle(RetryMessage eventMessage, CancellationToken cancellationToken)
            {
                Attempts++;
                if (Attempts == 1)
                    throw new InvalidOperationException("transient failure");

                Log.Add(eventMessage);
                return Task.CompletedTask;
            }
        }

        private static (ServiceProvider Provider, FakeMessageQueue Fake) CreateProvider(
            bool automaticPolling,
            Action<IServiceCollection> registerHandlers)
        {
            var services = new ServiceCollection();
            var fake = services.AddFakeMessageQueue(pullAutomatically: automaticPolling);
            services.AddLogging();
            registerHandlers(services);
            var provider = services.BuildServiceProvider();

            // Resolve the initializer so the registered handlers get copied into the fake.
            // This mirrors what the other Fast tests do in InitializeAsync.
            provider.GetRequiredService<FakeMessageQueueInitializer>();

            return (provider, fake);
        }

        [Fact]
        public async Task AutomaticPolling_Delivers_Event_Without_ManualHandling()
        {
            var (provider, _) = CreateProvider(true, services => services.AddEventMessageHandler<CountingHandler>());
            try
            {
                var handler = provider.GetRequiredService<CountingHandler>();
                var queue = provider.GetRequiredService<IMessageQueue>();

                await queue.SendEvent(new AutoMessage { Text = "hi" });

                handler.Log.Should().ContainSingle().Which.Text.Should().Be("hi");
            }
            finally
            {
                await provider.DisposeAsync();
            }
        }

        [Fact]
        public async Task AutomaticPolling_SendEvents_Delivers_All()
        {
            var (provider, fake) = CreateProvider(true, services => services.AddEventMessageHandler<CountingHandler>());
            try
            {
                var handler = provider.GetRequiredService<CountingHandler>();

                await fake.SendEvents(new object[]
                {
                    new AutoMessage { Text = "1" },
                    new AutoMessage { Text = "2" }
                });

                handler.Log.Should().HaveCount(2);
            }
            finally
            {
                await provider.DisposeAsync();
            }
        }

        [Fact]
        public async Task AutomaticPolling_HandlerFailure_DoesNotThrowToSender_And_Retains_Message_For_Retry()
        {
            var (provider, fake) = CreateProvider(true, services => services.AddEventMessageHandler<FlakyHandler>());
            try
            {
                var handler = provider.GetRequiredService<FlakyHandler>();

                // Automatic polling mirrors the real async providers: a handler failure
                // must not surface on the sender's stack.
                await fake.SendEvent(new FlakyMessage { Text = "123" });

                handler.Attempts.Should().Be(1);
                handler.Log.Should().BeEmpty();

                // The failed message is retained and can be retried manually.
                (await fake.TryHandleNext()).Should().BeTrue();
                handler.Attempts.Should().Be(2);
                handler.Log.Should().ContainSingle().Which.Text.Should().Be("123");
            }
            finally
            {
                await provider.DisposeAsync();
            }
        }

        [Fact]
        public async Task HandleNext_Rethrows_HandlerFailure_And_Retry_Invokes_Only_Failed_Handler()
        {
            var (provider, fake) = CreateProvider(false, services => services
                .AddEventMessageHandler<AlwaysOkHandler>()
                .AddEventMessageHandler<FailOnceHandler>());
            try
            {
                var okHandler = provider.GetRequiredService<AlwaysOkHandler>();
                var failOnceHandler = provider.GetRequiredService<FailOnceHandler>();

                await fake.SendEvent(new RetryMessage { Text = "123" });

                await Assert.ThrowsAsync<InvalidOperationException>(() => fake.HandleNext());

                okHandler.Log.Should().ContainSingle();
                failOnceHandler.Attempts.Should().Be(1);
                failOnceHandler.Log.Should().BeEmpty();

                await fake.HandleNext();

                // Only the failed handler is invoked on retry; the successful one is not re-invoked.
                okHandler.Log.Should().ContainSingle();
                failOnceHandler.Attempts.Should().Be(2);
                failOnceHandler.Log.Should().ContainSingle().Which.Text.Should().Be("123");
            }
            finally
            {
                await provider.DisposeAsync();
            }
        }

        [Fact]
        public async Task RemoveEventHandler_Stops_Delivery()
        {
            var (provider, fake) = CreateProvider(false, services => services.AddEventMessageHandler<CountingHandler>());
            try
            {
                var handler = provider.GetRequiredService<CountingHandler>();

                await fake.SendEvent(new AutoMessage { Text = "first" });
                (await fake.TryHandleNext()).Should().BeTrue();
                handler.Log.Should().ContainSingle();

                fake.RemoveEventHandler<CountingHandler>();

                await fake.SendEvent(new AutoMessage { Text = "second" });
                (await fake.TryHandleNext()).Should().BeFalse();
                handler.Log.Should().ContainSingle().Which.Text.Should().Be("first");
            }
            finally
            {
                await provider.DisposeAsync();
            }
        }
    }
}
