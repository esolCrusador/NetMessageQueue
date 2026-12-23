using NetMessageQueue.Abstractions;
using NetMessageQueue.AzureServiceBus;
using NetMessageQueue.Testing;
using NetMessageQueue.Tests.EventHandlers;
using NetMessageQueue.Tests.Messages;
using FluentAssertions;
using Microsoft.Extensions.DependencyInjection;
using System;
using System.Threading;
using System.Threading.Tasks;
using Xunit;

namespace NetMessageQueue.Tests
{
    public abstract class RetryFacts : IAsyncLifetime
    {
        private readonly ServiceProvider _serviceProvier;
        private readonly IMessageConsumer _subscriber;
        private readonly FooEventHandler _fooHandler;
        private readonly FooEventDelegateHandler _fooDelegateHandler;
        private readonly AzureServiceBusManager? _azureServiceBusManager;
        private readonly IMessageQueue _queue;

        //[Trait("Category", "Slow")]
        //public sealed class SlowAzureServiceBus : RetryFacts
        //{
        //    public SlowAzureServiceBus() : base(new ServiceCollection()
        //        .AddSingleton<IConfiguration>(new ConfigurationBuilder().AddEnvironmentVariables().Build())
        //        .SuppressContinuousPolling()
        //        .AddMessageQueue(opts => opts.AckTimeout = TimeSpan.FromSeconds(1))
        //        .AddAzureServiceBusMessageQueue(opts => opts.ConnectionStringName = "TestServiceBusConnectionString")
        //    )
        //    {
        //    }
        //}

        private static IServiceCollection ConfigureCommonServices(IServiceCollection services)
        {
            return services.AddLogging()
                    .AddEventMessageHandler<FooEventDelegateHandler>()
                    .AddEventMessageHandler<FooEventHandler>();
        }

        protected RetryFacts(IServiceCollection services)
        {
            ConfigureCommonServices(services);
            var serviceProvider = services.BuildServiceProvider();
            _serviceProvier = serviceProvider;

            _subscriber = serviceProvider.GetRequiredService<IMessageConsumer>();
            _fooHandler = serviceProvider.GetRequiredService<FooEventHandler>();
            _fooDelegateHandler = serviceProvider.GetRequiredService<FooEventDelegateHandler>();
            _azureServiceBusManager = serviceProvider.GetService<AzureServiceBusManager>();
            _queue = serviceProvider.GetRequiredService<IMessageQueue>();
        }


        public async Task InitializeAsync()
        {
            if (_serviceProvier.GetService<FakeMessageQueueInitializer>() == null)
                await _serviceProvier.GetRequiredService<IMessageConsumer>().Initialize(default);
        }

        public async Task DisposeAsync()
        {
            if (_queue is IAsyncDisposable disposableQueue)
                await disposableQueue.DisposeAsync();

            await _subscriber.DisposeAsync();
        }

        [Fact]
        public async Task Should_Handle_By_Only_Failed_Handler()
        {
            var text = Guid.NewGuid().ToString("n");
            _fooDelegateHandler.Handler = (_, _) => Task.FromException(new Exception());
            await _queue.SendEvent(new FooMsg { Text = text });
            using (var cancellation = new CancellationTokenSource(TimeSpan.FromSeconds(1)))
                (await _subscriber.TryHandleNext(cancellation.Token)).Should().BeFalse();

            _fooHandler.Log.Should().BeEquivalentTo(new[] { new FooMsg { Text = text } });
            _fooDelegateHandler.Log.Should().BeEmpty();

            _fooDelegateHandler.ResetHandler();
            (await _subscriber.TryHandleNext()).Should().BeTrue();
            _fooDelegateHandler.Log.Should().BeEquivalentTo(new[] { new FooMsg { Text = text } });
            _fooHandler.Log.Should().BeEquivalentTo(new[] { new FooMsg { Text = text } });
        }

        [Fact]
        public async Task Should_Handle_Only_Once_In_Case_Of_Failure()
        {
            _fooDelegateHandler.Handler = (_, _) => Task.FromException(new Exception());
            await _queue.SendEvent(new FooMsg { Text = "123" });
            using (var cancellation = new CancellationTokenSource(TimeSpan.FromSeconds(1)))
                (await _subscriber.TryHandleNext(cancellation.Token)).Should().BeFalse();

            _fooHandler.Log.Should().BeEquivalentTo(new[] { new FooMsg { Text = "123" } });
            _fooDelegateHandler.Log.Should().BeEmpty();

            using (var cancellation = new CancellationTokenSource(TimeSpan.FromSeconds(1)))
                (await _subscriber.TryHandleNext(cancellation.Token)).Should().BeFalse();

            _fooHandler.Log.Should().BeEquivalentTo(new[] { new FooMsg { Text = "123" } });
            _fooDelegateHandler.Log.Should().BeEmpty();

            _fooDelegateHandler.ResetHandler();
            (await _subscriber.TryHandleNext()).Should().BeTrue();
            _fooDelegateHandler.Log.Should().BeEquivalentTo(new[] { new FooMsg { Text = "123" } });
            _fooHandler.Log.Should().BeEquivalentTo(new[] { new FooMsg { Text = "123" } });
        }

        [Trait("Category", "Fast")]
        public sealed class Fast : RetryFacts
        {
            public Fast() : base(CreateServices())
            {
            }

            private static IServiceCollection CreateServices()
            {
                var services = new ServiceCollection();
                services.AddFakeMessageQueue();
                return services;
            }
        }
    }
}
