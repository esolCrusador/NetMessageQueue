using System;
using System.Threading;
using System.Threading.Tasks;

namespace NetMessageQueue.Abstractions
{
    public interface IMessageConsumer : IAsyncDisposable
    {
        Task Initialize(CancellationToken cancellation);
        Task HandleNext(CancellationToken cancellation);
        Task<bool> TryHandleNext(CancellationToken cancellation = default);
    }
}
