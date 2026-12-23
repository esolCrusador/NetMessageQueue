using System.Threading;
using System.Threading.Tasks;

namespace NetMessageQueue.Abstractions
{
    public interface IEventMessageHandler<TEvent> : IEventMessageHandler
    {
        Task Handle(TEvent eventMessage, CancellationToken cancellationToken);
    }

    public interface IEventMessageHandler
    {
    }

    public interface IBroadcastingEventMessageHandler
    {
    }
}
