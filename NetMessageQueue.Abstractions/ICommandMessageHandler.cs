using System.Threading;
using System.Threading.Tasks;

namespace NetMessageQueue.Abstractions
{
    public interface ICommandMessageHandler<TCommand> : ICommandMessageHandler
    {
        Task Handle(TCommand eventMessage, CancellationToken cancellationToken);
    }

    public interface ICommandMessageHandler
    {
    }
}
