using NetMessageQueue.Abstractions;
using NetMessageQueue.Tests.Messages;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;

namespace NetMessageQueue.Tests.EventHandlers
{
    class WorkEventHandler : IEventMessageHandler<WorkMsg>
    {
        private readonly List<WorkMsg> _log = new List<WorkMsg>();

        public IReadOnlyList<WorkMsg> Log => _log;

        public async Task Handle(WorkMsg msg, CancellationToken cancellationToken)
        {
            _log.Add(msg);
            await Task.CompletedTask;
        }
    }
}
