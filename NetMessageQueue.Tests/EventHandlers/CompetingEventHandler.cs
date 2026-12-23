using NetMessageQueue.Abstractions;
using NetMessageQueue.Tests.Messages;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;

namespace NetMessageQueue.Tests.EventHandlers
{
    class CompetingEventHandler : IEventMessageHandler<BroadcastMsg>
    {
        private readonly List<BroadcastMsg> _log = new List<BroadcastMsg>();

        public IReadOnlyList<BroadcastMsg> Log => _log;

        public async Task Handle(BroadcastMsg msg, CancellationToken cancellationToken)
        {
            _log.Add(msg);
            await Task.CompletedTask;
        }
    }
}
