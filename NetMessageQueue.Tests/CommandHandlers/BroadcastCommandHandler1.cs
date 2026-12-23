using NetMessageQueue.Abstractions;
using NetMessageQueue.Abstractions.Attributes;
using NetMessageQueue.Tests.Messages;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;

namespace NetMessageQueue.Tests.CommandHandlers
{
    [Broadcast]
    class BroadcastCommandHandler1 : ICommandMessageHandler<BroadcastCommandMsg>
    {
        private readonly List<BroadcastCommandMsg> _log = new List<BroadcastCommandMsg>();

        public IReadOnlyList<BroadcastCommandMsg> Log => _log;

        public async Task Handle(BroadcastCommandMsg commandMessage, CancellationToken cancellationToken)
        {
            _log.Add(commandMessage);
            await Task.CompletedTask;
        }
    }
}
