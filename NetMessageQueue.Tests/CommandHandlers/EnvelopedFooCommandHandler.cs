using NetMessageQueue.Abstractions;
using NetMessageQueue.Tests.Messages;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;

namespace NetMessageQueue.Tests.CommandHandlers
{
    class EnvelopedFooCommandHandler : ICommandMessageHandler<Envelope<FooMsg>>
    {
        private readonly List<Envelope<FooMsg>> _log = new List<Envelope<FooMsg>>();

        public IReadOnlyList<Envelope<FooMsg>> Log => _log;

        public async Task Handle(Envelope<FooMsg> msg, CancellationToken cancellationToken)
        {
            _log.Add(msg);
            await Task.CompletedTask;
        }
    }
}
