using System;

namespace NetMessageQueue.Abstractions
{
    public interface ILongRunningHandler<TMessage>
    {
        public TimeSpan? GetTimeout(TMessage message);
    }
}
