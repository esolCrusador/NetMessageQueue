using System;

namespace NetMessageQueue.Abstractions
{
    public class MessageQueueConfiguration
    {
        private TimeSpan? _resumeLockPeriod;
        public TimeSpan AckTimeout { get; set; } = TimeSpan.FromSeconds(30);
        public TimeSpan ResumeLockPeriod { get => _resumeLockPeriod ?? TimeSpan.FromTicks(AckTimeout.Ticks / 2); set => _resumeLockPeriod = value; }
        public bool HandleRealtime { get; set; } = true;
        public int? PrefechCount { get; set; } = 20; // Per Queue
        public int MaxConcurrentMessages { get; set; } = 100;
    }
}
