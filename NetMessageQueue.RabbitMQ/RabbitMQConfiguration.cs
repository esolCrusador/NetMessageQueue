using System;
using System.Collections.Generic;

namespace NetMessageQueue.RabbitMQ
{
    public class RabbitMQConfiguration
    {
        public RabbitMQConnectionConfiguration Connection { get; set; } = new RabbitMQConnectionConfiguration();
        public Dictionary<string, string> ServicesRemap { get; set; } = new Dictionary<string, string>();
        public int MaxConnectionRetries { get; set; } = int.MaxValue;
        public TimeSpan ReconnectTimeout { get; set; } = TimeSpan.FromSeconds(5);
        public int SendingParallelism { get; set; } = 20;
        public int SendersPool { get; set; } = 5;
        public int InitializationParallelism { get; set; } = 20;
        public int MaxDeliveryCount { get; set; } = 20;
        public string? InstanceId { get; set; }
        public TimeSpan BroadcastQueueExpiration { get; set; } = TimeSpan.FromMinutes(5);
        // Null (the default) means "use the built-in retry delays" in the publisher.
        // The property is intentionally not pre-initialized: ConfigurationBinder appends
        // bound values to a pre-populated array instead of replacing it, which would make
        // configured delays merge with (never replace) the defaults.
        public TimeSpan[]? SendingRetries { get; set; }
    }
    public class RabbitMQConnectionConfiguration
    {
        public string? Host { get; set; }
        public int Port { get; set; } = 5672;
        public int ManagementPort { get; set; } = 15672;
        public string? User { get; set; }
        public string? Password { get; set; }
        public string VirtualHost { get; set; } = "/";
        public bool UseSsl { get; set; }
        public bool IgnoreSslErrors { get; set; }
    }
}
