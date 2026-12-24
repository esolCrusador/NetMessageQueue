using NetMessageQueue.Abstractions;
using NetMessageQueue.AzureServiceBus;
using NetMessageQueue.RabbitMQ.Serialization;
using NetMessageQueue.RabbitMQ.Services;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using System;
using Microsoft.Extensions.DependencyInjection.Extensions;

namespace NetMessageQueue.RabbitMQ
{
    public static class RabbitMqBootstrapper
    {
        public static IServiceCollection AddRabbitMq(this IServiceCollection services, string sectionName)
        {
            return AddRabbitMq(services, (opts, configuration) => configuration.GetSection(sectionName).Bind(opts));
        }

        public static IServiceCollection AddRabbitMq(this IServiceCollection services, Action<RabbitMQConfiguration, IConfiguration> configure)
        {
            services.AddOptions<RabbitMQConfiguration>().Configure(configure);

            RegisterService(services);

            return services;
        }

        private static void RegisterService(IServiceCollection services)
        {
            services.AddSingleton<NamingConvention>();
            services.AddSingleton<RabbitMqManagement>();
            services.AddSingleton<RabbitMQClient>();
            services.AddSingleton<MessageSerializer>();
            services.AddSingleton<HashFunction>();
            services.AddSingleton<RabbitMqQueueFactory>();

            services.AddSingleton<IMessageConsumer, RabbitMqConsumer>();
            services.AddSingleton<RabbitMqMessageQueue>();
            services.TryAddSingleton<IMessageQueue>(sp => sp.GetRequiredService<RabbitMqMessageQueue>());
        }
    }
}
