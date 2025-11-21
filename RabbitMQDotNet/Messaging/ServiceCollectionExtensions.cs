using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using RabbitMQDotNet.Messaging.Options;
using RabbitMQDotNet.Messaging.Services;

namespace RabbitMQDotNet.Messaging;

public static class ServiceCollectionExtensions
{
    public static IServiceCollection AddRabbitMqMessaging(
        this IServiceCollection services,
        IConfiguration configuration)
    {
        services.Configure<RabbitMqOptions>(configuration.GetSection(RabbitMqOptions.SectionName));
        services.AddSingleton<IRabbitMqConnectionProvider, RabbitMqConnectionProvider>();
        services.AddSingleton<IMessagePublisher, RabbitMqMessagePublisher>();
        services.AddSingleton<IFanoutMessagePublisher, FanoutMessagePublisher>();
        services.AddHostedService<RabbitMqConsumerHostedService>();
        services.AddHostedService<FanoutQueueConsumerHostedService>();

        return services;
    }
}

