using System.Collections.Generic;

namespace RabbitMQDotNet.Messaging.Options;

public sealed class RabbitMqOptions
{
    public const string SectionName = "RabbitMq";

    public string HostName { get; set; } = "localhost";
    public int Port { get; set; } = 5672;
    public string UserName { get; set; } = "guest";
    public string Password { get; set; } = "guest";
    public string VirtualHost { get; set; } = "/";
    public string ExchangeName { get; set; } = string.Empty;
    public string QueueName { get; set; } = "RabbitMQDotNet.queue";
    public string RoutingKey { get; set; } = "RabbitMQDotNet.queue";
    public bool DeclareQueue { get; set; } = true;
    public RabbitMqConsumerOptions Consumer { get; set; } = new();
    public RabbitMqFanoutOptions Fanout { get; set; } = new();
}

public sealed class RabbitMqConsumerOptions
{
    public bool Enabled { get; set; } = true;
    public ushort PrefetchCount { get; set; } = 1;
}

public sealed class RabbitMqFanoutOptions
{
    public bool Enabled { get; set; } = true;
    public string ExchangeName { get; set; } = "RabbitMQDotNet.fanout.exchange";
    public List<string> QueueNames { get; set; } = new()
    {
        "RabbitMQDotNet.queue.fanout.A",
        "RabbitMQDotNet.queue.fanout.B"
    };
}

