using System.Text;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using RabbitMQ.Client;
using RabbitMQDotNet.Messaging.Options;

namespace RabbitMQDotNet.Messaging.Services;

public interface IMessagePublisher
{
    Task PublishAsync(string message, IDictionary<string, object>? headers = null, CancellationToken cancellationToken = default);
}

internal sealed class RabbitMqMessagePublisher : IMessagePublisher
{
    private readonly IRabbitMqConnectionProvider _connectionProvider;
    private readonly RabbitMqOptions _options;
    private readonly ILogger<RabbitMqMessagePublisher> _logger;

    public RabbitMqMessagePublisher(
        IRabbitMqConnectionProvider connectionProvider,
        IOptions<RabbitMqOptions> options,
        ILogger<RabbitMqMessagePublisher> logger)
    {
        _connectionProvider = connectionProvider;
        _options = options.Value;
        _logger = logger;
    }

    public Task PublishAsync(string message, IDictionary<string, object>? headers = null, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(message);

        var connection = _connectionProvider.GetConnection();
        using var channel = connection.CreateModel();

        if (_options.DeclareQueue)
        {
            channel.QueueDeclare(
                queue: _options.QueueName,
                durable: true,
                exclusive: false,
                autoDelete: false,
                arguments: null);
        }

        var body = Encoding.UTF8.GetBytes(message);
        var properties = channel.CreateBasicProperties();
        properties.Persistent = true;

        if (headers is not null && headers.Count > 0)
        {
            properties.Headers ??= new Dictionary<string, object>();
            foreach (var (key, value) in headers)
            {
                properties.Headers[key] = value;
            }
        }

        channel.BasicPublish(
            exchange: _options.ExchangeName,
            routingKey: _options.RoutingKey,
            mandatory: false,
            basicProperties: properties,
            body: body);

        _logger.LogInformation("Message published to queue {QueueName}", _options.QueueName);
        return Task.CompletedTask;
    }
}

