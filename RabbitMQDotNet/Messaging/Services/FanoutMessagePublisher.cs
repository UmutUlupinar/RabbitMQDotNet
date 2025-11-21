using System.Collections.Generic;
using System.Text;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using RabbitMQ.Client;
using RabbitMQDotNet.Messaging.Options;

namespace RabbitMQDotNet.Messaging.Services;

public interface IFanoutMessagePublisher
{
    Task PublishAsync(string message, IDictionary<string, object>? headers = null, CancellationToken cancellationToken = default);
}

internal sealed class FanoutMessagePublisher : IFanoutMessagePublisher
{
    private readonly IRabbitMqConnectionProvider _connectionProvider;
    private readonly RabbitMqOptions _options;
    private readonly ILogger<FanoutMessagePublisher> _logger;

    public FanoutMessagePublisher(
        IRabbitMqConnectionProvider connectionProvider,
        IOptions<RabbitMqOptions> options,
        ILogger<FanoutMessagePublisher> logger)
    {
        _connectionProvider = connectionProvider;
        _options = options.Value;
        _logger = logger;
    }

    public Task PublishAsync(string message, IDictionary<string, object>? headers = null, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(message);

        if (!_options.Fanout.Enabled)
        {
            _logger.LogWarning("Fanout publishing requested but fanout is disabled in configuration.");
            return Task.CompletedTask;
        }

        var connection = _connectionProvider.GetConnection();
        using var channel = connection.CreateModel();

        channel.ExchangeDeclare(
            exchange: _options.Fanout.ExchangeName,
            type: ExchangeType.Fanout,
            durable: true,
            autoDelete: false,
            arguments: null);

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
            exchange: _options.Fanout.ExchangeName,
            routingKey: string.Empty,
            mandatory: false,
            basicProperties: properties,
            body: body);

        _logger.LogInformation("Fanout message published to exchange {Exchange}", _options.Fanout.ExchangeName);

        return Task.CompletedTask;
    }
}

