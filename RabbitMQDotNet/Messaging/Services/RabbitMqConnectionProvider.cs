using System.Diagnostics.CodeAnalysis;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using RabbitMQ.Client;
using RabbitMQDotNet.Messaging.Options;

namespace RabbitMQDotNet.Messaging.Services;

public interface IRabbitMqConnectionProvider : IDisposable
{
    IConnection GetConnection();
}

internal sealed class RabbitMqConnectionProvider : IRabbitMqConnectionProvider
{
    private readonly ILogger<RabbitMqConnectionProvider> _logger;
    private readonly RabbitMqOptions _options;
    private IConnection? _connection;
    private readonly object _lock = new();

    public RabbitMqConnectionProvider(
        IOptions<RabbitMqOptions> options,
        ILogger<RabbitMqConnectionProvider> logger)
    {
        _logger = logger;
        _options = options.Value;
    }

    public IConnection GetConnection()
    {
        if (_connection is { IsOpen: true })
        {
            return _connection;
        }

        lock (_lock)
        {
            if (_connection is { IsOpen: true })
            {
                return _connection;
            }

            _connection?.Dispose();
            var factory = CreateConnectionFactory(_options);
            _connection = factory.CreateConnection();
            _logger.LogInformation("RabbitMQ connection opened to {Host}:{Port}", _options.HostName, _options.Port);
        }

        return _connection!;
    }

    private static ConnectionFactory CreateConnectionFactory(RabbitMqOptions options) =>
        new()
        {
            HostName = options.HostName,
            Port = options.Port,
            UserName = options.UserName,
            Password = options.Password,
            VirtualHost = options.VirtualHost,
            DispatchConsumersAsync = true
        };

    [SuppressMessage("Usage", "CA1816:Dispose methods should call SuppressFinalize")]
    public void Dispose()
    {
        if (_connection is null)
        {
            return;
        }

        try
        {
            if (_connection.IsOpen)
            {
                _connection.Close();
            }
        }
        finally
        {
            _connection.Dispose();
        }
    }
}

