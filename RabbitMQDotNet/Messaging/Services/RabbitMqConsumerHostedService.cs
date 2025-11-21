using System.Text;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using RabbitMQDotNet.Messaging.Options;

namespace RabbitMQDotNet.Messaging.Services;

internal sealed class RabbitMqConsumerHostedService : BackgroundService
{
    private readonly IRabbitMqConnectionProvider _connectionProvider;
    private readonly RabbitMqOptions _options;
    private readonly ILogger<RabbitMqConsumerHostedService> _logger;
    private IModel? _channel;
    private string? _consumerTag;

    public RabbitMqConsumerHostedService(
        IRabbitMqConnectionProvider connectionProvider,
        IOptions<RabbitMqOptions> options,
        ILogger<RabbitMqConsumerHostedService> logger)
    {
        _connectionProvider = connectionProvider;
        _options = options.Value;
        _logger = logger;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        if (!_options.Consumer.Enabled)
        {
            _logger.LogInformation("RabbitMQ consumer disabled via configuration.");
            return;
        }

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                InitializeConsumer();
                _logger.LogInformation("RabbitMQ consumer started for queue {QueueName}", _options.QueueName);
                await Task.Delay(Timeout.Infinite, stoppingToken);
            }
            catch (OperationCanceledException)
            {
                break;
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "RabbitMQ consumer failed. Retrying in 5 seconds...");
                await Task.Delay(TimeSpan.FromSeconds(5), stoppingToken);
            }
        }
    }

    private void InitializeConsumer()
    {
        if (_channel is { IsOpen: true })
        {
            return;
        }

        CleanUpChannel();

        var connection = _connectionProvider.GetConnection();
        _channel = connection.CreateModel();

        if (_options.DeclareQueue)
        {
            _channel.QueueDeclare(
                queue: _options.QueueName,
                durable: true,
                exclusive: false,
                autoDelete: false,
                arguments: null);
        }

        _channel.BasicQos(0, _options.Consumer.PrefetchCount, false);

        var consumer = new AsyncEventingBasicConsumer(_channel);
        consumer.Received += async (_, args) =>
        {
            var body = Encoding.UTF8.GetString(args.Body.Span);
            _logger.LogInformation("Message received: {Message}", body);
            await Task.Yield();
            _channel.BasicAck(args.DeliveryTag, multiple: false);
        };

        _consumerTag = _channel.BasicConsume(
            queue: _options.QueueName,
            autoAck: false,
            consumer: consumer);
    }

    private void CleanUpChannel()
    {
        if (_channel is null)
        {
            return;
        }

        try
        {
            if (_channel.IsOpen && _consumerTag is not null)
            {
                _channel.BasicCancelNoWait(_consumerTag);
            }
        }
        finally
        {
            try
            {
                _channel.Close();
            }
            catch
            {
                // ignored
            }
            _channel.Dispose();
            _channel = null;
            _consumerTag = null;
        }
    }

    public override Task StopAsync(CancellationToken cancellationToken)
    {
        CleanUpChannel();
        return base.StopAsync(cancellationToken);
    }

    public override void Dispose()
    {
        CleanUpChannel();
        base.Dispose();
    }
}

