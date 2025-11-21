using System.Collections.Generic;
using System.Text;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using RabbitMQDotNet.Messaging.Options;

namespace RabbitMQDotNet.Messaging.Services;

internal sealed class FanoutQueueConsumerHostedService : BackgroundService
{
    private readonly IRabbitMqConnectionProvider _connectionProvider;
    private readonly RabbitMqOptions _options;
    private readonly ILogger<FanoutQueueConsumerHostedService> _logger;
    private readonly List<ChannelConsumerHandle> _handles = new();

    public FanoutQueueConsumerHostedService(
        IRabbitMqConnectionProvider connectionProvider,
        IOptions<RabbitMqOptions> options,
        ILogger<FanoutQueueConsumerHostedService> logger)
    {
        _connectionProvider = connectionProvider;
        _options = options.Value;
        _logger = logger;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        if (!_options.Fanout.Enabled)
        {
            _logger.LogInformation("Fanout consumer disabled via configuration.");
            return;
        }

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                InitializeConsumers();
                await Task.Delay(Timeout.Infinite, stoppingToken);
            }
            catch (OperationCanceledException)
            {
                break;
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Fanout consumer failed. Retrying in 5 seconds...");
                CleanupConsumers();
                await Task.Delay(TimeSpan.FromSeconds(5), stoppingToken);
            }
        }
    }

    private void InitializeConsumers()
    {
        if (_handles.Count > 0)
        {
            return;
        }

        var connection = _connectionProvider.GetConnection();

        foreach (var queueName in _options.Fanout.QueueNames)
        {
            var channel = connection.CreateModel();

            channel.ExchangeDeclare(
                exchange: _options.Fanout.ExchangeName,
                type: ExchangeType.Fanout,
                durable: true,
                autoDelete: false,
                arguments: null);

            channel.QueueDeclare(
                queue: queueName,
                durable: true,
                exclusive: false,
                autoDelete: false,
                arguments: null);

            channel.QueueBind(
                queue: queueName,
                exchange: _options.Fanout.ExchangeName,
                routingKey: string.Empty,
                arguments: null);

            channel.BasicQos(0, _options.Consumer.PrefetchCount, false);

            var consumer = new AsyncEventingBasicConsumer(channel);
            consumer.Received += async (_, args) =>
            {
                var body = Encoding.UTF8.GetString(args.Body.Span);
                _logger.LogInformation("Fanout message received on {Queue}: {Message}", queueName, body);
                await Task.Yield();
                channel.BasicAck(args.DeliveryTag, multiple: false);
            };

            var consumerTag = channel.BasicConsume(
                queue: queueName,
                autoAck: false,
                consumer: consumer);

            _handles.Add(new ChannelConsumerHandle(channel, consumerTag));

            _logger.LogInformation("Fanout consumer started for queue {QueueName}", queueName);
        }
    }

    private void CleanupConsumers()
    {
        foreach (var handle in _handles)
        {
            try
            {
                if (handle.Channel.IsOpen)
                {
                    handle.Channel.BasicCancelNoWait(handle.ConsumerTag);
                    handle.Channel.Close();
                }
            }
            catch
            {
                // ignored
            }
            finally
            {
                handle.Channel.Dispose();
            }
        }

        _handles.Clear();
    }

    public override Task StopAsync(CancellationToken cancellationToken)
    {
        CleanupConsumers();
        return base.StopAsync(cancellationToken);
    }

    public override void Dispose()
    {
        CleanupConsumers();
        base.Dispose();
    }

    private sealed record ChannelConsumerHandle(IModel Channel, string ConsumerTag);
}

