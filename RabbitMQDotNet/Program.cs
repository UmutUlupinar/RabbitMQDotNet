using RabbitMQDotNet.Contracts;
using RabbitMQDotNet.Messaging;
using RabbitMQDotNet.Messaging.Services;

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddEndpointsApiExplorer();
builder.Services.AddSwaggerGen();
builder.Services.AddRabbitMqMessaging(builder.Configuration);

var app = builder.Build();

if (app.Environment.IsDevelopment())
{
    app.UseSwagger();
    app.UseSwaggerUI();
}

app.UseHttpsRedirection();

app.MapPost("/messages/publish", async (
    PublishMessageRequest request,
    IMessagePublisher publisher,
    CancellationToken cancellationToken) =>
{
    var headers = request.Headers?.ToDictionary(
        pair => pair.Key,
        pair => (object)pair.Value,
        StringComparer.OrdinalIgnoreCase);

    await publisher.PublishAsync(request.Message, headers, cancellationToken);

    return Results.Accepted(value: new { request.Message });
})
.WithName("PublishMessage")
.WithOpenApi();

app.MapPost("/messages/publish/fanout", async (
    PublishMessageRequest request,
    IFanoutMessagePublisher publisher,
    CancellationToken cancellationToken) =>
{
    var headers = request.Headers?.ToDictionary(
        pair => pair.Key,
        pair => (object)pair.Value,
        StringComparer.OrdinalIgnoreCase);

    await publisher.PublishAsync(request.Message, headers, cancellationToken);

    return Results.Accepted(value: new { request.Message });
})
.WithName("PublishFanoutMessage")
.WithOpenApi();

app.Run();
