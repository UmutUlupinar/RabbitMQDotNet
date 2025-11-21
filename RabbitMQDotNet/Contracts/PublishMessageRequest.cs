using System.ComponentModel.DataAnnotations;

namespace RabbitMQDotNet.Contracts;

public sealed class PublishMessageRequest
{
    [Required]
    [MinLength(1)]
    public string Message { get; set; } = string.Empty;

    public Dictionary<string, string>? Headers { get; set; }
}

