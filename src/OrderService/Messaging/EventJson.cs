using System.Text.Json;

namespace KEcommerce.OrderService.Messaging;

/// <summary>Shared JSON options for Kafka messages: camelCase property names, case-insensitive reads.</summary>
public sealed class EventJson
{
    public JsonSerializerOptions Options { get; } = new(JsonSerializerDefaults.Web);
}
