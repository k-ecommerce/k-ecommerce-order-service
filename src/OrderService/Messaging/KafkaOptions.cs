namespace KEcommerce.OrderService.Messaging;

public sealed class KafkaOptions
{
    public string BootstrapServers { get; init; } = "localhost:9092";

    public string GroupId { get; init; } = "order-service";
}
