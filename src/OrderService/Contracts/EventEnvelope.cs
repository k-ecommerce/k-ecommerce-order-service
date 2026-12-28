namespace KEcommerce.OrderService.Contracts;

/// <summary>Common Kafka JSON envelope. Each service owns its own copy of the contract (polyrepo).</summary>
public sealed record EventEnvelope<T>(
    string EventId,
    string EventType,
    string CorrelationId,
    DateTimeOffset Timestamp,
    T Payload);
