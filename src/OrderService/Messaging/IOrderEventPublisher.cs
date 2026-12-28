using KEcommerce.OrderService.Contracts;

namespace KEcommerce.OrderService.Messaging;

public interface IOrderEventPublisher
{
    Task PublishAsync<T>(
        string topic,
        string key,
        EventEnvelope<T> envelope,
        CancellationToken cancellationToken = default);
}
