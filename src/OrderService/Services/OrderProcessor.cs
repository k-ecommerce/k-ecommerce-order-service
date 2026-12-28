using System.Text.Json;
using KEcommerce.OrderService.Contracts;
using KEcommerce.OrderService.Data;
using KEcommerce.OrderService.Messaging;
using KEcommerce.OrderService.Models;
using Microsoft.EntityFrameworkCore;

namespace KEcommerce.OrderService.Services;

/// <summary>
/// Applies cart/payment events to the order state machine:
///   cart.checked-out -> PENDING_PAYMENT (publishes order.created)
///   payment.approved -> COMPLETED (publishes order.completed)
///   payment.rejected -> PAYMENT_REJECTED (publishes order.cancelled)
/// All handlers are idempotent. Duplicate payment decisions for an already-updated order are
/// acknowledged and the resulting outcome event is re-published, so downstream consumers
/// (cart-service clears the cart on order.completed) can safely handle at-least-once delivery.
/// </summary>
public sealed class OrderProcessor
{
    private readonly OrderDbContext _db;
    private readonly IOrderEventPublisher _publisher;
    private readonly EventJson _eventJson;
    private readonly ILogger<OrderProcessor> _logger;

    public OrderProcessor(
        OrderDbContext db,
        IOrderEventPublisher publisher,
        EventJson eventJson,
        ILogger<OrderProcessor> logger)
    {
        _db = db;
        _publisher = publisher;
        _eventJson = eventJson;
        _logger = logger;
    }

    public async Task ProcessAsync(string rawMessage, CancellationToken cancellationToken = default)
    {
        EventEnvelope<JsonElement>? envelope;
        try
        {
            envelope = JsonSerializer.Deserialize<EventEnvelope<JsonElement>>(rawMessage, _eventJson.Options);
        }
        catch (JsonException ex)
        {
            _logger.LogError(ex, "Skipping malformed Kafka message");
            return;
        }

        if (envelope is null || string.IsNullOrWhiteSpace(envelope.EventType))
        {
            _logger.LogWarning("Skipping Kafka message without eventType");
            return;
        }

        switch (envelope.EventType)
        {
            case EventTypes.CartCheckedOut:
                await HandleCartCheckedOutAsync(envelope, cancellationToken);
                break;
            case EventTypes.PaymentApproved:
                await HandlePaymentApprovedAsync(envelope, cancellationToken);
                break;
            case EventTypes.PaymentRejected:
                await HandlePaymentRejectedAsync(envelope, cancellationToken);
                break;
            default:
                _logger.LogWarning("Ignoring unsupported eventType {EventType} (eventId={EventId})",
                    envelope.EventType, envelope.EventId);
                break;
        }
    }

    private async Task HandleCartCheckedOutAsync(
        EventEnvelope<JsonElement> envelope,
        CancellationToken cancellationToken)
    {
        var payload = DeserializePayload<CartCheckedOutPayload>(envelope);
        if (payload is null
            || payload.CheckoutId == Guid.Empty
            || string.IsNullOrWhiteSpace(payload.UserId)
            || payload.UserId.Trim().Length > 128
            || payload.Items is null
            || payload.Items.Count == 0
            || payload.TotalAmount < 0
            || payload.Items.Any(item =>
                item.ProductId == Guid.Empty
                || item.Quantity <= 0
                || item.UnitPrice < 0
                || string.IsNullOrWhiteSpace(item.ProductName)))
        {
            _logger.LogError("Ignoring cart.checked-out with invalid payload (eventId={EventId})", envelope.EventId);
            return;
        }

        if (!Guid.TryParse(envelope.EventId, out var sourceEventId))
        {
            _logger.LogError("Ignoring cart.checked-out with invalid eventId '{EventId}'", envelope.EventId);
            return;
        }

        var existing = await _db.Orders
            .Include(order => order.Items)
            .FirstOrDefaultAsync(
                order => order.CheckoutId == payload.CheckoutId || order.SourceEventId == sourceEventId,
                cancellationToken);

        if (existing is not null)
        {
            _logger.LogInformation(
                "Duplicate cart.checked-out ignored: checkoutId={CheckoutId} eventId={EventId} existingOrderId={OrderId} status={Status}",
                payload.CheckoutId, envelope.EventId, existing.Id, existing.Status);

            if (existing.Status == OrderStatus.PENDING_PAYMENT)
            {
                // A previous attempt might have committed the order but failed before publishing order.created.
                // payment-service is idempotent by orderId, so re-publishing is safe and closes that gap.
                await PublishOrderCreatedAsync(existing, envelope.CorrelationId, cancellationToken);
            }
            return;
        }

        var now = DateTimeOffset.UtcNow;
        var order = new Order
        {
            Id = Guid.NewGuid(),
            CheckoutId = payload.CheckoutId,
            SourceEventId = sourceEventId,
            UserId = payload.UserId.Trim(),
            Status = OrderStatus.PENDING_PAYMENT,
            TotalAmount = Round(payload.TotalAmount),
            CreatedAt = now,
            UpdatedAt = now,
            Items = payload.Items.Select(item => new OrderItem
            {
                Id = Guid.NewGuid(),
                ProductId = item.ProductId,
                ProductName = Truncate(item.ProductName.Trim(), 255),
                Quantity = item.Quantity,
                UnitPrice = Round(item.UnitPrice),
                LineTotal = Round(item.LineTotal)
            }).ToList()
        };

        _db.Orders.Add(order);
        try
        {
            await _db.SaveChangesAsync(cancellationToken);
        }
        catch (DbUpdateException ex)
        {
            // Unique indexes on checkout_id and source_event_id guard against a concurrent duplicate consumer.
            _db.Entry(order).State = EntityState.Detached;
            _logger.LogWarning(ex,
                "Order already exists for checkoutId={CheckoutId} or eventId={EventId}; duplicate ignored",
                payload.CheckoutId, envelope.EventId);
            return;
        }

        _logger.LogInformation("Created order {OrderId} in PENDING_PAYMENT for checkoutId={CheckoutId}",
            order.Id, order.CheckoutId);

        await PublishOrderCreatedAsync(order, envelope.CorrelationId, cancellationToken);
    }

    private async Task HandlePaymentApprovedAsync(
        EventEnvelope<JsonElement> envelope,
        CancellationToken cancellationToken)
    {
        var payload = DeserializePayload<PaymentApprovedPayload>(envelope);
        if (payload is null || payload.OrderId == Guid.Empty || payload.PaymentId == Guid.Empty)
        {
            _logger.LogError("Ignoring payment.approved with invalid payload (eventId={EventId})", envelope.EventId);
            return;
        }

        var order = await _db.Orders.FirstOrDefaultAsync(o => o.Id == payload.OrderId, cancellationToken);
        if (order is null)
        {
            _logger.LogError("Ignoring payment.approved for unknown orderId={OrderId} (eventId={EventId})",
                payload.OrderId, envelope.EventId);
            return;
        }

        if (order.Status == OrderStatus.COMPLETED)
        {
            _logger.LogInformation("Duplicate payment.approved for orderId={OrderId}; re-publishing order.completed",
                order.Id);
            await PublishOrderCompletedAsync(order, order.PaymentId ?? payload.PaymentId,
                envelope.CorrelationId, cancellationToken);
            return;
        }

        if (order.Status == OrderStatus.PAYMENT_REJECTED)
        {
            _logger.LogWarning("Ignoring conflicting payment.approved for already rejected orderId={OrderId}",
                order.Id);
            return;
        }

        order.Status = OrderStatus.COMPLETED;
        order.PaymentId = payload.PaymentId;
        order.FailureReason = null;
        order.UpdatedAt = DateTimeOffset.UtcNow;
        await _db.SaveChangesAsync(cancellationToken);

        _logger.LogInformation("Order {OrderId} marked COMPLETED (paymentId={PaymentId})", order.Id, payload.PaymentId);

        await PublishOrderCompletedAsync(order, payload.PaymentId, envelope.CorrelationId, cancellationToken);
    }

    private async Task HandlePaymentRejectedAsync(
        EventEnvelope<JsonElement> envelope,
        CancellationToken cancellationToken)
    {
        var payload = DeserializePayload<PaymentRejectedPayload>(envelope);
        if (payload is null || payload.OrderId == Guid.Empty || payload.PaymentId == Guid.Empty)
        {
            _logger.LogError("Ignoring payment.rejected with invalid payload (eventId={EventId})", envelope.EventId);
            return;
        }

        var order = await _db.Orders.FirstOrDefaultAsync(o => o.Id == payload.OrderId, cancellationToken);
        if (order is null)
        {
            _logger.LogError("Ignoring payment.rejected for unknown orderId={OrderId} (eventId={EventId})",
                payload.OrderId, envelope.EventId);
            return;
        }

        var reason = string.IsNullOrWhiteSpace(payload.Reason) ? "Payment rejected" : payload.Reason.Trim();

        if (order.Status == OrderStatus.PAYMENT_REJECTED)
        {
            _logger.LogInformation("Duplicate payment.rejected for orderId={OrderId}; re-publishing order.cancelled",
                order.Id);
            await PublishOrderCancelledAsync(order, order.PaymentId ?? payload.PaymentId,
                order.FailureReason ?? reason, envelope.CorrelationId, cancellationToken);
            return;
        }

        if (order.Status == OrderStatus.COMPLETED)
        {
            _logger.LogWarning("Ignoring conflicting payment.rejected for already completed orderId={OrderId}",
                order.Id);
            return;
        }

        order.Status = OrderStatus.PAYMENT_REJECTED;
        order.PaymentId = payload.PaymentId;
        order.FailureReason = Truncate(reason, 500);
        order.UpdatedAt = DateTimeOffset.UtcNow;
        await _db.SaveChangesAsync(cancellationToken);

        _logger.LogInformation("Order {OrderId} marked PAYMENT_REJECTED (paymentId={PaymentId}, reason={Reason})",
            order.Id, payload.PaymentId, reason);

        await PublishOrderCancelledAsync(order, payload.PaymentId, reason, envelope.CorrelationId, cancellationToken);
    }

    private Task PublishOrderCreatedAsync(Order order, string? correlationId, CancellationToken cancellationToken)
    {
        var payload = new OrderCreatedPayload(order.Id, order.CheckoutId, order.UserId, order.TotalAmount);
        return PublishAsync(
            EventTypes.OrderCreated,
            order.Id.ToString(),
            correlationId,
            order.CheckoutId.ToString(),
            payload,
            cancellationToken);
    }

    private Task PublishOrderCompletedAsync(
        Order order,
        Guid paymentId,
        string? correlationId,
        CancellationToken cancellationToken)
    {
        var payload = new OrderCompletedPayload(
            order.Id, order.CheckoutId, order.UserId, paymentId, order.TotalAmount);
        return PublishAsync(
            EventTypes.OrderCompleted,
            order.Id.ToString(),
            correlationId,
            order.CheckoutId.ToString(),
            payload,
            cancellationToken);
    }

    private Task PublishOrderCancelledAsync(
        Order order,
        Guid paymentId,
        string? reason,
        string? correlationId,
        CancellationToken cancellationToken)
    {
        var payload = new OrderCancelledPayload(
            order.Id, order.CheckoutId, order.UserId, paymentId, reason);
        return PublishAsync(
            EventTypes.OrderCancelled,
            order.Id.ToString(),
            correlationId,
            order.CheckoutId.ToString(),
            payload,
            cancellationToken);
    }

    private Task PublishAsync<T>(
        string eventType,
        string key,
        string? correlationId,
        string fallbackCorrelationId,
        T payload,
        CancellationToken cancellationToken)
    {
        var correlation = string.IsNullOrWhiteSpace(correlationId) ? fallbackCorrelationId : correlationId;
        var envelope = new EventEnvelope<T>(
            Guid.NewGuid().ToString(),
            eventType,
            correlation,
            DateTimeOffset.UtcNow,
            payload);
        return _publisher.PublishAsync(eventType, key, envelope, cancellationToken);
    }

    private T? DeserializePayload<T>(EventEnvelope<JsonElement> envelope) where T : class
    {
        if (envelope.Payload.ValueKind is JsonValueKind.Undefined or JsonValueKind.Null)
        {
            return null;
        }
        try
        {
            return envelope.Payload.Deserialize<T>(_eventJson.Options);
        }
        catch (JsonException ex)
        {
            _logger.LogError(ex, "Ignoring {EventType} with malformed payload (eventId={EventId})",
                envelope.EventType, envelope.EventId);
            return null;
        }
    }

    private static decimal Round(decimal value) => decimal.Round(value, 2, MidpointRounding.AwayFromZero);

    private static string Truncate(string value, int maxLength) =>
        value.Length <= maxLength ? value : value[..maxLength];
}
