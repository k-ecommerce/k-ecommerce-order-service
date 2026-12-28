using System.Text.Json;
using KEcommerce.OrderService.Contracts;
using KEcommerce.OrderService.Data;
using KEcommerce.OrderService.Messaging;
using KEcommerce.OrderService.Models;
using KEcommerce.OrderService.Services;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace OrderService.Tests;

public sealed class OrderProcessorTests : IDisposable
{
    private readonly OrderDbContext _db;
    private readonly RecordingPublisher _publisher = new();
    private readonly EventJson _json = new();
    private readonly OrderProcessor _processor;

    public OrderProcessorTests()
    {
        var options = new DbContextOptionsBuilder<OrderDbContext>()
            .UseInMemoryDatabase($"order-service-tests-{Guid.NewGuid()}")
            .Options;
        _db = new OrderDbContext(options);
        _processor = new OrderProcessor(_db, _publisher, _json, NullLogger<OrderProcessor>.Instance);
    }

    public void Dispose() => _db.Dispose();

    [Fact]
    public async Task CartCheckedOut_CreatesPendingPaymentOrder_AndPublishesOrderCreated()
    {
        var checkoutId = Guid.NewGuid();
        var eventId = Guid.NewGuid();

        await _processor.ProcessAsync(CartCheckedOutMessage(checkoutId, eventId.ToString()));

        var order = await _db.Orders.Include(o => o.Items).SingleAsync();
        Assert.Equal(checkoutId, order.CheckoutId);
        Assert.Equal(eventId, order.SourceEventId);
        Assert.Equal("user-1", order.UserId);
        Assert.Equal(OrderStatus.PENDING_PAYMENT, order.Status);
        Assert.Equal(2599.80m, order.TotalAmount);
        Assert.Null(order.PaymentId);
        Assert.Single(order.Items);
        Assert.Equal("Mechanical Keyboard", order.Items[0].ProductName);
        Assert.Equal(2, order.Items[0].Quantity);

        var published = Assert.Single(_publisher.Published);
        Assert.Equal(EventTypes.OrderCreated, published.Topic);
        Assert.Equal(order.Id.ToString(), published.Key);

        var root = Parse(published);
        Assert.Equal("order.created", root.GetProperty("eventType").GetString());
        Assert.Equal("corr-cart-1", root.GetProperty("correlationId").GetString());
        Assert.True(Guid.TryParse(root.GetProperty("eventId").GetString(), out _));

        var payload = Payload<OrderCreatedPayload>(published);
        Assert.Equal(order.Id, payload.OrderId);
        Assert.Equal(checkoutId, payload.CheckoutId);
        Assert.Equal("user-1", payload.UserId);
        Assert.Equal(2599.80m, payload.TotalAmount);
    }

    [Fact]
    public async Task CartCheckedOut_SameEventIdTwice_CreatesOnlyOneOrder()
    {
        var checkoutId = Guid.NewGuid();
        var eventId = Guid.NewGuid().ToString();
        var message = CartCheckedOutMessage(checkoutId, eventId);

        await _processor.ProcessAsync(message);
        await _processor.ProcessAsync(message);

        Assert.Equal(1, await _db.Orders.CountAsync());
        Assert.Equal(1, await _db.OrderItems.CountAsync());
    }

    [Fact]
    public async Task CartCheckedOut_SameCheckoutIdWithDifferentEventId_CreatesOnlyOneOrder()
    {
        var checkoutId = Guid.NewGuid();

        await _processor.ProcessAsync(CartCheckedOutMessage(checkoutId, Guid.NewGuid().ToString()));
        await _processor.ProcessAsync(CartCheckedOutMessage(checkoutId, Guid.NewGuid().ToString()));

        Assert.Equal(1, await _db.Orders.CountAsync());
        Assert.Equal(1, await _db.OrderItems.CountAsync());
    }

    [Fact]
    public async Task PaymentApproved_MarksOrderCompleted_AndPublishesOrderCompleted()
    {
        var order = await CreateOrderAsync();
        _publisher.Published.Clear();
        var paymentId = Guid.NewGuid();

        await _processor.ProcessAsync(PaymentApprovedMessage(order.Id, paymentId));

        _db.ChangeTracker.Clear();
        var updated = await _db.Orders.SingleAsync(o => o.Id == order.Id);
        Assert.Equal(OrderStatus.COMPLETED, updated.Status);
        Assert.Equal(paymentId, updated.PaymentId);
        Assert.Null(updated.FailureReason);

        var published = Assert.Single(_publisher.Published);
        Assert.Equal(EventTypes.OrderCompleted, published.Topic);
        Assert.Equal(order.Id.ToString(), published.Key);

        var root = Parse(published);
        Assert.Equal("order.completed", root.GetProperty("eventType").GetString());
        Assert.Equal("corr-payment-1", root.GetProperty("correlationId").GetString());
        var payload = Payload<OrderCompletedPayload>(published);
        Assert.Equal(order.Id, payload.OrderId);
        Assert.Equal(order.CheckoutId, payload.CheckoutId);
        Assert.Equal(order.UserId, payload.UserId);
        Assert.Equal(paymentId, payload.PaymentId);
        Assert.Equal(order.TotalAmount, payload.TotalAmount);
    }

    [Fact]
    public async Task DuplicatePaymentApproved_DoesNotChangeOrderOrCreateAnotherOne()
    {
        var order = await CreateOrderAsync();
        var paymentId = Guid.NewGuid();
        var message = PaymentApprovedMessage(order.Id, paymentId);

        await _processor.ProcessAsync(message);
        _publisher.Published.Clear();
        await _processor.ProcessAsync(message);

        _db.ChangeTracker.Clear();
        var orders = await _db.Orders.ToListAsync();
        var updated = Assert.Single(orders);
        Assert.Equal(OrderStatus.COMPLETED, updated.Status);
        Assert.Equal(paymentId, updated.PaymentId);

        // Re-publishing order.completed is intentional: it lets cart-service (idempotent delete) recover
        // if the first order.completed notification was lost.
        var republished = Assert.Single(_publisher.Published);
        Assert.Equal(EventTypes.OrderCompleted, republished.Topic);
    }

    [Fact]
    public async Task PaymentRejected_MarksOrderPaymentRejected_AndPublishesOrderCancelled()
    {
        var order = await CreateOrderAsync();
        _publisher.Published.Clear();
        var paymentId = Guid.NewGuid();

        await _processor.ProcessAsync(PaymentRejectedMessage(order.Id, paymentId, "Insufficient funds (demo)"));

        _db.ChangeTracker.Clear();
        var updated = await _db.Orders.SingleAsync(o => o.Id == order.Id);
        Assert.Equal(OrderStatus.PAYMENT_REJECTED, updated.Status);
        Assert.Equal(paymentId, updated.PaymentId);
        Assert.Equal("Insufficient funds (demo)", updated.FailureReason);

        var published = Assert.Single(_publisher.Published);
        Assert.Equal(EventTypes.OrderCancelled, published.Topic);
        Assert.Equal(order.Id.ToString(), published.Key);
        var payload = Payload<OrderCancelledPayload>(published);
        Assert.Equal(order.Id, payload.OrderId);
        Assert.Equal(order.CheckoutId, payload.CheckoutId);
        Assert.Equal(order.UserId, payload.UserId);
        Assert.Equal(paymentId, payload.PaymentId);
        Assert.Equal("Insufficient funds (demo)", payload.Reason);
    }

    [Fact]
    public async Task UnknownEventTypeAndMalformedMessageAreIgnored()
    {
        var unknown = Serialize(new EventEnvelope<object>(
            Guid.NewGuid().ToString(), "product.updated", "corr-x", DateTimeOffset.UtcNow, new { id = Guid.NewGuid() }));

        await _processor.ProcessAsync(unknown);
        await _processor.ProcessAsync("not-json");

        Assert.Equal(0, await _db.Orders.CountAsync());
        Assert.Empty(_publisher.Published);
    }

    private async Task<Order> CreateOrderAsync()
    {
        await _processor.ProcessAsync(CartCheckedOutMessage(Guid.NewGuid(), Guid.NewGuid().ToString()));
        _publisher.Published.Clear();
        _db.ChangeTracker.Clear();
        return await _db.Orders.Include(o => o.Items).SingleAsync();
    }

    private string CartCheckedOutMessage(Guid checkoutId, string eventId)
    {
        var items = new List<CartItemPayload>
        {
            new(Guid.NewGuid(), "Mechanical Keyboard", 2, 1299.90m, 2599.80m)
        };
        var envelope = new EventEnvelope<CartCheckedOutPayload>(
            eventId,
            EventTypes.CartCheckedOut,
            "corr-cart-1",
            DateTimeOffset.Parse("2026-01-01T10:00:00Z"),
            new CartCheckedOutPayload(checkoutId, "user-1", items, 2599.80m));
        return Serialize(envelope);
    }

    private string PaymentApprovedMessage(Guid orderId, Guid paymentId)
    {
        var envelope = new EventEnvelope<PaymentApprovedPayload>(
            Guid.NewGuid().ToString(),
            EventTypes.PaymentApproved,
            "corr-payment-1",
            DateTimeOffset.UtcNow,
            new PaymentApprovedPayload(paymentId, orderId, Guid.NewGuid(), "user-1", 2599.80m, "APPROVED"));
        return Serialize(envelope);
    }

    private string PaymentRejectedMessage(Guid orderId, Guid paymentId, string reason)
    {
        var envelope = new EventEnvelope<PaymentRejectedPayload>(
            Guid.NewGuid().ToString(),
            EventTypes.PaymentRejected,
            "corr-payment-reject-1",
            DateTimeOffset.UtcNow,
            new PaymentRejectedPayload(paymentId, orderId, Guid.NewGuid(), "user-1", 2599.80m, "REJECTED", reason));
        return Serialize(envelope);
    }

    private string Serialize<T>(EventEnvelope<T> envelope) => JsonSerializer.Serialize(envelope, _json.Options);

    private static JsonElement Parse(PublishedEvent published)
    {
        using var document = JsonDocument.Parse(published.Json);
        return document.RootElement.Clone();
    }

    private T Payload<T>(PublishedEvent published) where T : class
    {
        return Parse(published).GetProperty("payload").Deserialize<T>(_json.Options)
            ?? throw new InvalidOperationException("Missing payload in published event");
    }

    private sealed record PublishedEvent(string Topic, string Key, string Json);

    private sealed class RecordingPublisher : IOrderEventPublisher
    {
        private readonly JsonSerializerOptions _options = new(JsonSerializerDefaults.Web);

        public List<PublishedEvent> Published { get; } = new();

        public Task PublishAsync<T>(
            string topic,
            string key,
            EventEnvelope<T> envelope,
            CancellationToken cancellationToken = default)
        {
            Published.Add(new PublishedEvent(topic, key, JsonSerializer.Serialize(envelope, _options)));
            return Task.CompletedTask;
        }
    }
}
