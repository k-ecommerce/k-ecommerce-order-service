namespace KEcommerce.OrderService.Models;

public class Order
{
    public Guid Id { get; set; }

    /// <summary>Identifies one cart checkout; unique together with SourceEventId for idempotency.</summary>
    public Guid CheckoutId { get; set; }

    /// <summary>eventId of the consumed cart.checked-out event; unique to prevent duplicate orders.</summary>
    public Guid SourceEventId { get; set; }

    public string UserId { get; set; } = string.Empty;

    public OrderStatus Status { get; set; } = OrderStatus.PENDING_PAYMENT;

    public decimal TotalAmount { get; set; }

    public string? FailureReason { get; set; }

    public Guid? PaymentId { get; set; }

    public DateTimeOffset CreatedAt { get; set; }

    public DateTimeOffset UpdatedAt { get; set; }

    public List<OrderItem> Items { get; set; } = new();
}
