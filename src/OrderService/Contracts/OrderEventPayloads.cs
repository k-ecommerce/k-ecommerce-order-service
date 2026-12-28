namespace KEcommerce.OrderService.Contracts;

public sealed record CartCheckedOutPayload(
    Guid CheckoutId,
    string UserId,
    List<CartItemPayload> Items,
    decimal TotalAmount);

public sealed record CartItemPayload(
    Guid ProductId,
    string ProductName,
    int Quantity,
    decimal UnitPrice,
    decimal LineTotal);

public sealed record PaymentApprovedPayload(
    Guid PaymentId,
    Guid OrderId,
    Guid CheckoutId,
    string UserId,
    decimal Amount,
    string Status);

public sealed record PaymentRejectedPayload(
    Guid PaymentId,
    Guid OrderId,
    Guid CheckoutId,
    string UserId,
    decimal Amount,
    string Status,
    string? Reason);

public sealed record OrderCreatedPayload(
    Guid OrderId,
    Guid CheckoutId,
    string UserId,
    decimal TotalAmount);

public sealed record OrderCompletedPayload(
    Guid OrderId,
    Guid CheckoutId,
    string UserId,
    Guid PaymentId,
    decimal TotalAmount);

public sealed record OrderCancelledPayload(
    Guid OrderId,
    Guid CheckoutId,
    string UserId,
    Guid PaymentId,
    string? Reason);
