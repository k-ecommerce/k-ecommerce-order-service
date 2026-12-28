namespace KEcommerce.OrderService.Contracts;

public sealed record OrderItemResponse(
    Guid ProductId,
    string ProductName,
    int Quantity,
    decimal UnitPrice,
    decimal LineTotal);

public sealed record OrderResponse(
    Guid Id,
    Guid CheckoutId,
    Guid SourceEventId,
    string UserId,
    string Status,
    decimal TotalAmount,
    string? FailureReason,
    Guid? PaymentId,
    DateTimeOffset CreatedAt,
    DateTimeOffset UpdatedAt,
    List<OrderItemResponse> Items);
