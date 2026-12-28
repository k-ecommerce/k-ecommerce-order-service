namespace KEcommerce.OrderService.Contracts;

public static class EventTypes
{
    public const string CartCheckedOut = "cart.checked-out";
    public const string OrderCreated = "order.created";
    public const string PaymentApproved = "payment.approved";
    public const string PaymentRejected = "payment.rejected";
    public const string OrderCompleted = "order.completed";
    public const string OrderCancelled = "order.cancelled";
}
