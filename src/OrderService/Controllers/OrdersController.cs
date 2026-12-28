using KEcommerce.OrderService.Contracts;
using KEcommerce.OrderService.Data;
using KEcommerce.OrderService.Models;
using Microsoft.AspNetCore.Mvc;
using Microsoft.EntityFrameworkCore;

namespace KEcommerce.OrderService.Controllers;

[ApiController]
[Route("api/orders")]
public sealed class OrdersController : ControllerBase
{
    private readonly OrderDbContext _db;

    public OrdersController(OrderDbContext db)
    {
        _db = db;
    }

    [HttpGet]
    public async Task<ActionResult<IReadOnlyList<OrderResponse>>> GetOrders(
        [FromQuery] string? userId,
        CancellationToken cancellationToken)
    {
        var query = _db.Orders.AsNoTracking().Include(order => order.Items).AsQueryable();
        if (!string.IsNullOrWhiteSpace(userId))
        {
            var normalizedUserId = userId.Trim();
            query = query.Where(order => order.UserId == normalizedUserId);
        }

        var orders = await query
            .OrderByDescending(order => order.CreatedAt)
            .ToListAsync(cancellationToken);

        return Ok(orders.Select(ToResponse).ToList());
    }

    [HttpGet("{id:guid}")]
    public async Task<ActionResult<OrderResponse>> GetOrder(Guid id, CancellationToken cancellationToken)
    {
        var order = await _db.Orders
            .AsNoTracking()
            .Include(entity => entity.Items)
            .FirstOrDefaultAsync(entity => entity.Id == id, cancellationToken);

        if (order is null)
        {
            return NotFound(new { error = "Not Found", message = $"Order not found: {id}" });
        }

        return Ok(ToResponse(order));
    }

    private static OrderResponse ToResponse(Order order) => new(
        order.Id,
        order.CheckoutId,
        order.SourceEventId,
        order.UserId,
        order.Status.ToString(),
        order.TotalAmount,
        order.FailureReason,
        order.PaymentId,
        order.CreatedAt,
        order.UpdatedAt,
        order.Items
            .OrderBy(item => item.ProductName)
            .Select(item => new OrderItemResponse(
                item.ProductId,
                item.ProductName,
                item.Quantity,
                item.UnitPrice,
                item.LineTotal))
            .ToList());
}
