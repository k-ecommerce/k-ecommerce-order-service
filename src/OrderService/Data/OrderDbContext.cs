using KEcommerce.OrderService.Models;
using Microsoft.EntityFrameworkCore;

namespace KEcommerce.OrderService.Data;

public class OrderDbContext : DbContext
{
    public OrderDbContext(DbContextOptions<OrderDbContext> options) : base(options)
    {
    }

    public DbSet<Order> Orders => Set<Order>();

    public DbSet<OrderItem> OrderItems => Set<OrderItem>();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.Entity<Order>(entity =>
        {
            entity.ToTable("orders");
            entity.HasKey(order => order.Id);
            entity.Property(order => order.Id).HasColumnName("id");
            entity.Property(order => order.CheckoutId).HasColumnName("checkout_id").IsRequired();
            entity.Property(order => order.SourceEventId).HasColumnName("source_event_id").IsRequired();
            entity.Property(order => order.UserId).HasColumnName("user_id").HasMaxLength(128).IsRequired();
            entity.Property(order => order.Status)
                .HasColumnName("status")
                .HasConversion<string>()
                .HasMaxLength(32)
                .IsRequired();
            entity.Property(order => order.TotalAmount)
                .HasColumnName("total_amount")
                .HasPrecision(12, 2)
                .IsRequired();
            entity.Property(order => order.FailureReason).HasColumnName("failure_reason").HasMaxLength(500);
            entity.Property(order => order.PaymentId).HasColumnName("payment_id");
            entity.Property(order => order.CreatedAt).HasColumnName("created_at").IsRequired();
            entity.Property(order => order.UpdatedAt).HasColumnName("updated_at").IsRequired();

            entity.HasIndex(order => order.CheckoutId)
                .IsUnique()
                .HasDatabaseName("ux_orders_checkout_id");
            entity.HasIndex(order => order.SourceEventId)
                .IsUnique()
                .HasDatabaseName("ux_orders_source_event_id");

            entity.HasMany(order => order.Items)
                .WithOne(item => item.Order)
                .HasForeignKey(item => item.OrderId)
                .OnDelete(DeleteBehavior.Cascade);
        });

        modelBuilder.Entity<OrderItem>(entity =>
        {
            entity.ToTable("order_items");
            entity.HasKey(item => item.Id);
            entity.Property(item => item.Id).HasColumnName("id");
            entity.Property(item => item.OrderId).HasColumnName("order_id").IsRequired();
            entity.Property(item => item.ProductId).HasColumnName("product_id").IsRequired();
            entity.Property(item => item.ProductName).HasColumnName("product_name").HasMaxLength(255).IsRequired();
            entity.Property(item => item.Quantity).HasColumnName("quantity").IsRequired();
            entity.Property(item => item.UnitPrice).HasColumnName("unit_price").HasPrecision(12, 2).IsRequired();
            entity.Property(item => item.LineTotal).HasColumnName("line_total").HasPrecision(12, 2).IsRequired();
        });
    }
}
