using KEcommerce.OrderService.Data;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Design;

namespace KEcommerce.OrderService.Data;

/// <summary>Used by "dotnet ef" so migrations can be generated without starting the web host.</summary>
public class OrderDbContextFactory : IDesignTimeDbContextFactory<OrderDbContext>
{
    public OrderDbContext CreateDbContext(string[] args)
    {
        var optionsBuilder = new DbContextOptionsBuilder<OrderDbContext>();
        optionsBuilder.UseNpgsql("Host=localhost;Port=5432;Database=order_db;Username=postgres;Password=postgres");
        return new OrderDbContext(optionsBuilder.Options);
    }
}
