using System.Text.Json.Serialization;
using KEcommerce.OrderService.Data;
using KEcommerce.OrderService.Messaging;
using KEcommerce.OrderService.Services;
using Microsoft.EntityFrameworkCore;

var builder = WebApplication.CreateBuilder(args);

builder.Services
    .AddControllers()
    .AddJsonOptions(options =>
    {
        options.JsonSerializerOptions.Converters.Add(new JsonStringEnumConverter());
    });

var connectionString = builder.Configuration.GetConnectionString("DefaultConnection")
    ?? "Host=localhost;Port=5432;Database=order_db;Username=postgres;Password=postgres";
builder.Services.AddDbContext<OrderDbContext>(options => options.UseNpgsql(connectionString));

var kafkaBootstrapServers = builder.Configuration["KAFKA_BOOTSTRAP_SERVERS"]
    ?? builder.Configuration["Kafka:BootstrapServers"]
    ?? "localhost:9092";
var kafkaGroupId = builder.Configuration["KAFKA_GROUP_ID"]
    ?? builder.Configuration["Kafka:GroupId"]
    ?? "order-service";

builder.Services.AddSingleton(new KafkaOptions
{
    BootstrapServers = kafkaBootstrapServers,
    GroupId = kafkaGroupId
});
builder.Services.AddSingleton<EventJson>();
builder.Services.AddSingleton<IOrderEventPublisher, KafkaOrderEventPublisher>();
builder.Services.AddScoped<OrderProcessor>();
builder.Services.AddHostedService<OrderEventConsumer>();

var app = builder.Build();

await ApplyMigrationsWithRetryAsync(app);

app.MapControllers();
app.MapGet("/health", async (OrderDbContext db, CancellationToken cancellationToken) =>
{
    try
    {
        var canConnect = await db.Database.CanConnectAsync(cancellationToken);
        return canConnect
            ? Results.Ok(new { status = "UP", service = "order-service" })
            : Results.Json(new { status = "DOWN", service = "order-service" }, statusCode: StatusCodes.Status503ServiceUnavailable);
    }
    catch (Exception ex)
    {
        return Results.Json(
            new { status = "DOWN", service = "order-service", error = ex.Message },
            statusCode: StatusCodes.Status503ServiceUnavailable);
    }
});

app.Run();

static async Task ApplyMigrationsWithRetryAsync(WebApplication app)
{
    const int maxAttempts = 10;
    var logger = app.Services.GetRequiredService<ILogger<Program>>();

    for (var attempt = 1; attempt <= maxAttempts; attempt++)
    {
        try
        {
            using var scope = app.Services.CreateScope();
            var db = scope.ServiceProvider.GetRequiredService<OrderDbContext>();
            await db.Database.MigrateAsync();
            logger.LogInformation("Database migrations are up to date");
            return;
        }
        catch (Exception ex) when (attempt < maxAttempts)
        {
            logger.LogWarning(ex, "Database migration attempt {Attempt}/{MaxAttempts} failed; retrying in 2 seconds",
                attempt, maxAttempts);
            await Task.Delay(TimeSpan.FromSeconds(2));
        }
    }
}

public partial class Program
{
}
