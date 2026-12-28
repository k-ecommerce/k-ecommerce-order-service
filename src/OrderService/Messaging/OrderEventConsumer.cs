using Confluent.Kafka;
using KEcommerce.OrderService.Contracts;
using KEcommerce.OrderService.Services;

namespace KEcommerce.OrderService.Messaging;

/// <summary>
/// Background Kafka consumer for cart.checked-out, payment.approved and payment.rejected.
/// A new DI scope (and DbContext) is created for every processing attempt. Offsets are committed
/// manually only after the processor succeeds (or after bounded retries for transient failures).
/// </summary>
public sealed class OrderEventConsumer : BackgroundService
{
    private static readonly string[] Topics =
    {
        EventTypes.CartCheckedOut,
        EventTypes.PaymentApproved,
        EventTypes.PaymentRejected
    };

    private const int MaxAttempts = 8;

    private readonly KafkaOptions _options;
    private readonly IServiceScopeFactory _scopeFactory;
    private readonly ILogger<OrderEventConsumer> _logger;

    public OrderEventConsumer(
        KafkaOptions options,
        IServiceScopeFactory scopeFactory,
        ILogger<OrderEventConsumer> logger)
    {
        _options = options;
        _scopeFactory = scopeFactory;
        _logger = logger;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        await Task.Yield();

        var config = new ConsumerConfig
        {
            BootstrapServers = _options.BootstrapServers,
            GroupId = _options.GroupId,
            AutoOffsetReset = AutoOffsetReset.Earliest,
            EnableAutoCommit = false,
            AllowAutoCreateTopics = true
        };

        using var consumer = new ConsumerBuilder<string, string>(config).Build();
        consumer.Subscribe(Topics);
        _logger.LogInformation(
            "Order event consumer subscribed to [{Topics}] (group={GroupId}, bootstrap={BootstrapServers})",
            string.Join(", ", Topics), _options.GroupId, _options.BootstrapServers);

        try
        {
            while (!stoppingToken.IsCancellationRequested)
            {
                ConsumeResult<string, string>? result;
                try
                {
                    result = consumer.Consume(TimeSpan.FromMilliseconds(500));
                }
                catch (ConsumeException ex)
                {
                    _logger.LogError(ex, "Kafka consume error: {Reason}", ex.Error.Reason);
                    await Task.Delay(TimeSpan.FromSeconds(1), stoppingToken);
                    continue;
                }

                if (result?.Message is null)
                {
                    continue;
                }

                await ProcessWithRetriesAsync(result, stoppingToken);

                try
                {
                    consumer.Commit(result);
                }
                catch (KafkaException ex)
                {
                    _logger.LogWarning(ex,
                        "Could not commit offset {Topic}[{Partition}]@{Offset}; message may be redelivered",
                        result.Topic, result.Partition.Value, result.Offset.Value);
                }
            }
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
            // Normal shutdown.
        }
        finally
        {
            try
            {
                consumer.Close();
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "Error while closing Kafka consumer");
            }
            _logger.LogInformation("Order event consumer stopped");
        }
    }

    private async Task ProcessWithRetriesAsync(ConsumeResult<string, string> result, CancellationToken stoppingToken)
    {
        for (var attempt = 1; attempt <= MaxAttempts; attempt++)
        {
            try
            {
                using var scope = _scopeFactory.CreateScope();
                var processor = scope.ServiceProvider.GetRequiredService<OrderProcessor>();
                await processor.ProcessAsync(result.Message.Value, stoppingToken);
                return;
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception ex)
            {
                _logger.LogError(ex,
                    "Failed to process {Topic}[{Partition}]@{Offset} (attempt {Attempt}/{MaxAttempts})",
                    result.Topic, result.Partition.Value, result.Offset.Value, attempt, MaxAttempts);

                if (attempt == MaxAttempts)
                {
                    _logger.LogCritical(
                        "Skipping message {Topic}[{Partition}]@{Offset} after {MaxAttempts} failed attempts",
                        result.Topic, result.Partition.Value, result.Offset.Value, MaxAttempts);
                    return;
                }

                await Task.Delay(TimeSpan.FromMilliseconds(500 * attempt), stoppingToken);
            }
        }
    }
}
