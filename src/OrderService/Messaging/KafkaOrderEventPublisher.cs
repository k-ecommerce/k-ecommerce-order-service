using System.Text.Json;
using Confluent.Kafka;
using KEcommerce.OrderService.Contracts;

namespace KEcommerce.OrderService.Messaging;

public sealed class KafkaOrderEventPublisher : IOrderEventPublisher, IDisposable
{
    private readonly IProducer<string, string> _producer;
    private readonly EventJson _eventJson;
    private readonly ILogger<KafkaOrderEventPublisher> _logger;

    public KafkaOrderEventPublisher(
        KafkaOptions options,
        EventJson eventJson,
        ILogger<KafkaOrderEventPublisher> logger)
    {
        _eventJson = eventJson;
        _logger = logger;

        var producerConfig = new ProducerConfig
        {
            BootstrapServers = options.BootstrapServers,
            Acks = Acks.All,
            EnableIdempotence = true,
            MessageTimeoutMs = 10_000,
            SocketTimeoutMs = 10_000
        };
        _producer = new ProducerBuilder<string, string>(producerConfig).Build();
    }

    public async Task PublishAsync<T>(
        string topic,
        string key,
        EventEnvelope<T> envelope,
        CancellationToken cancellationToken = default)
    {
        var json = JsonSerializer.Serialize(envelope, _eventJson.Options);
        var message = new Message<string, string> { Key = key, Value = json };

        try
        {
            var delivery = await _producer
                .ProduceAsync(topic, message)
                .WaitAsync(cancellationToken)
                .ConfigureAwait(false);

            _logger.LogInformation(
                "Published {EventType} eventId={EventId} to {Topic} partition={Partition} offset={Offset}",
                envelope.EventType, envelope.EventId, topic, delivery.Partition.Value, delivery.Offset.Value);
        }
        catch (OperationCanceledException)
        {
            throw;
        }
        catch (ProduceException<string, string> ex)
        {
            _logger.LogError(ex, "Kafka delivery failed for {EventType} eventId={EventId} to {Topic}: {Reason}",
                envelope.EventType, envelope.EventId, topic, ex.Error.Reason);
            throw;
        }
    }

    public void Dispose()
    {
        _producer.Flush(TimeSpan.FromSeconds(5));
        _producer.Dispose();
    }
}
