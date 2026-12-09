using Confluent.Kafka;
using ProducerOrdersService.Models;
using System.Text.Json;

namespace ProducerOrdersService.Services;

public class KafkaProducerService : IKafkaProducerService, IDisposable
{
    private readonly ILogger<KafkaProducerService> _logger;
    private readonly IProducer<Null, string> _producer; //without key, only value is sent to Kafka

    public KafkaProducerService(IConfiguration configuration, ILogger<KafkaProducerService> logger)
    {
        _logger = logger;
        var config = new ProducerConfig
        {
            BootstrapServers = configuration["Kafka:BootstrapServers"]  //broker address
        };

        _producer = new ProducerBuilder<Null, string>(config).Build();
    }    

    public async Task ProduceAsync(OrderCreated order, CancellationToken cancellationToken)
    {
        var message = new Message<Null, string>
        {
            Value = JsonSerializer.Serialize(order)
        };

        await _producer.ProduceAsync("orders", message, cancellationToken);
        _logger.LogInformation("Produced message to Kafka: {Message}", message.Value);
    }
    public void Dispose()
    {
        _producer.Dispose();
    }
}