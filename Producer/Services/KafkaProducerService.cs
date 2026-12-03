using Confluent.Kafka;
using Producer.Models;
using System.Text.Json;

namespace Producer.Services;

public class KafkaProducerService : IKafkaProducerService, IDisposable
{
    private readonly IProducer<Null, string> _producer; //without key, only value is sent to Kafka

    public KafkaProducerService()
    {
        var config = new ProducerConfig
        {
            BootstrapServers = "localhost:9092"  //broker address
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
    }
    public void Dispose()
    {
        _producer.Dispose();
    }
}