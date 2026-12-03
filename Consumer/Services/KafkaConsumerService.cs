using Confluent.Kafka;
using Consumer.Models;
using System.Text.Json;

namespace Consumer.Services;

public class KafkaConsumerService : BackgroundService
{
    private readonly ILogger<KafkaConsumerService> _logger;

    public KafkaConsumerService(ILogger<KafkaConsumerService> logger)
    {
        _logger = logger;
    }
    private readonly ConsumerConfig _config = new()
    {
        BootstrapServers = "localhost:9092",
        GroupId = "orders-consumer-group1",
        AutoOffsetReset = AutoOffsetReset.Earliest
    };
    private IConsumer<Ignore, string> CreateConsumer()
    {
        return new ConsumerBuilder<Ignore, string>(_config).Build();
    }
    protected override Task ExecuteAsync(CancellationToken stoppingToken)
    {
        return Task.Run(() =>
        {
            using var consumer = CreateConsumer();

            consumer.Subscribe("orders");

            while (!stoppingToken.IsCancellationRequested)
            {
                var result = consumer.Consume(stoppingToken);

                var order = JsonSerializer.Deserialize<OrderCreated>(
                    result.Message.Value,
                    new JsonSerializerOptions
                    {
                        PropertyNameCaseInsensitive = true
                    }
                    );

                if (order is not null)
                {                                        
                    _logger.LogInformation("OrderId: {order.OrderId}, Customer: {order.Customer}, Amount: {order.Amount}", order.OrderId, order.Customer, order.Amount);                    
                };                
            }
        }, stoppingToken);
    }
}