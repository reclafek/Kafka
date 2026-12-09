using Confluent.Kafka;
using ConsumerPaymentService.Models;
using System.Text.Json;

namespace ConsumerPaymentService.Services;

public class KafkaConsumerService : BackgroundService
{    
    private readonly ILogger<KafkaConsumerService> _logger;
    private readonly ConsumerConfig _configConsumer;
    private readonly ProducerConfig _configProducer;
    private IConsumer<Ignore, string> CreateConsumer()
    {
        return new ConsumerBuilder<Ignore, string>(_configConsumer).Build();
    }
    private IProducer<Null, string> CreateProducer()
    {        
        return new ProducerBuilder<Null, string>(_configProducer).Build();
    }
    private void ProcessOrder(OrderCreated order)
    {
        if (order.OrderId == 999)
        {
            throw new Exception("Simulated payment processing error.");
        };
        _logger.LogInformation(
            "OrderId: {OrderId}, Customer: {Customer}, Amount: {Amount}",
            order.OrderId, order.Customer, order.Amount);
    }    
    public KafkaConsumerService(
        ILogger<KafkaConsumerService> logger, IConfiguration configuration)
    {
        _logger = logger;
        _configConsumer = new ConsumerConfig
        {
            BootstrapServers = configuration["Kafka:BootstrapServers"],
            GroupId = configuration["Kafka:GroupId"],
            AutoOffsetReset = Enum.Parse<AutoOffsetReset>(configuration["Kafka:AutoOffsetReset"]!),
            EnableAutoCommit = configuration.GetValue<bool>("Kafka:EnableAutoCommit"),
            ReconnectBackoffMs = configuration.GetValue<int>("Kafka:ReconnectBackoffMs"),
            ReconnectBackoffMaxMs = configuration.GetValue<int>("Kafka:ReconnectBackoffMaxMs")
        };
        _configProducer = new ProducerConfig
        {
            BootstrapServers = configuration["Kafka:BootstrapServers"]
        }; 
    }    
    
    protected override Task ExecuteAsync(CancellationToken stoppingToken)
    {
        return Task.Run(async () =>
        {
            using var consumer = CreateConsumer();
            using var producer = CreateProducer();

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
                    ) ?? throw new InvalidOperationException(
                        "Failed to deserialize OrderCreated message.");

                var attempts = 0;
                const int maxAttempts = 3;

                while (!stoppingToken.IsCancellationRequested && attempts < maxAttempts)
                {
                    try
                    {
                        ProcessOrder(order);
                        consumer.Commit(result);
                        break;
                    }
                    catch (Exception ex)
                    {
                        _logger.LogError(
                            ex,
                            "Error processing OrderId: {OrderId}. Retrying in 3 seconds.",
                            order.OrderId);
                        attempts++;
                        await Task.Delay(3000, stoppingToken);                        
                    }
                }
                if (attempts >= maxAttempts)  //send to dead-letter-queue/list topic after max attempts
                {
                    var deadLetterMessage = new Message<Null, string>
                    {
                        Value = result.Message.Value
                    };
                    await producer.ProduceAsync("orders.DLQ", deadLetterMessage, stoppingToken);
                    consumer.Commit(result);  //commit the partition offset to avoid reprocessing the failed message

                    _logger.LogError(
                        "OrderId: {OrderId} exceeded maximum processing attempts and sent to dead-letter queue.",
                        order.OrderId);
                }
            }
        }, stoppingToken);
    }    
}