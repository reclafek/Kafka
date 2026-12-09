using Confluent.Kafka;
using ConsumerNotificationService.Models;
using System.Text.Json;

namespace ConsumerNotificationService.Services;

public class KafkaNotificationService : BackgroundService
{
    private readonly ConsumerConfig _config;
    private readonly ILogger<KafkaNotificationService> _logger;

    public KafkaNotificationService(
        ILogger<KafkaNotificationService> logger, IConfiguration configuration)
    {
        _logger = logger;
        _config = new ConsumerConfig
        {
            BootstrapServers = configuration["Kafka:BootstrapServers"],
            GroupId = configuration["Kafka:GroupId"],
            AutoOffsetReset = Enum.Parse<AutoOffsetReset>(configuration["Kafka:AutoOffsetReset"]!),
            ReconnectBackoffMs = configuration.GetValue<int>("Kafka:ReconnectBackoffMs"),
            ReconnectBackoffMaxMs = configuration.GetValue<int>("Kafka:ReconnectBackoffMaxMs")
        };
    }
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
                    _logger.LogInformation(
                        "Notification sent for OrderId: {OrderId}, Customer: {Customer}",
                        order.OrderId, order.Customer);
                }
            }
        }, stoppingToken);
    }
}