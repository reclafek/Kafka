using Confluent.Kafka;
using ConsumerDLQService.Models;
using System.Text.Json;

namespace ConsumerDLQService.Services;

public class KafkaDLQService : BackgroundService
{
    private readonly ConsumerConfig _config;
    private readonly ILogger<KafkaDLQService> _logger;

    public KafkaDLQService(
        ILogger<KafkaDLQService> logger, IConfiguration configuration)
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

            consumer.Subscribe("orders.DLQ");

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
                        "DLQ message processed for OrderId: {OrderId}, Customer: {Customer}",
                        order.OrderId, order.Customer);
                }
            }
        }, stoppingToken);
    }
}