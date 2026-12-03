using Producer.Models;

namespace Producer.Services
{
    public interface IKafkaProducerService
    {
        Task ProduceAsync(OrderCreated order, CancellationToken cancellationToken);
    }
}