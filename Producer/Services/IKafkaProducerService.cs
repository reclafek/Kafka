using ProducerOrdersService.Models;

namespace ProducerOrdersService.Services
{
    public interface IKafkaProducerService
    {
        Task ProduceAsync(OrderCreated order, CancellationToken cancellationToken);
    }
}