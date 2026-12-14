using ConsumerPaymentService.Models;

namespace ConsumerPaymentService.Services;

public interface IPaymentProcessor
{
    void ProcessOrder(OrderCreated order);
}