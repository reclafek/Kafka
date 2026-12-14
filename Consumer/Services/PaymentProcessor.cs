using ConsumerPaymentService.Models;

namespace ConsumerPaymentService.Services;

public class PaymentProcessor : IPaymentProcessor
{
    private readonly ILogger<PaymentProcessor> _logger;
    public PaymentProcessor(
        ILogger<PaymentProcessor> logger)
    {
        _logger = logger;
    }
    public void ProcessOrder(OrderCreated order)
    {
        if (order.OrderId == 999)
        {
            throw new Exception("Simulated payment processing error.");
        }
        ;
        _logger.LogInformation(
            "OrderId: {OrderId}, Customer: {Customer}, Amount: {Amount}",
            order.OrderId, order.Customer, order.Amount);
    }
}
