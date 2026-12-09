namespace ConsumerNotificationService.Models;

public class PaymentSucceeded
{
    public int OrderId { get; set; }
    public string Customer { get; set; } = string.Empty;
    public decimal Amount { get; set; }
}