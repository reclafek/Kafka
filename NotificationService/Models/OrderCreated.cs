namespace ConsumerNotificationService.Models;

public class OrderCreated
{
    public int OrderId { get; set; }
    public string Customer { get; set; } = string.Empty;
    public decimal Amount { get; set; }
}