using ProducerOrdersService.Models;
using System.Net;
using System.Net.Http.Json;

namespace Kafka.IntegrationTests;

public class OrdersIntegrationTests
{
    private readonly HttpClient _httpClient;

    public OrdersIntegrationTests()
    {
        _httpClient = new HttpClient
        {
            BaseAddress = new Uri("http://localhost:5012")
        };
    }

    [Fact]
    public async Task CreateOrder_ValidOrder_ReturnsAccepted()
    {
        var order = new OrderCreated
        {
            OrderId = 1,
            Customer = "Test Customer",
            Amount = 100
        };

        var response = await _httpClient.PostAsJsonAsync(
            "/api/orders",
            order);

        Assert.Equal(HttpStatusCode.Accepted, response.StatusCode);
    }
    [Fact]
    public async Task CreateOrder_InvalidOrder_ReturnsAccepted()
    {
        var order = new OrderCreated
        {
            OrderId = 999,
            Customer = "Test Customer",
            Amount = 100
        };

        var response = await _httpClient.PostAsJsonAsync(
            "/api/orders",
            order);

        Assert.Equal(HttpStatusCode.Accepted, response.StatusCode);
    }
}
