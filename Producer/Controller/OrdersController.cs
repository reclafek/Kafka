using Microsoft.AspNetCore.Mvc;
using ProducerOrdersService.Models;
using ProducerOrdersService.Services;

namespace ProducerOrdersService.Controllers;

[ApiController]
[Route("api/[controller]")]
public class OrdersController : ControllerBase
{        
    [HttpPost]
    public async Task<IActionResult> Create(
        OrderCreated order,
        [FromServices] IKafkaProducerService _producerService,
        CancellationToken cancellationToken)
    {
        await _producerService.ProduceAsync(order, cancellationToken);

        return Accepted();
    }
}