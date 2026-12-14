using Microsoft.AspNetCore.Mvc;
using Moq;
using ProducerOrdersService.Controllers;
using ProducerOrdersService.Models;
using ProducerOrdersService.Services;

namespace ProducerOrdersService.Tests;

public class OrdersControllerTests
{
    [Fact]
    public async Task Create_ValidOrder_ReturnsAccepted()
    {
        // Arrange
        var order = new OrderCreated
        {
            OrderId = 1,
            Customer = "Test Customer",
            Amount = 100
        };

        var producerMock = new Mock<IKafkaProducerService>();
        producerMock
            .Setup(x => x.ProduceAsync(order, It.IsAny<CancellationToken>()))
            .Returns(Task.CompletedTask);
        var controller = new OrdersController();

        // Act
        var result = await controller.Create(
            order,
            producerMock.Object,
            CancellationToken.None);
        // Assert
        Assert.IsType<AcceptedResult>(result);

        producerMock.Verify(
            x => x.ProduceAsync(order, It.IsAny<CancellationToken>()),
            Times.Once);
    }
    [Fact]
    public async Task Create_ProducerThrowsException_ThrowsException()
    {
        // Arrange
        var order = new OrderCreated
        {
            OrderId = 1,
            Customer = "Test Customer",
            Amount = 100
        };

        var producerMock = new Mock<IKafkaProducerService>();

        producerMock
            .Setup(x => x.ProduceAsync(order, It.IsAny<CancellationToken>()))
            .ThrowsAsync(new Exception("Kafka publishing error."));
        var controller = new OrdersController();
        // Act
        var exception = await Record.ExceptionAsync(() =>
            controller.Create(order, producerMock.Object, CancellationToken.None));
        // Assert
        Assert.IsType<Exception>(exception);
    }
}