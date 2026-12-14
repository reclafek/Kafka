using ConsumerPaymentService.Models;
using ConsumerPaymentService.Services;
using Microsoft.Extensions.Logging.Abstractions;

namespace ConsumerPaymentService.Test
{
    public class PaymentProcessorTests
    {
        [Fact]
        public void ProcessOrder_ValidOrder_DoesNotThrowException()
        {
            //Arrange
            var order = new OrderCreated
            {
                OrderId = 1,
                Customer = "Test Customer",
                Amount = 100
            };
            var processor = new PaymentProcessor(
                                        NullLogger<PaymentProcessor>.Instance);
            //Act
            var exception = Record.Exception(() => processor.ProcessOrder(order));
            //Assert            
            Assert.Null(exception);
        }
        [Fact]
        public void ProcessOrder_InvalidOrder_DoesThrowException()
        {
            //Arrange
            var order = new OrderCreated
            {
                OrderId = 999,
                Customer = "Test Customer",
                Amount = 100
            };
            var processor = new PaymentProcessor(
                                        NullLogger<PaymentProcessor>.Instance);
            //Act
            var exception = Record.Exception(() => processor.ProcessOrder(order));
            //Assert            
            Assert.IsType<Exception>(exception);
        }
    }
}
