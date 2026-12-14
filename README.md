# Apache Kafka – .NET Microservices

A practical project demonstrating asynchronous communication between independent .NET services using Apache Kafka.

## Architecture

The solution consists of four independent services:

| Service | Description |
|---|---|
| **ProducerOrdersService** | ASP.NET Core Web API that publishes orders to Kafka. |
| **ConsumerPaymentService** | Worker Service that consumes orders, processes payments, handles retries and publishes payment events or failed messages to the DLQ. |
| **ConsumerNotificationService** | Worker Service that consumes successful payment events and simulates sending notifications. |
| **ConsumerDLQService** | Worker Service that consumes messages from the Dead Letter Queue. |

### Message flow

**Successful payment**

1. `ProducerOrdersService` publishes an order to `orders`.
2. `ConsumerPaymentService` consumes and processes the order.
3. After successful processing, it publishes a `PaymentSucceeded` event to `payment-events`.
4. `ConsumerNotificationService` consumes the event and simulates sending a notification.
5. The original order message is committed after successful publication of the payment event.

**Failed payment**

1. `ProducerOrdersService` publishes an order to `orders`.
2. `ConsumerPaymentService` consumes and attempts to process the order.
3. If processing fails, the service retries up to three times.
4. After the maximum number of failed attempts, the original message is published to `orders.DLQ`.
5. The original message offset is committed after successful publication to the DLQ.
6. `ConsumerDLQService` consumes the failed message.

## Kafka Topics

The Docker Compose initialization service automatically creates the following topics:

| Topic | Partitions | Replication Factor | Purpose |
|---|---:|---:|---|
| `orders` | 3 | 1 | Incoming orders |
| `payment-events` | 3 | 1 | Successful payment events |
| `orders.DLQ` | 3 | 1 | Messages that could not be processed |

Each consumer service uses its own Consumer Group.

## Technologies

- Apache Kafka 4.1.1
- Confluent.Kafka for .NET
- C# and .NET
- ASP.NET Core Web API
- Worker Services and `BackgroundService`
- Dependency Injection
- JSON serialization
- Docker and Docker Compose
- xUnit
- Moq
- Visual Studio

## Running the project

### 1. Start Kafka

Make sure Docker Desktop is running.

From the solution directory, execute:

```powershell
docker compose up -d
```

Docker Compose starts the Kafka broker and the initialization service.

The initialization service waits for Kafka to become available and creates the required topics.

It is a one-shot service, so its expected status after successful initialization is `Exited (0)`.

### 2. Run the .NET services

Start the following projects:

- ProducerOrdersService
- ConsumerPaymentService
- ConsumerNotificationService
- ConsumerDLQService

The Producer exposes an HTTP API for publishing orders. The consumer services run in the background and process messages independently.

## Retry and Dead Letter Queue

`ConsumerPaymentService` implements a basic retry mechanism.

- Maximum processing attempts: **3**
- Retry delay: **3 seconds**
- After the maximum number of failed attempts, the original message is published to `orders.DLQ`.
- The source message offset is committed only after successful publication to the DLQ.

This approach provides at-least-once processing semantics. In some failure scenarios, a message or event may be processed more than once.

## Testing

The solution includes unit tests and integration tests.

### Unit tests

The unit tests cover:

- `ConsumerPaymentService.Tests`
  - Successful payment processing.
  - Handling of a simulated payment processing failure.
- `ProducerOrdersService.Tests`
  - Returning `202 Accepted` after successfully publishing an order.
  - Propagating an exception when message publishing fails.

The tests use xUnit and Moq.

### Integration tests

`Kafka.IntegrationTests` verifies the HTTP API interaction with `ProducerOrdersService`.

Two scenarios have been tested:

**Successful order processing**

- An order with `OrderId = 1` is submitted.
- The API returns `202 Accepted`.
- The payment is processed successfully.
- A `PaymentSucceeded` event is published to `payment-events`.
- `ConsumerNotificationService` receives the event and logs the notification.

**Failed order processing**

- An order with `OrderId = 999` is submitted.
- The API returns `202 Accepted`.
- Payment processing fails after three attempts.
- The original message is published to `orders.DLQ`.
- `ConsumerDLQService` receives and processes the failed message.

The asynchronous processing flow is verified using the service logs.

## Docker storage configuration

Kafka runs without a persistent Docker volume.

This is an intentional decision because the project is used as a learning and testing environment.

Kafka data is stored in the container filesystem. Recreating the Kafka container may result in the loss of:

- Topics
- Messages
- Consumer offsets

The `kafka-init` service automatically recreates the required topics when a new Kafka broker starts.

## Project structure

```text
Kafka/
│
├── docker-compose.yml
│
├── ProducerOrdersService/
├── ConsumerPaymentService/
├── ConsumerNotificationService/
├── ConsumerDLQService/
│
├── ProducerOrdersService.Tests/
├── ConsumerPaymentService.Tests/
│
└── IntegrationTests/
    └── Kafka.IntegrationTests/
```

## Learning objectives

This project demonstrates:

- Publishing and consuming messages with Apache Kafka.
- Using multiple independent Consumer Groups.
- Asynchronous communication between microservices.
- Processing JSON messages.
- Implementing retry mechanisms.
- Handling failed messages using a Dead Letter Queue.
- Publishing business events after successful processing.
- Managing Kafka consumers and producers in .NET Worker Services.
- Writing unit and integration tests.
- Running Kafka in Docker Compose.