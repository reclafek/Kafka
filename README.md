# Apache Kafka with .NET

A practical project demonstrating asynchronous communication between .NET applications using Apache Kafka.

## Project Overview

The solution contains three applications:

- **ProducerOrdersService** – ASP.NET Core Web API that accepts HTTP requests and publishes order messages to Kafka.
- **ConsumerPaymentService** – .NET Worker Service that consumes order messages and simulates payment processing.
- **ConsumerNotificationService** – .NET Worker Service that independently consumes order messages using a separate Consumer Group.

The project also demonstrates error handling with retry logic and a Dead Letter Queue (DLQ).

## Technologies

- C# / .NET 8
- C# / .NET 10
- ASP.NET Core Web API
- .NET Worker Service
- Apache Kafka 4.1.1
- Confluent.Kafka
- Docker Desktop
- JSON serialization
- Dependency Injection
- BackgroundService

## Architecture

```text
                    HTTP Client
                      (Swagger)
                         |
                         v
                ProducerOrdersService
                    ASP.NET Core
                         |
                         v
                    Apache Kafka
                         |
                    Topic: orders
                         |
               +---------+---------+
               |                   |
               v                   v
      ConsumerPaymentService   ConsumerNotificationService
          Consumer Group 1         Consumer Group 2
               |
               | Processing failure
               | (3 attempts)
               v
             orders.DLQ
               |
               v
       ConsumerDLQService
       (planned - not implemented yet)
```

Each Consumer Group independently receives messages published to the `orders` topic.

## Kafka Configuration

| Topic | Partitions | Replication Factor |
|---|---:|---:|
| `orders` | 3 | 1 |
| `orders.DLQ` | 3 | 1 |

- Bootstrap Server: `localhost:9092`
- Kafka image: `apache/kafka:4.1.1`
- Message format: JSON

## Error Handling and Dead Letter Queue

`ConsumerPaymentService` implements a retry mechanism for failed message processing.

- Each message can be processed up to 3 times.
- If all attempts fail, the original message is published to `orders.DLQ`.
- The original message offset is committed only after successful publication to the DLQ.
- Messages in the DLQ remain available for further processing according to Kafka retention settings.

A dedicated `ConsumerDLQService` is planned to consume and handle messages from `orders.DLQ`.

## Running Kafka with Docker

The repository includes a `docker-compose.yml` file defining the Kafka broker and initialization service.

To start Kafka, open a terminal in the directory containing `docker-compose.yml` and run:

```powershell
docker compose up -d
```

Docker will download the `apache/kafka:4.1.1` image if it is not already available locally and start the Kafka container.

The `kafka-init` service waits for the broker to become available and automatically creates the required topics:

- `orders`
- `orders.DLQ`

Both topics are created with 3 partitions and replication factor 1.

The initialization service is a one-shot container. Its expected status after successful initialization is `Exited (0)`.

To verify the running containers:

```powershell
docker ps
```

To inspect all Compose services, including the initialization service:

```powershell
docker compose ps -a
```

To stop Kafka:

```powershell
docker compose down
```

The Kafka broker is available at:

`localhost:9092`

## Data Persistence

Kafka runs without a persistent Docker volume. This is an intentional decision for this educational project.

Kafka data is stored in the container filesystem. Recreating the Kafka container may result in the loss of:

- Topics
- Messages
- Consumer Group offsets

When a new broker starts, the `kafka-init` service automatically recreates the required topics.

This configuration is sufficient for the project's testing environment, where data persistence between container recreations is not required.

## Purpose

The project is an educational exercise focused on integrating Apache Kafka with .NET applications and understanding:

- Asynchronous messaging
- Producers and Consumers
- Topics and Partitions
- Consumer Groups
- Offset management
- JSON serialization
- Retry mechanisms
- Dead Letter Queues (DLQ)
- Docker-based Kafka configuration
