# \# Apache Kafka with .NET 8

# 

# A practical project demonstrating asynchronous communication between .NET applications using Apache Kafka.

# 

# \## Project Overview

# 

# The solution contains two applications:

# 

# \- \*\*Producer\*\* – ASP.NET Core Web API that accepts HTTP requests and publishes order messages to Kafka.

# \- \*\*Consumer\*\* – .NET Worker Service that runs in the background, consumes messages from Kafka and processes them.

# 

# \## Technologies

# 

# \- C# / .NET 8

# \- ASP.NET Core Web API

# \- Apache Kafka 4.1.1

# \- Confluent.Kafka

# \- Docker Desktop

# \- JSON serialization

# 

# \## Architecture

# 

# ```text

# HTTP Client (Swagger)

# &#x20;       |

# &#x20;       v

# ASP.NET Core Web API

# &#x20;    Producer

# &#x20;       |

# &#x20;       v

# &#x20;  Apache Kafka

# &#x20;  Topic: orders

# &#x20;       |

# &#x20;       v

# &#x20; Worker Service

# &#x20;    Consumer

# ```

# 

# \## Kafka Configuration

# 

# \- Topic: `orders`

# \- Partitions: 3

# \- Replication Factor: 1

# \- Bootstrap Server: `localhost:9092`

# 

# \## Purpose

# 

# The project is an educational exercise focused on integrating Apache Kafka with .NET applications and understanding asynchronous messaging, producers, consumers and consumer groups.

