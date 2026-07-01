# ISO 20022 Payment Processor

A production-realistic Spring Boot + Kafka pipeline that ingests ISO 20022 **pacs.008**
(FIToFICstmrCdtTrf) credit transfer messages, validates them against the official XSD,
transforms them into an internal canonical Avro format, routes them by payment type, and
handles failures through a retry-then-DLQ pipeline.

> Status: 🚧 Work in progress — built as a portfolio project to demonstrate ISO 20022 /
> payments messaging expertise gained from 14+ years working on Tier 1 UK bank payment
> platforms (NatWest, Lloyds, Citi).

## Why this project exists

_(Real-world context paragraph — filled in during Phase 5)_

## Architecture

```
(ASCII diagram — filled in during Phase 5)
```

## Modules

| Module | Responsibility |
|---|---|
| `producer` | Simulates a bank emitting pacs.008 XML onto `raw-payments` every 5s |
| `validator` | Validates incoming XML against the pacs.008 XSD schema |
| `transformer` | Maps validated pacs.008 fields to the internal canonical `PaymentMessage` (Avro) |
| `router` | Routes canonical messages to `domestic-payments` / `international-payments` / `high-value-payments` |
| `dlq-handler` | Retries failed messages with exponential backoff, then publishes to `payments-dlq` with error metadata |

## Tech stack

Java 17 · Spring Boot 3 · Apache Kafka · Confluent Schema Registry · Avro · Docker Compose ·
Resilience4j · JUnit 5 · Testcontainers · Prometheus / Spring Actuator

## Running locally

```bash
mvn clean install
docker-compose up --build
```

- Kafka UI: http://localhost:8085
- Schema Registry: http://localhost:8081

## Testing

```bash
mvn test
```

## License

MIT
