# Architecture

```mermaid
flowchart LR
    C[Client] -->|HTTP JSON| A[FastAPI]
    A -->|write: transaction| P[(PostgreSQL leader)]
    A -->|read| R[(PostgreSQL follower)]
    P -->|WAL streaming, async| R
    O[Outbox relay] -->|poll outbox| P
    O -->|Avro, key = doctor_id| K[[Kafka: 3 brokers, 3 partitions, RF 3]]
    K --> S[Stats consumer]
    S -->|idempotent update| P
```

Appointment flow: slot update, appointment and outbox row commit in one transaction; the relay publishes to Kafka; the consumer updates `doctor_stats`.
