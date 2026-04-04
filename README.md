# Black Friday TPS Gateway

A real-time payment traffic simulation and monitoring project built to model high-volume Black Friday transaction streams and track throughput-oriented metrics across a streaming data pipeline.

This project simulates synthetic card payment events, streams them through Kafka, processes them with Python-based consumers and Flink jobs, stores analytical outputs in PostgreSQL, and exposes business and throughput insights through Metabase dashboards.

## Overview

The project recreates a payment analytics environment for a high-traffic retail event scenario, where large volumes of card transactions must be ingested, processed, persisted, and monitored in near real time.

Instead of relying on static batch files, the pipeline generates synthetic payment events and pushes them into Kafka, allowing downstream services to consume, aggregate, and materialize both raw transaction data and TPS-oriented monitoring metrics.

This repository is designed as an end-to-end data engineering portfolio project focused on stream processing, event-driven architecture, and operational analytics.

## Architecture

The pipeline follows this flow:

`Simulator -> Kafka -> Consumer / Flink -> PostgreSQL -> Metabase`

### Architecture diagram

```text
+-------------+      +--------+      +-------------------+      +-------------+      +-----------+
|  Simulator  | ---> | Kafka  | ---> | Consumer / Flink  | ---> | PostgreSQL  | ---> | Metabase  |
+-------------+      +--------+      +-------------------+      +-------------+      +-----------+
       |                    |                    |                        |                    |
       | Generates          | Streams raw        | Persists payments      | Stores raw         | Visualizes
       | synthetic          | payment events     | and produces TPS       | and aggregated     | KPIs and
       | payments           |                    | metrics                | metrics            | trends
```





```mermaid
flowchart LR
    subgraph Dev["Developer Environment"]
        IDE["VS Code / Git / Docker Desktop"]
        GH["GitHub Repo"]
        IDE --- GH
    end

    subgraph DockerNet["Docker Network (docker compose)"]
        subgraph Streaming["Streaming Layer"]
            SIM["Simulator\n(Python container)"]
            KAFKA["Kafka\n(cp-kafka)"]
            ZK["Zookeeper\n(cp-zookeeper)"]
        end

        subgraph Processing["Processing Layer"]
            CONS["Consumer\n(Python container)"]
            subgraph Flink["Flink Cluster"]
                JM["Flink JobManager"]
                TM["Flink TaskManager"]
                JOB["Flink Job\n(PyFlink-style logic)"]
                JM --> TM
                JOB --> JM
            end
        end

        subgraph Storage["Storage Layer"]
            PG["PostgreSQL\nbf_payments DB\n(payments, tps_metrics)"]
            PGADMIN["pgAdmin"]
        end

        subgraph BI["BI / Dashboard Layer"]
            MB["Metabase\nDashboards"]
        end
    end

    subgraph UserUI["User Interface"]
        BROWSER["Browser\n(Metabase dashboard)"]
    end

    %% Edges
    SIM -->|"payments_raw"| KAFKA
    KAFKA --> CONS
    KAFKA --> JOB

    CONS -->|"INSERT payments"| PG
    JOB -->|"UPSERT tps_metrics"| PG

    PGADMIN --> PG
    MB --> PG

    BROWSER --> MB

    IDE -->|"docker compose up"| DockerNet
```




### Components

- **Simulator** generates synthetic payment events representing Black Friday traffic behavior.
- **Kafka** acts as the event streaming backbone for raw payment messages.
- **Consumer** reads payment events from Kafka and persists transaction-level data into PostgreSQL.
- **Flink job** processes streaming events and produces TPS-oriented monitoring outputs.
- **PostgreSQL** stores both raw payment data and analytical metrics tables.
- **Metabase** provides dashboarding and visual analytics on top of PostgreSQL.

## Data model

The project currently uses two main analytical tables.

### `payments`

Raw transaction-level payment records with fields such as:

- `transaction_id`
- `card_id`
- `amount`
- `currency`
- `merchant_id`
- `country`
- `device_id`
- `auth_method`
- `event_time`

### `tps_metrics`

Aggregated throughput-oriented metrics with fields such as:

- `id`
- `ts`
- `country`
- `auth_method`
- `amount_bucket`
- `tps`

Together, these tables support both transaction analytics and operational throughput monitoring.

## Dashboard

The Metabase dashboard is built on top of `payments` and `tps_metrics` and provides a compact operational view of Black Friday traffic behavior.

### Example dashboard metrics

- Total transactions
- Peak TPS
- Unique countries
- Average transaction amount
- TPS over time
- Transactions by country
- Total amount by country
- Transactions by auth method
- Average TPS by country
- Average TPS by auth method
- TPS records by amount bucket

These visuals combine business-level and system-level views, making it possible to analyze both payment distribution and throughput behavior from the same interface.

<img width="999" height="887" alt="image" src="https://github.com/user-attachments/assets/fa78f505-40e5-4de2-820f-1b4542a1fc63" />


<img width="985" height="869" alt="image" src="https://github.com/user-attachments/assets/20c8c7ab-40fd-4fe2-b5c6-437dd14d1b0d" />


<img width="996" height="707" alt="image" src="https://github.com/user-attachments/assets/e8e6454f-9b4e-469f-8327-054a9fd25e5a" />


## Tech stack

- **Python** for simulation and consumer logic
- **Apache Kafka** for event streaming
- **Apache Flink** for stream analytics
- **PostgreSQL** for persistent analytical storage
- **Metabase** for BI dashboards
- **Docker Compose** for local orchestration

## Repository structure

A simplified structure of the repository is shown below.

```text
blackfriday-tps-gateway/
├── consumers/
├── flink-job/
├── infra/
│   ├── postgres-init.sql
│   ├── metabase/
│   └── pgadmin/
├── simulator/
├── docker-compose.yml
└── README.md
```

The folders reflect the major layers of the project: simulation, streaming, storage, and dashboarding.

## How to run

### 1. Clone the repository

```bash
git clone https://github.com/<your-username>/<your-repo>.git
cd <your-repo>
```

### 2. Start the stack

```bash
docker compose up -d --build
```

This command starts Kafka, Zookeeper, PostgreSQL, pgAdmin, Metabase, the simulator, the consumer, and the Flink-related services defined in the compose file.

### 3. Access the services

- **Metabase**: `http://localhost:3000`
- **pgAdmin**: `http://localhost:5050`
- **Flink UI**: `http://localhost:8081`

### 4. PostgreSQL connection details

- Host: `postgres`
- Port: `5432`
- Database: `bf_payments`
- User: `bf_user`
- Password: `bf_pass`

## Persistence notes

PostgreSQL data is persisted through a named Docker volume (`pgdata`), and Metabase metadata is stored in a mounted host directory (`./infra/metabase`). A normal `docker compose down` should therefore preserve both analytical data and dashboard configuration, whereas `docker compose down -v` would remove named volumes and is not safe when persistence matters.[2][3]

## Key learnings

This project demonstrates the practical integration of multiple data engineering concepts in one cohesive workflow:

- Event-driven system design
- Streaming ingestion with Kafka
- Metric generation from near-real-time flows
- Persistent analytical storage in PostgreSQL
- Dashboard-driven observability with Metabase
- Local reproducibility with Docker Compose

It also highlights an important architectural lesson: dashboard sharing and observability are not only about visual design, but also about deployment topology, persistence, and accessibility constraints.[4][5]

## Limitations

The project is currently optimized for local execution and demonstration rather than cloud-native production deployment.

Known limitations include:

- Public dashboard sharing is limited when Metabase is hosted only on `localhost`.[5][4]
- The current stack is designed for local orchestration.
- The data is synthetic and intended for engineering demonstration rather than real-world financial decision making.


## Author

Built as a data engineering capstone-style project focused on real-time payment pipeline design, throughput monitoring, and analytical observability.
