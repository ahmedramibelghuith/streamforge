<div align="center">

# StreamForge

### Jira & Confluence Data Pipeline with Kafka, Spark, and AWS S3

**Product events → trusted lakehouse data → team-level insights**

Kafka · PySpark · Delta Lake · AWS S3 · PostgreSQL · Airflow · Grafana

[Architecture](#architecture) · [Quick start](#quick-start) · [Data products](#data-products) · [Orchestration](#orchestration)

</div>

StreamForge brings simulated Jira and Confluence activity into a medallion data pipeline. It combines continuous event ingestion, batch transformations, relational metadata enrichment, and automated data validation to produce analytics-ready team metrics.

The project demonstrates how streaming and batch workloads connect: Kafka carries product events, Spark writes Delta tables on S3, Airflow coordinates transformations, and PostgreSQL makes Gold data accessible to Grafana.

## Architecture

![StreamForge architecture](docs/architecture.svg)

[View full-size SVG](docs/architecture.svg) · [Editable Mermaid source](docs/architecture.mmd)

| Stage | Responsibility | Execution |
| --- | --- | --- |
| Ingestion | Generate Jira and Confluence events and publish to Kafka | Continuous Python producers |
| Bronze | Parse events into Delta tables with separate streaming checkpoints | Spark Structured Streaming |
| Silver | Validate required fields, quarantine invalid rows, deduplicate events, and build sessions | PySpark batch |
| Metadata | Extract teams, users, and projects from PostgreSQL into staging Delta tables | Glue-style PySpark batch |
| Quality | Run eight checks against Silver Jira data before Gold processing | Custom PySpark expectations |
| Gold | Join Jira activity aggregates with team metadata and derive cost indicators | PySpark batch |
| Serving | Publish `team_cost_summary` to PostgreSQL for Grafana queries | Batch refresh |

<details>
<summary>View Mermaid architecture</summary>

```mermaid
flowchart LR
    subgraph ingestion[Continuous ingestion]
        P[Python producers<br/>Jira + Confluence] --> K[Kafka]
        K --> B[Bronze Delta<br/>S3 + checkpoints]
    end
    B --> S[Silver Delta<br/>Cleaning + deduplication + sessions]
    S --> Q[Quarantine Delta]
    S --> DQ[Jira quality gate<br/>8 checks]
    PG[(PostgreSQL metadata)] --> ETL[Glue-style extraction]
    ETL --> ST[Staging Delta]
    ST -->|Teams| G[Gold Delta<br/>Jira team cost summary]
    DQ --> G
    G --> DB[(PostgreSQL serving)]
    DB --> GF[Grafana]
    AF[Airflow daily schedule] -.-> ETL
    AF -.-> S
    AF -.-> DQ
    AF -.-> G
    style AF fill:#0f172a,color:#fff,stroke:#0f172a
    style B fill:#fef3c7,stroke:#b45309
    style S fill:#f1f5f9,stroke:#64748b
    style G fill:#fef3c7,stroke:#a16207
    style DQ fill:#ccfbf1,stroke:#0f766e
    style Q fill:#ffe4e6,stroke:#be123c
```

</details>

## Key capabilities

- **Event-driven ingestion:** separate Kafka topics and Bronze checkpoints for Jira and Confluence.
- **Medallion data modeling:** Bronze event storage, Silver refinement, and Gold business aggregates in Delta Lake.
- **Traceable validation:** invalid records include quarantine reasons; quality runs generate JSON reports.
- **Behavioral analytics:** user sessions derived with 30-minute session windows.
- **Metadata enrichment:** relational team attributes add department, plan tier, region, and budget context.
- **Scheduled publishing:** Airflow runs extraction, transformation, validation, and aggregation in dependency order.

## Quick start

### 1. Prepare the environment

You will need Python 3.11, Java 17, Docker with Compose v2, and an existing AWS S3 bucket. Allow network access for Python packages, Docker images, and Spark Maven dependencies.

From the project root:

```bash
cp .env.example .env
python3 -m venv .venv
source .venv/bin/activate
pip install -r infra/requirements.txt
```

Edit `.env` before starting services:

| Configuration | What to set |
| --- | --- |
| `S3_BUCKET` | Existing bucket for Delta tables and checkpoints |
| `AWS_REGION` | Bucket region |
| `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` | Credentials with access to the bucket |
| `POSTGRES_*` | Local PostgreSQL database and credentials |
| `AURORA_*` | The same database and credentials; host scripts use `localhost` |
| `AIRFLOW_ADMIN_PASSWORD`, `AIRFLOW_SECRET_KEY` | Airflow login and shared service secret |
| `GRAFANA_ADMIN_PASSWORD` | Grafana admin password |

Keep matching `POSTGRES_*` and `AURORA_*` credentials consistent. Use URL-safe database passwords because connection URLs are constructed directly. Airflow uses `postgres` as its database host inside Docker.

`.env` is excluded from Git. Commit only the placeholder `.env.example`.

### 2. Start infrastructure and seed metadata

```bash
docker compose --env-file .env -f infra/docker-compose.yml build
docker compose --env-file .env -f infra/docker-compose.yml up -d
python ingestion/setup_postgres.py
```

The seed creates **6 teams, 200 users, and 10 projects**. It drops and recreates the three source tables, so run it against the demo database only. PostgreSQL retains its credentials in its data volume; changing `.env` does not update an existing database user.

### 3. Start continuous ingestion

Run each command in a separate terminal with the virtual environment activated:

```bash
# Terminal 1 — Jira events
python ingestion/producer_jira.py
```

```bash
# Terminal 2 — Confluence events
python ingestion/producer_confluence.py
```

```bash
# Terminal 3 — Kafka to Bronze Delta
python streaming/spark_bronze.py
```

Wait until both Bronze tables contain events and Jira has at least **100 records**, the quality suite's minimum row threshold.

### 4. Run the batch pipeline

Execute these commands in order, continuing only when each succeeds:

```bash
python glue_jobs/aurora_to_s3.py
python streaming/spark_silver.py
python quality/expectations_silver.py
python gold/team_cost_summary.py
```

You can also trigger the same workflow through Airflow after ingestion has populated Bronze.

## Data products

| Layer | S3 path under your bucket | Contents |
| --- | --- | --- |
| Bronze | `bronze/jira_events`, `bronze/confluence_events` | Parsed product events and ingestion timestamps |
| Silver | `silver/jira_events_clean`, `silver/confluence_events_clean` | Validated and deduplicated events with estimated AI cost |
| Sessions | `silver/jira_user_sessions`, `silver/confluence_user_sessions` | Session boundaries, event counts, and durations |
| Quarantine | `quarantine/jira_events`, `quarantine/confluence_events` | Rejected records and reasons |
| Staging | `staging/teams`, `staging/users`, `staging/projects` | Relational metadata snapshots |
| Gold | `gold/team_cost_summary` | Jira team metrics enriched with team metadata |

### Gold: `team_cost_summary`

Gold groups retained Jira events by team and publishes the result to S3 and PostgreSQL.

| Metric group | Fields |
| --- | --- |
| Team context | `team_id`, `team_name`, `department`, `plan_tier`, `region` |
| Activity | `total_events`, `ai_api_calls`, `avg_response_time_ms` |
| Estimated spend | `total_cost_usd`, `monthly_budget`, `budget_used_pct` |
| Classification | `cost_tier`, `budget_status` |
| Time context | `period_start`, `period_end`, `gold_created_at` |

AI cost is modeled at **$0.000126 per AI-assist event**. Budget percentages compare accumulated Jira estimates with the team's configured monthly budget.

## Data quality

The Silver Jira suite checks:

1. Non-null event IDs.
2. Known event types.
3. Response times within 0–5,000 ms.
4. Non-null, non-negative estimated costs.
5. Non-null AI flags.
6. Unique event IDs.
7. At least 100 records.
8. Consistency between AI flags and estimated cost.

Results are written to `quality/reports/` as timestamped JSON. A failed check exits with an error and blocks the downstream Gold task in Airflow.

## Orchestration

The `atlaspulse_pipeline` DAG runs daily:

```text
Metadata extraction → Silver transformation → Quality gate → Gold publishing
```

It allows one active run and retries failed tasks once after two minutes. Kafka producers and Bronze streaming run separately. Internal service names retain the project's original `atlaspulse` identifier.

## Explore the data

| Service | Address | Access |
| --- | --- | --- |
| Kafka UI | [localhost:8080](http://localhost:8080) | Browse topics and messages |
| Airflow | [localhost:8081](http://localhost:8081) | `admin` + `AIRFLOW_ADMIN_PASSWORD` |
| Grafana | [localhost:3000](http://localhost:3000) | `admin` + `GRAFANA_ADMIN_PASSWORD` |

To build Grafana panels, add a PostgreSQL data source pointing to `postgres:5432` with your configured database credentials. Query `team_cost_summary` for team spend, event volume, AI usage, and response time panels. Dashboard configuration is performed in Grafana.

## Project structure

```text
.
├── airflow/dags/atlaspulse_dag.py   # Daily batch workflow
├── docs/                          # SVG architecture and Mermaid source
├── glue_jobs/aurora_to_s3.py       # PostgreSQL metadata extraction
├── gold/team_cost_summary.py      # Team aggregation and SQL publishing
├── ingestion/                     # Event producers and database seed
├── infra/                         # Compose, Airflow image, dependencies
├── quality/expectations_silver.py  # Jira validation suite
├── streaming/                     # Bronze ingestion and Silver transforms
├── .env.example                   # Configuration template
└── README.md
```

## Stop local services

```bash
docker compose --env-file .env -f infra/docker-compose.yml down
```

Named volumes retain local service data for the next startup.
