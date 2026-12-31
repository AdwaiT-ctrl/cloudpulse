# CloudPulse

[![Verify CloudPulse](https://github.com/AdwaiT-ctrl/cloudpulse/actions/workflows/ci.yml/badge.svg)](https://github.com/AdwaiT-ctrl/cloudpulse/actions/workflows/ci.yml)

**A local FinOps lakehouse that traces unexpected cloud spend back to a resource, its owner and a proposed Kubernetes change.**

A team can finish a month under budget and still waste money every night. In the CloudPulse simulation, the portfolio is forecast to spend **$17,896.85 of a $43,500 budget**. Yet a deployment sends an inference service from 4 to 28 replicas at midnight, two disks sit detached for two weeks, and a new service has no chargeback tags. Repeated invoices and late charges complicate the investigation.

CloudPulse replays six weeks of billing and telemetry, reconciles every charge and produces six incidents across five failure modes. Each report includes the evidence, a cost estimate, a review checklist, a downloadable Git patch and a Slack Block Kit message.

[Browse the incident payloads](docs/incidents.json) · [Inspect the benchmark](docs/benchmarks.json) · [Read the ingestion contract](docs/ingestion.md)

## What an engineer can act on

| Finding | Proposed change | Estimated monthly savings |
| --- | --- | ---: |
| `ml-inference-01` ran at 28 replicas for seven hours | Load-test an HPA cap of 11, the rounded training p99 | $2,427.60 |
| Two detached claims accumulated 336 hours of charges each | Verify consumers, snapshot, test restore and review removal of both claims | $261.12 |
| `recommendations-01` incurred $542.26 in unallocated spend | Restore ownership and cost-center labels | $0 |
| Schema errors, retries and delayed delivery affected the billing export | Quarantine invalid messages at the producer, enable idempotence and widen the late window | $0 |

**$2,688.72 per month is a scenario estimate.** The HPA calculation assumes 17 excess replicas at $0.68 per pod-hour for seven hours on 30 nights. Storage assumes 730 idle hours per month. The simulation observes one runaway night. Tag fixes improve attribution, and no savings have been realized.

The [remediation generator](src/cloudpulse/remediation.py) produces reviewable changes against the [included manifests](infra/). It never calls a cluster, deletes a volume or contacts Slack. Each patch is independently checked against the original files in CI. Changes to the same exporter ConfigMap must be reviewed together.

## Run locally

Install Git, Make and Docker with the Compose v2 plugin and BuildKit. The first build downloads images and locked dependencies and compiles [MinIO from a pinned source release](Dockerfile.minio). Allow several minutes for that build. Python 3.12 runs inside the containers. The simulation needs no cloud account, API key or hosted service.

```sh
git clone https://github.com/AdwaiT-ctrl/cloudpulse.git
cd cloudpulse
make up && make seed && make run
```

Open the [Streamlit dashboard](http://127.0.0.1:8501) or [FastAPI interactive docs](http://127.0.0.1:8090/docs). Both links use your local Docker stack. To change the published ports, export `UI_PORT` and `API_PORT` before starting Compose.

1. Compare the seven-day daily burn with the month-end forecast. Switch the daily bars between team, service, pricing and provider.
2. Select `ml-inference-01` in **Incidents** to inspect the detection window, proposed patch and Slack message. Select either disk to review the deletion safeguards.
3. Open **Data quality & DLQ** to reconcile rejected, repeated and delayed deliveries. The injected failures deliberately breach the 99.9% acceptance target.

The dashboard polls the latest complete release every 30 seconds. The simulation clock advances with the input data. Run `make seed && make run` for a new range, or just `make run` to process the current one again.

| Command | Result |
| --- | --- |
| `make status` | Display the four service health checks |
| `make check` | Run Ruff lint and formatting checks, pytest and a full dbt build |
| `make smoke` | Exercise the Streamlit controls and compare their output with FastAPI |
| `make test-replay` | Reconsume the same Redpanda offsets and prove late backfill in a separate DuckDB database |
| `make benchmark` | Seed, fully refresh, evaluate, replay and test, then regenerate the JSON evidence and this results table |
| `make down` | Stop the services and preserve the named data volumes |

## Architecture

```mermaid
flowchart TD
    P["Python producer · seed 42"] --> R["Redpanda · focus-v1"]
    R --> B["MinIO Bronze · raw Parquet"]
    B --> Q["bronze_dlq · rejection codes"]
    B --> S["Checked input → dbt-duckdb Silver"]
    S --> G["Gold facts, dimensions and delivery SLAs"]
    G --> D["Seasonal Z-score + Isolation Forest + policy checks"]
    D --> I["finops_incidents · patches and alerts"]
    S --> L["MinIO · versioned Delta tables"]
    G --> L
    I --> L
    L --> V["Verified release snapshot"]
    V --> A["FastAPI"]
    A --> U["Streamlit"]
    P -.-> T["Separate ground truth"]
    T -.-> E["Offline evaluation"]
    I -.-> E
    Q -.-> E
```

[Dagster assets](src/cloudpulse/assets.py) run in process. The CLI takes a single-writer lock, and each stage must pass its quality gates before the next stage publishes.

- **Bronze** preserves message bytes, keys, offsets and validation results in MinIO, partitioned by topic, partition and first offset. The pipeline reads each object back and verifies the bytes before exposing a local Parquet copy to DuckDB.
- **Silver** validates a [FOCUS 1.0](https://focus.finops.org/docs/specification/v1-0/) usage subset with enforced field types and six-decimal USD amounts. Charging identities survive retries. The generator models business-hour traffic, reserved discounts and variable spot prices with illustrative AWS, Azure and Google Cloud rates.
- **Gold** joins `fct_hourly_usage` and `fct_daily_cost` to `dim_service` and `dim_team_scd2`. Ownership and budget intervals use an inclusive start and exclusive end. A week-five transfer from Growth to Commerce preserves earlier attribution. `dq_sla_metrics` measures delivery by arrival day and producer. [dbt contracts](dbt/models/contracts.yml) and [SQL assertions](dbt/tests/) check types, keys, relationships, spend, freshness against simulated time and cross-layer reconciliation.
- **Publication** writes changed tables as Delta snapshots via `deltalake`. The [report builder](src/cloudpulse/report.py) reads all seven tables at pinned versions, verifies their content hashes and atomically replaces the API snapshot. The previous release stays readable if a build fails.

## Measured results

<!-- measurements -->
| Measurement | Result |
| --- | ---: |
| Redpanda messages | 12,360 |
| Producer throughput | 23,676 events/s |
| Bronze throughput including MinIO readback | 144,006 events/s |
| Bronze through published Gold and API snapshot | 9.800 s |
| p95 detection per hourly scoring batch | 1.819 ms |
| DLQ capture | 24/24 (100.0%), 0 false positives |
| Duplicates after offset replay | 0 |
| Late charges recovered | 24 |
| Incident precision / recall / F1 | 1.000 / 1.000 / 1.000 |
| True / false positives / missed incidents | 6 / 0 / 0 |
| Tests passed | 97 dbt + 28 pytest |
<!-- /measurements -->

The [machine-readable run](docs/benchmarks.json) records the Dagster run ID, platform, timing scopes, exact offsets, table versions and fingerprints. These measurements come from one local Linux ARM64 run with Python 3.12 and warm containers. Hardware, cache state and Docker resource limits affect throughput.

- Producer timing covers serialization through broker acknowledgement. Bronze timing covers consumption, schema validation, Parquet encoding, upload and readback.
- Pipeline timing starts at Dagster initialization and includes a full dbt refresh, detection, Delta publication and the serving snapshot. Generation, producer time, replay and the separate test suites are outside this interval.
- Detection p95 covers the forest decision and policy filter across 504 prepared hourly compute batches. It excludes feature construction and training.

### Replay and DLQ evidence

The stream contains **12,360 deliveries − 24 quarantined − 24 repeated = 12,312 unique charges**. All 12,312 reach the hourly fact and reconcile to 513 daily rows. Quarantine contains eight negative costs, eight missing start times and eight invalid tag types. The detector preserves billing rows with missing allocation tags as unallocated spend.

The [replay check](src/cloudpulse/benchmark.py) seeks back to the recorded first offset and reads to the exclusive end. It compares every table version, fingerprint, row count and the budget summary, then counts duplicate keys and duplicate resource-hours. A separate [incremental test](src/cloudpulse/proof.py) withholds the 24 delayed charges and then restores them. Daily spend increases by **$64.716800** while the maximum usage timestamp remains **2026-02-15 23:00 UTC**. An event-time watermark alone would have missed those charges.

### How incidents are scored

The [compute detector](src/cloudpulse/detect.py) compares each resource with up to 14 previous observations at the same UTC hour and weekday/weekend class. It shifts the series before calculating the mean and standard deviation, requires three prior samples and floors the standard deviation at $0.10.

An 80-tree Isolation Forest trains on the first 21 days using spend, replica count, seasonal Z-score and spend ratio. The next 21 days are scored in time order. A compute alert requires a negative forest decision, a Z-score above 5, spend above twice baseline and replicas above the resource’s training p99. Contiguous hits form a single incident.

Detached storage requires at least 24 consecutive hours. Missing tags, schema violations and delivery anomalies use explicit policy checks. The [evaluator](src/cloudpulse/evaluation.py) alone reads the separately written labels during benchmarking. A prediction must match the incident type and resource with at least 50% time-window intersection over union. Each label can match once. The scores cover six controlled incidents from one synthetic seed. Generalization to other workloads remains unmeasured.

The [paired control test](tests/test_detection.py) runs the compute detector twice for each of four traffic seeds (42, 13, 87 and 119). The first run must flag exactly the seven runaway hours. The second replaces only those hours with the same resource’s spend and replicas one week earlier. It must produce zero compute alerts. These checks run in pytest and stay separate from the seed-42 incident metrics.

## API and operating limits

```sh
curl -fsS http://127.0.0.1:8090/health
curl -fsS http://127.0.0.1:8090/v1/budget
curl -fsS 'http://127.0.0.1:8090/v1/costs?group=team'
curl -fsS http://127.0.0.1:8090/v1/quality
curl -fsS http://127.0.0.1:8090/v1/incidents
```

`/health` reports readiness separately from process health. Data endpoints return HTTP 503 until the first successful release. `/v1/report` returns the whole snapshot and `/v1/incidents/{incident_id}` retrieves a single incident. The forecast adds month-to-date spend to the last seven days’ mean daily spend multiplied by the remaining days in the month.

| Engineering choice | Consequence |
| --- | --- |
| One broker partition, one writer and explicit offset ranges | Reproducible at-least-once replay on a laptop. Expired ranges require a new seed. There is no distributed transaction or high availability. |
| Incremental charge and hourly facts with daily replacement | Handles late inserts and ownership remapping. Daily aggregation scans the bounded history, and changed Delta tables are rewritten in full. |
| Private storage network and loopback-only serving | Compose includes local development credentials. Keep this [MinIO source build](https://github.com/minio/minio) and the unauthenticated API on a trusted development machine. |
| Seeded usage-only pricing | Controlled fault evaluation with no external billing integrations. Credits, refunds and upfront commitment accounting require additional policies. |

[GitHub Actions](.github/workflows/ci.yml) builds a fresh Compose environment, runs Ruff, pytest and dbt, then checks the dashboard, replay and proposed Git patches.
