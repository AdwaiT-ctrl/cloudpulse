# CloudPulse

Local FinOps incident response for simulated cloud bills and Kubernetes telemetry.

```mermaid
flowchart LR
  G[Seeded producer] --> K[Redpanda]
  K --> B[MinIO Bronze]
  B --> Q[Quarantine]
  B --> S[dbt Silver]
  S --> D[Gold star]
  D --> M[Seasonal score + Isolation Forest]
  M --> I[Incident patches + alerts]
  I --> L[Delta tables on MinIO]
  L --> A[FastAPI]
  A --> U[Streamlit]
  G --> T[Hidden truth]
  T --> E[Offline evaluation]
  I --> E
```

Dagster materializes the assets in process. Local object storage and broker ports are private to Compose. No cloud credentials or outbound remediation calls are needed.
