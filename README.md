# Real-Time Transit Congestion Prediction & Decision Support

### Azure Streaming Pipeline, Parallel ML Inference & Automated Alerts

**2026 · Microsoft Data School · Team Project**

An Azure-based MVP for processing bus and subway observations around Jamsil, Seoul, generating congestion predictions and notifying operators when passenger activity crosses a threshold.

`Azure Functions` `Event Hubs` `Stream Analytics` `Azure ML` `PostgreSQL` `Python`

| Project | Details |
|---|---|
| Period | July – August 2026 |
| Team | 6 members |
| My role | Azure Functions development and ML inference integration |
| Repository | Selected implementation components |
| Deployment | Original cloud environment retired |

[Architecture](#architecture) · [My contributions](#my-contributions) · [Implementation](#implementation) · [Performance](#performance-observations) · [Source code](#repository-structure)

> **Implementation history** · I developed the original inference pipeline during the Microsoft Data School project in August 2026. Selected components were consolidated and reorganized in October 2026. This snapshot may differ from the original deployment.

## Overview

Weather, nearby events and commuting patterns can change passenger demand around a major transit hub. Our team explored how streaming observations, predictions and threshold alerts could support operators.

This repository includes selected collection scripts, stream processing queries and two Azure Functions. The broader team developed the models, dashboard and RAG-based decision support. Event publication, cloud provisioning and trained models require separate resources.

## Architecture

```mermaid
flowchart TB
S[Seoul City Data API] --> C[Data collection]
C -.->|External ingestion setup| EH[Azure Event Hubs]
EH --> ASA[Azure Stream Analytics · 5-minute windows]
ASA -->|Observations| OBS[(Observation storage)]
ASA -->|Weather| DB[(PostgreSQL context)]
subgraph Functions["Azure Functions · Implementation"]
I[Inference function] --> L[Batch lookup] --> F[Feature engineering] --> P[Parallel requests]
R[Collect results]
A[Alert function]
end
ASA -->|Prediction input| I
ASA -->|Threshold event| A
DB -.-> L
P --> AML[Azure ML endpoints] --> R
R -->|Successful predictions| PR[(Prediction results)]
A --> TS[Microsoft Teams]
classDef style0 fill:#DBEAFE,stroke:#2563EB,color:#1E3A8A
class C,EH,ASA,I,L,F,P,R,A style0
classDef style1 fill:#DCFCE7,stroke:#16A34A,color:#14532D
class DB,OBS,PR style1
classDef style2 fill:#EDE9FE,stroke:#7C3AED,color:#4C1D95
class AML style2
classDef style5 fill:#F1F5F9,stroke:#64748B,color:#1E293B
class S,TS style5
```

The prediction path uses weather, event and holiday context. The alert path evaluates observed subway activity independently of model availability. Dashed lines indicate external setup or contextual dependencies.

## My contributions

- Implemented the HTTP-triggered prediction workflow, feature preparation, PostgreSQL integration and result persistence.
- Integrated six Azure ML endpoint configurations and used bounded concurrency for independent requests.
- Tracked results against their original jobs and handled individual endpoint errors.
- Developed the subway notification function and investigated inference duration using Application Insights.

## Implementation

### Real-time collection

The [collection script](data_collection/realtime/realtime_collection.py) extracts bus and subway data from the Seoul City Data API XML response. The script demonstrates extraction and preparation. Publishing events to Event Hubs requires separate integration.

### Stream processing

The [Stream Analytics query](stream_analytics/SA_Query.sql) groups transit events by source, location and transport type in five-minute tumbling windows using event time.

| Output | Purpose |
|---|---|
| `observation-5m-postgres` | Store aggregated observations |
| `weather_history_postgres` | Forward weather observations |
| `predict-traffic` | Supply aggregated records for inference |
| `subway-alert` | Forward subway windows meeting the alert condition |

The project query triggers when combined subway boarding and alighting counts reach 500 in a window. This is a project configuration without operational safety validation.

### Inference function

[View the Python implementation](functions/inference/function_app.py) · Route `predict_traffic`

Each transport type has endpoint configurations for the current period, one hour ahead and two hours ahead. The function creates jobs for the relevant observations and horizons.

| Function | Responsibility |
|---|---|
| `fetch_lookup_data_batch()` | Retrieve contextual data from PostgreSQL |
| `make_features()` | Prepare model inputs |
| `build_aml_payload()` | Construct request payloads |
| `call_aml_endpoint()` | Invoke one model endpoint |
| `call_models_parallel()` | Coordinate concurrent calls |
| `save_prediction_results()` | Store successful predictions |

### Alert function

[View the notification implementation](functions/alert/function_app.py) · Route `subway_alert`

Stream Analytics evaluates the threshold. The alert function formats the event and sends it to Microsoft Teams with a ten-second request timeout. Inference and alerting have separate configurations and dependencies.

## Engineering challenges and design decisions

### 1. Overlapping independent HTTP requests

Sequential model calls accumulate network waiting time. I used Python's `ThreadPoolExecutor` to overlap independent HTTP calls while retaining the synchronous request implementation.

```mermaid
flowchart TB
A[Prediction request] --> B[Validate input] --> C[Batch PostgreSQL lookup] --> D[Prepare features] --> E[ThreadPoolExecutor · Up to 6 workers]
E --> F1[Bus · Current]
E --> F2[Bus · +1 hour]
E --> F3[Bus · +2 hours]
E --> F4[Subway · Current]
E --> F5[Subway · +1 hour]
E --> F6[Subway · +2 hours]
F1 --> G[Collect completed jobs]
F2 --> G
F3 --> G
F4 --> G
F5 --> G
F6 --> G
G --> H{Successful job?}
H -->|Yes| I[(Save predictions)]
H -->|No| J[Error details]
I --> K[Combined response]
J --> K
classDef style0 fill:#DBEAFE,stroke:#2563EB,color:#1E3A8A
class A,B,C,D,E,G,K style0
classDef style1 fill:#DCFCE7,stroke:#16A34A,color:#14532D
class I style1
classDef style2 fill:#EDE9FE,stroke:#7C3AED,color:#4C1D95
class F1,F2,F3,F4,F5,F6 style2
classDef style3 fill:#FEF3C7,stroke:#D97706,color:#78350F
class H style3
classDef style4 fill:#FEE2E2,stroke:#DC2626,color:#7F1D1D
class J style4
```

The diagram illustrates the six endpoint configurations. Job count varies with the input batch. The worker limit is `min(6, len(prediction_jobs))` per invocation. Each model request uses a 30-second timeout.

With enough workers, independent calls can approach the duration of the slowest call plus overhead. More simultaneous connections can also increase throttling. Multiple function instances can exceed six requests in aggregate.

### 2. Batch database lookups

Weather, event and holiday data can be shared across several predictions. I collected the required locations and dates before submitting jobs, then reused lookup results during feature preparation. This avoids repeated lookup opportunities but requires careful date alignment and handling of missing context. I did not measure the database change in isolation.

### 3. Handling partial failures

I used `as_completed()` to collect results and associated each future with its original location, transport type and horizon. An endpoint error is recorded for that job while other requests continue.

| Outcome | Current behavior |
|---|---|
| All calls succeed | Persist available predictions |
| Some calls fail | Save successful predictions and report individual failures |
| All calls fail | No valid predictions are saved |
| Unhandled pipeline error | Return an HTTP error response |

**Known limitation.** An HTTP success response can accompany failed model jobs, including a batch with zero saved predictions. Service monitoring should compare the number of jobs with the number of saved results. Future work includes explicit partial-failure responses, sanitized error reporting and retry-safe persistence.

### 4. Keeping alerts independent

A threshold alert relies on observed activity and can be delivered without waiting for predictions. Separate function applications isolate dependencies but require separate deployment settings and monitoring.

## Performance observations

I compared two historical Application Insights samples.

| Invocation pattern | Requests | Average duration |
|---|---:|---:|
| Sequential | 12 | 3,931.2 ms |
| Concurrent | 11 | 1,380.7 ms |

The concurrent sample had a **64.9% lower average duration**. The samples cover different time periods. Payload sizes, job counts, cold starts, endpoint load, database latency, network conditions and code changes were uncontrolled. An additional historical observation could not be tied reliably to a code version.

The difference cannot be attributed exclusively to concurrency or used as a benchmark of this repository snapshot.

A follow-up experiment would replay identical payloads, separate warm and cold starts, and compare median and P95 durations, endpoint latency, database time, failure rate and prediction coverage. The original resources are no longer available.

## Repository structure

| Component | Availability |
|---|---|
| [Inference](functions/inference/function_app.py) · [Dependencies](functions/inference/requirements.txt) | Python Function |
| [Alert](functions/alert/function_app.py) · [Dependencies](functions/alert/requirements.txt) | Python Function |
| [Stream Analytics](stream_analytics/SA_Query.sql) | SQL query |
| [Real-time collection](data_collection/realtime/realtime_collection.py) | Extraction script |
| [Social collection](data_collection/batch/social/collect_x_posts_cdp.py) | Separate batch script |
| [Event](data_collection/batch/event/) · [Holiday](data_collection/batch/holiday/) | Placeholders |
| [Azure ML](aml/) · [Database](database/) | External models and provisioning required |
| [UI](ui/) | Outside this repository's implementation scope |

## Local development and configuration

Use a compatible Python environment and Azure Functions Core Tools. From the repository root, install dependencies separately for each application, preferably in separate virtual environments.

```bash
python -m pip install -r functions/inference/requirements.txt
```

```bash
python -m pip install -r functions/alert/requirements.txt
```

Inference uses Azure Functions, psycopg2-binary, python-dotenv and requests. Alerting uses Azure Functions and requests.

| Service | External configuration |
|---|---|
| Function runtime | Storage and application settings |
| PostgreSQL | Connection settings, required tables and contextual data |
| Azure ML | Deployed endpoints and credentials |
| Microsoft Teams | Notification integration |
| Collection | Seoul public data API access |

Keep credentials outside version control. Dependency installation alone cannot reproduce the original deployment.

## Limitations and next steps

- Test timestamps, units, duplicates and missing values across stream windows and model inputs.
- Use synthetic event fixtures and mock endpoint responses for regression tests.
- Evaluate database connection reuse and asynchronous HTTP calls under controlled concurrency.
- Track prediction coverage alongside function-level success. Model accuracy is outside this repository's scope.

## Related Project

### [Transit Control Tower — Team Project](https://github.com/transit-control-tower)

The team organization provides additional context on the congestion prediction system, data sources, and subsequent development.

> **Access Note**  
> The original team source repository is private. Some links within the organization may require access.
>
> My selected pipeline implementations are publicly available in the [Repository Structure](#repository-structure) section above.

---

[← GitHub Profile](https://github.com/uuhlynn-oss) · [LinkedIn](https://www.linkedin.com/in/bolyun-kim/) · [Technical Blog](https://velog.io/@uuhlynn/posts)
