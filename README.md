# Real-Time Transit Congestion Prediction & Decision Support

### Azure Streaming Pipeline with 5-Minute Aggregations, Concurrent ML Inference, and Automated Alerts

**2026 · Microsoft Data School · Team Project**

This Azure-based MVP processes bus and subway data around Jamsil, Seoul. It generates congestion predictions and sends alerts when passenger activity reaches a predefined threshold.

`Azure Functions` `Event Hubs` `Stream Analytics` `Azure ML` `PostgreSQL` `Python`

| Project | Details |
|---|---|
| Period | July – August 2026 |
| Team | 6 members |
| My role | Azure Functions development and ML inference integration |
| Repository | Selected implementation components |
| Deployment | Original cloud environment retired |

[Architecture](#architecture) · [My contributions](#my-contributions) · [Implementation](#implementation) · [Performance](#performance-observations) · [Source code](#repository-structure)

> **Project timeline** · I developed the original inference pipeline during Microsoft Data School in August 2026. I reorganized selected components in October 2026. The current repository may differ from the original deployment.

## Overview

Weather, nearby events, and commuting patterns can affect passenger demand. Our team explored how streaming data, congestion predictions, and automated alerts could help transit operators make decisions.

This repository contains selected data collection scripts, Stream Analytics queries, and two Azure Functions. Other team members developed the machine learning models, dashboard, and decision support tool using retrieval-augmented generation (RAG).

Publishing events, provisioning cloud resources, and running the trained models require separate setup.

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

The prediction pipeline uses weather, event, and holiday data to prepare model inputs. The alert pipeline checks observed subway activity independently, so it can send alerts even when prediction models are unavailable. Dashed lines show external setup or data dependencies.

## My contributions

- Built an HTTP-triggered Azure Function for congestion prediction.
- Prepared model inputs and saved prediction results to PostgreSQL.
- Integrated six Azure ML endpoint configurations and limited concurrent requests.
- Tracked results for each prediction job and handled individual model request failures.
- Developed the subway alert function.
- Investigated execution time using Application Insights.

## Implementation

### Real-time collection

The [collection script](data_collection/realtime/realtime_collection.py) reads bus and subway data from the Seoul City Data API and extracts the required fields from XML responses. Publishing events to Azure Event Hubs requires additional integration.

### Stream processing

The [Stream Analytics query](stream_analytics/SA_Query.sql) groups events by source, location, and transport type in five-minute tumbling windows based on event time.

| Output | Purpose |
|---|---|
| `observation-5m-postgres` | Store aggregated observations |
| `weather_history_postgres` | Forward weather observations |
| `predict-traffic` | Supply aggregated records for inference |
| `subway-alert` | Forward subway windows meeting the alert condition |

The query triggers an alert when the combined number of subway boardings and exits reaches 500 within a window. The team chose this threshold for the project. It was not validated for operational safety decisions.

### Inference function

[View the Python implementation](functions/inference/function_app.py) · Route `predict_traffic`

Each transport type has three prediction horizons. The function creates prediction jobs based on incoming observations and the required horizons.

| Transport | Prediction horizons |
|---|---|
| Bus | Current window, +1 hour, +2 hours |
| Subway | Current window, +1 hour, +2 hours |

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

Azure Stream Analytics checks the passenger threshold. An Azure Function formats the alert and sends it to Microsoft Teams with a ten-second request timeout. Inference and alerts use separate settings and dependencies.

## Engineering challenges and design decisions

### 1. Running independent model requests concurrently

Calling each model sequentially adds network waiting time to the total runtime. I used Python's `ThreadPoolExecutor` to run independent HTTP requests concurrently while keeping the synchronous request code.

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

The diagram shows six endpoint configurations. The number of jobs depends on the input batch. Each function invocation limits workers to `min(6, len(prediction_jobs))`. Each model request has a 30-second timeout.

With enough workers, the total time for independent calls can approach the slowest call plus overhead. More connections can increase throttling. Multiple function instances can send more than six requests in total.

### 2. Reducing repeated database lookups

Several predictions can use the same weather, event, and holiday data. I collected the required locations and dates before starting prediction jobs and reused the lookup results when preparing model inputs.

This reduced repeated database lookups. The pipeline still needed to match predictions with the correct dates and handle missing data. I did not measure the database optimization separately.

### 3. Handling partial failures

I used `as_completed()` to collect results as each request finished. Each result stayed linked to its original location, transport type, and prediction horizon. When a request failed, the function recorded the error for that job and continued processing other jobs.

| Outcome | Current behavior |
|---|---|
| All calls succeed | Persist available predictions |
| Some calls fail | Save successful predictions and report individual failures |
| All calls fail | No valid predictions are saved |
| Unhandled pipeline error | Return an HTTP error response |

> **Known limitation** · The function can return HTTP 200 even when prediction jobs fail, including a batch with no saved predictions.
>
> Monitoring should compare the number of prediction jobs with the number of results saved to PostgreSQL.

### 4. Keeping alerts independent

The alert function uses observed passenger activity. It does not need to wait for model predictions. Separate function applications help isolate dependencies. They also require separate configuration and monitoring.

## Performance observations

I compared two sets of historical execution records from Application Insights.

| Execution model | Observations | Average duration |
|---|---:|---:|
| Sequential | 12 | 3,931.2 ms |
| Concurrent | 11 | 1,380.7 ms |

The concurrent runs had a lower average duration. The samples came from different periods. Input size, job count, cold starts, endpoint load, database latency, network conditions, and code changes were not controlled. I could not reliably link one additional historical observation to a code version.

These observations cannot isolate the effect of concurrency or establish the performance of the current repository.

A follow-up benchmark would replay identical inputs, separate warm and cold starts, and compare median and P95 runtimes, endpoint latency, database time, failure rates, and the share of jobs with saved predictions. The original cloud resources are no longer available.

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

Keep credentials outside version control. Installing dependencies alone does not reproduce the original deployment. The project also requires external Azure resources and trained models.

## Limitations and next steps

- Test timestamps, units, duplicates and missing values across stream windows and model inputs.
- Use synthetic event fixtures and mock endpoint responses for regression tests.
- Evaluate database connection reuse and asynchronous HTTP calls under controlled concurrency.
- Compare the number of prediction jobs with saved results alongside function-level success. Model accuracy is outside this repository's scope.
- Report partial failures explicitly and keep sensitive error details out of external responses.
- Prevent duplicate writes during retries.
- Run controlled performance benchmarks.

## Related Project

### [Transit Control Tower — Team Project](https://github.com/transit-control-tower)

The team organization provides more information about the congestion prediction system, data sources, and subsequent work.

> **Access Note**  
> The original team repository is private. Some links may require access.
>
> My selected pipeline implementations are available in the [Repository Structure](#repository-structure) section above.

---

[← GitHub Profile](https://github.com/uuhlynn-oss) · [LinkedIn](https://www.linkedin.com/in/bolyun-kim/) · [Technical Blog](https://velog.io/@uuhlynn/posts)
