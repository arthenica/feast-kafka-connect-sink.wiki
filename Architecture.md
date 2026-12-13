The sink runs inside Kafka Connect.
Each task converts record values to rows and groups the rows by Feast push source.
It sends one HTTP request per batch.

## 1. Data flow

```mermaid
flowchart TD
    K[(Kafka topics)] --> C[Connect value converter]
    C --> S[Optional transforms]
    S --> R[Route and validate records]
    R -->|Valid rows| B[Batch by push source]
    R -->|Rejected record| E[Connect error reporter]
    B --> H[Push batch over HTTP]
    H -->|POST /push| F[Feast Feature Server]
    H -->|Transient failure| T[Retry with backoff]
    T --> H
    H -->|Permanent rejection| E
    E -->|If configured| D[(Dead-letter topic)]
    F --> O[(Online store)]
    F --> A[(Offline store)]
```

With `ByteArrayConverter`, the task decodes [Schema Registry](https://github.com/arthenica/feast-kafka-connect-sink/wiki/Schema-Registry) records after Connect runs the transforms.
With a Confluent converter, Connect decodes each record before it runs the transforms.
The [push mode](https://github.com/arthenica/feast-kafka-connect-sink/wiki/Configuration) tells Feast which stores to write to.

## 2. Connector components

```mermaid
flowchart TD
    C[FeastSinkConnector] --> T[FeastSinkTask]
    T --> S[FeastSinkConfig]
    T --> V[RecordConverter]
    T --> B[BatchBuffer]
    T --> P[FeastPushPayloadBuilder]
    T --> R[RetryingFeastClient]
    R --> H[FeastHttpClient]
    T --> D[DlqReporter]
    T --> M[JmxFeastSinkMetrics]
```

| Component | What it does |
| --- | --- |
| `FeastSinkConnector` | Validates the configuration and supplies the settings for each task. |
| `FeastSinkTask` | Finds the push source for each topic. |
| `RecordConverter` | Checks the [event fields](https://github.com/arthenica/feast-kafka-connect-sink/wiki/Event-format). |
| `BatchBuffer` | Keeps rows in order for each push source. Saves the original records for error reports. |
| `FeastPushPayloadBuilder` | Groups the values by column to build the request. |
| `RetryingFeastClient` | Retries requests that `FeastHttpClient` sends to Feast. |
| `DlqReporter` | Tracks pending reports. The task [waits for them before it returns offsets](https://github.com/arthenica/feast-kafka-connect-sink/wiki/Delivery-and-retries). |
| `JmxFeastSinkMetrics` | Publishes [task metrics](https://github.com/arthenica/feast-kafka-connect-sink/wiki/Monitoring). |
