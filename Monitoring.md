The Kafka Connect REST API shows the state of each task.
Use the worker's JMX metrics to track delivery to Feast.
A task can still retry pushes or report rejections while it runs.

## 1. Task status

Use the host and connector name for your cluster.

```bash
curl -fsS http://localhost:8083/connectors/feast-taxi-sink/status
```

Read the connector state and the state of each entry in `tasks`.

## 2. JMX attributes

Each task registers one MBean on its worker.

```text
com.arthenica.kafka.feastconnect.sink:type=task,connector=<name>,task=<id>
```

The sink assigns numeric task IDs within each worker process, one sequence per connector.
The ID can differ from the task ID in the REST API.
The counters reset when the task restarts.

| Attribute | What it measures |
| --- | --- |
| `RecordsReceived` | Records the task processes, including replays. |
| `RecordsPushed` | Rows in successful Feast requests. |
| `RecordsMalformed` | Rejected records. This count includes every row in each batch that Feast permanently rejects. |
| `BatchesPushed` | Successful Feast requests. |
| `PushRetries` | Extra HTTP attempts after temporary failures. |
| `PushFailures` | Batches that fail permanently or still fail after all retries. |
| `PushLatencyAvgMs` | Average time per successful batch in milliseconds, including retries. |
| `PushLatencyMaxMs` | Longest time for a successful batch in milliseconds. |
| `BufferedRecords` | Latest count of rows in the task's buffer. |
| `LastPushTimestamp` | Time of the last successful push in epoch milliseconds. The value is 0 until the first success. |

## 3. How to investigate delivery problems

- If `RecordsReceived` rises but `RecordsPushed` stays flat, inspect `BufferedRecords` and `PushRetries`.
  Search the worker logs for errors in the connection to Feast.
- If `RecordsMalformed` rises, inspect the [dead-letter queue](https://github.com/arthenica/feast-kafka-connect-sink/wiki/Dead-letter-queue).
  Confirm separately that the records reached the DLQ.
- If pushes succeed but consumer lag grows, look for a [DLQ report that blocks a commit](https://github.com/arthenica/feast-kafka-connect-sink/wiki/Delivery-and-retries).
  Compare push latency with the rate of incoming records.
