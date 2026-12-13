Configure a dead-letter queue (DLQ) to keep records the sink cannot convert, validate, or push to Feast.
Without an error reporter, the task logs each rejection and drops the record.

## 1. Enable the DLQ

Add these settings to the connector configuration.
The demo uses a replication factor of 1 because it has a single broker.
Choose a replication factor that suits your cluster.

```properties
errors.tolerance=all
errors.deadletterqueue.topic.name=taxi-trips-dlq
errors.deadletterqueue.topic.replication.factor=1
errors.deadletterqueue.context.headers.enable=true
dlq.context.headers.enable=true
```

Make sure the worker can write to the DLQ topic.
If the topic does not exist, the worker must also be able to create it.

Connect and the sink add different headers.

- `errors.deadletterqueue.context.headers.enable` controls the `__connect.errors.*` headers that Connect adds.
- `dlq.context.headers.enable` controls the headers that the sink adds to the `SinkRecord` it sends to `ErrantRecordReporter`.

Connect can use the original Kafka record. See which headers the worker publishes to the DLQ.

## 2. How to read the error headers

| Sink header | Meaning |
| --- | --- |
| `__feast_error_stage` | `CONVERT` for a missing route or a non-retryable registry error. `VALIDATE` for malformed input. `PUSH` for a permanent batch rejection. |
| `__feast_error_class` | Exception class that caused the report. |
| `__feast_error_message` | First 512 characters of the error message. |
| `__feast_push_source` | Destination, if the task found one. |

If a converter fails before the sink runs, only Connect provides error details.
A permanent Feast failure affects the whole batch.
If many rows fail together, inspect the push source, authentication, and schema before you replay the records.

## 3. Read the demo DLQ

With the JSON demo active, run this command from the [examples repository](https://github.com/arthenica/feast-kafka-connect-sink-examples/tree/development).
Use Ctrl+C to stop the consumer.

```bash
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic taxi-trips-dlq \
  --from-beginning --property print.headers=true
```

For the other demos, use `taxi-trips-avro-dlq` or `taxi-trips-protobuf-dlq`.
The values in those topics are binary. Use a decoder for the original format.

If a DLQ write fails, [offsets cannot advance](https://github.com/arthenica/feast-kafka-connect-sink/wiki/Delivery-and-retries).
Inspect the worker logs. Make sure the topic is available and the worker can write to it.
An increase in `RecordsMalformed` alone does not confirm delivery to the DLQ.
