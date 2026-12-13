Start with the worker that runs the task.
Use your host and connector name in these commands.

```bash
curl -fsS http://localhost:8083/connector-plugins
curl -fsS http://localhost:8083/connectors/feast-taxi-sink/status
```

Read the `state` and any `trace` for each task.
For the Docker demo, inspect both the Connect and Feast logs.

```bash
docker compose logs --tail=100 connect feast
curl -fsS http://localhost:6566/health
```

## 1. Missing connector or task startup failure

- If Connect cannot find the connector class, look for the [plugin directory](https://github.com/arthenica/feast-kafka-connect-sink/wiki/Installation) on each worker's `plugin.path`.
  Restart the workers after installation.
- If Connect cannot find a dependency, make sure you extracted the entire ZIP and kept `lib/` intact.
- If Connect cannot find `KafkaSourceId$Value`, build the [demo transform](https://github.com/arthenica/feast-kafka-connect-sink/wiki/Local-demo).
  Then rebuild the Connect image.
- For a configuration error, make sure you set `feast.url`. Supply a default push source or topic mappings.
  Bearer authentication also requires a token.

## 2. The task runs but features are missing

1. Compare [RecordsReceived and RecordsPushed](https://github.com/arthenica/feast-kafka-connect-sink/wiki/Monitoring).
   If no records arrive, inspect the topic subscriptions, partitions, and producer destination.
2. If records stay in the buffer, review `batch.size`, `linger.ms`, and the [flush conditions](https://github.com/arthenica/feast-kafka-connect-sink/wiki/Delivery-and-retries).
3. If the sink rejects records, inspect the [DLQ](https://github.com/arthenica/feast-kafka-connect-sink/wiki/Dead-letter-queue).
   Make sure the timestamp includes a UTC offset.
   Look for the entity fields in the record value.
   Make sure the [converter](https://github.com/arthenica/feast-kafka-connect-sink/wiki/Event-format) matches the producer's format.
4. If pushes succeed, make sure `feast.push.mode` includes the store you query.
   The JSON demo uses `taxi_trip_features_with_source_id`.
   The plain JSON example, Avro, and Protobuf use `taxi_trip_features`.

## 3. HTTP errors or stalled offsets

| Symptom | What to check |
| --- | --- |
| Connection refused or 404 | Make sure the worker can reach the URL. In Compose, set `feast.url=http://feast:6566`. The connector adds `/push`. |
| 400 or 422 | Inspect the push source. Compare the column names and types with the Feast feature view. A rejection affects the entire batch. |
| 401 or 403 | Review the [authentication settings](https://github.com/arthenica/feast-kafka-connect-sink/wiki/Configuration) and permission to push. The sink treats these responses as permanent rejections. |
| 429, 5xx, or timeout | Look at Feast capacity, the worker's connection to Feast, and `PushRetries`. A temporary failure can delay commits. |
| Schema lookup failed | Make sure the [registry URL matches the converter](https://github.com/arthenica/feast-kafka-connect-sink/wiki/Schema-Registry). Look for the schema ID in that registry. |
| Offset stays the same after a rejected push | Inspect the DLQ topic, broker, and write permissions. The task waits for pending DLQ reports before it returns offsets. |

If an [end-to-end test](https://github.com/arthenica/feast-kafka-connect-sink/wiki/Testing) fails, open the logs for the first failed scenario under `test-results/`.
Make sure you gave the test the distribution ZIP.
