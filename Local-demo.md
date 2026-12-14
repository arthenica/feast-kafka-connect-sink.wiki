The demo replays NYC taxi trips through a local Kafka broker and Connect worker.
You can then read a trip from Feast. Choose JSON, Avro, or Protobuf.

For an automated test with a small local dataset, see [Testing](https://github.com/arthenica/feast-kafka-connect-sink/wiki/Testing).

## 1. Prepare the plugin

You need Bash, Docker Compose v2 or later, `unzip`, `curl`, and Python 3.
The JSON demo also needs JDK 21 to build its transform.
The producers download public taxi data.

1. Build the [plugin ZIP](https://github.com/arthenica/feast-kafka-connect-sink/wiki/Installation) in the connector repository.
2. Switch to the [examples repository](https://github.com/arthenica/feast-kafka-connect-sink-examples/tree/development) for the remaining commands.
3. Replace the sample path with the path to your ZIP.
4. Extract the ZIP. Keep only one version of the sink in `plugin/`.

```bash
unzip /path/to/feast-kafka-connect-sink-0.1.1.zip -d plugin/
```

The Compose stack runs one Kafka broker, a Connect worker, and a Feast server.
The worker reaches Feast at `http://feast:6566`. From the host, use `http://localhost:6566`.
Feast stores online features in SQLite and offline features in separate Parquet files for the two push sources.

With `--wait`, Docker Compose waits until the services are healthy.
After each replay, wait for the sink to flush the batch before you read the features.

## 2. JSON with Kafka source positions

```bash
./scripts/build-kafka-source-id-smt.sh
docker compose up --build --wait kafka feast connect
./scripts/register-connector.sh json
curl -fsS http://localhost:8083/connectors/feast-taxi-sink/status
docker compose --profile replay run --build --rm producer
./scripts/get-online-features_with_kafka_source_id.sh yellow_2024_01_000000
```

Look for a fare, trip distance, pickup location, and a `kafka_source_id` such as `taxi-trips:0:0`.
The [JSON connector configuration](https://github.com/arthenica/feast-kafka-connect-sink-examples/blob/development/config/feast-sink-connector.json) registers a separate single message transform (SMT).
It adds `<topic>:<partition>:<offset>` to each decoded object.

```properties
transforms=addSourceId
transforms.addSourceId.type=com.arthenica.kafka.connect.smt.KafkaSourceId$Value
transforms.addSourceId.field.name=kafka_source_id
```

The demo uses `taxi_trips_with_source_id_push_source` and the
`taxi_trip_features_with_source_id` view.
The example in the [connector README](https://github.com/arthenica/feast-kafka-connect-sink) uses the plain push source and needs no SMT.

### Rebuild the transform

After changing the transform, rebuild the JAR and recreate the worker.
The Gradle wrapper writes the JAR to the build directory and the script copies it to
`plugin/kafka-source-id-smt/kafka-source-id-smt.jar`.
The Connect image includes the contents of `plugin/`, and the worker loads the plugins at startup.

```bash
./scripts/build-kafka-source-id-smt.sh
docker compose up --build --wait --force-recreate --no-deps connect
```

If you also changed the JSON connector configuration, replace the existing registration once the worker is healthy.

```bash
curl -fsS -X DELETE http://localhost:8083/connectors/feast-taxi-sink
./scripts/register-connector.sh json
```

## 3. Avro

```bash
docker compose --profile avro up --build --wait kafka feast connect schema-registry
./scripts/register-connector.sh avro
docker compose --profile avro run --build --rm avro-producer
./scripts/get-online-features.sh yellow_avro_2024_02_000000
```

The producer sends records to `taxi-trips-avro`.
The sink converts the Avro `timestamp-millis` value in `event_timestamp` to ISO-8601 before pushing to Feast.
Look for non-null feature values in the response.

## 4. Protobuf

```bash
docker compose --profile protobuf up --build --wait kafka feast connect schema-registry
./scripts/register-connector.sh protobuf
docker compose --profile protobuf run --build --rm protobuf-producer
./scripts/get-online-features.sh yellow_protobuf_2024_03_000000
```

The producer sends `TaxiTrip` messages to `taxi-trips-protobuf`.
The producer uses a class generated from `taxi_trip.proto` and sends `event_timestamp` as an ISO-8601 string.
Look for the fare and pickup location in the response.

Both binary demos [decode records in the sink with Schema Registry](https://github.com/arthenica/feast-kafka-connect-sink/wiki/Schema-Registry).
The worker uses `ByteArrayConverter`. The sink looks up the schema at `schema.registry.url` to identify the format.
Both demos write to `taxi_trips_push_source` for the `taxi_trip_features` view.
They skip the JSON transform because Connect runs transforms while the value is still a byte array.

## 5. Configure the replay

By default, each producer replays 5,000 trips at 200 messages per second.
The worker uses `consumer.auto.offset.reset=earliest`, so it reads from the beginning if it has no committed offset.
You can replay trips before or after registering the connector.

| Variable | Default | How to change the replay |
| --- | --- | --- |
| `ROW_LIMIT` | `5000` | Set the maximum number of trips, or use `0` for the whole file. |
| `EMIT_RATE` | `200` | Set the messages per second, or use `0` to remove the rate limit. |
| `PARQUET_URL` | NYC yellow taxi data from January 2024 for JSON, February for Avro, and March for Protobuf | Supply a different Parquet URL with the same columns. |

Set these variables on the producer service in [docker-compose.yml](https://github.com/arthenica/feast-kafka-connect-sink-examples/blob/development/docker-compose.yml)
or pass them to a single run. For example, to replay 100 JSON trips at 10 messages per second, run the following command in place of the producer command in step 2.

```bash
docker compose --profile replay run --build --rm -e ROW_LIMIT=100 -e EMIT_RATE=10 producer
```

If a trip is missing, [inspect the dead-letter queue](https://github.com/arthenica/feast-kafka-connect-sink/wiki/Dead-letter-queue#3-read-the-demo-dlq)
for malformed records and rejected batches.

## 6. Stop the demo

Only add `-v` if you also want to remove the demo's Docker volumes.

```bash
docker compose --profile replay --profile avro --profile protobuf down
```
