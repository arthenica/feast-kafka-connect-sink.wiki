The demo replays NYC taxi trips through a local Kafka broker and Connect worker.
You can then read a trip from Feast. Choose JSON, Avro, or Protobuf.

For an automated test with a small local dataset, see [Testing](https://github.com/arthenica/feast-kafka-connect-sink/wiki/Testing).

## 1. Prepare the plugin

You need Docker Compose v2, `unzip`, `curl`, and Python 3.
The JSON demo also needs JDK 21 to build its transform.
The producers download public taxi data.

1. Build the [plugin ZIP](https://github.com/arthenica/feast-kafka-connect-sink/wiki/Installation) in the connector repository.
2. Switch to the [examples repository](https://github.com/arthenica/feast-kafka-connect-sink-examples/tree/development) for the remaining commands.
3. Replace the sample path with the path to your ZIP.
4. Extract the ZIP. Keep only one version of the sink in `plugin/`.

```bash
unzip /path/to/feast-kafka-connect-sink-0.1.1.zip -d plugin/
```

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
The JSON demo registers a separate single message transform (SMT).
It adds `<topic>:<partition>:<offset>` to each decoded object.

```properties
transforms=addSourceId
transforms.addSourceId.type=com.arthenica.kafka.connect.smt.KafkaSourceId$Value
transforms.addSourceId.field.name=kafka_source_id
```

The demo uses `taxi_trips_with_source_id_push_source` and the
`taxi_trip_features_with_source_id` view.
The example in the [connector README](https://github.com/arthenica/feast-kafka-connect-sink) uses the plain push source and needs no SMT.

## 3. Avro

```bash
docker compose --profile avro up --build --wait kafka feast connect schema-registry
./scripts/register-connector.sh avro
docker compose --profile avro run --build --rm avro-producer
./scripts/get-online-features.sh yellow_avro_2024_02_000000
```

The producer sends records to `taxi-trips-avro`.
Each record has a logical `timestamp-millis` field.
Look for non-null feature values in the response.

## 4. Protobuf

```bash
docker compose --profile protobuf up --build --wait kafka feast connect schema-registry
./scripts/register-connector.sh protobuf
docker compose --profile protobuf run --build --rm protobuf-producer
./scripts/get-online-features.sh yellow_protobuf_2024_03_000000
```

The producer sends `TaxiTrip` messages to `taxi-trips-protobuf`.
Look for the fare and pickup location in the response.

Both binary demos [decode records in the sink with Schema Registry](https://github.com/arthenica/feast-kafka-connect-sink/wiki/Schema-Registry).
They write to `taxi_trips_push_source` for the `taxi_trip_features` view.
They skip the JSON transform because Connect runs transforms while the value is still a byte array.

## 5. Stop the demo

Only add `-v` if you also want to remove the demo's Docker volumes.

```bash
docker compose --profile replay --profile avro --profile protobuf down
```
