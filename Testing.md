Run unit and integration tests in the [connector repository](https://github.com/arthenica/feast-kafka-connect-sink/tree/development).
To test the packaged plugin with Kafka Connect, use the [examples repository](https://github.com/arthenica/feast-kafka-connect-sink-examples/tree/development).

## 1. Unit and integration tests

Use JDK 21 to run these commands from the connector repository.

| Command | What it runs |
| --- | --- |
| `./gradlew test` | Unit tests. Gradle skips tests with the integration tag. |
| `./gradlew integrationTest` | HTTP tests with WireMock and tests with Kafka and Connect in Docker. |
| `./gradlew test integrationTest` | Both Gradle suites in one command. |

The normal Gradle build omits `integrationTest`. Run it explicitly.
For the full integration suite, start Docker first.
Without Docker, the suite can skip tests that need containers.

## 2. End-to-end tests

Build the [plugin ZIP](https://github.com/arthenica/feast-kafka-connect-sink/wiki/Installation) in the connector repository.
The ZIP in `build/distributions/` includes the runtime dependencies that the JAR in `build/libs/` lacks.

```bash
./gradlew connectPluginZip
```

Once you have the ZIP, the test host only needs Bash, Docker Compose v2 or later, and `unzip`.
The first run downloads images and dependencies. Containers handle compilation and run the tests.
You need no local JDK, Python installation, or running [demo](https://github.com/arthenica/feast-kafka-connect-sink/wiki/Local-demo).

Switch to the `development` branch of the [examples repository](https://github.com/arthenica/feast-kafka-connect-sink-examples/tree/development).
Set `ZIP` to the absolute path of the ZIP you built.

```bash
ZIP=/path/to/feast-kafka-connect-sink-0.1.1.zip
./scripts/test-all.sh "$ZIP"
```

## 3. Run one scenario

Run any command below from the examples repository with the same `ZIP` variable.
The committed offset is the next offset Connect will read.

| Command | What the test checks | Committed offset | Dead-letter queue (DLQ) |
| --- | --- | --- | --- |
| `./scripts/test-json.sh "$ZIP"` | The source ID transform adds the exact Kafka position to each trip, from `taxi-trips:0:0` through `taxi-trips:0:2`. Both Feast stores retain the IDs. | 3 | Empty |
| `./scripts/test-json-null.sh "$ZIP"` | The sink rejects the JSON literal `null` at offset 0. The task stays running and writes the next three trips to both stores. | 4 | Only the `null` record |
| `./scripts/test-avro.sh "$ZIP"` | Schema Registry reports an Avro schema. The sink decodes the trips and preserves the event times encoded as `timestamp-millis`. | 3 | Empty |
| `./scripts/test-protobuf.sh "$ZIP"` | The producer sends generated `TaxiTrip` messages. Schema Registry reports Protobuf and the ISO-8601 event times survive decoding. | 3 | Empty |
| `./scripts/test-dlq-commit.sh "$ZIP"` | Connect must wait for Kafka to acknowledge a rejected record before advancing the source offset. | 1 after delivery | One rejected event |

### What the four feature tests share

Each test creates a three-trip Parquet file in a container and runs the corresponding demo producer.
This skips the public taxi data download. One trip has a missing passenger count, which the producer converts to zero.
The test also checks that zero distance and tip values reach Feast.

The tests reuse the demo connector configurations and Feast image definition.
They keep `online_and_offline` mode and disable retries. A batch size of 500 and a one-day linger time
keep the three trips buffered until `preCommit` flushes the batch.

For each trip, the test checks that the online features are `PRESENT` and match the expected values and event times.
After the online checks pass, a separate process reads the offline Parquet file.
It expects exactly one row per trip ID with the same values and event time.

### Why the JSON null test uses a different converter

The producer sends the four bytes of `null` as a Kafka value. A Kafka tombstone has no value.
`StringConverter` passes the literal to the sink as text.
The test disables the source ID transform because it expects a map, and uses the feature view without a source ID.

The test reads the DLQ record and checks the key `json-null`, the original payload `null`,
and the Connect headers for topic `taxi-trips`, offset 0, and `MalformedRecordException`.

## 4. How the DLQ regression test works

This scenario uses a real Kafka broker, Connect worker, and DLQ topic.
An HTTP stub stands in for Feast. The test needs neither taxi data nor the source ID transform.

1. A batch size of 500 and a one-day linger time keep one valid event buffered until `preCommit`.
2. The stub rejects the `/push` request with HTTP 400.
3. A proxy holds the DLQ producer's write request while passing metadata requests through.
   Offset commits use a separate, direct connection to Kafka.
4. For six seconds, the task must stay running, the DLQ must stay empty, and the source offset must stay below 1.
5. The proxy releases the write. The test waits for committed offset 1 and reads the DLQ.
   It expects exactly one record with the original payload and the `__connect.errors.topic` header.

If the log says `Input offset advanced to 1 before the rejected record was written to the DLQ`,
Connect committed too early and broke the [delivery guarantee](https://github.com/arthenica/feast-kafka-connect-sink/wiki/Delivery-and-retries).
The test also fails if the task stops while the write is blocked or if delivery or the commit times out.

## 5. Results and cleanup

Each script prints `[PASS]` or `[FAIL]` and exits with a nonzero status on failure.
Missing prerequisites, startup errors, assertion timeouts, and cleanup errors count as failures.
The suite runs all five scenarios even if one fails and exits with a nonzero status if any fail.

The scripts print the log directory for each run. By default it is under `test-results/`, which Git ignores.
Set `E2E_LOG_DIR` to save the results elsewhere, for example in a CI artifacts directory.
A full run writes `summary.txt` and a subdirectory for each scenario.

| File | Where to look for a failure |
| --- | --- |
| `compose.log` | Image builds, service startup, and container output |
| `test.log` | Assertion failures, task status, and timeouts |
| `offline.log` | Missing, duplicate, or incorrect Parquet rows in the four feature tests |
| `cleanup.log` | Errors removing Compose resources |

Each scenario extracts the ZIP into a temporary build context and uses a separate Compose project and network.
The feature tests also get their own Feast data volume.
The tests publish no host ports and use no host bind mounts, so they can run against a remote Docker daemon.
On exit, the scripts remove the temporary context, containers, project images, networks, and volumes.
They keep the logs.
