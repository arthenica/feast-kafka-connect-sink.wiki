Run the unit and integration tests with Gradle.
The [examples repository](https://github.com/arthenica/feast-kafka-connect-sink-examples/tree/development) has end-to-end tests for the packaged plugin.

## 1. Unit and integration tests

Use JDK 21 to run these commands from the [connector repository](https://github.com/arthenica/feast-kafka-connect-sink/tree/development).

| Command | What it runs |
| --- | --- |
| `./gradlew test` | Unit tests. Gradle skips tests with the integration tag. |
| `./gradlew integrationTest` | HTTP tests with WireMock and tests with Kafka and Connect in Docker. |
| `./gradlew test integrationTest` | Both Gradle suites in one command. |

The normal Gradle build omits `integrationTest`. Run it explicitly.
For the full integration suite, start Docker first.
Without Docker, the suite can skip tests that need containers.

## 2. End-to-end tests

You need Bash, Docker Compose, and `unzip`.
The first run downloads images and dependencies.
The tests create their own data in containers. They need no running demo.

Build the ZIP in the connector repository.
The JAR in `build/libs/` lacks the runtime dependencies that the worker needs.

```bash
./gradlew connectPluginZip
```

Switch to the `development` branch of the [examples repository](https://github.com/arthenica/feast-kafka-connect-sink-examples/tree/development).
Set `ZIP` to the absolute path of the ZIP you built.

```bash
ZIP=/path/to/feast-kafka-connect-sink-0.1.1.zip
./scripts/test-all.sh "$ZIP"
```

Each scenario prints `[PASS]` or `[FAIL]`.
If a scenario fails, its script returns a nonzero exit code.
The suite runs the remaining scenarios and prints a summary.
If any scenario fails, the suite also returns a nonzero exit code.

The logs and `summary.txt` are in `test-results/`.
To save them elsewhere, set `E2E_LOG_DIR`.

## 3. Run one scenario

Run the script from the examples repository with the same `ZIP` variable.
Each scenario uses a new Compose project and publishes no host ports.
It cleans up when it exits.

| Command | What it checks |
| --- | --- |
| `./scripts/test-json.sh "$ZIP"` | Online and offline features, event times, Kafka source positions, committed offsets, and an empty DLQ. |
| `./scripts/test-json-null.sh "$ZIP"` | The JSON literal `null` at offset 0 reaches the DLQ. Three valid trips still reach Feast. Connect commits offset 4. |
| `./scripts/test-avro.sh "$ZIP"` | The registered Avro schema, logical timestamps, both stores, offsets, and an empty DLQ. |
| `./scripts/test-protobuf.sh "$ZIP"` | The registered Protobuf message, timestamps, both stores, offsets, and an empty DLQ. |
| `./scripts/test-dlq-commit.sh "$ZIP"` | A rejected record reaches the DLQ before its source offset advances. |

## 4. How the DLQ regression test works

The task keeps one input record in the buffer until `preCommit`.
A stub Feast endpoint then rejects the push with HTTP 400.

The test delays the DLQ write for six seconds.
During that time, offset commits can still reach the broker.
The DLQ must stay empty, and Connect must leave the input offset uncommitted.

The test then releases the write.
It looks for the original record and Connect headers in the DLQ.
Next, it confirms that Connect committed offset 1.
A commit before the DLQ write would break the [delivery guarantee](https://github.com/arthenica/feast-kafka-connect-sink/wiki/Delivery-and-retries).
