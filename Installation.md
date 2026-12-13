Install the connector on every Kafka Connect worker that can run its tasks.
Each worker needs Java 21, Kafka Connect 4.x, and access to a Feast Feature Server.
The plugin compiles against the Kafka Connect 4.3 API.

## 1. Build the plugin ZIP

Use JDK 21 to run the Gradle wrapper from the [connector repository](https://github.com/arthenica/feast-kafka-connect-sink).

```bash
./gradlew connectPluginZip
```

The ZIP in `build/distributions/` contains a directory named for the plugin and its version.
Keep the files together so Connect can load the connector and its dependencies.

```text
feast-kafka-connect-sink-<version>/
├── README.md
└── lib/
    ├── feast-kafka-connect-sink-<version>.jar
    ├── kotlin-stdlib-*.jar
    ├── jackson-*.jar
    ├── avro-*.jar
    ├── protobuf-java-*.jar
    └── ...other runtime dependencies
```

The JAR in `build/libs/` contains only the connector.
Use the ZIP to install the plugin and run the [end-to-end tests](https://github.com/arthenica/feast-kafka-connect-sink/wiki/Testing).

## 2. Install the plugin on each worker

1. Choose a directory on the worker's `plugin.path`, such as `/opt/connect-plugins`.
   If you add a directory, keep the existing paths.
2. Extract the ZIP into that directory on each worker.
   Keep only the connector version you want to run in that path.
3. Restart the workers.
4. Query the Connect REST API on each worker.

```bash
curl -fsS http://localhost:8083/connector-plugins
```

Look for `com.arthenica.kafka.feastconnect.sink.connector.FeastSinkConnector` with type `sink`.
If the class is missing, [check how Connect finds plugins](https://github.com/arthenica/feast-kafka-connect-sink/wiki/Troubleshooting).

## 3. Connect to Feast

Apply the Feast definitions for the entity, push source, and feature view.
Use a base URL that the worker can reach.

In the demo, the worker uses `http://feast:6566`.
A client on the host uses `http://localhost:6566`.

## 4. Register a connector

The [sample JSON configuration](https://github.com/arthenica/feast-kafka-connect-sink/blob/main/docs/config/feast-sink-connector.json) writes to both stores.
It uses a [dead-letter queue](https://github.com/arthenica/feast-kafka-connect-sink/wiki/Dead-letter-queue) on a single broker.

1. Save a copy of the sample as `feast-sink-connector.json`.
2. Set the REST address for your cluster.
3. Adjust [routing, push mode, and authentication](https://github.com/arthenica/feast-kafka-connect-sink/wiki/Configuration).
4. For Avro, JSON Schema, or Protobuf, choose a [Schema Registry converter](https://github.com/arthenica/feast-kafka-connect-sink/wiki/Schema-Registry).

If you changed the connector name, use the new name in the status URL.

```bash
curl -fsS -X POST http://localhost:8083/connectors \
  -H 'Content-Type: application/json' --data-binary @feast-sink-connector.json
curl -fsS http://localhost:8083/connectors/feast-taxi-sink/status
```

Before you send a [test event](https://github.com/arthenica/feast-kafka-connect-sink/wiki/Event-format), make sure the connector and every task report `RUNNING`.
