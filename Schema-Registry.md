You can decode Confluent-framed Avro, JSON Schema, and Protobuf records in Kafka Connect or in the sink.
The registry URL setting depends on where you decode the records.

## 1. Decode in Kafka Connect

Install the Confluent converter for your format on every worker.
With this setup, single message transforms can use the decoded record before the sink receives it.

| Format | `value.converter` |
| --- | --- |
| Avro | `io.confluent.connect.avro.AvroConverter` |
| JSON Schema | `io.confluent.connect.json.JsonSchemaConverter` |
| Protobuf | `io.confluent.connect.protobuf.ProtobufConverter` |

For Avro, use these settings on the worker or connector.

```properties
value.converter=io.confluent.connect.avro.AvroConverter
value.converter.schema.registry.url=http://schema-registry:8081
```

Leave `schema.registry.url` unset in the sink.
The converter looks up the schema and sends the sink a Connect value such as a `Struct`.
Connect handles converter errors before the record reaches the task.

## 2. Decode in the sink

Use Kafka's built-in byte array converter.
The sink then looks up the schema, as in the [Avro and Protobuf demos](https://github.com/arthenica/feast-kafka-connect-sink/wiki/Local-demo).

```properties
value.converter=org.apache.kafka.connect.converters.ByteArrayConverter
schema.registry.url=http://schema-registry:8081
schema.registry.request.timeout.ms=10000
schema.registry.cache.size=1000
```

The value must start with a zero magic byte and a four-byte, big-endian schema ID.
Connect runs transforms while the value is still a byte array.
The sink caches schemas by ID. It uses the registered type to decode the remaining bytes.

| Format | How the sink reads the payload |
| --- | --- |
| Avro | Uses the writer schema. Converts logical `timestamp-millis` and `timestamp-micros` values to ISO 8601 strings. |
| JSON Schema | Reads a UTF-8 JSON object. The decoder does not fully validate the object against the JSON Schema. |
| Protobuf | Reads the Confluent message indexes. Uses the registered descriptor and referenced schemas to decode the selected message. |

For unframed JSON, use [JsonConverter](https://github.com/arthenica/feast-kafka-connect-sink/wiki/Event-format).

## 3. Schema lookup errors

The sink treats an unknown schema ID or malformed payload as a record error.
Inspect the [dead-letter queue](https://github.com/arthenica/feast-kafka-connect-sink/wiki/Dead-letter-queue). Make sure the producer and sink use the same registry.

If a request times out, fails with an I/O error, or returns HTTP 5xx, the task raises `RetriableException`.
Connect can then retry. Make sure the worker can reach the registry.
`max.retries` applies only to Feast pushes.
