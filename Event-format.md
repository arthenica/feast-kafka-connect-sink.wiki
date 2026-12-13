Send one feature row per Kafka record.
The sink reads the entity fields, event time, and features from the record value.
A Kafka key alone cannot supply the fields in `entity.key.fields`.

## 1. Choose a value converter

For plain JSON objects with string keys, use these Connect settings.

```properties
key.converter=org.apache.kafka.connect.storage.StringConverter
value.converter=org.apache.kafka.connect.json.JsonConverter
value.converter.schemas.enable=false
```

The sink accepts any of these values.

- A map
- A string that contains a JSON object, from `StringConverter`
- A Connect `Struct` with a schema
- [Schema Registry-framed bytes](https://github.com/arthenica/feast-kafka-connect-sink/wiki/Schema-Registry)

The sink rejects tombstones, the JSON literal `null`, and top-level arrays.

## 2. Required fields

The sink reads the event time from `event_timestamp` by default.
Use an ISO 8601 string such as `2026-01-01T00:13:42Z` or `2026-01-01T01:13:42+01:00`.
The sink rejects plain JSON numbers that represent epoch milliseconds.

The sink keeps valid timestamp strings as they are.
In a `Struct`, it converts Connect logical `Timestamp` fields to UTC strings.
Use `event.timestamp.field` to choose which field the sink validates.
The field keeps its original name.

Each field in `entity.key.fields` must exist and have a non-null value.
The sink rejects empty strings and strings that contain only whitespace.
Feature names and types must match the Feast definitions.

To inspect rejected rows, configure a [dead-letter queue](https://github.com/arthenica/feast-kafka-connect-sink/wiki/Dead-letter-queue).

## 3. How two events become one Feast request

This example uses `entity.key.fields=trip_id`.
The push source accepts a fare and an optional tip.
Each line represents a separate record on the same topic.

```jsonl
{"trip_id":"trip_001","event_timestamp":"2026-01-01T00:13:42Z","fare_amount":12.5,"tip_amount":1.5}
{"trip_id":"trip_002","event_timestamp":"2026-01-01T00:14:00Z","fare_amount":18.4}
```

If both records share a batch, the sink sends one `POST {feast.url}/push`.
Each array in `df` has one entry per row.
The second trip has no tip field, so the second entry in that column is `null`.

```json
{
  "push_source_name": "taxi_trips_push_source",
  "df": {
    "trip_id": ["trip_001", "trip_002"],
    "event_timestamp": ["2026-01-01T00:13:42Z", "2026-01-01T00:14:00Z"],
    "fare_amount": [12.5, 18.4],
    "tip_amount": [1.5, null]
  },
  "to": "online_and_offline"
}
```

In this example, `feast.push.mode=online_and_offline` selects both stores.
The [default mode](https://github.com/arthenica/feast-kafka-connect-sink/wiki/Configuration) is `online`.
