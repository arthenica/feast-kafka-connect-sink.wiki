The [sample JSON configuration](https://github.com/arthenica/feast-kafka-connect-sink/blob/main/docs/config/feast-sink-connector.json) writes to both stores and uses a dead-letter queue on a single broker.
Adjust these settings for your cluster.

When you register the connector with the Connect REST API, put the settings in the `config` object.

## 1. Feast destination

| Setting | Type | Default | How to use it |
| --- | --- | --- | --- |
| `feast.url` | string | Required | Use an HTTP or HTTPS base URL that the worker can reach. The connector adds `/push`. |
| `feast.push.source.name` | string | `""` | Default Feast push source for topics without a mapping. |
| `topic.to.push.source.mapping` | string | `""` | Separate `topic:push_source` pairs with commas. An exact topic match overrides the default. |
| `feast.push.mode` | string | `online` | Choose `online`, `offline`, or `online_and_offline`. |

Use the Connect `topics` setting to choose which topics the connector reads.
To choose where each topic goes, set a default push source, a topic mapping, or both.

```properties
topics=taxi-trips,taxi-trips-backfill,driver-stats
feast.push.source.name=taxi_trips_push_source
topic.to.push.source.mapping=driver-stats:driver_stats_push_source
```

Both taxi topics use the default push source. Only `driver-stats` uses the override.
If you omit the default, map every topic you subscribe to.
Otherwise, the connector cannot convert records from unmapped topics.

## 2. Authentication

| Setting | Type | Default | How to use it |
| --- | --- | --- | --- |
| `auth.type` | string | `none` | Use `bearer` to send an authorization header to Feast. |
| `auth.bearer.token` | password | Unset | Required for `bearer`. Supply only the token. The connector adds the `Bearer` prefix. |

Use HTTPS. Configure a secret provider on the worker to supply the token.

## 3. Event fields

| Setting | Type | Default | How to use it |
| --- | --- | --- | --- |
| `event.timestamp.field` | string | `event_timestamp` | The connector validates this field as an ISO 8601 timestamp. It keeps the column name in the request. |
| `entity.key.fields` | list | `[]` | List fields from the record value, such as `driver_id,region_id`. Separate names with commas. Each field must exist and have a non-null value. Strings cannot be empty or contain only whitespace. |

See [Event format](https://github.com/arthenica/feast-kafka-connect-sink/wiki/Event-format) for converter settings and a sample request to Feast.

## 4. Batch size and retries

| Setting | Type | Default | How to use it |
| --- | --- | --- | --- |
| `batch.size` | int | `500` | Maximum rows per request for one push source. Minimum 1. |
| `linger.ms` | long | `1000` | Once the oldest record reaches this age, the task can send a partial batch on its next call. Set to 0 to flush on every `put`. |
| `request.timeout.ms` | int | `30000` | Timeout for each HTTP request to Feast, in milliseconds. Minimum 1. |
| `max.retries` | int | `5` | Number of retries after a temporary push failure. Set to 0 to turn off immediate retries. |
| `retry.backoff.ms` | long | `1000` | Initial retry delay in milliseconds. The connector uses exponential backoff and jitter. Minimum 0. |

See [Delivery and retries](https://github.com/arthenica/feast-kafka-connect-sink/wiki/Delivery-and-retries) for how these settings affect latency and offsets.

## 5. Schema Registry

Use these settings when the sink receives byte arrays.
If you use a Confluent converter, use the [settings for that converter](https://github.com/arthenica/feast-kafka-connect-sink/wiki/Schema-Registry).

| Setting | Type | Default | How to use it |
| --- | --- | --- | --- |
| `schema.registry.url` | string | `""` | Base URL of a Confluent-compatible registry. The connector needs this URL to decode framed bytes. |
| `schema.registry.request.timeout.ms` | int | `10000` | Timeout for each registry request, in milliseconds. Minimum 1. |
| `schema.registry.cache.size` | int | `1000` | Maximum number of schema entries in each cache. Minimum 1. |

## 6. Rejected records

| Setting | Type | Default | How to use it |
| --- | --- | --- | --- |
| `dlq.context.headers.enable` | boolean | `true` | Add `__feast_*` context headers to records that the sink sends to the Connect error reporter. |

Use Kafka Connect's standard `errors.*` settings to enable the [dead-letter queue](https://github.com/arthenica/feast-kafka-connect-sink/wiki/Dead-letter-queue) separately.
