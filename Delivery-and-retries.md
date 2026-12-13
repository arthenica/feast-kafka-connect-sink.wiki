The sink delivers each valid event at least once.
A worker can lose its connection after Feast accepts a request.
It can also restart before it commits an offset.
In either case, the worker can replay the event.

## 1. When the task sends a batch

Each task buffers records by push source in the order they arrive.
Topics that share a push source can also share a batch.

- At the end of `put`, the task sends full batches.
  Each request stays within `batch.size`, even if Connect returns more records in one poll.
- On each call to `put`, the task checks the age of the oldest record, even after an empty poll.
  Once that record reaches `linger.ms`, the task can send a partial batch.
  A quiet topic can wait longer because the task has no background timer.
- Before a commit, `preCommit` flushes all remaining batches, whatever their size or age.

For example, suppose `batch.size=500` and one poll returns 1,200 events for one source.
The task can send two requests of 500 rows each and keep 200 rows for the next flush.

## 2. How the task handles each result

| Result | What the task does |
| --- | --- |
| HTTP 2xx | Counts the batch as delivered. |
| HTTP 429, HTTP 5xx, timeout, or I/O error | Retries the request with exponential backoff and jitter. |
| Other HTTP responses, including 400, 401, 403, and 422 | Sends every record in the rejected batch to the Connect error reporter. |
| Invalid record or missing topic mapping | Reports the record before it enters a batch. |

`max.retries` counts retries after the first request.
By default, the client makes up to six attempts in total.
The first retry delay is `retry.backoff.ms` plus random jitter.
The base delay doubles with each retry.

If all retries fail, the task returns the failed batch and any unsent batches to the front of their buffers.
On the next `put`, the task tries again before it accepts more records.
If the push still fails, the task raises `RetriableException` so Connect can pause and retry.
The sink handles [schema lookup errors](https://github.com/arthenica/feast-kafka-connect-sink/wiki/Schema-Registry) separately.

## 3. When offsets can advance

1. In `preCommit`, the task flushes all buffered rows.
   A temporary push failure stops the commit.
2. The task waits for all pending reports to the [dead-letter queue](https://github.com/arthenica/feast-kafka-connect-sink/wiki/Dead-letter-queue).
   This includes reports for batches that Feast rejects during the flush.
3. The task returns offsets to Connect only if both steps succeed.
   Failed or cancelled reports stay pending and block the commit.

The task needs an error reporter for this protection.
Without one, the sink logs each rejection and drops the record.
The [DLQ commit test](https://github.com/arthenica/feast-kafka-connect-sink/wiki/Testing) covers a rejection during `preCommit`.

## 4. How to handle replays

An online push updates the stored features for an entity.
An offline push can create duplicate rows.
If the entity and event timestamp uniquely identify an event, use that pair to remove duplicates downstream.
Otherwise, keep a stable event ID.

The [JSON demo](https://github.com/arthenica/feast-kafka-connect-sink/wiki/Local-demo) shows how to record the Kafka source position.
