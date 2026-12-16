# RelayQueue

A durable HTTP job queue for Python 3.11+ using SQLite and the standard library. Run multiple workers against one local server. Kill a worker mid-job and the next worker can recover its lease.

## Try the crash scenario

Run `python3 relay.py` in one terminal. In another, run `python3 demo.py`. Run `python3 -m unittest -v` for six isolated tests with disposable databases.

```mermaid
stateDiagram-v2
    [*] --> Pending : POST /jobs
    Pending --> Leased : claim when due
    Leased --> Leased : reclaim expired lease
    Leased --> Done : valid success
    Leased --> Pending : failure with backoff
    Leased --> Dead : third failure or timeout
```

## What happens when a worker returns too late?

The demo submits a report, lets worker A's one-second lease expire, and gives worker B a fresh token. A's late completion receives HTTP 409. B finishes successfully. Two workers can execute the same job, but only the current lease can commit its outcome.

| Endpoint | JSON request | Result |
| --- | --- | --- |
| POST /jobs | `{"key":"weekly-42","payload":{"week":42}}` | Stable job ID. Changed payload with the same key returns 409. |
| POST /claim | `{"seconds":30}` | ID, token, payload, attempt and expiry, or null if idle |
| POST /finish | `{"id":1,"token":"…","success":false,"reason":"timeout"}` | pending, dead or done |
| GET /stats | No body | Counts by stored state |

## Design notes

* SQLite's immediate transaction serializes selection and assignment. The test suite races 24 claims against one row and expects exactly one winner.
* Explicit failures retry after one and two seconds. An expired lease is eligible immediately. The third timeout moves to dead on the next claim. Stats do not sweep expired jobs.
* Delivery is at least once within the retry budget. Downstream writes need their own idempotency key, such as a unique report ID. A token cannot undo an external side effect.
* One local host, one writer at a time, persistent wall-clock deadlines. There is no replication, authentication, or retention policy. Keep the server on loopback. Completed keys stay reserved until the database is retired.

## Files

[Queue and HTTP server](relay.py) · [Failure demo](demo.py) · [Tests](test_relay.py)
