# Sending events to Kafka, RabbitMQ and others

Every committed operation leaves its events in the PostgreSQL table `outbox_events`, written in the
same transaction. `economy.outbox()` delivers them, and a few consumers can read them directly. If
you want them in a message broker, run one small relay that reads from the outbox and publishes.
The library has no broker integration of its own, and needs none: trades never wait for the relay,
and if the broker is down, events stay in PostgreSQL until it is back.

## A relay

```python
import json, os, time
import trademaster as tm

CONSUMER = "broker-relay"


def relay(economy, publish, stop=lambda: False, idle_seconds=0.5):
    """Forwards events in order. `publish` returns once the broker has stored the whole batch."""
    outbox = economy.outbox()
    outbox.register(CONSUMER)
    while not stop():
        try:
            batch = outbox.poll(CONSUMER, 500)
            if batch:
                publish([
                    (d["event"]["aggregate_id"], d["event"]["outbox_id"], json.dumps(d["event"]))
                    for d in batch
                ])
                outbox.ack(CONSUMER, batch[-1]["cursor"])
                continue
        except Exception as err:  # broker or database unavailable: nothing was acknowledged
            print(f"relay: {err}; trying again")
        time.sleep(idle_seconds)


if __name__ == "__main__":
    relay(tm.PgEconomy.connect(os.environ["DATABASE_URL"]), publish=my_broker_publish)
```

`publish` receives `(key, id, body)` for each event and is the only part that depends on the
broker. The one rule: **acknowledge only after the broker has confirmed the batch**. With Kafka that
means `acks=all` and flushing the producer, with RabbitMQ publisher confirms, with Kinesis checking
`FailedRecordCount`. The same loop works from Node (`await economy.outbox().poll(...)`) and Rust.

## What to rely on

- **At least once.** After a crash between publishing and acknowledging, the batch is sent again.
  Consumers must ignore an `outbox_id` they have already handled.
- **Order.** The outbox delivers in commit order. A broker keeps it only within one partition or
  queue: using `aggregate_id` (the item, trade, listing or account) as the key keeps the events of
  one thing together.
- **One relay at a time.** Two relays with the same consumer id lose nothing but send events twice
  and may publish out of order. Run one replica.
- **Retention.** Events are kept for 14 days by default (`outbox_retention`) and never deleted
  before every registered consumer has acknowledged them. A relay that is gone for good must be
  removed, or the table grows: `trademaster-cli unregister-outbox-consumer broker-relay`.
  `trademaster-cli outbox-consumers` shows how far behind each one is.
- **Delay.** Delivery waits for the oldest writing transaction on the PostgreSQL server.

## Caching

Put any cache you like in front of reads that may be slightly old: auction search results, item
details for display, market prices. Never decide from a cache whether a player can pay or owns an
item. The library checks both itself inside every operation, so there is nothing to look up first.
