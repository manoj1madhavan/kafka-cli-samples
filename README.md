# Kafka CLI samples

Runnable Kafka CLI examples for a single-node Kafka 4.4 broker (KRaft mode, no ZooKeeper) in Docker.

## Setup

```bash
docker compose up -d        # or reuse an existing container named "kafka"
```

`./kafka` wraps `docker exec` so every tool runs from the host and gets `--bootstrap-server localhost:9092` automatically:

```bash
./kafka topics --list                    # = kafka-topics.sh --bootstrap-server localhost:9092 --list
./kafka console-producer --topic t < file.txt   # stdin is passed through
```

Use another container with `KAFKA_CONTAINER=my-kafka ./kafka ...`.

## Samples

Run them in order; each is self-contained and repeatable. All topics use the `s-` prefix.

| Script | Covers |
|---|---|
| `samples/01-topics.sh` | create (with config), list, describe, add partitions, health checks |
| `samples/02-produce-consume.sh` | pipe input, `--max-messages`, `--timeout-ms`, print partition/offset/timestamp, read one partition from an offset |
| `samples/03-keys-partitions.sh` | keyed messages from `data/orders.txt`, per-key ordering, `get-offsets` |
| `samples/04-headers.sh` | message headers (`data/events-with-headers.txt`) |
| `samples/05-consumer-groups.sh` | committed offsets, independent groups, lag, members |
| `samples/06-offset-reset.sh` | dry run, earliest/latest, shift-by, to-offset, to-datetime, delete group |
| `samples/07-topic-configs.sh` | alter/delete configs, compacted topic, tombstones, `delete-records` |
| `samples/08-perf-test.sh` | producer/consumer throughput benchmark |
| `samples/99-cleanup.sh` | delete all `s-` topics and sample groups |

## Kafka 4.x CLI notes

- `--property` is deprecated. Use `--reader-property` for the producer and `--formatter-property` for the consumer.
- `producer-perf-test`: `--producer-props` became `--command-property`. `consumer-perf-test`: `--messages` became `--num-records`.
- `console-consumer --timeout-ms` exits with a `TimeoutException` and a non-zero code. That's expected, which is why the scripts add `|| true`.
- Messages without a key all go to one partition per batch (sticky partitioner), so don't expect them to be spread evenly.
- Partition count can only grow. Growing it changes which partition each key maps to.
- Input formats:
  - key: `key:value` (with `key.separator=:`)
  - headers: `h1:v1,h2:v2<TAB>key<TAB>value`
