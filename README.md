# Kafka-Cli

**Author:** [Manoj Madhavan](https://github.com/manoj1madhavan)

Runnable shell samples for the Apache Kafka 4.x command-line tools: managing topics, producing and consuming messages, keys and headers, consumer groups, resetting offsets, topic settings, compaction and speed tests. Each sample is a short script with comments that you can read, run and change.

The broker is a single-node Kafka 4.4 in KRaft mode (no ZooKeeper), running in Docker. You don't need to install Kafka on your machine.

## Requirements

- Docker with Docker Compose
- Bash (macOS or Linux)
- Port `9092` free on `localhost`

## Installation

1. Start Kafka:

   ```bash
   docker compose up -d
   ```

   This starts a container named `kafka` on `localhost:9092`. The [Kafka-101](https://github.com/manoj1madhavan/Kafka-101) project starts an identical broker (same container name and port), so if that one is already running, skip this step. The samples work with either.

2. Check that the broker answers:

   ```bash
   ./kafka topics --list
   ```

   A list of topics (possibly empty) means it's ready. If you get `No such container: kafka`, see [Troubleshooting](#troubleshooting).

## Usage

### The `./kafka` wrapper

The Kafka tools live inside the container. `./kafka` runs them from your machine and adds `--bootstrap-server localhost:9092` for you. Give it the tool name without the `kafka-` prefix and the `.sh` suffix:

| You type | It runs inside the container |
|---|---|
| `./kafka topics --list` | `kafka-topics.sh --bootstrap-server localhost:9092 --list` |
| `./kafka console-producer --topic t` | `kafka-console-producer.sh --bootstrap-server localhost:9092 --topic t` |
| `./kafka consumer-groups --list` | `kafka-consumer-groups.sh --bootstrap-server localhost:9092 --list` |

Input from your machine is passed through, so you can send a file:

```bash
./kafka console-producer --topic my-topic < data/orders.txt
```

### Run the samples

Run them in order, because later samples read topics and groups made by earlier ones. Each one can be run again safely. All sample topics start with `s-`, so they don't touch your own topics.

```bash
./samples/01-topics.sh
```

| Script | What it shows |
|---|---|
| `samples/01-topics.sh` | Create topics (with settings), list, describe, add partitions, health checks |
| `samples/02-produce-consume.sh` | Send from input, stop after N messages or a timeout, show partition, offset and timestamp, read one partition from an offset |
| `samples/03-keys-partitions.sh` | Keyed messages, how a key picks the partition, order per key, `get-offsets` |
| `samples/04-headers.sh` | Message headers (metadata such as trace ids) |
| `samples/05-consumer-groups.sh` | Saved offsets, independent groups, lag, group members |
| `samples/06-offset-reset.sh` | Dry run, earliest, latest, shift-by, to an offset, to a date and time, delete a group |
| `samples/07-topic-configs.sh` | Change and remove topic settings, compacted topics, tombstones, `delete-records` |
| `samples/08-perf-test.sh` | Producer and consumer speed test |
| `samples/99-cleanup.sh` | Delete all `s-` topics and the sample groups |
| `samples/run-all.sh` | Run 01–08, stop at the first failure, then clean up |

### Try it by hand

Open two terminals in this folder.

Terminal 1, the consumer (waits for messages; Ctrl+C to stop):

```bash
./kafka console-consumer --topic s-basics --from-beginning --formatter-property print.key=true
```

Terminal 2, the producer (type `key:value` and press Enter; Ctrl+C to stop):

```bash
./kafka console-producer --topic s-basics --reader-property parse.key=true --reader-property key.separator=:
```

Run `./samples/01-topics.sh` first so that `s-basics` exists. The Kafka-101 broker turns off automatic topic creation, so there, a topic that doesn't exist gives an error.

### Input file formats

| File | Format | Used by |
|---|---|---|
| `data/orders.txt` | `key:value`, one message per line | `03` |
| `data/events-with-headers.txt` | `h1:v1,h2:v2<TAB>key<TAB>value` | `04` |
| `data/delete-records.json` | Topic, partition, and the offset to delete up to | `07` |

## Options cheat sheet

Each sample script explains its options in comments right above the command that uses them. This section collects them in one place.

### Concepts

| Term | Meaning |
|---|---|
| Topic | A named stream of messages |
| Partition | A slice of a topic: an ordered log. Order is kept only inside one partition. In a group, each partition is read by one consumer, so partitions limit how many consumers can work at once |
| Replica | A copy of a partition on a broker. One is the leader (serves reads and writes), the others follow it |
| ISR | In-sync replicas: copies that are fully caught up with the leader |
| Offset | A message's position in its partition: 0, 1, 2, … |
| Key | Optional message id. Same key → same partition → read in order |
| Consumer group | Consumers that share a topic's partitions and save their position together |
| Lag | Messages written but not yet read by a group |

### `topics` (sample 01)

| Option | Meaning |
|---|---|
| `--create --topic T` | Create topic `T` |
| `--partitions N` | Number of partitions. Can only grow later |
| `--replication-factor N` | Copies of each partition. Must be ≤ brokers (1 here, usually 3 in production) |
| `--config k=v` | Topic setting, e.g. `retention.ms`, `cleanup.policy`, `min.insync.replicas` |
| `--if-not-exists` | No error if `T` already exists |
| `--list [--exclude-internal]` | Topic names, optionally without Kafka's own topics |
| `--describe [--topic T]` | Partitions with leader, replicas and ISR |
| `--alter --partitions N` | Add partitions (moves keys to new partitions) |
| `--under-replicated-partitions` | Partitions whose ISR is short of a full set of replicas |
| `--unavailable-partitions` | Partitions with no leader |
| `--delete --topic T` | Delete `T` |

### `console-producer` (samples 02–04)

| Option | Meaning |
|---|---|
| `--topic T` | Topic to write to. Each input line is one message |
| `--reader-property parse.key=true` | Line contains a key, then the value |
| `--reader-property key.separator=:` | Text between key and value (default TAB) |
| `--reader-property parse.headers=true` | Line starts with headers `h1:v1,h2:v2<TAB>` |
| `--reader-property null.marker=X` | Send fields equal to `X` as null (used for tombstones) |
| `--command-property acks=all` | Wait until all in-sync replicas have the message. `1` = leader only, `0` = don't wait |
| `--command-property linger.ms=N` | Wait up to N ms to batch messages together |
| `--compression-codec C` | `none`, `gzip`, `snappy`, `lz4`, `zstd` |

### `console-consumer` (samples 02–05)

| Option | Meaning |
|---|---|
| `--topic T` | Topic to read |
| `--from-beginning` | Start at the oldest message. With `--group`, only if the group has no saved position |
| `--group G` | Join group `G` and save the position as you read |
| `--partition N --offset O` | Read only partition N from offset O (`earliest`, `latest` or a number) |
| `--max-messages N` | Stop after N messages |
| `--timeout-ms N` | Stop after N ms with no messages (exits non-zero) |
| `--formatter-property print.key=true` | Also print: `print.partition`, `print.offset`, `print.timestamp`, `print.headers` |
| `--formatter-property key.separator=S` | Text between printed fields |

### `consumer-groups` (samples 05–06)

| Option | Meaning |
|---|---|
| `--list` | All groups |
| `--describe --group G` | Per partition: CURRENT-OFFSET, LOG-END-OFFSET, LAG, owner |
| `--describe --group G --members` / `--state` | Running members / group state |
| `--reset-offsets` | Move the saved position. Group must have no running consumers |
| scope: `--topic T`, `--topic T:0,2`, `--all-topics` | Which partitions to move |
| target: `--to-earliest`, `--to-latest`, `--shift-by ±N`, `--to-offset N`, `--to-datetime 2026-01-01T00:00:00.000`, `--by-duration PT1H` | Where to move them |
| mode: `--dry-run` (default) / `--execute` | Preview or apply |
| `--delete --group G` | Remove the group |

### `configs`, `get-offsets`, `delete-records` (samples 03, 07)

| Option | Meaning |
|---|---|
| `configs --entity-type topics --entity-name T --describe` | Settings overridden on `T` (`--all` adds defaults) |
| `configs ... --alter --add-config k=v,k2=v2` | Set settings |
| `configs ... --alter --delete-config k` | Back to the broker default |
| `get-offsets --topic T [--time earliest\|latest\|<ms>]` | `topic:partition:offset` per partition |
| `delete-records --offset-json-file F` | Delete messages before the offsets in `F` |

### Perf tools (sample 08)

| Option | Meaning |
|---|---|
| `producer-perf-test --num-records N --record-size B` | Send N messages of B bytes |
| `--throughput N` | Max messages per second (`-1` = no limit) |
| `--command-property k=v ...` | Producer settings to compare, e.g. `acks`, `linger.ms`, `batch.size` |
| `consumer-perf-test --num-records N --timeout MS` | Read N messages, give up after MS ms of silence |

## Configuration

| Setting | Default | How to change it |
|---|---|---|
| Container name | `kafka` | `KAFKA_CONTAINER=my-kafka ./kafka topics --list` |
| Bootstrap server | `localhost:9092` (inside the container) | Edit the `exec` line in `kafka` |
| Kafka version | `apache/kafka:4.4.0` | `image:` in `docker-compose.yml` |
| Host port | `9092` | `ports:` in `docker-compose.yml` |

To point the samples at another broker container, export the variable once:

```bash
export KAFKA_CONTAINER=my-kafka
```

## Testing

Run every sample end to end against the running broker:

```bash
./samples/run-all.sh
```

It prints `All samples passed.` on success. If a sample fails, it stops, names the script and the log file in `/tmp/kafka-cli-<script>.log`, and deletes the sample topics either way. Running it twice in a row should also pass, which shows that the samples can be re-run.

Afterwards, only your own topics should be left:

```bash
./kafka topics --list
```

## Kafka 4.x CLI notes

- `--property` is deprecated. Use `--reader-property` for the producer and `--formatter-property` for the consumer.
- `producer-perf-test`: `--producer-props` is now `--command-property`. `consumer-perf-test`: `--messages` is now `--num-records`.
- `console-consumer --timeout-ms` ends with `TimeoutException` and a non-zero exit code. That's expected, which is why the scripts add `|| true`.
- Messages without a key go to one partition per batch (the "sticky partitioner"), so don't expect them to be spread evenly.
- You can add partitions to a topic but never remove them. Adding them changes which partition each key goes to.
- Compaction runs in the background, so old values of a key stay readable for a while after a newer value or a tombstone arrives.

## Troubleshooting

| Problem | Fix |
|---|---|
| `No such container: kafka` | Run `docker compose up -d`, or set `KAFKA_CONTAINER` to your container's name (`docker ps`) |
| `port is already allocated` | Another broker is using 9092. Reuse it (same container name) or stop it with `docker compose down` in its folder |
| `UnknownTopicOrPartitionException` | Run `./samples/01-topics.sh` first. The Kafka-101 broker doesn't create topics automatically |
| A consumer prints nothing | Without `--from-beginning`, it only shows new messages. With `--group`, it continues from the group's saved offset (see `06-offset-reset.sh`) |
| `--reset-offsets` fails | Stop every consumer in that group first |

## Stop Kafka

```bash
docker compose down
```

This also deletes all messages, because the broker keeps its data inside the container.
