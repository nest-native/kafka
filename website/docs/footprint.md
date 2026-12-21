# Footprint

What each Kafka client costs a process, measured the same way: Confluent's
driver (the default), the [Platformatic driver](platformatic-driver.md), and
`kafkajs`, the client `@nestjs/microservices` uses, as the reference point.

## Results

One producer and one consumer in one process, against a single local broker:
connect, sit idle for 15 seconds, then produce 100,000 records of 512 bytes in
batches of 500 to a three-partition topic and consume them all, three
partitions at a time. Each figure is the median of three runs, each in a fresh
process. The Confluent and Platformatic columns go through this package's
drivers; `kafkajs` is used directly.

| | Confluent driver (`@confluentinc/kafka-javascript` 1.11.1) | Platformatic driver (`@platformatic/kafka` 2.23.0) | `kafkajs` 2.2.4 |
|---|---:|---:|---:|
| Installed size, with dependencies | 37.5 MB | 10.4 MB | 0.7 MB |
| Load time | 16 ms | 44 ms | 28 ms |
| Resident memory, idle | 60 MB | 74 MB | 69 MB |
| OS threads, idle | 20 | 12 | 12 |
| Resident memory, peak under load | 195 MB | 232 MB | 184 MB |
| OS threads, peak under load | 20 | 12 | 12 |
| Produce and consume 100,000 records | 1,786 ms | 552 ms | 804 ms |
| CPU time for that | 1,009 ms | 578 ms | 878 ms |

Measured on 2026-12-21: Node.js 24.22.1, macOS on Apple silicon (arm64, 10
cores), Kafka 3.8.1 in Docker (`npm run infra:up`). The three runs of each
client were within 10% of the median on the memory and thread rows; on the
time rows, one run in three was up to 30% slower than the median.

## Reading It

- **Threads.** A bare Node.js process runs 7 threads, and 12 once it has
  resolved a hostname, because that starts libuv's four worker threads. The
  JavaScript clients add none: everything they do runs on the event loop.
  Confluent's client adds `librdkafka`'s own threads, 8 here. `librdkafka` runs
  threads per client instance and per broker it talks to, so the count grows
  with the cluster and with the consumers an application starts (this package
  starts one per consumer group, plus a producer and, for the health indicator,
  an admin client).
- **Memory.** At idle the three are within 15 MB of each other, Confluent's
  lowest. Under this load the Platformatic driver peaked highest, about 40 MB
  above Confluent's and 50 MB above `kafkajs`.
- **Install.** Confluent's client ships a `librdkafka` binary (or builds one).
  The Platformatic figure includes two optional dependencies npm installs by
  default: `protobufjs`, for its Confluent schema registry support, and a prebuilt CRC32C
  binary from `@node-rs/crc32`, which the client uses when it loads and replaces
  with a WebAssembly version when it does not. Neither is a build step.
- **Speed.** These are each client's defaults against one broker on the same
  machine, not a tuned throughput benchmark, and every client can be tuned.
  Treat the timing rows as "no client is a bottleneck at this scale", not as a
  ranking.

None of this decides a choice on its own. Confluent's client is the default
because it is the vendor's, with `librdkafka`'s long record behind it and topic
pattern subscriptions. The Platformatic driver is the one for images that
cannot ship a native addon, and for processes where `librdkafka`'s threads add
up. Both run the whole real-broker suite in CI.

## Reproducing It

The harness is in
[`scripts/footprint/`](https://github.com/nest-native/kafka/tree/main/scripts/footprint).
From a checkout:

```bash
npm ci
npm i --no-save "@confluentinc/kafka-javascript@^1.9"
npm run build
npm run infra:up
npm run footprint
```

It prints the table above and writes every run's raw figures to
`scripts/footprint/results.json`. `FOOTPRINT_RUNS`, `FOOTPRINT_RECORDS`,
`FOOTPRINT_RECORD_BYTES`, `FOOTPRINT_IDLE_MS` and `FOOTPRINT_CLIENTS` change
the workload. Resident memory and threads are sampled from outside the process
every 100 ms with `ps`, because a Node.js process cannot see its native
threads; peak memory also takes the process's own `maxRSS`. Like the rest of
the full-mode tooling, it runs locally only, never in CI.
