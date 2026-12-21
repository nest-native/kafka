# Support Policy

The supported runtime and peer lines, mirroring the project's constitution and
the package's published peer ranges.

## Supported Lines

| Item | Supported |
| --- | --- |
| Node.js | `>=22` (`>=22.12` with NestJS 12 — see the note below the table) |
| NestJS | `^11.0.0 \|\| ^12.0.0` |
| `@confluentinc/kafka-javascript` | `^1.9` (pin the major; it tracks librdkafka), the default driver |
| `@platformatic/kafka` | `^2.23.0`, for `@nest-native/kafka/platformatic` only; Node.js `>=22.22` |
| `@nestjs/outbox` | `^0.1.0 \|\| ^1.0.0`, for `@nest-native/kafka/outbox` only |
| TypeScript | `^6` |
| Validation | `class-validator` and Zod, both app-owned |
| Kafka brokers | tested against KRaft `3.8.1` and `4.3.1` |

Both ends of the NestJS range are tested, not assumed. The default lockfile
keeps the suite on an 11.x in the middle of the range; the `nestjs-compat` CI
matrix installs each end on top of it and runs the unit suite and the sample
matrix. The oldest installable 11 graph we run is `11.0.0`, pinned exactly,
because nothing this package uses was added by a later 11.x; the other leg
floats on `^12.0.0`. See [Quality & CI](quality-and-ci.md) for how each leg
proves it is testing the tree it claims to.

The Node.js floor depends on which end of that range you are on. NestJS 11
runs on any Node.js `>=22`. NestJS 12 is ESM-only; loading it from CommonJS
code (this package, and every sample) goes through Node's `require(esm)`,
which is behind a flag before Node.js 22.12.0, so NestJS 12 needs Node.js
`>=22.12`. `engines` stays `>=22` because the 11 end does not need more;
CI's NestJS 12 leg runs on a current 22.x. `@nestjs/outbox` is ESM-only too, so
the `@nest-native/kafka/outbox` entrypoint needs Node.js `>=22.12` on either
end.

The broker range is tested the same way: the real-broker integration suite
runs once per end, against a single-node KRaft `3.8.1` and `4.3.1`. Kafka 4 is
KRaft-only and removed the old protocol API versions (KIP-896); the Confluent
client negotiates versions with the broker, and the suite, including the
broker-restart case and the `@nestjs/microservices` interop cases, passes
against both. Brokers in between are not run, but nothing in this package
depends on a feature one of them added or removed.

## Peer Dependencies

The published package keeps `"dependencies": {}`. Everything the runtime needs is
a peer, so applications install only the ecosystems they use:

- `@confluentinc/kafka-javascript` is an **optional** peer — it is loaded only when
  you open a real broker connection. Unit tests on `KafkaTestModule` never load it.
- `@platformatic/kafka` is an **optional** peer, loaded only when
  `createPlatformaticDriver` runs. Install it instead of Confluent's client to
  run the transport without a native addon; see
  [Platformatic Driver](platformatic-driver.md). The range starts at `2.23.0`,
  the release the driver was written and tested against. The real-broker suite
  runs on it in CI against both broker versions. It is ESM-only and its own
  `engines` floor is Node.js `22.22`.
- `class-validator` (`^0.14.0 || ^0.15.0`) and Zod (`^3.0.0 || ^4.0.0`) are
  **optional** peers — install whichever validator your app uses, or neither.
- `@nestjs/outbox` is an **optional** peer, imported only by the
  `@nest-native/kafka/outbox` entrypoint: the package root never loads it. The
  range is `^0.1.0 || ^1.0.0`: the `OutboxTransport` contract the transport
  implements, `publish(message, {signal})`, is the same in every release from
  `0.1.0` to `1.0.0`. The default record matches the official
  `ClientProxyTransport`'s from `0.1.3`, the release that made that one a Kafka
  record under the message's key and headers. Both ends are tested: the default
  install runs the suite on the latest `0.1.x`, and the `outbox-latest-major` CI
  job installs `^1.0.0` and runs the suite, the build and sample 08 against it.
- `@nestjs/common`, `@nestjs/core`, `@nestjs/microservices`, `reflect-metadata`,
  and `rxjs` are required peers.

This keeps the supply chain lean and the install matrix under the host
application's control. See [Quality and CI](quality-and-ci.md) for how the empty
runtime-dependency contract is enforced.

## librdkafka Note

`@confluentinc/kafka-javascript` ships a native `librdkafka` binding. Alpine,
Windows, and ARM64 each have their own install considerations. Because the client
is an optional peer, you only take on that install when you actually connect to a
broker — local development and the test suite run entirely on the in-memory
broker. Where that install is the problem, the
[Platformatic driver](platformatic-driver.md) runs the same transport on a
client with no native addon.

## Upgrade Contract

The Confluent client tracks librdkafka, so the package pins to a major
(`^1.9`) and documents behavioral deltas on upgrade. Treat a Confluent major bump
as a coordinated change.
