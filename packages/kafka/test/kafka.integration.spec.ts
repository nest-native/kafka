import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { randomBytes, randomUUID } from 'node:crypto';
import { setTimeout as delay } from 'node:timers/promises';
import { after, before, describe, it } from 'node:test';
import { promisify } from 'node:util';
import {
  ArgumentsHost,
  BadRequestException,
  Catch,
  Controller,
  ExceptionFilter,
  INestMicroservice,
  Injectable,
  Module,
  UseFilters,
} from '@nestjs/common';
import {
  ClientKafka,
  Ctx as NestCtx,
  KafkaContext as NestKafkaContext,
  MessagePattern,
  MicroserviceOptions,
  Payload,
  RpcException,
  Transport,
} from '@nestjs/microservices';
import {
  ClientProxyTransport,
  type InMemoryOutboxStore,
  type NewOutboxMessage,
  Outbox,
  OutboxDeadLetters,
  type OutboxEnvelope,
  type OutboxEvent,
  OutboxEvents,
  OutboxInbox,
  type OutboxMessage,
  OutboxModule,
  OutboxRelay,
  OutboxStorage,
} from '@nestjs/outbox';
import { Test, TestingModule } from '@nestjs/testing';
import { lastValueFrom } from 'rxjs';
import {
  KafkaDriverFactory,
  KafkaMessageHeaders,
  createConfluentDriver,
} from '../driver';
import { createPlatformaticDriver } from '../platformatic';
import { KafkaConsumer } from '../kafka-consumer.decorator';
import { KafkaHandler } from '../kafka-handler.decorator';
import { KafkaCtx, KafkaMessage } from '../kafka-params.decorators';
import { KafkaContext } from '../kafka-context';
import { readDeadLetterHeaders, toDeadLetterMessage } from '../kafka-dead-letter';
import { KafkaModule } from '../kafka.module';
import { KafkaHealthIndicator } from '../kafka-health.indicator';
import { KafkaProducerService } from '../kafka-producer.service';
import {
  KafkaReplyRemoteError,
  KafkaReplyTimeoutError,
} from '../kafka-request-reply.errors';
import { KafkaRequestReplyService } from '../kafka-request-reply.service';
import { KafkaOutboxTransport } from '../outbox';

/**
 * Real-broker integration suite for `@nest-native/kafka`.
 *
 * Unlike every other spec in this directory — which runs against fakes and the
 * in-memory broker so coverage runs anywhere — this suite opens a real
 * connection through {@link createConfluentDriver} and the native
 * `@confluentinc/kafka-javascript` client, or with `KAFKA_DRIVER=platformatic`
 * through {@link createPlatformaticDriver} and `@platformatic/kafka`; CI runs
 * it once per driver. It is therefore **gated on the
 * `KAFKA_BROKERS` environment variable**: when it is unset the whole suite is
 * skipped, so `npm run test:cov` (which loads every `*.spec.ts` in this folder)
 * stays a no-op here and the 100% coverage gate is unaffected. CI's dedicated
 * `integration` job stands up a single-node KRaft Kafka, sets
 * `KAFKA_BROKERS=localhost:9092`, and runs only this file through
 * `npm run test:integration:strict`, which fails if anything here skipped.
 *
 * The file proves the genuinely broker-dependent behaviour the in-memory broker
 * cannot, in two suites. The first covers the transport: a real produce ->
 * consume round-trip, a real transactional commit via
 * {@link KafkaProducerService.transactional}, per-topic-concurrency plus
 * offset-commit durability (a fresh consumer in the same group does not
 * redeliver already-committed messages), redelivery of a batch whose handler
 * failed with `'retry'`, a mid-stream graceful shutdown that commits nothing it
 * did not process, a retry backoff whose delay grows and that pauses only the
 * failing partition, a dead-letter record whose Spring headers survive the
 * round trip, a pattern subscription that picks up a matching topic created
 * while running (refused at bootstrap on the platformatic driver), a health indicator that reports a frozen broker down within
 * its timeout and up once it answers again, and recovery across a broker
 * restart.
 * The second covers request-reply (ADR 0001), and the third the outbox
 * transport (`@nest-native/kafka/outbox`) — see their own headers below. Every
 * topic and group name is unique per run, so repeated CI runs against the same
 * broker never collide.
 */

/** Brokers parsed from `KAFKA_BROKERS`; empty when unset. */
function resolveBrokers(): string[] {
  return (process.env.KAFKA_BROKERS ?? '')
    .split(',')
    .map(broker => broker.trim())
    .filter(broker => broker.length > 0);
}

const execFileAsync = promisify(execFile);

const brokers = resolveBrokers();
const skip = brokers.length === 0;

/**
 * The driver under test: Confluent's by default, `@platformatic/kafka`'s with
 * `KAFKA_DRIVER=platformatic`. Both run every case; where the platformatic
 * driver deliberately does less (topic patterns), its case asserts the
 * refusal instead, so neither run skips anything. The topic admin helpers
 * below stay on Confluent's client either way: they set up the broker, they
 * are not under test.
 */
const driverName = process.env.KAFKA_DRIVER ?? 'confluent';
const DRIVERS: Record<string, KafkaDriverFactory> = {
  confluent: createConfluentDriver,
  platformatic: createPlatformaticDriver,
};
const selectedDriver = DRIVERS[driverName];
if (selectedDriver === undefined) {
  throw new Error(
    `KAFKA_DRIVER must be one of ${Object.keys(DRIVERS).join(', ')}; got "${driverName}".`,
  );
}
const isPlatformatic = driverName === 'platformatic';

/** A short unique suffix so concurrent or repeated runs never collide. */
function unique(prefix: string): string {
  return `${prefix}.${randomUUID().slice(0, 8)}`;
}

/**
 * Minimal slice of the KafkaJS-compatible admin client this suite uses to
 * pre-create topics with an explicit partition count. Modelled locally so the
 * file never imports the optional peer's types at module-evaluation time.
 */
interface AdminClient {
  connect(): Promise<void>;
  disconnect(): Promise<void>;
  createTopics(args: {
    topics: {
      topic: string;
      numPartitions: number;
      configEntries?: { name: string; value: string }[];
    }[];
  }): Promise<unknown>;
  listTopics(): Promise<string[]>;
}

interface ConfluentClient {
  admin(): AdminClient;
}

interface ConfluentModule {
  KafkaJS: {
    Kafka: new (config: unknown) => ConfluentClient;
    ErrorCodes: { ERR__DESTROY_BROKER: number };
  };
}

/**
 * Pre-create a topic with `numPartitions` partitions. Auto-creation only ever
 * yields a single partition, so the per-partition-concurrency test must create
 * the topic explicitly to have partitions to spread across. `config` sets topic
 * configurations (`max.message.bytes`, `cleanup.policy`, ...).
 *
 * Retried only for ERR__DESTROY_BROKER ("Broker handle destroyed without
 * termination"). Once librdkafka learns the broker list from the cluster it
 * retires the connection it bootstrapped through and fails the requests still
 * queued on it. It retries its own metadata requests on that error but not
 * admin requests, so a CreateTopics sent right after connect can lose the race
 * (it failed nest-native/reference-app's live-broker job once, 2026-10-22).
 * Creating a topic that already exists succeeds, so retrying is safe.
 */
async function createTopic(
  topic: string,
  numPartitions: number,
  config: Record<string, string> = {},
): Promise<void> {
  // The peer is installed in the integration job; requiring it here (only when a
  // broker is configured) keeps the package's lazy-load contract intact.
  const { KafkaJS } =
    require('@confluentinc/kafka-javascript') as ConfluentModule;
  const admin = new KafkaJS.Kafka({ kafkaJS: { brokers } }).admin();
  await admin.connect();
  try {
    for (let attempt = 1; ; attempt += 1) {
      try {
        const configEntries = Object.entries(config).map(([name, value]) => ({
          name,
          value,
        }));
        await admin.createTopics({
          topics: [
            configEntries.length > 0
              ? { topic, numPartitions, configEntries }
              : { topic, numPartitions },
          ],
        });
        return;
      } catch (error) {
        const retired = KafkaJS.ErrorCodes.ERR__DESTROY_BROKER;
        if (attempt >= CREATE_TOPIC_ATTEMPTS || !everyErrorHasCode(error, retired)) {
          throw error;
        }
        await delay(250 * attempt);
      }
    }
  } finally {
    await admin.disconnect();
  }
}

const CREATE_TOPIC_ATTEMPTS = 5;

/** True when `error` aggregates per-topic errors that all carry `code`. */
function everyErrorHasCode(error: unknown, code: number): boolean {
  const errors = (error as { errors?: unknown } | null)?.errors;
  return (
    Array.isArray(errors) &&
    errors.length > 0 &&
    errors.every((item) => (item as { code?: unknown } | null)?.code === code)
  );
}

interface ReceivedMessage {
  value: string;
  partition: number;
  offset?: string;
}

/**
 * A sink the integration consumers record into. Shared through DI so the test
 * body can assert on exactly what reached the handler.
 */
@Injectable()
class MessageSink {
  readonly received: ReceivedMessage[] = [];

  record(value: string, context: KafkaContext): void {
    this.received.push({
      value,
      partition: context.getPartition(),
      offset: context.getMessage().offset,
    });
  }

  countFor(value: string): number {
    return this.received.filter(message => message.value === value).length;
  }

  seen(value: string): boolean {
    return this.countFor(value) > 0;
  }
}

/**
 * Re-send a unique probe message to `topic` until the consumer records it (or a
 * deadline elapses), proving the consumer group has been assigned and is live.
 *
 * A consumer subscribed at the latest offset never sees messages produced before
 * its first assignment completes, so a single pre-assignment produce would race.
 * Warming up on observable delivery makes the subsequent definitive produce
 * deterministic. Probe values are unique, so they never collide with the values
 * the test later asserts on.
 */
async function warmUp(
  producer: KafkaProducerService,
  sink: MessageSink,
  topic: string,
  partition = 0,
  timeoutMs = 40_000,
): Promise<void> {
  await warmUpUntil(producer, topic, probe => sink.seen(probe), {
    partition,
    timeoutMs,
  });
}

/**
 * The same warm-up, for a consumer this suite does not own a
 * {@link MessageSink} for — the replying handlers below, and the official
 * `ServerKafka` in the interop cases, which record probes their own way.
 *
 * `observed` is polled against the unique probe value, so it never confuses a
 * live consumer with one that merely happened to see earlier traffic.
 */
async function warmUpUntil(
  producer: KafkaProducerService,
  topic: string,
  observed: (probe: string) => boolean,
  { partition = 0, timeoutMs = 40_000 } = {},
): Promise<void> {
  const probe = `probe-${randomUUID()}`;
  const deadline = Date.now() + timeoutMs;
  while (!observed(probe)) {
    if (Date.now() > deadline) {
      throw new Error(`Timed out warming up consumer for ${topic}`);
    }
    await producer.send({ topic, messages: [{ partition, value: probe }] });
    await delay(500);
  }
}

/**
 * Poll `predicate` until it returns true or the deadline elapses. Real brokers
 * need a moment to deliver, so the suite waits on observable progress instead of
 * a fixed sleep.
 */
async function waitFor(
  predicate: () => boolean,
  { timeoutMs = 30_000, intervalMs = 100 } = {},
): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!predicate()) {
    if (Date.now() > deadline) {
      throw new Error('Timed out waiting for the broker condition');
    }
    await delay(intervalMs);
  }
}

/**
 * Name of the container running the broker, from `KAFKA_RESTART_CONTAINER`.
 *
 * The restart test has to stop and start the broker itself, which needs a
 * container it is allowed to control. That name differs between environments
 * (`kafka` in CI, `nest-kafka-broker` in `compose.yaml`), and a developer who
 * points `KAFKA_BROKERS` at a shared or managed cluster must never have it
 * restarted underneath them. The capability is therefore opt-in and named
 * explicitly rather than guessed from the broker list.
 */
const restartContainer = (process.env.KAFKA_RESTART_CONTAINER ?? '').trim();

/** The restart test additionally needs a broker it is allowed to restart. */
const skipRestart = skip || restartContainer.length === 0;

/** Reject if `work` has not settled within `timeoutMs`. */
async function withTimeout<T>(
  work: () => Promise<T>,
  timeoutMs: number,
  what: string,
): Promise<T> {
  const abort = new AbortController();
  try {
    return await Promise.race([
      work(),
      delay(timeoutMs, undefined, { signal: abort.signal }).then(() => {
        throw new Error(`Timed out after ${timeoutMs}ms: ${what}`);
      }),
    ]);
  } finally {
    abort.abort();
  }
}

/**
 * Restart the broker container out from under the running application.
 *
 * `docker restart` stops the container and starts it again, so every TCP
 * connection the client holds is severed — the closest cheap analogue of a
 * broker rolling restart or a crash.
 */
async function restartBroker(): Promise<void> {
  await withTimeout(
    () => execFileAsync('docker', ['restart', restartContainer]),
    120_000,
    `restarting container ${restartContainer}`,
  );
}

/**
 * Poll until the broker serves metadata again.
 *
 * This deliberately issues a real `listTopics()` round-trip rather than relying
 * on `admin.connect()`. librdkafka connects lazily: against a stopped broker
 * `connect()` resolves in a few milliseconds and reports success, so a
 * connect-only probe would return immediately and make the caller's wait — and
 * every assertion after it — vacuous. `listTopics()` fails with
 * `Local: Broker transport failure` while the broker is down, which is the
 * signal this loop needs.
 *
 * A throwaway admin client per attempt is intentional: one that failed while
 * the broker was down keeps reporting the stale failure rather than noticing
 * the recovered broker.
 */
async function waitForBrokerReady(timeoutMs = 120_000): Promise<void> {
  const { KafkaJS } =
    require('@confluentinc/kafka-javascript') as ConfluentModule;
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    const admin = new KafkaJS.Kafka({ kafkaJS: { brokers } }).admin();
    try {
      await withTimeout(() => admin.connect(), 15_000, 'admin connect');
      await withTimeout(() => admin.listTopics(), 15_000, 'admin listTopics');
      await admin.disconnect();
      return;
    } catch (error) {
      try {
        await admin.disconnect();
      } catch {
        // The admin never reached the broker; nothing to release.
      }
      if (Date.now() > deadline) {
        throw new Error(
          `Broker did not serve metadata again within ${timeoutMs}ms: ${String(error)}`,
        );
      }
      await delay(1_000);
    }
  }
}

/**
 * Produce `value` to `topic`, retrying only while the *send itself* rejects.
 *
 * Retrying on a rejected send rather than on non-delivery keeps the delivered
 * count meaningful: once a send resolves the broker has accepted the record, so
 * the test waits for delivery instead of producing the same value again.
 */
async function sendUntilAccepted(
  producer: KafkaProducerService,
  topic: string,
  value: string,
  timeoutMs = 120_000,
): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    try {
      await producer.send({ topic, messages: [{ value }] });
      return;
    } catch (error) {
      if (Date.now() > deadline) {
        throw new Error(
          `Producer never recovered after the restart: ${String(error)}`,
        );
      }
      await delay(1_000);
    }
  }
}

/**
 * `@platformatic/kafka` subscribes to topic names only, so its driver must
 * refuse a pattern at bootstrap, never start a consumer that receives nothing.
 */
async function assertPatternRefused(
  pattern: RegExp,
  driverFactory: KafkaDriverFactory,
  clientId: string,
): Promise<void> {
  @Injectable()
  @KafkaConsumer(pattern, { groupId: unique('it-pattern-group') })
  class RefusedPatternConsumer {
    @KafkaHandler()
    handle(): void {}
  }

  @Module({
    imports: [KafkaModule.forRoot({ clientId, client: { brokers }, driverFactory })],
    providers: [RefusedPatternConsumer],
  })
  class RefusedPatternModule {}

  const app = await Test.createTestingModule({
    imports: [RefusedPatternModule],
  }).compile();
  // Not closed afterwards: a NestJS application whose init failed rethrows
  // that failure from close(), and the refused consumer never connected (the
  // client opens connections when it starts consuming).
  await assert.rejects(app.init(), /subscribes to topic names only/);
}

describe('Kafka real-broker integration', { skip }, () => {
  // Both driver factories load their client lazily, so importing this file
  // without a broker is still free.
  const driverFactory = selectedDriver;
  const clientId = unique('nest-native-kafka-it');

  it(`round-trips a real produce -> consume through the ${driverName} driver`, async () => {
    const topic = unique('it.roundtrip');
    const groupId = unique('it-roundtrip-group');
    await createTopic(topic, 1);

    @Injectable()
    @KafkaConsumer(topic, { groupId })
    class RoundTripConsumer {
      constructor(private readonly sink: MessageSink) {}

      @KafkaHandler()
      handle(@KafkaMessage() value: string, @KafkaCtx() context: KafkaContext) {
        this.sink.record(value, context);
      }
    }

    @Module({
      imports: [
        KafkaModule.forRoot({ clientId, client: { brokers }, driverFactory }),
      ],
      providers: [MessageSink, RoundTripConsumer],
    })
    class RoundTripModule {}

    const app: TestingModule = await Test.createTestingModule({
      imports: [RoundTripModule],
    }).compile();
    await app.init();

    try {
      const sink = app.get(MessageSink);
      const producer = app.get(KafkaProducerService);

      await warmUp(producer, sink, topic);

      const payload = `hello-${randomUUID()}`;
      await producer.send({ topic, messages: [{ key: 'k', value: payload }] });

      await waitFor(() => sink.seen(payload));
      assert.equal(sink.countFor(payload), 1);
    } finally {
      await app.close();
    }
  });

  it('commits a real Kafka transaction via KafkaProducerService.transactional', async () => {
    const topic = unique('it.tx');
    const groupId = unique('it-tx-group');
    const transactionalId = unique('it-tx-producer');
    await createTopic(topic, 1);

    @Injectable()
    @KafkaConsumer(topic, { groupId })
    class TxConsumer {
      constructor(private readonly sink: MessageSink) {}

      @KafkaHandler()
      handle(@KafkaMessage() value: string, @KafkaCtx() context: KafkaContext) {
        this.sink.record(value, context);
      }
    }

    @Module({
      imports: [
        KafkaModule.forRoot({
          clientId,
          client: { brokers },
          producer: { transactionalId },
          driverFactory,
        }),
      ],
      providers: [MessageSink, TxConsumer],
    })
    class TxModule {}

    const app = await Test.createTestingModule({
      imports: [TxModule],
    }).compile();
    await app.init();

    try {
      const sink = app.get(MessageSink);
      const producer = app.get(KafkaProducerService);

      // A transactional producer must wrap every send in a transaction, so warm
      // up through a committed throwaway transaction too.
      const probe = `probe-${randomUUID()}`;
      const deadline = Date.now() + 40_000;
      while (!sink.seen(probe)) {
        if (Date.now() > deadline) {
          throw new Error('Timed out warming up transactional consumer');
        }
        await producer.transactional(async tx => {
          await tx.send({ topic, messages: [{ value: probe }] });
        });
        await delay(500);
      }

      const committed = `committed-${randomUUID()}`;
      // Resolves -> the transaction commits, so the message must be delivered.
      const result = await producer.transactional(async tx => {
        await tx.send({ topic, messages: [{ value: committed }] });
        return 'ok';
      });
      assert.equal(result, 'ok');

      await waitFor(() => sink.seen(committed));
      assert.equal(sink.countFor(committed), 1);
    } finally {
      await app.close();
    }
  });

  it('processes partitions concurrently and durably commits offsets', async () => {
    const topic = unique('it.concurrency');
    const groupId = unique('it-concurrency-group');
    await createTopic(topic, 2);

    @Injectable()
    @KafkaConsumer(topic, { groupId, concurrency: 2 })
    class ConcurrencyConsumer {
      constructor(private readonly sink: MessageSink) {}

      @KafkaHandler()
      async handle(
        @KafkaMessage() value: string,
        @KafkaCtx() context: KafkaContext,
      ) {
        // A small delay makes genuine cross-partition concurrency observable:
        // with strict sequential processing the two partitions would serialize.
        await delay(50);
        this.sink.record(value, context);
      }
    }

    @Module({
      imports: [
        KafkaModule.forRoot({ clientId, client: { brokers }, driverFactory }),
      ],
      providers: [MessageSink, ConcurrencyConsumer],
    })
    class ConcurrencyModule {}

    const firstApp = await Test.createTestingModule({
      imports: [ConcurrencyModule],
    }).compile();
    await firstApp.init();

    const marker = randomUUID();
    const messages = [
      { partition: 0, value: `p0-a-${marker}` },
      { partition: 0, value: `p0-b-${marker}` },
      { partition: 1, value: `p1-a-${marker}` },
      { partition: 1, value: `p1-b-${marker}` },
    ];
    // Capture the expected values before producing: the Confluent producer
    // serializes each message's `value` to a Buffer in place, so reading them
    // back off `messages` after `send` would compare against Buffers.
    const expectedValues = messages.map(message => message.value);

    try {
      const sink = firstApp.get(MessageSink);
      const producer = firstApp.get(KafkaProducerService);

      // Warm up both partitions so assignment covers the whole topic.
      await warmUp(producer, sink, topic, 0);
      await warmUp(producer, sink, topic, 1);

      await producer.send({ topic, messages });
      await waitFor(() => expectedValues.every(value => sink.seen(value)), {
        timeoutMs: 45_000,
      });

      for (const value of expectedValues) {
        assert.equal(sink.countFor(value), 1, `delivered ${value}`);
      }

      // Both partitions were observed, proving per-topic concurrency reached the
      // live broker (concurrency: 2 -> partitionsConsumedConcurrently: 2).
      const partitions = new Set(
        sink.received
          .filter(message => message.value.includes(marker))
          .map(message => message.partition),
      );
      assert.equal(partitions.has(0) && partitions.has(1), true, 'both partitions');
    } finally {
      // Graceful shutdown drains in-flight work and commits offsets.
      await firstApp.close();
    }

    // Offset durability: a fresh consumer in the same group must NOT redeliver
    // the already-committed messages. Start a second app on the same group and
    // assert it stays silent for a quiet window.
    const secondApp = await Test.createTestingModule({
      imports: [ConcurrencyModule],
    }).compile();
    await secondApp.init();

    try {
      const sink = secondApp.get(MessageSink);
      // Give the second consumer time to join and (not) receive anything.
      await delay(6_000);
      const redelivered = expectedValues.filter(value => sink.seen(value));
      assert.deepEqual(
        redelivered,
        [],
        'committed offsets must not be redelivered to a new consumer in the group',
      );
    } finally {
      await secondApp.close();
    }
  });

  it('redelivers a batch whose handler fails with a retryable error', async () => {
    const topic = unique('it.batch-retry');
    const groupId = unique('it-batch-retry-group');
    await createTopic(topic, 1);
    const failing = `fail-once-${randomUUID()}`;

    @Injectable()
    class BatchSink {
      readonly batches: string[][] = [];
      failuresLeft = 1;

      countFor(value: string): number {
        return this.batches.filter(batch => batch.includes(value)).length;
      }
    }

    @Injectable()
    @KafkaConsumer(topic, { groupId })
    class BatchRetryConsumer {
      constructor(private readonly sink: BatchSink) {}

      @KafkaHandler(undefined, { batch: true })
      handle(@KafkaMessage() values: string[]) {
        this.sink.batches.push(values);
        if (values.includes(failing) && this.sink.failuresLeft > 0) {
          this.sink.failuresLeft -= 1;
          // A plain Error maps to 'retry' under the default mapper: the batch
          // is not done, so the broker must hand it back.
          throw new Error('transient batch failure');
        }
      }
    }

    @Module({
      imports: [
        KafkaModule.forRoot({ clientId, client: { brokers }, driverFactory }),
      ],
      providers: [BatchSink, BatchRetryConsumer],
    })
    class BatchRetryModule {}

    const firstApp = await Test.createTestingModule({
      imports: [BatchRetryModule],
    }).compile();
    await firstApp.init();

    try {
      const sink = firstApp.get(BatchSink);
      const producer = firstApp.get(KafkaProducerService);
      await warmUpUntil(producer, topic, probe => sink.countFor(probe) > 0);

      await producer.send({ topic, messages: [{ value: failing }] });
      // Once for the failed attempt, once more for the redelivery. Before the
      // fix the offsets were resolved while the batch was decoded, so the
      // client considered the batch processed and never handed it back.
      await waitFor(() => sink.countFor(failing) >= 2, { timeoutMs: 45_000 });
      assert.equal(sink.failuresLeft, 0, 'the first attempt failed');
    } finally {
      await firstApp.close();
    }

    // The redelivered batch succeeded, so its offset must now be committed: a
    // fresh consumer in the same group stays silent about it.
    const secondApp = await Test.createTestingModule({
      imports: [BatchRetryModule],
    }).compile();
    await secondApp.init();

    try {
      const sink = secondApp.get(BatchSink);
      await delay(6_000);
      assert.equal(
        sink.countFor(failing),
        0,
        'a batch that eventually succeeded must not be redelivered to a new consumer',
      );
    } finally {
      await secondApp.close();
    }
  });

  it('never commits a record it did not process during graceful shutdown', async () => {
    const topic = unique('it.drain');
    const groupId = unique('it-drain-group');
    await createTopic(topic, 1);

    @Injectable()
    @KafkaConsumer(topic, { groupId })
    class SlowConsumer {
      constructor(private readonly sink: MessageSink) {}

      @KafkaHandler()
      async handle(
        @KafkaMessage() value: string,
        @KafkaCtx() context: KafkaContext,
      ) {
        // Slow enough that the rest of the fetched records are still waiting
        // in the client when the application starts shutting down.
        await delay(300);
        this.sink.record(value, context);
      }
    }

    @Module({
      imports: [
        KafkaModule.forRoot({ clientId, client: { brokers }, driverFactory }),
      ],
      providers: [MessageSink, SlowConsumer],
    })
    class DrainModule {}

    const marker = randomUUID();
    const values = Array.from({ length: 10 }, (_, index) => `drain-${index}-${marker}`);

    const firstApp = await Test.createTestingModule({
      imports: [DrainModule],
    }).compile();
    await firstApp.init();

    let processedByFirst: string[] = [];
    try {
      const sink = firstApp.get(MessageSink);
      const producer = firstApp.get(KafkaProducerService);
      await warmUp(producer, sink, topic);

      await producer.send({
        topic,
        messages: values.map(value => ({ value })),
      });
      // Shut down while the first record is being handled and the rest of
      // the batch is fetched but not yet dispatched.
      await waitFor(() => values.some(value => sink.seen(value)), {
        timeoutMs: 30_000,
      });
    } finally {
      await firstApp.close();
      processedByFirst = values.filter(value =>
        firstApp.get(MessageSink).seen(value),
      );
    }

    // Everything the first instance did not process must still be there for
    // the next member of the group — at-least-once across a redeploy.
    const secondApp = await Test.createTestingModule({
      imports: [DrainModule],
    }).compile();
    await secondApp.init();

    try {
      const sink = secondApp.get(MessageSink);
      const unprocessed = values.filter(value => !processedByFirst.includes(value));
      assert.ok(unprocessed.length > 0, 'the shutdown left records unprocessed');
      await waitFor(() => unprocessed.every(value => sink.seen(value)), {
        timeoutMs: 45_000,
      }).catch(() => {
        const lost = unprocessed.filter(value => !sink.seen(value));
        assert.fail(
          `${lost.length} of ${unprocessed.length} records the first instance ` +
            'never processed were committed anyway and are lost',
        );
      });
    } finally {
      await secondApp.close();
    }
  });

  it('backs off a retried record, waiting longer after each failure', async () => {
    const topic = unique('it.backoff');
    const groupId = unique('it-backoff-group');
    await createTopic(topic, 1);
    const flaky = `flaky-${randomUUID()}`;

    @Injectable()
    class AttemptLog {
      readonly attempts: number[] = [];
    }

    @Injectable()
    @KafkaConsumer(topic, { groupId })
    class FlakyConsumer {
      constructor(
        private readonly sink: MessageSink,
        private readonly log: AttemptLog,
      ) {}

      @KafkaHandler()
      handle(@KafkaMessage() value: string, @KafkaCtx() context: KafkaContext) {
        this.sink.record(value, context);
        if (value === flaky) {
          this.log.attempts.push(Date.now());
          if (this.log.attempts.length < 4) {
            throw new Error('downstream unavailable');
          }
        }
      }
    }

    @Module({
      imports: [
        KafkaModule.forRoot({
          clientId,
          client: { brokers },
          driverFactory,
          retryBackoff: { initialDelayMs: 400, multiplier: 2, maxDelayMs: 5_000 },
        }),
      ],
      providers: [MessageSink, AttemptLog, FlakyConsumer],
    })
    class BackoffModule {}

    const app = await Test.createTestingModule({
      imports: [BackoffModule],
    }).compile();
    await app.init();

    try {
      const producer = app.get(KafkaProducerService);
      const log = app.get(AttemptLog);
      await warmUp(producer, app.get(MessageSink), topic);

      await producer.send({ topic, messages: [{ value: flaky }] });
      await waitFor(() => log.attempts.length === 4, { timeoutMs: 30_000 });

      const gaps = log.attempts.slice(1).map((at, index) => at - log.attempts[index]);
      // Without the backoff the client redelivers a flat ~0.5 s apart; with it
      // each wait is at least the configured delay, and it doubles.
      assert.ok(gaps[0] >= 400, `first redelivery after ${gaps[0]} ms, expected >= 400`);
      assert.ok(gaps[1] >= 800, `second redelivery after ${gaps[1]} ms, expected >= 800`);
      assert.ok(gaps[2] >= 1_600, `third redelivery after ${gaps[2]} ms, expected >= 1600`);
      assert.ok(gaps[0] < gaps[1] && gaps[1] < gaps[2], `gaps grow: ${gaps.join(', ')}`);
    } finally {
      await app.close();
    }
  });

  it('keeps other partitions flowing while one backs off, and leaves its record on shutdown', async () => {
    const topic = unique('it.backoff-partitions');
    const groupId = unique('it-backoff-partitions-group');
    await createTopic(topic, 2);
    const stuck = `stuck-${randomUUID()}`;
    const bystander = `bystander-${randomUUID()}`;

    @Injectable()
    class StuckState {
      failStuck = false;
      failedAt?: number;
    }

    @Injectable()
    @KafkaConsumer(topic, { groupId })
    class PartitionedConsumer {
      constructor(
        private readonly sink: MessageSink,
        private readonly state: StuckState,
      ) {}

      @KafkaHandler()
      handle(@KafkaMessage() value: string, @KafkaCtx() context: KafkaContext) {
        if (value === stuck && this.state.failStuck) {
          this.state.failedAt ??= Date.now();
          throw new Error('partition 0 depends on something that is down');
        }
        this.sink.record(value, context);
      }
    }

    @Module({
      imports: [
        KafkaModule.forRoot({
          clientId,
          client: { brokers },
          driverFactory,
          // concurrency stays 1: a single worker serves both partitions, so an
          // in-handler sleep would stall partition 1 behind partition 0.
          retryBackoff: { initialDelayMs: 10_000, maxDelayMs: 10_000 },
        }),
      ],
      providers: [MessageSink, StuckState, PartitionedConsumer],
    })
    class PartitionedModule {}

    const firstApp = await Test.createTestingModule({
      imports: [PartitionedModule],
    }).compile();
    await firstApp.init();

    try {
      const sink = firstApp.get(MessageSink);
      const state = firstApp.get(StuckState);
      const producer = firstApp.get(KafkaProducerService);
      await warmUp(producer, sink, topic, 0);
      await warmUp(producer, sink, topic, 1);

      state.failStuck = true;
      await producer.send({ topic, messages: [{ partition: 0, value: stuck }] });
      await waitFor(() => state.failedAt !== undefined);

      await producer.send({ topic, messages: [{ partition: 1, value: bystander }] });
      await waitFor(() => sink.seen(bystander), { timeoutMs: 8_000 });
      assert.ok(
        Date.now() - (state.failedAt ?? 0) < 10_000,
        'partition 1 was handled while partition 0 was still backing off',
      );
    } finally {
      // Shut down mid-backoff: the stuck record was never handled, so it must
      // not be committed.
      await firstApp.close();
    }

    const secondApp = await Test.createTestingModule({
      imports: [PartitionedModule],
    }).compile();
    await secondApp.init();

    try {
      const sink = secondApp.get(MessageSink);
      await waitFor(() => sink.seen(stuck), { timeoutMs: 45_000 });
    } finally {
      await secondApp.close();
    }
  });

  it('dead-letters a poison message with the Spring headers through a filter', async () => {
    const topic = unique('it.dlq-source');
    const deadLetterTopic = `${topic}.dlq`;
    const groupId = unique('it-dlq-group');
    await createTopic(topic, 1);
    await createTopic(deadLetterTopic, 1);
    const poison = `poison-${randomUUID()}`;

    interface DeadLetter {
      value: string;
      key?: string;
      headers: KafkaMessageHeaders;
    }

    @Injectable()
    class DeadLetterSink {
      readonly received: DeadLetter[] = [];
      poisonOffset?: string;
    }

    @Injectable()
    @Catch(BadRequestException)
    class DeadLetterFilter implements ExceptionFilter {
      constructor(private readonly producer: KafkaProducerService) {}

      // Awaited by the transport: the record commits only once this resolved.
      async catch(error: BadRequestException, host: ArgumentsHost): Promise<void> {
        const context = host.switchToRpc().getContext<KafkaContext>();
        await this.producer.send({
          topic: deadLetterTopic,
          messages: [toDeadLetterMessage(context, error, { consumerGroup: groupId })],
        });
      }
    }

    @Injectable()
    @KafkaConsumer(topic, { groupId })
    class OrdersConsumer {
      constructor(
        private readonly sink: MessageSink,
        private readonly deadLetters: DeadLetterSink,
      ) {}

      @UseFilters(DeadLetterFilter)
      @KafkaHandler()
      handle(@KafkaMessage() value: string, @KafkaCtx() context: KafkaContext) {
        if (value === poison) {
          this.deadLetters.poisonOffset = context.getMessage().offset;
          throw new BadRequestException('unparseable order');
        }
        this.sink.record(value, context);
      }
    }

    @Injectable()
    @KafkaConsumer(deadLetterTopic, { groupId: `${groupId}-dlq` })
    class DeadLetterConsumer {
      constructor(private readonly deadLetters: DeadLetterSink) {}

      @KafkaHandler()
      handle(@KafkaCtx() context: KafkaContext) {
        const message = context.getMessage();
        this.deadLetters.received.push({
          value: String(message.value),
          key: message.key === null || message.key === undefined ? undefined : String(message.key),
          headers: context.getHeaders(),
        });
      }
    }

    @Module({
      imports: [
        KafkaModule.forRoot({ clientId, client: { brokers }, driverFactory }),
      ],
      providers: [
        MessageSink,
        DeadLetterSink,
        DeadLetterFilter,
        OrdersConsumer,
        DeadLetterConsumer,
      ],
    })
    class DeadLetterModule {}

    const app = await Test.createTestingModule({
      imports: [DeadLetterModule],
    }).compile();
    await app.init();

    try {
      const producer = app.get(KafkaProducerService);
      const deadLetters = app.get(DeadLetterSink);
      await warmUp(producer, app.get(MessageSink), topic);
      await warmUpUntil(producer, deadLetterTopic, probe =>
        deadLetters.received.some(letter => letter.value === probe),
      );

      await producer.send({
        topic,
        messages: [{ key: 'order-7', value: poison, headers: { 'trace-id': 'abc' } }],
      });
      await waitFor(() => deadLetters.received.some(letter => letter.value === poison));

      const letter = deadLetters.received.find(entry => entry.value === poison);
      assert.equal(letter?.key, 'order-7', 'the key survives');
      assert.equal(String(letter?.headers['trace-id']), 'abc', 'original headers survive');

      // Decoded from the bytes the broker delivered: the binary int32/int64
      // encodings made the round trip.
      const info = readDeadLetterHeaders(letter?.headers);
      assert.equal(info?.originalTopic, topic);
      assert.equal(info?.originalPartition, 0);
      assert.equal(info?.originalOffset, deadLetters.poisonOffset);
      assert.match(info?.originalTimestamp ?? '', /^\d{13}$/);
      assert.equal(info?.originalConsumerGroup, groupId);
      assert.equal(info?.exceptionFqcn, 'BadRequestException');
      assert.equal(info?.exceptionMessage, 'unparseable order');
      assert.match(info?.exceptionStacktrace ?? '', /BadRequestException: unparseable order/);
    } finally {
      await app.close();
    }
  });

  it('subscribes by pattern, including a matching topic created while running', async () => {
    const prefix = unique('it.pattern');
    const [first, second, later] = ['a', 'b', 'later'].map(name => `${prefix}.${name}`);
    const outside = unique('it.pattern-outside');
    await createTopic(first, 1);
    await createTopic(second, 1);
    await createTopic(outside, 1);
    // POSIX-compatible: escaped dots, nothing JavaScript-only.
    const pattern = new RegExp(`^${prefix.replace(/\./g, '\\.')}\\.`);

    if (isPlatformatic) {
      await assertPatternRefused(pattern, driverFactory, clientId);
      return;
    }

    @Injectable()
    @KafkaConsumer(pattern, { groupId: unique('it-pattern-group') })
    class PatternConsumer {
      constructor(private readonly sink: MessageSink) {}

      @KafkaHandler()
      handle(@KafkaMessage() value: string, @KafkaCtx() context: KafkaContext) {
        this.sink.record(`${context.getTopic()}:${value}`, context);
      }
    }

    @Module({
      imports: [
        KafkaModule.forRoot({
          clientId,
          client: {
            brokers,
            // librdkafka re-matches the pattern on every metadata refresh; the
            // default is five minutes, far too slow for a test to wait on.
            'topic.metadata.refresh.interval.ms': 1_000,
          },
          driverFactory,
        }),
      ],
      providers: [MessageSink, PatternConsumer],
    })
    class PatternModule {}

    const app = await Test.createTestingModule({
      imports: [PatternModule],
    }).compile();
    await app.init();

    try {
      const sink = app.get(MessageSink);
      const producer = app.get(KafkaProducerService);
      const seenOn = (topic: string, probe: string) => sink.seen(`${topic}:${probe}`);

      await warmUpUntil(producer, first, probe => seenOn(first, probe));
      await warmUpUntil(producer, second, probe => seenOn(second, probe));

      // A topic that did not exist when the consumer subscribed.
      await createTopic(later, 1);
      await warmUpUntil(producer, later, probe => seenOn(later, probe), {
        timeoutMs: 60_000,
      });

      const stray = `stray-${randomUUID()}`;
      await producer.send({ topic: outside, messages: [{ value: stray }] });
      await delay(3_000);
      assert.equal(sink.seen(`${outside}:${stray}`), false, 'no match, no delivery');
    } finally {
      await app.close();
    }
  });

  it(
    'reports the cluster down while the broker is frozen, and up once it answers again',
    { skip: skipRestart },
    async () => {
      @Module({
        imports: [KafkaModule.forRoot({ clientId, client: { brokers }, driverFactory })],
      })
      class HealthModule {}

      const app = await Test.createTestingModule({
        imports: [HealthModule],
      }).compile();
      await app.init();
      const health = app.get(KafkaHealthIndicator);

      try {
        assert.equal((await health.isHealthy()).kafka.status, 'up');

        // Frozen, not stopped: the broker's sockets still accept connections
        // but nothing answers — the hung cluster a readiness probe most needs
        // to catch, and one no restart recovery follows, so the next case gets
        // the broker back exactly as it was.
        await withTimeout(
          () => execFileAsync('docker', ['pause', restartContainer]),
          60_000,
          `pausing container ${restartContainer}`,
        );
        try {
          const started = Date.now();
          const down = await health.isHealthy('kafka', { timeoutMs: 3_000 });
          // admin.connect() alone would still say the cluster is fine; only a
          // metadata round trip under a timeout notices nobody answers.
          assert.deepEqual(down, {
            kafka: { status: 'down', message: 'no cluster metadata within 3000 ms' },
          });
          assert.ok(Date.now() - started < 6_000, 'the check is bounded by its timeout');
        } finally {
          await withTimeout(
            () => execFileAsync('docker', ['unpause', restartContainer]),
            60_000,
            `unpausing container ${restartContainer}`,
          );
          await waitForBrokerReady();
        }

        // After a failure the indicator checks with a fresh admin client — the
        // failed one would keep reporting the outage.
        const deadline = Date.now() + 60_000;
        let last = await health.isHealthy();
        while (last.kafka.status !== 'up' && Date.now() < deadline) {
          await delay(1_000);
          last = await health.isHealthy();
        }
        assert.equal(last.kafka.status, 'up', JSON.stringify(last));
      } finally {
        await app.close();
      }
    },
  );

  it(
    'recovers the consumer and producer after the broker restarts',
    { skip: skipRestart },
    async () => {
      const topic = unique('it.restart');
      const groupId = unique('it-restart-group');
      await createTopic(topic, 1);

      @Injectable()
      @KafkaConsumer(topic, { groupId })
      class RestartConsumer {
        constructor(private readonly sink: MessageSink) {}

        @KafkaHandler()
        handle(
          @KafkaMessage() value: string,
          @KafkaCtx() context: KafkaContext,
        ) {
          this.sink.record(value, context);
        }
      }

      @Module({
        imports: [
          KafkaModule.forRoot({ clientId, client: { brokers }, driverFactory }),
        ],
        providers: [MessageSink, RestartConsumer],
      })
      class RestartModule {}

      const app: TestingModule = await Test.createTestingModule({
        imports: [RestartModule],
      }).compile();
      await app.init();

      try {
        const sink = app.get(MessageSink);
        const producer = app.get(KafkaProducerService);

        await warmUp(producer, sink, topic);

        const beforeRestart = `before-restart-${randomUUID()}`;
        await producer.send({ topic, messages: [{ value: beforeRestart }] });
        await waitFor(() => sink.seen(beforeRestart));

        // Take the broker down and bring it back underneath the running
        // application. Nothing below restarts the Nest app, re-creates the
        // producer, or re-subscribes the consumer: recovery has to come from
        // the client itself.
        await restartBroker();
        await waitForBrokerReady();

        const afterRestart = `after-restart-${randomUUID()}`;
        await sendUntilAccepted(producer, topic, afterRestart);
        await waitFor(() => sink.seen(afterRestart), { timeoutMs: 120_000 });

        assert.equal(
          sink.seen(beforeRestart),
          true,
          'the message delivered before the restart must not be lost',
        );
      } finally {
        await app.close();
      }
    },
  );

  before(() => {
    // Defensive: the suite must never run without a broker. (`skip` already
    // guarantees this, but the assertion documents the contract.)
    assert.equal(brokers.length > 0, true);
  });

  after(() => {
    // No shared broker state to tear down: every test owns unique topics and
    // groups, and each app is closed in its own `finally`.
  });
});

/**
 * What one replying handler answered, plus the raw headers of the request it
 * answered. The interop cases assert on those headers directly: they are the
 * bytes the other side actually put on the wire, not this suite's idea of them.
 */
interface HandledRequest {
  request: EchoRequest;
  headers: KafkaMessageHeaders;
}

/** The payload the replying handlers below echo back. */
interface EchoRequest {
  /** Which requester instance issued this — the affinity assertion's anchor. */
  instance?: string;
  /** Unique per request, so a reply can be traced to exactly one call. */
  nonce?: string;
  amount: number;
}

/** The reply those handlers produce. */
interface EchoReply {
  instance?: string;
  nonce?: string;
  total: number;
  via: string;
}

/**
 * The replying half the request-reply cases share: it records what it was asked
 * and answers with the doubled amount, tagged with the instance and nonce it was
 * given.
 *
 * Warm-up probes are plain text (`probe-<uuid>`) rather than JSON, and carry no
 * reply address, so they are recorded separately and answer nothing — the
 * handler runs and the reply step is skipped, which is exactly the documented
 * behaviour for mixed traffic on a request topic.
 */
@Injectable()
class ReplySink {
  readonly handled: HandledRequest[] = [];
  private readonly probes = new Set<string>();

  answer(payload: unknown, context: KafkaContext): EchoReply | null {
    if (typeof payload === 'string') {
      this.probes.add(payload);
      return null;
    }
    const request = payload as EchoRequest;
    this.handled.push({ request, headers: context.getHeaders() });
    return {
      instance: request.instance,
      nonce: request.nonce,
      total: request.amount * 2,
      via: '@nest-native/kafka',
    };
  }

  seen(probe: string): boolean {
    return this.probes.has(probe);
  }

  /** The headers of the last real (non-probe) request this handler answered. */
  lastHeaders(): KafkaMessageHeaders {
    const last = this.handled[this.handled.length - 1];
    assert.notEqual(last, undefined, 'the replier handled a real request');
    return last.headers;
  }
}

/** Read one header as text, whatever byte shape the producing side used. */
function headerText(
  headers: KafkaMessageHeaders,
  key: string,
): string | undefined {
  const raw = headers[key];
  if (raw === undefined) {
    return undefined;
  }
  const single = Array.isArray(raw) ? raw[0] : raw;
  return Buffer.isBuffer(single) ? single.toString('utf8') : single;
}

/**
 * A latch the restart case uses to hold a handler open across the outage.
 *
 * The promise is created in the constructor rather than from a field
 * initializer so `release` is captured before anything can await it.
 */
@Injectable()
class ReplyGate {
  entered = false;
  readonly opened: Promise<void>;
  private release: () => void = () => {};

  constructor() {
    this.opened = new Promise<void>(resolve => {
      this.release = resolve;
    });
  }

  open(): void {
    this.release();
  }
}

/**
 * Real-broker suite for request-reply (ADR 0001).
 *
 * These are the four cases the ADR names as genuinely broker-dependent — the
 * ones the in-memory broker cannot argue: real consumer-group coordination for
 * the ephemeral per-instance reply groups, a real outage mid-request, real
 * concurrent instances competing for one shared reply topic, and real
 * `@nestjs/microservices` on the other end of the wire in both directions.
 *
 * Gating, uniqueness, warm-up, and polling follow the same rules as the suite
 * above: `KAFKA_BROKERS` gates the file, every topic and group name is unique
 * per run, consumers are warmed up on observable delivery rather than slept on,
 * and nothing asserts on wall-clock timing beyond the deadlines the API itself
 * promises.
 */
describe('Kafka request-reply real-broker integration', { skip }, () => {
  const driverFactory = selectedDriver;
  const clientId = unique('nest-native-kafka-rr');

  /**
   * Stand up an application context that answers requests on `requestTopic`.
   * Deliberately configured **without** a `requestReply` block: a replier learns
   * where to answer from the request's own headers, so needing no client-side
   * configuration is part of the contract.
   */
  async function startReplier(requestTopic: string): Promise<TestingModule> {
    const groupId = unique('it-rr-replier-group');

    @Injectable()
    @KafkaConsumer(requestTopic, { groupId })
    class EchoReplier {
      constructor(private readonly sink: ReplySink) {}

      @KafkaHandler(requestTopic, { reply: true })
      echo(
        @KafkaMessage() payload: unknown,
        @KafkaCtx() context: KafkaContext,
      ): EchoReply | null {
        return this.sink.answer(payload, context);
      }
    }

    @Module({
      imports: [
        KafkaModule.forRoot({ clientId, client: { brokers }, driverFactory }),
      ],
      providers: [ReplySink, EchoReplier],
    })
    class ReplierModule {}

    const app = await Test.createTestingModule({
      imports: [ReplierModule],
    }).compile();
    await app.init();
    return app;
  }

  /** Stand up an application context that issues requests over `replyTopic`. */
  async function startRequester(replyTopic: string): Promise<TestingModule> {
    @Module({
      imports: [
        KafkaModule.forRoot({
          clientId,
          client: { brokers },
          driverFactory,
          requestReply: { replyTopic },
        }),
      ],
    })
    class RequesterModule {}

    const app = await Test.createTestingModule({
      imports: [RequesterModule],
    }).compile();
    await app.init();
    return app;
  }

  it('round-trips a request to a replying handler in another application context', async () => {
    const requestTopic = unique('it.rr.request');
    const replyTopic = unique('it.rr.reply');
    await createTopic(requestTopic, 1);
    await createTopic(replyTopic, 1);

    // The replier comes up and is proven live *first*, so that when the
    // requester starts, its very first `request()` is genuinely the first thing
    // it does after boot. That is the readiness guarantee under test: a reply
    // can come back within milliseconds, and it must not be lost to the reply
    // consumer's "latest" position still being established.
    const replier = await startReplier(requestTopic);
    const sink = replier.get(ReplySink);
    await warmUpUntil(
      replier.get(KafkaProducerService),
      requestTopic,
      probe => sink.seen(probe),
    );

    const requester = await startRequester(replyTopic);
    try {
      const nonce = randomUUID();
      const reply = await requester
        .get(KafkaRequestReplyService)
        .request<EchoReply>({
          topic: requestTopic,
          message: {
            value: JSON.stringify({ instance: 'solo', nonce, amount: 21 }),
          },
        });

      assert.deepEqual(reply.value, {
        instance: 'solo',
        nonce,
        total: 42,
        via: '@nest-native/kafka',
      });
      assert.equal(reply.topic, replyTopic);
      assert.equal(
        headerText(reply.headers, 'kafka_correlationId'),
        reply.correlationId,
        'the reply echoes the correlation id it was addressed with',
      );
      assert.equal(
        typeof reply.offset,
        'string',
        'the reply reports where it was consumed from',
      );

      // The replier saw our address, and only our address: no reply partition,
      // because this package consumes every partition of its reply topic.
      const headers = sink.lastHeaders();
      assert.equal(headerText(headers, 'kafka_replyTopic'), replyTopic);
      assert.equal(headerText(headers, 'kafka_replyPartition'), undefined);
    } finally {
      await requester.close();
      await replier.close();
    }
  });

  it(
    'settles a request that spans a broker restart, inside its own deadline',
    { skip: skipRestart },
    async () => {
      const requestTopic = unique('it.rr.restart');
      const replyTopic = unique('it.rr.restart.reply');
      const groupId = unique('it-rr-restart-group');
      await createTopic(requestTopic, 1);
      await createTopic(replyTopic, 1);

      @Injectable()
      @KafkaConsumer(requestTopic, { groupId })
      class GatedReplier {
        constructor(
          private readonly sink: ReplySink,
          private readonly gate: ReplyGate,
        ) {}

        @KafkaHandler(requestTopic, { reply: true })
        async echo(
          @KafkaMessage() payload: unknown,
          @KafkaCtx() context: KafkaContext,
        ): Promise<EchoReply | null> {
          if (typeof payload === 'string') {
            return this.sink.answer(payload, context);
          }
          // Hold the request open so the outage lands squarely between "the
          // broker accepted the request" and "the reply exists".
          this.gate.entered = true;
          await this.gate.opened;
          return this.sink.answer(payload, context);
        }
      }

      @Module({
        imports: [
          KafkaModule.forRoot({ clientId, client: { brokers }, driverFactory }),
        ],
        providers: [ReplySink, ReplyGate, GatedReplier],
      })
      class GatedReplierModule {}

      const replier = await Test.createTestingModule({
        imports: [GatedReplierModule],
      }).compile();
      await replier.init();
      const sink = replier.get(ReplySink);
      const gate = replier.get(ReplyGate);
      await warmUpUntil(
        replier.get(KafkaProducerService),
        requestTopic,
        probe => sink.seen(probe),
      );

      const requester = await startRequester(replyTopic);
      const timeoutMs = 60_000;
      try {
        const nonce = randomUUID();
        const startedAt = Date.now();
        // Settle the promise into a value either way: an in-flight rejection
        // must not become an unhandled rejection while the broker is down.
        const settled = requester
          .get(KafkaRequestReplyService)
          .request<EchoReply>(
            {
              topic: requestTopic,
              message: {
                value: JSON.stringify({ instance: 'restart', nonce, amount: 21 }),
              },
            },
            { timeoutMs },
          )
          .then(
            value => ({ status: 'resolved' as const, value }),
            (error: unknown) => ({ status: 'rejected' as const, error }),
          );

        await waitFor(() => gate.entered, { timeoutMs: 60_000 });

        // Nothing below restarts the applications, re-creates producers, or
        // re-subscribes consumers: recovery has to come from the clients.
        await restartBroker();
        await waitForBrokerReady();
        gate.open();

        const outcome = await withTimeout(
          () => settled,
          timeoutMs + 60_000,
          'the request spanning the restart to settle',
        );
        const elapsedMs = Date.now() - startedAt;

        if (outcome.status === 'resolved') {
          // Completing is the good outcome — and it must be *our* answer.
          assert.equal(outcome.value.value.nonce, nonce);
          assert.equal(outcome.value.value.total, 42);
          assert.equal(outcome.value.topic, replyTopic);
        } else {
          // Timing out is the only other honest outcome, and it must arrive on
          // time rather than hanging: a timeout means the result is unknown.
          assert.equal(
            outcome.error instanceof KafkaReplyTimeoutError,
            true,
            `expected a timeout, got ${String(outcome.error)}`,
          );
          assert.equal((outcome.error as KafkaReplyTimeoutError).timeoutMs, timeoutMs);
          assert.equal(
            elapsedMs < timeoutMs + 30_000,
            true,
            `the request settled ${elapsedMs}ms after it started, past its ${timeoutMs}ms deadline`,
          );
        }
      } finally {
        gate.open();
        await requester.close();
        await replier.close();
      }
    },
  );

  it('lands every reply at the instance that asked, never at a sibling', async () => {
    const requestTopic = unique('it.rr.affinity');
    const replyTopic = unique('it.rr.affinity.reply');
    await createTopic(requestTopic, 1);
    // Three partitions on purpose. Under the chosen routing the partition count
    // is irrelevant — every instance reads all of them — but it is exactly what
    // a shared consumer group would split across the three instances, so a
    // regression that stopped giving each instance its own ephemeral group
    // cannot pass this test by accident.
    await createTopic(replyTopic, 3);

    const replier = await startReplier(requestTopic);
    const sink = replier.get(ReplySink);
    await warmUpUntil(
      replier.get(KafkaProducerService),
      requestTopic,
      probe => sink.seen(probe),
    );

    const instances = ['alpha', 'beta', 'gamma'];
    const requestsPerInstance = 4;
    const requesters = await Promise.all(
      instances.map(() => startRequester(replyTopic)),
    );

    try {
      // All twelve requests are in flight together over one shared reply topic,
      // so every instance's reply consumer sees every other instance's replies
      // and has to drop them.
      const answered = await Promise.all(
        requesters.map((app, index) => {
          const instance = instances[index];
          const requests = app.get(KafkaRequestReplyService);
          return Promise.all(
            Array.from({ length: requestsPerInstance }, async (_, n) => {
              const nonce = `${instance}-${n}-${randomUUID()}`;
              const reply = await requests.request<EchoReply>(
                {
                  topic: requestTopic,
                  message: {
                    key: nonce,
                    value: JSON.stringify({ instance, nonce, amount: n }),
                  },
                },
                { timeoutMs: 60_000 },
              );
              return {
                nonce,
                reply,
                expected: {
                  instance,
                  nonce,
                  total: n * 2,
                  via: '@nest-native/kafka',
                },
              };
            }),
          );
        }),
      );

      const correlationIds = new Set<string>();
      for (const [index, perInstance] of answered.entries()) {
        const instance = instances[index];
        assert.equal(perInstance.length, requestsPerInstance);

        for (const { nonce, reply, expected } of perInstance) {
          // The claim the whole routing decision rests on: what came back here
          // is this instance's answer to this call — not a sibling's reply, not
          // another call's, and not this instance's own readiness sentinel.
          assert.deepEqual(
            reply.value,
            expected,
            `instance "${instance}" resolved ${JSON.stringify(reply.value)} ` +
              `as the answer to its request "${nonce}"`,
          );
          assert.equal(reply.topic, replyTopic);
          correlationIds.add(reply.correlationId);
        }
      }

      assert.equal(
        correlationIds.size,
        instances.length * requestsPerInstance,
        'every request was settled by a distinct correlation id',
      );
      assert.equal(
        sink.handled.length,
        instances.length * requestsPerInstance,
        'the replier answered exactly the requests that were issued',
      );
    } finally {
      await Promise.all(requesters.map(app => app.close()));
      await replier.close();
    }
  });

  it('resolves a reply produced by a real @nestjs/microservices ServerKafka', async () => {
    const requestTopic = unique('it.rr.interop.server');
    const failingTopic = unique('it.rr.interop.server-error');
    const replyTopic = unique('it.rr.interop.server.reply');
    await createTopic(requestTopic, 1);
    await createTopic(failingTopic, 1);
    await createTopic(replyTopic, 1);

    /**
     * An un-migrated service: the official transport, the official decorators,
     * `kafkajs` underneath. Nothing here knows this package exists.
     */
    @Controller()
    class OfficialController {
      readonly seen: unknown[] = [];
      readonly headers: Record<string, unknown>[] = [];

      @MessagePattern(requestTopic)
      total(
        @Payload() query: EchoRequest | string,
        @NestCtx() context: NestKafkaContext,
      ): unknown {
        this.seen.push(query);
        this.headers.push(context.getMessage().headers ?? {});
        if (typeof query === 'string') {
          return null;
        }
        return { total: query.amount * 2, via: 'ServerKafka' };
      }

      @MessagePattern(failingTopic)
      explode(): never {
        throw new RpcException('official handler exploded');
      }
    }

    const official = await Test.createTestingModule({
      controllers: [OfficialController],
    }).compile();
    const microservice: INestMicroservice =
      official.createNestMicroservice<MicroserviceOptions>({
        transport: Transport.KAFKA,
        options: {
          client: { clientId: unique('official'), brokers },
          consumer: { groupId: unique('official-server-group') },
        },
        logger: false,
      });
    await microservice.listen();

    const requester = await startRequester(replyTopic);
    try {
      const controller = official.get(OfficialController);
      const producer = requester.get(KafkaProducerService);
      // A message with no correlation id is an event to `ServerKafka`, so the
      // warm-up probe reaches the same handler and proves the same assignment.
      await warmUpUntil(producer, requestTopic, probe =>
        controller.seen.includes(probe),
      );
      await warmUpUntil(producer, failingTopic, () =>
        controller.seen.some(seen => typeof seen === 'string'),
      );

      const requests = requester.get(KafkaRequestReplyService);
      const reply = await requests.request<{ total: number; via: string }>({
        topic: requestTopic,
        message: { value: JSON.stringify({ amount: 21 }) },
      });

      // The official transport answered us, byte for byte.
      assert.deepEqual(reply.value, { total: 42, via: 'ServerKafka' });
      assert.equal(reply.topic, replyTopic);
      assert.equal(
        headerText(reply.headers, 'kafka_correlationId'),
        reply.correlationId,
        'ServerKafka echoes the correlation id we stamped',
      );
      assert.notEqual(
        reply.headers['kafka_nest-is-disposed'],
        undefined,
        'ServerKafka marks a settled reply with its completion header',
      );

      // What `ServerKafka` actually received: a JSON body, our reply topic, and
      // no reply partition. The last one is the load-bearing interop claim —
      // `assignReplyPartition` early-returns on a nil header, so omitting it
      // leaves the reply to the default partitioner, which is what we want.
      assert.deepEqual(controller.seen[controller.seen.length - 1], {
        amount: 21,
      });
      const received =
        controller.headers[controller.headers.length - 1] ?? {};
      assert.equal(String(received.kafka_replyTopic), replyTopic);
      assert.equal(received.kafka_replyPartition, undefined);

      // The error direction of the same contract: `kafka_nest-err` carries the
      // official transport's serialized RPC error, and we surface it as a
      // remote error rather than as a timeout.
      await assert.rejects(
        requests.request({
          topic: failingTopic,
          message: { value: JSON.stringify({ amount: 1 }) },
        }),
        (error: unknown) => {
          assert.equal(error instanceof KafkaReplyRemoteError, true);
          assert.deepEqual((error as KafkaReplyRemoteError).remote, {
            status: 'error',
            message: 'official handler exploded',
          });
          return true;
        },
      );
    } finally {
      await requester.close();
      await microservice.close();
      await official.close();
    }
  });

  it('answers a real @nestjs/microservices ClientKafka.send() so its observable completes', async () => {
    const requestTopic = unique('it.rr.interop.client');
    // The old client derives this name itself and cannot be told otherwise.
    const nestReplyTopic = `${requestTopic}.reply`;
    await createTopic(requestTopic, 1);
    await createTopic(nestReplyTopic, 1);

    const replier = await startReplier(requestTopic);
    const client = new ClientKafka({
      client: { clientId: unique('official'), brokers },
      consumer: { groupId: unique('official-client-group') },
    });

    try {
      const sink = replier.get(ReplySink);
      await warmUpUntil(
        replier.get(KafkaProducerService),
        requestTopic,
        probe => sink.seen(probe),
      );

      client.subscribeToResponseOf(requestTopic);
      await client.connect();
      // `ClientKafka.send()` throws client-side until its reply-partition
      // assignment exists, so wait for the group join rather than racing it.
      await waitFor(
        () => client.getConsumerAssignments()[nestReplyTopic] !== undefined,
        { timeoutMs: 60_000 },
      );

      const answer = await withTimeout(
        () =>
          lastValueFrom(
            client.send<EchoReply, EchoRequest>(requestTopic, { amount: 21 }),
          ),
        60_000,
        "the ClientKafka observable to emit our reply and complete",
      );

      assert.deepEqual(answer, { total: 42, via: '@nest-native/kafka' });

      // What the old client put on the wire, and what our replier answered
      // without a single line of request-reply configuration: its own derived
      // reply topic and an explicit reply partition it owns.
      const headers = sink.lastHeaders();
      assert.equal(headerText(headers, 'kafka_replyTopic'), nestReplyTopic);
      const advertised = headerText(headers, 'kafka_replyPartition');
      assert.equal(
        Number.isInteger(Number(advertised)) && Number(advertised) >= 0,
        true,
        `expected an explicit reply partition, got ${String(advertised)}`,
      );
      assert.notEqual(
        headerText(headers, 'kafka_correlationId'),
        undefined,
        'the old client correlates every request it sends',
      );
    } finally {
      await client.close();
      await replier.close();
    }
  });

  before(() => {
    assert.equal(brokers.length > 0, true);
  });
});

/**
 * A record as the consumer received it, every byte base64-encoded, so that two
 * records compare equal only if their keys, values and headers are the same
 * bytes, whichever client produced them.
 */
interface ConsumedRecord {
  key: string | null;
  value: string | null;
  headers: Record<string, string[]>;
}

function consumedRecord(context: KafkaContext): ConsumedRecord {
  const { key, value } = context.getMessage();
  return {
    key: base64(key),
    value: base64(value),
    headers: Object.fromEntries(
      Object.entries(context.getHeaders()).map(([name, raw]) => [
        name,
        (Array.isArray(raw) ? raw : [raw]).map(item => base64(item) ?? ''),
      ]),
    ),
  };
}

function base64(bytes: Buffer | string | null | undefined): string | null {
  return bytes === null || bytes === undefined
    ? null
    : Buffer.from(bytes).toString('base64');
}

function utf8(bytes: string | null): string | null {
  return bytes === null ? null : Buffer.from(bytes, 'base64').toString('utf8');
}

/**
 * What the outbox consumers below received: the warm-up probes (plain text, so
 * the handler sees a string), and every other record as consumed.
 */
@Injectable()
class OutboxSink {
  readonly probes = new Set<string>();
  readonly records: ConsumedRecord[] = [];
  readonly envelopes: OutboxEnvelope[] = [];
}

/**
 * Real-broker suite for the outbox transport (`@nest-native/kafka/outbox`): the
 * official `@nestjs/outbox` relay publishing through `KafkaOutboxTransport` and
 * Confluent's client, which the in-memory broker cannot stand in for. It proves
 * that the relay's publish resolves on a real acknowledgement and reaches a
 * `@KafkaHandler`; that the default record is byte for byte the one the official
 * `ClientProxyTransport` produces through a real `ClientKafka` (kafkajs); and
 * that the client's permanent refusals — a record too large for the topic or for
 * the producer, a record the broker fails to validate, an invalid topic name —
 * are dead-lettered on the first attempt, with retry budget left.
 *
 * The relay runs with `enabled: false` and each case drives it with
 * `runOnce()`, so nothing polls behind the assertions. The outbox stores are
 * the module's in-memory defaults.
 */
describe('Kafka outbox transport real-broker integration', { skip }, () => {
  const driverFactory = selectedDriver;
  const clientId = unique('nest-native-kafka-outbox');
  /** Driven by `runOnce()`, with time for a first produce to a new topic. */
  const relay = { enabled: false, lease: '60s', publishTimeout: '30s' } as const;

  /** `Outbox.add()` in a transaction of the in-memory store, as an app would in its own. */
  async function add(app: TestingModule, message: NewOutboxMessage): Promise<OutboxMessage> {
    const store = app.get(OutboxStorage).messages as InMemoryOutboxStore;
    const outbox = app.get(Outbox);
    return store.transaction(tx => outbox.add(tx, message));
  }

  /** An application that relays the outbox through `KafkaOutboxTransport`, consuming nothing. */
  async function startRelay(): Promise<{ app: TestingModule; events: OutboxEvent[] }> {
    @Module({
      imports: [
        KafkaModule.forRoot({ clientId, client: { brokers }, driverFactory }),
        OutboxModule.forRoot({
          transports: { kafka: KafkaOutboxTransport },
          // A budget the relay would spend on a failure it may retry.
          retry: { attempts: 5, backoff: () => 0 },
          relay,
        }),
      ],
    })
    class RelayModule {}

    const app = await Test.createTestingModule({ imports: [RelayModule] }).compile();
    await app.init();
    const events: OutboxEvent[] = [];
    app.get(OutboxEvents).events$.subscribe(event => events.push(event));
    return { app, events };
  }

  /**
   * Run the relay once and require `id` dead-lettered by that first attempt, its
   * recorded error matching `refusal`. On failure, the message names what the
   * relay did instead, and with which error, since CI is the only place this runs.
   */
  async function expectDeadLetteredOnFirstAttempt(
    app: TestingModule,
    events: OutboxEvent[],
    id: string,
    refusal: RegExp,
  ): Promise<void> {
    const run = await app.get(OutboxRelay).runOnce();
    const seen = events.map(event =>
      'error' in event
        ? `${event.type}: ${String((event.error as Error | undefined)?.message ?? event.error)}`
        : event.type,
    );
    assert.equal(
      run.deadLettered,
      1,
      `expected a dead letter on the first attempt; relay run ${JSON.stringify(run)}, events ${JSON.stringify(seen)}`,
    );
    const letter = await app.get(OutboxDeadLetters).get(id);
    assert.ok(letter, 'the dead letter is in the store');
    assert.equal(letter.reason, 'rejected');
    assert.equal(letter.attempts, 1);
    assert.match(String(letter.lastError), refusal);
  }

  it('relays an outbox message through the Confluent producer to a @KafkaHandler', async () => {
    const topic = unique('it.outbox.relay');
    const groupId = unique('it-outbox-relay-group');
    await createTopic(topic, 1);

    @Injectable()
    @KafkaConsumer(topic, { groupId })
    class OrdersConsumer {
      constructor(
        private readonly sink: OutboxSink,
        private readonly inbox: OutboxInbox,
      ) {}

      @KafkaHandler()
      async handle(
        @KafkaMessage() payload: unknown,
        @KafkaCtx() context: KafkaContext,
      ): Promise<void> {
        if (typeof payload === 'string') {
          this.sink.probes.add(payload);
          return;
        }
        const envelope = payload as OutboxEnvelope;
        this.sink.records.push(consumedRecord(context));
        await this.inbox.process(groupId, envelope.id, () => {
          this.sink.envelopes.push(envelope);
        });
      }
    }

    @Module({
      imports: [
        KafkaModule.forRoot({ clientId, client: { brokers }, driverFactory }),
        OutboxModule.forRoot({ transports: { kafka: KafkaOutboxTransport }, relay }),
      ],
      providers: [OutboxSink, OrdersConsumer],
    })
    class OutboxRelayModule {}

    const app = await Test.createTestingModule({
      imports: [OutboxRelayModule],
    }).compile();
    await app.init();

    try {
      const sink = app.get(OutboxSink);
      await warmUpUntil(app.get(KafkaProducerService), topic, probe =>
        sink.probes.has(probe),
      );

      const added = await add(app, {
        topic,
        key: 'order-1',
        headers: { 'x-tenant': 'acme' },
        payload: { orderId: 'order-1', total: 42 },
      });
      const run = await app.get(OutboxRelay).runOnce();

      // runOnce() settles after markPublished, which follows the broker's ack.
      assert.equal(run.published, 1, JSON.stringify(run));
      await waitFor(() => sink.envelopes.length === 1);
      const [envelope] = sink.envelopes;
      assert.equal(envelope.id, added.id);
      assert.equal(envelope.topic, topic);
      assert.equal(envelope.key, 'order-1');
      assert.deepEqual(envelope.headers, { 'x-tenant': 'acme' });
      assert.deepEqual(envelope.payload, { orderId: 'order-1', total: 42 });
      const [record] = sink.records;
      assert.equal(utf8(record.key), 'order-1');
      assert.deepEqual(record.headers['x-tenant']?.map(utf8), ['acme']);
    } finally {
      await app.close();
    }
  });

  it('produces the same key, value and headers as the official ClientProxyTransport over a real ClientKafka', async () => {
    const topic = unique('it.outbox.parity');
    const groupId = unique('it-outbox-parity-group');
    await createTopic(topic, 1);

    @Injectable()
    @KafkaConsumer(topic, { groupId })
    class ParityConsumer {
      constructor(private readonly sink: OutboxSink) {}

      @KafkaHandler()
      handle(@KafkaMessage() payload: unknown, @KafkaCtx() context: KafkaContext): void {
        if (typeof payload === 'string') {
          this.sink.probes.add(payload);
          return;
        }
        this.sink.records.push(consumedRecord(context));
      }
    }

    @Module({
      imports: [KafkaModule.forRoot({ clientId, client: { brokers }, driverFactory })],
      providers: [OutboxSink, ParityConsumer],
    })
    class ParityModule {}

    const app = await Test.createTestingModule({ imports: [ParityModule] }).compile();
    await app.init();
    // The official route to Kafka: ClientProxyTransport over a ClientKafka,
    // which is kafkajs underneath. It only produces here.
    const clientKafka = new ClientKafka({
      client: { clientId: unique('official'), brokers },
      producerOnlyMode: true,
    });

    try {
      const sink = app.get(OutboxSink);
      await warmUpUntil(app.get(KafkaProducerService), topic, probe =>
        sink.probes.has(probe),
      );
      await clientKafka.connect();
      const OfficialTransport = ClientProxyTransport('OFFICIAL_KAFKA');
      const official = new OfficialTransport(clientKafka);
      const ours = new KafkaOutboxTransport(app.get(KafkaProducerService));
      const live = { signal: new AbortController().signal };
      const createdAt = Date.now();
      const messages: OutboxMessage[] = [
        {
          id: randomUUID(),
          topic,
          key: 'order-1',
          headers: { 'x-tenant': 'acme', 'x-trace': randomUUID() },
          payload: { customer: 'Zoë — “Ünïcode” ☕', lines: [{ sku: 'A-1', qty: 2 }], gift: false },
          createdAt,
          availableAt: createdAt,
          attempts: 0,
          lastError: null,
        },
        {
          id: randomUUID(),
          topic,
          key: null,
          headers: {},
          payload: ['no key', 'no headers', 1, null],
          createdAt,
          availableAt: createdAt,
          attempts: 0,
          lastError: null,
        },
      ];

      for (const message of messages) {
        // One at a time onto the topic's one partition, so the official record
        // is consumed first and ours second.
        const before = sink.records.length;
        await official.publish(message, live);
        await waitFor(() => sink.records.length === before + 1);
        await ours.publish(message, live);
        await waitFor(() => sink.records.length === before + 2);

        const [theirs, mine] = sink.records.slice(before);
        assert.deepEqual(mine, theirs, `the records for ${message.id} differ`);
        assert.deepEqual(JSON.parse(String(utf8(mine.value))), {
          id: message.id,
          topic: message.topic,
          key: message.key,
          headers: message.headers,
          createdAt: message.createdAt,
          payload: message.payload,
        });
      }
    } finally {
      await clientKafka.close();
      await app.close();
    }
  });

  it("dead-letters a record over the topic's max.message.bytes on its first attempt", async () => {
    const topic = unique('it.outbox.over-topic-max');
    await createTopic(topic, 1, { 'max.message.bytes': '1024' });
    const { app, events } = await startRelay();

    try {
      const message = await add(app, {
        topic,
        key: 'too-large',
        // About 8 KiB, and incompressible should compression ever be on.
        payload: { blob: randomBytes(4_096).toString('hex') },
      });

      await expectDeadLetteredOnFirstAttempt(
        app,
        events,
        message.id,
        /\(MSG_SIZE_TOO_LARGE, code 10\)/,
      );
    } finally {
      await app.close();
    }
  });

  it("dead-letters a record over the producer's message.max.bytes on its first attempt", async () => {
    // librdkafka's message.max.bytes defaults to 1,000,000: produce() refuses a
    // larger record before sending it, with the same code as the broker.
    const topic = unique('it.outbox.over-producer-max');
    await createTopic(topic, 1);
    const { app, events } = await startRelay();

    try {
      const message = await add(app, {
        topic,
        key: 'too-large',
        payload: { blob: 'x'.repeat(1_100_000) },
      });

      await expectDeadLetteredOnFirstAttempt(
        app,
        events,
        message.id,
        /\(MSG_SIZE_TOO_LARGE, code 10\)/,
      );
    } finally {
      await app.close();
    }
  });

  it('dead-letters a record the broker fails to validate on its first attempt: no key on a compacted topic', async () => {
    const topic = unique('it.outbox.compacted');
    await createTopic(topic, 1, { 'cleanup.policy': 'compact' });
    const { app, events } = await startRelay();

    try {
      const message = await add(app, { topic, payload: { keyless: true } });

      await expectDeadLetteredOnFirstAttempt(
        app,
        events,
        message.id,
        /\(INVALID_RECORD, code 87\)/,
      );
    } finally {
      await app.close();
    }
  });

  it('dead-letters a record for an invalid topic name on its first attempt', async () => {
    // Spaces are not legal in a topic name: the broker answers the metadata
    // request with INVALID_TOPIC_EXCEPTION, and librdkafka fails the record.
    const topic = `it outbox invalid ${randomUUID().slice(0, 8)}`;
    const { app, events } = await startRelay();

    try {
      const message = await add(app, { topic, key: 'k', payload: { invalid: true } });

      await expectDeadLetteredOnFirstAttempt(
        app,
        events,
        message.id,
        /\(TOPIC_EXCEPTION, code 17\)/,
      );
    } finally {
      await app.close();
    }
  });

  before(() => {
    assert.equal(brokers.length > 0, true);
  });
});
