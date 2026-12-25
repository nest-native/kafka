import { Logger } from '@nestjs/common';
import type {
  KafkaConsumerMessage,
  KafkaConsumerRunConfig,
  KafkaEachBatchHandler,
  KafkaEachMessageHandler,
  KafkaMessageHeaders,
  KafkaSubscription,
  KafkaTopicPartitions,
} from '../driver';
import type { PlatformaticConsumerSettings } from './platformatic-config';
import {
  PLATFORMATIC_CONSUMER,
  type PlatformaticBackedConsumer,
} from './platformatic-producer';
import type {
  PlatformaticConsumer,
  PlatformaticMessage,
  PlatformaticMessagesStream,
  PlatformaticModule,
} from './platformatic-types';

/**
 * How long a failed record waits before it runs again when nothing paused its
 * partition. Confluent's client redelivers such a record on its next fetch,
 * which `fetch.wait.max.ms` puts about 500 ms later; this keeps that pace
 * rather than calling a failing dependency in a tight loop.
 */
export const PLATFORMATIC_REDELIVERY_DELAY_MS = 500;

/**
 * How many fetched records the driver holds before it stops reading. The
 * client fetches for every partition of the consumer together and cannot stop
 * one of them, so a paused partition's records wait here; once this many are
 * waiting, the whole consumer waits for them.
 */
export const PLATFORMATIC_MAX_BUFFERED = 1024;

/** How long the driver waits before it reopens a stream that failed. */
export const PLATFORMATIC_RESTART_DELAY_MS = 1000;

/** The records of one partition, run in order. */
interface Lane {
  readonly topic: string;
  readonly partition: number;
  readonly key: string;
  readonly queue: PlatformaticMessage[];
  /** The highest offset a handler finished with while this member owned it. */
  handledThrough: bigint;
  busy: boolean;
  retryTimer?: NodeJS.Timeout;
}

type LaneRunner = (lane: Lane) => Promise<void>;

/**
 * The module's consumer contract over a `@platformatic/kafka` consumer.
 *
 * The client hands records out as one stream for all of a consumer's
 * partitions and leaves the rest to the application. This adapter supplies
 * what Confluent's client does under `eachMessage` and `eachBatch`: records of
 * a partition run one after another, up to `partitionsConsumedConcurrently`
 * partitions at a time; a record is committed once its handler returns; a
 * record whose handler throws runs again, before anything after it in its
 * partition; and a paused partition is not handed out until it is resumed.
 *
 * Commits go through `message.commit()`, which the client coalesces per
 * partition, never moves backwards, and skips for a partition this member no
 * longer owns. After a rebalance the client reads every partition again from
 * its committed offset, so a record can arrive twice: the lane skips any
 * record at or below the last offset it handled, and drops records fetched in
 * an earlier group generation, which arrive again in the current one.
 */
export class PlatformaticConsumerAdapter implements PlatformaticBackedConsumer {
  readonly [PLATFORMATIC_CONSUMER]: PlatformaticConsumer;

  private readonly logger = new Logger('KafkaPlatformaticConsumer');

  private readonly topics: string[] = [];
  private readonly lanes = new Map<string, Lane>();
  private readonly pausedTopics = new Set<string>();
  private readonly pausedPartitions = new Set<string>();
  private runner?: LaneRunner;
  private stream?: PlatformaticMessagesStream;
  private reading?: Promise<void>;
  private limit = 1;
  private inflight = 0;
  private buffered = 0;
  private stopping = false;
  private waiters: (() => void)[] = [];

  constructor(
    client: PlatformaticModule,
    private readonly settings: PlatformaticConsumerSettings,
  ) {
    this[PLATFORMATIC_CONSUMER] = new client.Consumer(settings.client);
  }

  async connect(): Promise<void> {}

  /**
   * Record the topics to consume. A `RegExp` is refused: this client
   * subscribes to topic names only, so a pattern would subscribe to nothing.
   */
  async subscribe(subscription: KafkaSubscription): Promise<void> {
    for (const topic of subscription.topics) {
      if (typeof topic !== 'string') {
        throw new Error(
          `@platformatic/kafka subscribes to topic names only, so the pattern ` +
            `${String(topic)} cannot be consumed with this driver. Name the ` +
            "topics, or use Confluent's driver for pattern subscriptions.",
        );
      }
      this.topics.push(topic);
    }
  }

  /**
   * Join the group and start handing records out. Resolves once the stream is
   * open; a cluster that cannot be reached then fails the call.
   */
  async run(config: KafkaConsumerRunConfig): Promise<void> {
    this.runner = this.selectRunner(config);
    this.limit = Math.max(1, config.partitionsConsumedConcurrently ?? 1);
    this.stream = await this.open();
    this.reading = this.readUntilStopped(this.stream);
  }

  pause(topics: KafkaTopicPartitions[]): void {
    for (const { topic, partitions } of topics) {
      if (partitions === undefined) {
        this.pausedTopics.add(topic);
        continue;
      }
      for (const partition of partitions) {
        this.pausedPartitions.add(partitionKey(topic, partition));
      }
    }
  }

  resume(topics: KafkaTopicPartitions[]): void {
    for (const { topic, partitions } of topics) {
      if (partitions === undefined) {
        this.pausedTopics.delete(topic);
        this.forgetPausedPartitionsOf(topic);
        continue;
      }
      for (const partition of partitions) {
        this.pausedPartitions.delete(partitionKey(topic, partition));
      }
    }
    this.pump();
  }

  /**
   * Stop handing records out, wait for the handlers still running, then close
   * the stream and leave the group. Records fetched but not started are not
   * committed, so the partition's next owner receives them.
   *
   * The close is forced. Without `force` the client keeps its connections open
   * when the broker refuses the leave (a coordinator that moved, after a broker
   * restart) or when a stream is still open (one that finished reopening while
   * this method waited), and an open connection keeps the process alive until
   * the broker drops it, ten minutes later by default. A failure is a warning:
   * the broker expires the membership after the session timeout.
   */
  async disconnect(): Promise<void> {
    this.stopping = true;
    for (const lane of this.lanes.values()) {
      clearTimeout(lane.retryTimer);
    }
    this.wake();
    await this.until(() => this.inflight === 0);
    await this.stream?.close().catch((error: unknown) => {
      this.logger.warn(
        `The consumer stream did not close cleanly (${describeError(error)}).`,
      );
    });
    await this.reading;
    await this[PLATFORMATIC_CONSUMER].close(true).catch((error: unknown) => {
      this.logger.warn(
        `The consumer did not leave its group cleanly (${describeError(error)}); ` +
          'the broker drops the member after the session timeout.',
      );
    });
  }

  private selectRunner(config: KafkaConsumerRunConfig): LaneRunner {
    const { eachMessage, eachBatch, eachBatchAutoResolve = true } = config;
    if (eachBatch !== undefined) {
      return lane => this.runBatch(lane, eachBatch, eachBatchAutoResolve);
    }
    if (eachMessage !== undefined) {
      return lane => this.runMessage(lane, eachMessage);
    }
    throw new Error('run() needs an eachMessage or an eachBatch handler.');
  }

  private open(): Promise<PlatformaticMessagesStream> {
    return this[PLATFORMATIC_CONSUMER].consume({
      topics: this.topics,
      mode: 'committed',
      fallbackMode: this.settings.fallbackMode,
      autocommit: false,
    });
  }

  /**
   * Read the stream until the consumer disconnects. A stream that ends or
   * fails before that is reopened after a short delay; it then starts from the
   * committed offsets, and the lanes skip what they already handled.
   */
  private async readUntilStopped(
    first: PlatformaticMessagesStream,
  ): Promise<void> {
    let stream: PlatformaticMessagesStream | undefined = first;
    while (!this.stopping) {
      if (stream !== undefined) {
        await this.read(stream).catch((error: unknown) => {
          this.logger.warn(
            `The consumer stream failed (${describeError(error)}); reopening it ` +
              `in ${PLATFORMATIC_RESTART_DELAY_MS} ms from the committed offsets.`,
          );
        });
      }
      if (this.stopping) {
        return;
      }
      await delay(PLATFORMATIC_RESTART_DELAY_MS);
      stream = await this.reopen();
    }
  }

  private async reopen(): Promise<PlatformaticMessagesStream | undefined> {
    if (this.stopping) {
      return undefined;
    }
    const stream = await this.open().catch((error: unknown) => {
      this.logger.warn(
        `Could not reopen the consumer stream (${describeError(error)}); ` +
          `trying again in ${PLATFORMATIC_RESTART_DELAY_MS} ms.`,
      );
      return undefined;
    });
    this.stream = stream ?? this.stream;
    return stream;
  }

  private async read(stream: PlatformaticMessagesStream): Promise<void> {
    const iterator = stream[Symbol.asyncIterator]();
    while (!this.stopping) {
      await this.until(
        () => this.stopping || this.buffered < PLATFORMATIC_MAX_BUFFERED,
      );
      if (this.stopping) {
        return;
      }
      const next = await iterator.next();
      if (next.done === true) {
        return;
      }
      this.accept(next.value);
    }
  }

  private accept(message: PlatformaticMessage): void {
    const lane = this.laneOf(message.topic, message.partition);
    lane.queue.push(message);
    this.buffered++;
    this.pump();
  }

  private laneOf(topic: string, partition: number): Lane {
    const key = partitionKey(topic, partition);
    let lane = this.lanes.get(key);
    if (lane === undefined) {
      lane = { topic, partition, key, queue: [], handledThrough: -1n, busy: false };
      this.lanes.set(key, lane);
    }
    return lane;
  }

  /** Start runnable lanes, oldest first, up to the concurrency limit. */
  private pump(): void {
    const runner = this.runner;
    if (runner === undefined || this.stopping) {
      return;
    }
    for (const lane of [...this.lanes.values()]) {
      if (this.inflight >= this.limit) {
        return;
      }
      if (this.isRunnable(lane)) {
        this.start(lane, runner);
      }
    }
  }

  private isRunnable(lane: Lane): boolean {
    return (
      !lane.busy &&
      lane.queue.length > 0 &&
      lane.retryTimer === undefined &&
      !this.isPaused(lane)
    );
  }

  private isPaused(lane: Lane): boolean {
    return this.pausedTopics.has(lane.topic) || this.pausedPartitions.has(lane.key);
  }

  /**
   * Run one turn of a lane. When the turn ends the lane moves to the back of
   * the order, so a partition with more records waiting cannot go before one
   * that was waiting while it ran.
   */
  private start(lane: Lane, runner: LaneRunner): void {
    lane.busy = true;
    this.inflight++;
    void runner(lane).finally(() => {
      lane.busy = false;
      this.inflight--;
      if (this.lanes.delete(lane.key)) {
        this.lanes.set(lane.key, lane);
      }
      this.wake();
      this.pump();
    });
  }

  private async runMessage(
    lane: Lane,
    eachMessage: KafkaEachMessageHandler,
  ): Promise<void> {
    if (!this.dropStale(lane)) {
      return;
    }
    const message = lane.queue[0];
    try {
      await eachMessage({
        topic: lane.topic,
        partition: lane.partition,
        message: toConsumerMessage(message),
      });
    } catch {
      this.deferRetry(lane);
      return;
    }
    this.markHandled(lane, 1);
  }

  /**
   * Hand the partition's buffered records to the handler at once. A batch that
   * returns counts as resolved in full under `eachBatchAutoResolve`, as on
   * Confluent's client; otherwise only through the last offset it resolved.
   * What is not resolved runs again.
   */
  private async runBatch(
    lane: Lane,
    eachBatch: KafkaEachBatchHandler,
    autoResolve: boolean,
  ): Promise<void> {
    if (!this.dropStale(lane)) {
      return;
    }
    const messages = [...lane.queue];
    const positions = new Map(
      messages.map((message, index) => [String(message.offset), index]),
    );
    let resolved = -1;
    let failed = false;
    try {
      await eachBatch({
        batch: {
          topic: lane.topic,
          partition: lane.partition,
          messages: messages.map(toConsumerMessage),
        },
        resolveOffset: offset => {
          resolved = Math.max(resolved, positions.get(offset) ?? -1);
        },
      });
      if (autoResolve) {
        resolved = messages.length - 1;
      }
    } catch {
      failed = true;
    }
    if (resolved >= 0) {
      this.markHandled(lane, resolved + 1);
    }
    if (failed || resolved < messages.length - 1) {
      this.deferRetry(lane);
    }
  }

  /**
   * Drop what must not run from the head of the lane: every record when this
   * member no longer owns the partition, else records fetched in an earlier
   * group generation and records already handled. `true` when a record is
   * left to run.
   */
  private dropStale(lane: Lane): boolean {
    if (!this.isAssigned(lane)) {
      this.buffered -= lane.queue.length;
      lane.queue.length = 0;
      this.lanes.delete(lane.key);
      return false;
    }
    const generation = this[PLATFORMATIC_CONSUMER].generationId;
    while (lane.queue.length > 0 && isStale(lane, lane.queue[0], generation)) {
      lane.queue.shift();
      this.buffered--;
    }
    return lane.queue.length > 0;
  }

  private isAssigned(lane: Lane): boolean {
    const assignments = this[PLATFORMATIC_CONSUMER].assignments ?? [];
    return assignments.some(
      ({ topic, partitions }) =>
        topic === lane.topic && partitions.includes(lane.partition),
    );
  }

  /** Remove the first `count` records of a lane as done, and commit them. */
  private markHandled(lane: Lane, count: number): void {
    const done = lane.queue.splice(0, count);
    this.buffered -= done.length;
    const last = done[done.length - 1];
    lane.handledThrough = last.offset;
    if (this.settings.commit) {
      // A failed commit leaves the record to be delivered again, which is the
      // at-least-once contract: worth a warning, not a stop.
      void Promise.resolve(last.commit()).catch((error: unknown) => {
        this.logger.warn(
          `Could not commit ${lane.topic}[${lane.partition}] through offset ` +
            `${last.offset} (${describeError(error)}); those records may be ` +
            'delivered again.',
        );
      });
    }
  }

  /**
   * Run the lane's head again later. A paused partition waits for its resume,
   * which is when the transport wants it back; otherwise it waits the
   * redelivery delay.
   */
  private deferRetry(lane: Lane): void {
    if (this.isPaused(lane) || this.stopping) {
      return;
    }
    lane.retryTimer = setTimeout(() => {
      lane.retryTimer = undefined;
      this.pump();
    }, PLATFORMATIC_REDELIVERY_DELAY_MS);
  }

  private forgetPausedPartitionsOf(topic: string): void {
    for (const key of this.pausedPartitions) {
      if (key.startsWith(`${topic}:`)) {
        this.pausedPartitions.delete(key);
      }
    }
  }

  private until(condition: () => boolean): Promise<void> {
    if (condition()) {
      return Promise.resolve();
    }
    return new Promise(resolve => {
      const check = () => {
        if (condition()) {
          resolve();
          return;
        }
        this.waiters.push(check);
      };
      this.waiters.push(check);
    });
  }

  private wake(): void {
    const waiters = this.waiters;
    this.waiters = [];
    for (const waiter of waiters) {
      waiter();
    }
  }
}

function isStale(
  lane: Lane,
  message: PlatformaticMessage,
  generation: number,
): boolean {
  const fetchedIn = message.metadata?.consumer?.generationId;
  return (
    message.offset <= lane.handledThrough ||
    (fetchedIn !== undefined && fetchedIn < generation)
  );
}

function describeError(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

function partitionKey(topic: string, partition: number): string {
  return `${topic}:${partition}`;
}

function delay(ms: number): Promise<void> {
  return new Promise(resolve => setTimeout(resolve, ms));
}

/** A client record in the module's KafkaJS-shaped message form. */
export function toConsumerMessage(
  message: PlatformaticMessage,
): KafkaConsumerMessage {
  return {
    key: message.key ?? null,
    value: message.value ?? null,
    partition: message.partition,
    offset: String(message.offset),
    timestamp: String(message.timestamp),
    headers: toHeaders(message.headerEntries ?? []),
  };
}

/** Header entries as an object; a repeated header becomes an array. */
function toHeaders(entries: [Buffer, Buffer][]): KafkaMessageHeaders {
  const headers: KafkaMessageHeaders = {};
  for (const [rawName, value] of entries) {
    const name = rawName.toString();
    const existing = headers[name];
    if (existing === undefined) {
      headers[name] = value;
    } else if (Array.isArray(existing)) {
      existing.push(value);
    } else {
      headers[name] = [existing, value];
    }
  }
  return headers;
}
