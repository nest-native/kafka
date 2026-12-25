import assert from 'node:assert/strict';
import { afterEach, beforeEach, describe, it, mock } from 'node:test';
import { Logger } from '@nestjs/common';
import type { KafkaEachBatchPayload, KafkaEachMessagePayload } from '../driver';
import {
  PLATFORMATIC_MAX_BUFFERED,
  PLATFORMATIC_REDELIVERY_DELAY_MS,
  PLATFORMATIC_RESTART_DELAY_MS,
} from '../platformatic';
import type { PlatformaticConsumerSettings } from '../platformatic/platformatic-config';
import {
  PlatformaticConsumerAdapter,
  toConsumerMessage,
} from '../platformatic/platformatic-consumer';
import { PLATFORMATIC_CONSUMER } from '../platformatic/platformatic-producer';
import type {
  PlatformaticAssignment,
  PlatformaticMessage,
  PlatformaticMessagesStream,
  PlatformaticModule,
} from '../platformatic/platformatic-types';

/** Let every queued promise callback and immediate run. */
async function settle(): Promise<void> {
  for (let round = 0; round < 20; round++) {
    await new Promise(resolve => setImmediate(resolve));
  }
}

/** A stream the test feeds by hand, as the client's `MessagesStream` is read. */
class ScriptedStream implements PlatformaticMessagesStream {
  closed = false;
  /** Ended or failed: the client has destroyed it, and no longer counts it. */
  finished = false;

  /** Records pushed that the reader has not taken yet. */
  get unread(): number {
    return this.queue.length;
  }

  private readonly queue: (IteratorResult<PlatformaticMessage> | Error)[] = [];
  private waiting?: (item: IteratorResult<PlatformaticMessage> | Error) => void;

  push(message: PlatformaticMessage): void {
    this.deliver({ value: message, done: false });
  }

  end(): void {
    this.finished = true;
    this.deliver({ value: undefined, done: true });
  }

  fail(error: Error): void {
    this.finished = true;
    this.deliver(error);
  }

  async close(): Promise<void> {
    this.closed = true;
    this.end();
  }

  [Symbol.asyncIterator](): AsyncIterator<PlatformaticMessage> {
    return {
      next: async () => {
        const item =
          this.queue.shift() ??
          (await new Promise<IteratorResult<PlatformaticMessage> | Error>(resolve => {
            this.waiting = resolve;
          }));
        if (item instanceof Error) {
          throw item;
        }
        return item;
      },
    };
  }

  private deliver(item: IteratorResult<PlatformaticMessage> | Error): void {
    const waiting = this.waiting;
    if (waiting) {
      this.waiting = undefined;
      waiting(item);
      return;
    }
    this.queue.push(item);
  }
}

interface Harness {
  adapter: PlatformaticConsumerAdapter;
  streams: ScriptedStream[];
  consumeOptions: Record<string, unknown>[];
  constructed: Record<string, unknown>[];
  client: {
    assignments: PlatformaticAssignment[] | null;
    generationId: number;
    closed: number;
    failNextConsume: boolean;
    refuseLeave: boolean;
    consumeGate: Promise<void> | undefined;
  };
  commits: string[];
  message(partition: number, offset: number, extra?: Partial<PlatformaticMessage>): PlatformaticMessage;
}

function harness(settings: Partial<PlatformaticConsumerSettings> = {}): Harness {
  const streams: ScriptedStream[] = [];
  const consumeOptions: Record<string, unknown>[] = [];
  const constructed: Record<string, unknown>[] = [];
  const commits: string[] = [];
  const client = {
    assignments: [{ topic: 't', partitions: [0, 1, 2] }] as PlatformaticAssignment[] | null,
    groupId: 'g',
    memberId: 'm',
    generationId: 1,
    coordinatorId: 1,
    closed: 0,
    failNextConsume: false,
    refuseLeave: false,
    consumeGate: undefined as Promise<void> | undefined,
    async consume(options: Record<string, unknown>) {
      consumeOptions.push(options);
      await client.consumeGate;
      if (client.failNextConsume) {
        client.failNextConsume = false;
        throw new Error('group join failed');
      }
      const stream = new ScriptedStream();
      streams.push(stream);
      return stream;
    },
    // As the real client closes: without `force` an open stream or a refused
    // LeaveGroup leaves its connections open; with it they are closed anyway,
    // and the refusal still rejects.
    async close(force = false) {
      const open = streams.filter(stream => !stream.finished);
      if (open.length > 0 && !force) {
        throw new Error('Cannot leave group while consuming messages.');
      }
      await Promise.all(open.map(stream => stream.close()));
      if (client.refuseLeave && !force) {
        throw new Error('This is not the correct coordinator.');
      }
      client.closed++;
      if (client.refuseLeave) {
        throw new Error('This is not the correct coordinator.');
      }
    },
  };
  const module = {
    Consumer: class {
      constructor(options: Record<string, unknown>) {
        constructed.push(options);
        // biome-ignore lint/correctness/noConstructorReturn: the double is the shared client object
        return client;
      }
    },
  } as unknown as PlatformaticModule;
  const adapter = new PlatformaticConsumerAdapter(module, {
    client: { groupId: 'g' },
    fallbackMode: 'latest',
    commit: true,
    ...settings,
  });
  return {
    adapter,
    streams,
    consumeOptions,
    constructed,
    client,
    commits,
    message: (partition, offset, extra = {}) => ({
      topic: 't',
      partition,
      offset: BigInt(offset),
      timestamp: 1_700_000_000_000n,
      value: Buffer.from(`${partition}:${offset}`),
      headerEntries: [],
      metadata: { consumer: { generationId: client.generationId } },
      commit: () => {
        commits.push(`${partition}:${offset}`);
      },
      ...extra,
    }),
  };
}

describe('PlatformaticConsumerAdapter', () => {
  let warnings: string[] = [];

  beforeEach(() => {
    mock.timers.enable({ apis: ['setTimeout'] });
    warnings = [];
    mock.method(Logger.prototype, 'warn', (message: string) => {
      warnings.push(message);
    });
  });

  afterEach(() => {
    mock.timers.reset();
    mock.restoreAll();
  });

  it('constructs the client from its settings and exposes it for transactions', async () => {
    const { adapter, constructed, client } = harness();
    assert.deepEqual(constructed, [{ groupId: 'g' }]);
    assert.equal(adapter[PLATFORMATIC_CONSUMER], client);
    await adapter.connect();
  });

  it('refuses a topic pattern, which this client cannot subscribe to', async () => {
    const { adapter } = harness();
    await assert.rejects(
      adapter.subscribe({ topics: ['t', /^orders\./] }),
      /^Error: @platformatic\/kafka subscribes to topic names only, so the pattern \/\^orders\\\.\/ cannot be consumed with this driver\./,
    );
  });

  it('needs a handler to run', async () => {
    const { adapter } = harness();
    await assert.rejects(adapter.run({}), /^Error: run\(\) needs an eachMessage or an eachBatch handler\.$/);
  });

  it('consumes the subscribed topics from the committed offsets, with its own commits', async () => {
    const { adapter, consumeOptions } = harness({ fallbackMode: 'earliest' });
    await adapter.subscribe({ topics: ['t', 'u'] });
    await adapter.run({ eachMessage: async () => {} });
    assert.deepEqual(consumeOptions, [
      { topics: ['t', 'u'], mode: 'committed', fallbackMode: 'earliest', autocommit: false },
    ]);
    await adapter.disconnect();
  });

  it('runs a partition in order, commits each record once handled, and maps it to the module shape', async () => {
    const { adapter, streams, commits, message } = harness();
    const seen: KafkaEachMessagePayload[] = [];
    await adapter.subscribe({ topics: ['t'] });
    await adapter.run({ eachMessage: async payload => void seen.push(payload) });

    streams[0].push(message(0, 5));
    streams[0].push(message(0, 6));
    await settle();

    assert.deepEqual(
      seen.map(({ topic, partition, message: m }) => [topic, partition, String(m.offset), String(m.value)]),
      [
        ['t', 0, '5', '0:5'],
        ['t', 0, '6', '0:6'],
      ],
    );
    assert.equal(seen[0].message.timestamp, '1700000000000');
    assert.deepEqual(commits, ['0:5', '0:6']);
    await adapter.disconnect();
  });

  it('commits nothing when the caller turned commits off, and survives a failed commit', async () => {
    const off = harness({ commit: false });
    await off.adapter.subscribe({ topics: ['t'] });
    await off.adapter.run({ eachMessage: async () => {} });
    off.streams[0].push(off.message(0, 1));
    await settle();
    assert.deepEqual(off.commits, []);
    await off.adapter.disconnect();

    const failing = harness();
    let handled = 0;
    await failing.adapter.subscribe({ topics: ['t'] });
    await failing.adapter.run({ eachMessage: async () => void handled++ });
    failing.streams[0].push(
      failing.message(0, 1, { commit: () => Promise.reject('coordinator moved') }),
    );
    failing.streams[0].push(failing.message(0, 2));
    await settle();
    assert.equal(handled, 2);
    assert.deepEqual(warnings, [
      'Could not commit t[0] through offset 1 (coordinator moved); those records may be delivered again.',
    ]);
    await failing.adapter.disconnect();
  });

  it('runs up to partitionsConsumedConcurrently partitions at once, one record each', async () => {
    const { adapter, streams, message } = harness();
    const running: string[] = [];
    const release: (() => void)[] = [];
    await adapter.subscribe({ topics: ['t'] });
    await adapter.run({
      partitionsConsumedConcurrently: 2,
      eachMessage: ({ partition, message: m }) => {
        running.push(`${partition}:${String(m.offset)}`);
        return new Promise(resolve => release.push(resolve));
      },
    });

    for (const [partition, offset] of [
      [0, 1],
      [0, 2],
      [1, 1],
      [2, 1],
    ]) {
      streams[0].push(message(partition, offset));
    }
    await settle();
    assert.deepEqual(running, ['0:1', '1:1'], 'two partitions, never two records of one');

    release.shift()?.();
    await settle();
    assert.deepEqual(running, ['0:1', '1:1', '2:1'], 'the waiting partition goes before the busy one');

    while (release.length > 0) {
      release.shift()?.();
      await settle();
    }
    assert.deepEqual(running, ['0:1', '1:1', '2:1', '0:2']);
    await adapter.disconnect();
  });

  it('runs a failed record again after the redelivery delay, before anything after it', async () => {
    const { adapter, streams, commits, message } = harness();
    const attempts: string[] = [];
    let failures = 1;
    await adapter.subscribe({ topics: ['t'] });
    await adapter.run({
      eachMessage: async ({ message: m }) => {
        attempts.push(String(m.offset));
        if (m.offset === '1' && failures-- > 0) {
          throw new Error('downstream');
        }
      },
    });

    streams[0].push(message(0, 1));
    streams[0].push(message(0, 2));
    await settle();
    assert.deepEqual(attempts, ['1']);

    mock.timers.tick(PLATFORMATIC_REDELIVERY_DELAY_MS - 1);
    await settle();
    assert.deepEqual(attempts, ['1']);

    mock.timers.tick(1);
    await settle();
    assert.deepEqual(attempts, ['1', '1', '2']);
    assert.deepEqual(commits, ['0:1', '0:2']);
    await adapter.disconnect();
  });

  it('holds a paused partition, or a paused topic, until it is resumed', async () => {
    const { adapter, streams, message } = harness();
    const seen: string[] = [];
    await adapter.subscribe({ topics: ['t'] });
    await adapter.run({
      partitionsConsumedConcurrently: 3,
      eachMessage: async ({ partition, message: m }) => void seen.push(`${partition}:${String(m.offset)}`),
    });

    adapter.pause([{ topic: 't', partitions: [0] }]);
    streams[0].push(message(0, 1));
    streams[0].push(message(1, 1));
    await settle();
    assert.deepEqual(seen, ['1:1'], 'a sibling partition keeps flowing');

    adapter.resume([{ topic: 't', partitions: [0] }]);
    await settle();
    assert.deepEqual(seen, ['1:1', '0:1']);

    adapter.pause([{ topic: 't' }, { topic: 't', partitions: [2] }, { topic: 'other', partitions: [0] }]);
    streams[0].push(message(1, 2));
    streams[0].push(message(2, 1));
    await settle();
    assert.equal(seen.length, 2);

    // Resuming the topic clears its partition pauses too, and no other topic's.
    adapter.resume([{ topic: 't' }]);
    await settle();
    assert.deepEqual(seen, ['1:1', '0:1', '1:2', '2:1']);
    await adapter.disconnect();
  });

  it('leaves a record that failed on a paused partition for the resume', async () => {
    const { adapter, streams, message } = harness();
    const attempts: string[] = [];
    await adapter.subscribe({ topics: ['t'] });
    await adapter.run({
      eachMessage: async ({ topic, partition, message: m }) => {
        attempts.push(String(m.offset));
        if (attempts.length === 1) {
          // As the retry backoff does: pause the partition, then fail.
          adapter.pause([{ topic, partitions: [partition] }]);
          throw new Error('retry');
        }
      },
    });

    streams[0].push(message(0, 1));
    await settle();
    mock.timers.tick(PLATFORMATIC_REDELIVERY_DELAY_MS * 10);
    await settle();
    assert.deepEqual(attempts, ['1'], 'no timer while paused');

    adapter.resume([{ topic: 't', partitions: [0] }]);
    await settle();
    assert.deepEqual(attempts, ['1', '1']);
    await adapter.disconnect();
  });

  it('drops the records of a partition this member no longer owns', async () => {
    const { adapter, streams, client, message } = harness();
    const seen: string[] = [];
    await adapter.subscribe({ topics: ['t'] });
    await adapter.run({
      eachMessage: async ({ partition, message: m }) => void seen.push(`${partition}:${String(m.offset)}`),
    });

    client.assignments = [{ topic: 't', partitions: [1] }];
    streams[0].push(message(0, 1));
    streams[0].push(message(1, 1));
    await settle();
    assert.deepEqual(seen, ['1:1']);

    client.assignments = null;
    streams[0].push(message(1, 2));
    await settle();
    assert.deepEqual(seen, ['1:1']);

    // Owned again: the lane starts afresh.
    client.assignments = [{ topic: 't', partitions: [0, 1] }];
    streams[0].push(message(0, 2));
    await settle();
    assert.deepEqual(seen, ['1:1', '0:2']);
    await adapter.disconnect();
  });

  it('drops a batch for a partition this member no longer owns', async () => {
    const { adapter, streams, client, message } = harness();
    const batches: number[] = [];
    await adapter.subscribe({ topics: ['t'] });
    await adapter.run({ eachBatch: async ({ batch }) => void batches.push(batch.partition) });
    client.assignments = [{ topic: 't', partitions: [1] }];
    streams[0].push(message(0, 1));
    streams[0].push(message(1, 1));
    await settle();
    assert.deepEqual(batches, [1]);
    await adapter.disconnect();
  });

  it('skips a record handled already, and one fetched in an earlier generation', async () => {
    const { adapter, streams, client, message } = harness();
    const seen: string[] = [];
    await adapter.subscribe({ topics: ['t'] });
    await adapter.run({
      eachMessage: async ({ message: m }) => void seen.push(String(m.offset)),
    });

    streams[0].push(message(0, 1));
    streams[0].push(message(0, 2));
    await settle();
    // A rebalance: the stream reads again from the committed offset.
    streams[0].push(message(0, 2));
    client.generationId = 2;
    streams[0].push(message(0, 3, { metadata: { consumer: { generationId: 1 } } }));
    streams[0].push(message(0, 3, { metadata: undefined }));
    await settle();
    assert.deepEqual(seen, ['1', '2', '3']);
    await adapter.disconnect();
  });

  it('runs a batch of what a partition has buffered, committing through the last resolved offset', async () => {
    const { adapter, streams, commits, message } = harness();
    const batches: string[][] = [];
    const plan: ((payload: KafkaEachBatchPayload) => void)[] = [
      // Returns without resolving anything: all of it runs again.
      () => {},
      // Resolves the first record only: the rest runs again.
      ({ batch, resolveOffset }) => resolveOffset(String(batch.messages[0].offset)),
      // Resolves an offset it was not given, then everything.
      ({ batch, resolveOffset }) => {
        resolveOffset('999');
        for (const m of batch.messages) {
          resolveOffset(String(m.offset));
        }
      },
    ];
    let release: () => void = () => {};
    const gate = new Promise<void>(resolve => {
      release = resolve;
    });
    await adapter.subscribe({ topics: ['t'] });
    await adapter.run({
      eachBatchAutoResolve: false,
      eachBatch: async payload => {
        batches.push(payload.batch.messages.map(m => String(m.offset)));
        if (batches.length === 1) {
          await gate;
        }
        plan.shift()?.(payload);
      },
    });

    streams[0].push(message(0, 1));
    await settle();
    streams[0].push(message(0, 2));
    streams[0].push(message(0, 3));
    await settle();
    release();
    await settle();
    assert.deepEqual(batches, [['1']]);
    assert.deepEqual(commits, [], 'nothing resolved, nothing committed');

    mock.timers.tick(PLATFORMATIC_REDELIVERY_DELAY_MS);
    await settle();
    assert.deepEqual(batches, [['1'], ['1', '2', '3']]);
    assert.deepEqual(commits, ['0:1']);

    mock.timers.tick(PLATFORMATIC_REDELIVERY_DELAY_MS);
    await settle();
    assert.deepEqual(batches, [['1'], ['1', '2', '3'], ['2', '3']]);
    assert.deepEqual(commits, ['0:1', '0:3']);
    await adapter.disconnect();
  });

  it('resolves a batch that returns in full by default, and retries one that throws past what it resolved', async () => {
    const { adapter, streams, commits, message } = harness();
    const batches: string[][] = [];
    let release: () => void = () => {};
    const gate = new Promise<void>(resolve => {
      release = resolve;
    });
    await adapter.subscribe({ topics: ['t'] });
    await adapter.run({
      eachBatch: async ({ batch, resolveOffset }) => {
        batches.push(batch.messages.map(m => String(m.offset)));
        if (batches.length === 1) {
          await gate;
          return;
        }
        if (batches.length === 2) {
          resolveOffset('2');
          throw new Error('downstream');
        }
      },
    });

    streams[0].push(message(0, 1));
    await settle();
    streams[0].push(message(0, 2));
    streams[0].push(message(0, 3));
    await settle();
    release();
    await settle();
    assert.deepEqual(batches, [['1'], ['2', '3']]);
    assert.deepEqual(commits, ['0:1', '0:2']);

    mock.timers.tick(PLATFORMATIC_REDELIVERY_DELAY_MS);
    await settle();
    assert.deepEqual(batches, [['1'], ['2', '3'], ['3']]);
    assert.deepEqual(commits, ['0:1', '0:2', '0:3']);
    await adapter.disconnect();
  });

  it('stops reading once the buffer is full, and reads on as records are handled', async () => {
    const { adapter, streams, message } = harness();
    let hold = true;
    const pending: (() => void)[] = [];
    await adapter.subscribe({ topics: ['t'] });
    await adapter.run({
      eachMessage: () =>
        hold ? new Promise<void>(resolve => pending.push(resolve)) : Promise.resolve(),
    });

    for (let offset = 0; offset < PLATFORMATIC_MAX_BUFFERED + 2; offset++) {
      streams[0].push(message(0, offset));
    }
    await settle();
    assert.equal(streams[0].unread, 2, 'the reader stopped at the cap');

    pending.shift()?.();
    await settle();
    assert.equal(streams[0].unread, 1, 'one handled, one more read');

    // A disconnect stops the reader that waits at the cap, and waits for the
    // record still running.
    pending.shift()?.();
    await settle();
    assert.equal(streams[0].unread, 0, 'the last record read');
    const disconnected = adapter.disconnect();
    await settle();
    hold = false;
    pending.shift()?.();
    await disconnected;
    assert.equal(streams[0].closed, true);
  });

  it('reopens the stream after a delay when it fails or ends, and retries a failed open', async () => {
    const { adapter, streams, client, consumeOptions, message } = harness();
    const seen: string[] = [];
    await adapter.subscribe({ topics: ['t'] });
    await adapter.run({ eachMessage: async ({ message: m }) => void seen.push(String(m.offset)) });

    streams[0].fail(new Error('connection lost'));
    await settle();
    client.failNextConsume = true;
    mock.timers.tick(PLATFORMATIC_RESTART_DELAY_MS);
    await settle();
    assert.equal(consumeOptions.length, 2, 'the failed open was attempted');
    assert.equal(streams.length, 1);
    assert.deepEqual(warnings, [
      'The consumer stream failed (connection lost); reopening it in 1000 ms from the committed offsets.',
      'Could not reopen the consumer stream (group join failed); trying again in 1000 ms.',
    ]);

    mock.timers.tick(PLATFORMATIC_RESTART_DELAY_MS);
    await settle();
    assert.equal(streams.length, 2);
    streams[1].push(message(0, 1));
    await settle();
    assert.deepEqual(seen, ['1']);

    streams[1].end();
    await settle();
    mock.timers.tick(PLATFORMATIC_RESTART_DELAY_MS);
    await settle();
    assert.equal(streams.length, 3);
    await adapter.disconnect();
    assert.equal(streams[2].closed, true);
  });

  it('opens no stream once a disconnect began during the restart delay', async () => {
    const { adapter, streams, consumeOptions } = harness();
    await adapter.subscribe({ topics: ['t'] });
    await adapter.run({ eachMessage: async () => {} });
    streams[0].end();
    await settle();
    const disconnected = adapter.disconnect();
    mock.timers.tick(PLATFORMATIC_RESTART_DELAY_MS);
    await disconnected;
    assert.equal(consumeOptions.length, 1);
  });

  it('waits for running handlers on disconnect, starts nothing new, and leaves the group', async () => {
    const { adapter, streams, client, message } = harness();
    const started: string[] = [];
    let release: () => void = () => {};
    await adapter.subscribe({ topics: ['t'] });
    await adapter.run({
      eachMessage: async ({ message: m }) => {
        started.push(String(m.offset));
        if (m.offset === '1') {
          await new Promise<void>(resolve => {
            release = resolve;
          });
          throw new Error('fails during shutdown');
        }
      },
    });
    streams[0].push(message(0, 1));
    streams[0].push(message(0, 2));
    await settle();

    let done = false;
    const disconnected = adapter.disconnect().then(() => {
      done = true;
    });
    await settle();
    assert.equal(done, false, 'a handler is still running');
    release();
    await disconnected;
    assert.deepEqual(started, ['1']);
    assert.equal(streams[0].closed, true);
    assert.equal(client.closed, 1);
  });

  it('waits on disconnect for every handler still running, not just the first to finish', async () => {
    const { adapter, streams, client, message } = harness();
    const release: (() => void)[] = [];
    await adapter.subscribe({ topics: ['t'] });
    await adapter.run({
      partitionsConsumedConcurrently: 2,
      eachMessage: () => new Promise<void>(resolve => release.push(resolve)),
    });
    streams[0].push(message(0, 1));
    streams[0].push(message(1, 1));
    await settle();
    assert.equal(release.length, 2);

    let done = false;
    const disconnected = adapter.disconnect().then(() => {
      done = true;
    });
    release.shift()?.();
    await settle();
    assert.equal(done, false, 'one handler is still running');
    assert.equal(client.closed, 0);
    release.shift()?.();
    await disconnected;
    assert.equal(client.closed, 1);
  });

  it('disconnects a consumer that never ran, and one with a pending retry', async () => {
    const idle = harness();
    await idle.adapter.disconnect();
    assert.equal(idle.client.closed, 1);

    const retrying = harness();
    await retrying.adapter.subscribe({ topics: ['t'] });
    await retrying.adapter.run({
      eachMessage: async () => {
        throw new Error('always');
      },
    });
    retrying.streams[0].push(retrying.message(0, 1));
    await settle();
    await retrying.adapter.disconnect();
    mock.timers.tick(PLATFORMATIC_REDELIVERY_DELAY_MS);
    assert.equal(retrying.client.closed, 1);
  });

  it('closes the connections when the broker refuses the leave', async () => {
    const { adapter, client } = harness();
    await adapter.subscribe({ topics: ['t'] });
    await adapter.run({ eachMessage: async () => {} });
    client.refuseLeave = true;

    await adapter.disconnect();

    assert.equal(client.closed, 1);
    assert.deepEqual(warnings, [
      'The consumer did not leave its group cleanly (This is not the correct ' +
        'coordinator.); the broker drops the member after the session timeout.',
    ]);
  });

  it('closes a stream that finishes reopening during disconnect', async () => {
    const { adapter, streams, client } = harness();
    await adapter.subscribe({ topics: ['t'] });
    await adapter.run({ eachMessage: async () => {} });
    let joined!: () => void;
    client.consumeGate = new Promise(resolve => {
      joined = resolve;
    });
    streams[0].end();
    await settle();
    mock.timers.tick(PLATFORMATIC_RESTART_DELAY_MS);
    await settle();

    const disconnected = adapter.disconnect();
    await settle();
    joined();
    await disconnected;

    assert.equal(streams.length, 2);
    assert.equal(streams[1].closed, true);
    assert.equal(client.closed, 1);
  });

  it('leaves the group even when its stream fails to close', async () => {
    const { adapter, streams, client } = harness();
    await adapter.subscribe({ topics: ['t'] });
    await adapter.run({ eachMessage: async () => {} });
    const close = streams[0].close.bind(streams[0]);
    streams[0].close = async () => {
      await close();
      throw new Error('stream close failed');
    };

    await adapter.disconnect();

    assert.equal(client.closed, 1);
    assert.deepEqual(warnings, [
      'The consumer stream did not close cleanly (stream close failed).',
    ]);
  });
});

describe('toConsumerMessage', () => {
  it('defaults an absent key, value and headers, and gathers a repeated header into an array', () => {
    const base = {
      topic: 't',
      partition: 0,
      offset: 3n,
      timestamp: 4n,
      commit: () => {},
    };
    assert.deepEqual(toConsumerMessage(base), {
      key: null,
      value: null,
      partition: 0,
      offset: '3',
      timestamp: '4',
      headers: {},
    });

    const header = (name: string, value: string): [Buffer, Buffer] => [
      Buffer.from(name),
      Buffer.from(value),
    ];
    const message = toConsumerMessage({
      ...base,
      key: Buffer.from('k'),
      value: null,
      headerEntries: [header('a', '1'), header('a', '2'), header('a', '3'), header('b', '4')],
    });
    assert.deepEqual(message.key, Buffer.from('k'));
    assert.deepEqual(
      Object.fromEntries(
        Object.entries(message.headers ?? {}).map(([name, value]) => [
          name,
          Array.isArray(value) ? value.map(String) : String(value),
        ]),
      ),
      { a: ['1', '2', '3'], b: '4' },
    );
  });
});
