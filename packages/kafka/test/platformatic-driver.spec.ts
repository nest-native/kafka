import assert from 'node:assert/strict';
import Module from 'node:module';
import { afterEach, describe, it } from 'node:test';
import type { KafkaDriverConsumer } from '../driver';
import {
  DEFAULT_PLATFORMATIC_CLIENT_ID,
  createPlatformaticDriver,
  toPlatformaticBaseOptions,
} from '../platformatic';
import {
  toPlatformaticConsumerSettings,
  toPlatformaticProducerOptions,
} from '../platformatic/platformatic-config';
import {
  PLATFORMATIC_CONSUMER,
  PlatformaticProducerAdapter,
  callClient,
  findProtocolCode,
  toMessageToProduce,
} from '../platformatic/platformatic-producer';
import type {
  PlatformaticOffsetMessage,
  PlatformaticProducer,
  PlatformaticTransaction,
} from '../platformatic/platformatic-types';

type ModuleLoad = (request: string, parent: unknown, isMain: boolean) => unknown;
const moduleWithLoad = Module as unknown as { _load: ModuleLoad };
const realLoad = moduleWithLoad._load;

/**
 * Intercept `require('@platformatic/kafka')`, so the factory runs without the
 * optional peer. Every other require falls through to the real loader.
 */
function stubPlatformaticModule(replacement: unknown | (() => never)): void {
  moduleWithLoad._load = (request, parent, isMain) => {
    if (request === '@platformatic/kafka') {
      return typeof replacement === 'function'
        ? (replacement as () => never)()
        : replacement;
    }
    return realLoad(request, parent, isMain);
  };
}

/** A broker failure as the client reports one, wrapped the way it wraps them. */
function protocolFailure(apiCode: number): Error {
  const inner = Object.assign(new Error('Broker refused'), { apiCode });
  return Object.assign(new AggregateError([inner], 'Produce failed'), {
    code: 'PLT_KFK_MULTIPLE',
  });
}

describe('toPlatformaticBaseOptions', () => {
  it('maps brokers and clientId, and defaults the clientId the client requires', () => {
    assert.deepEqual(toPlatformaticBaseOptions({ brokers: ['a:9092'] }), {
      clientId: DEFAULT_PLATFORMATIC_CLIENT_ID,
      bootstrapBrokers: ['a:9092'],
    });
    assert.deepEqual(
      toPlatformaticBaseOptions({
        brokers: ['a:9092'],
        clientId: 'orders',
        requestTimeout: 5_000,
      }),
      { requestTimeout: 5_000, clientId: 'orders', bootstrapBrokers: ['a:9092'] },
    );
  });

  it('turns ssl into tls options, and upper-cases a KafkaJS-style SASL mechanism', () => {
    const ca = 'certificate';
    assert.deepEqual(
      toPlatformaticBaseOptions({
        brokers: [],
        ssl: true,
        sasl: { mechanism: 'scram-sha-512', username: 'u', password: 'p' },
      }),
      {
        clientId: DEFAULT_PLATFORMATIC_CLIENT_ID,
        bootstrapBrokers: [],
        tls: {},
        sasl: { mechanism: 'SCRAM-SHA-512', username: 'u', password: 'p' },
      },
    );
    const withCa = toPlatformaticBaseOptions({ brokers: [], ssl: { ca } });
    assert.deepEqual(withCa.tls, { ca });
    assert.equal('tls' in toPlatformaticBaseOptions({ brokers: [], ssl: false }), false);
  });

  it('passes a SASL value without a string mechanism through unchanged', () => {
    const provider = { mechanism: 'OAUTHBEARER', token: () => 'token' };
    const sasl = { mechanism: undefined, provider };
    assert.equal(toPlatformaticBaseOptions({ brokers: [], sasl }).sasl, sasl);
    assert.equal(
      toPlatformaticBaseOptions({ brokers: [], sasl: 'opaque' }).sasl,
      'opaque',
    );
    assert.equal(toPlatformaticBaseOptions({ brokers: [], sasl: null }).sasl, null);
  });

  it('refuses librdkafka properties, which the client would silently ignore', () => {
    assert.throws(
      () =>
        toPlatformaticBaseOptions({
          brokers: [],
          'socket.keepalive.enable': true,
          'metadata.max.age.ms': 1,
        }),
      /^Error: The client configuration has librdkafka properties \(socket\.keepalive\.enable, metadata\.max\.age\.ms\), which @platformatic\/kafka does not read\./,
    );
  });
});

describe('toPlatformaticConsumerSettings', () => {
  const base = { clientId: 'c', bootstrapBrokers: ['a:9092'] };

  it('keeps the client autocommit off, and starts a new group at latest by default', () => {
    assert.deepEqual(
      toPlatformaticConsumerSettings(base, { groupId: 'g', sessionTimeout: 10_000 }),
      {
        client: { ...base, sessionTimeout: 10_000, groupId: 'g', autocommit: false },
        fallbackMode: 'latest',
        commit: true,
      },
    );
  });

  it('maps fromBeginning to earliest and enable.auto.commit false to no commits', () => {
    const settings = toPlatformaticConsumerSettings(base, {
      groupId: 'g',
      fromBeginning: true,
      'enable.auto.commit': false,
      autocommit: true,
    });
    assert.equal(settings.fallbackMode, 'earliest');
    assert.equal(settings.commit, false);
    assert.equal(settings.client.autocommit, false);
  });

  it('requires a group id and refuses other librdkafka properties', () => {
    assert.throws(
      () => toPlatformaticConsumerSettings(base, {}),
      /^Error: @platformatic\/kafka needs a consumer groupId\./,
    );
    assert.throws(
      () => toPlatformaticConsumerSettings(base, { groupId: '' }),
      /needs a consumer groupId/,
    );
    assert.throws(
      () =>
        toPlatformaticConsumerSettings(base, {
          groupId: 'g',
          'fetch.wait.max.ms': 100,
        }),
      /^Error: The consumer configuration has librdkafka properties \(fetch\.wait\.max\.ms\)/,
    );
  });
});

describe('toPlatformaticProducerOptions', () => {
  it('makes a transactional producer idempotent, and asks the broker to create unknown topics', () => {
    const base = { clientId: 'c', bootstrapBrokers: [] };
    assert.deepEqual(toPlatformaticProducerOptions(base, { transactionalId: 't' }), {
      autocreateTopics: true,
      ...base,
      transactionalId: 't',
      idempotent: true,
    });
    assert.deepEqual(toPlatformaticProducerOptions(base, { acks: 1 }), {
      autocreateTopics: true,
      ...base,
      acks: 1,
    });
    // As librdkafka's producer does, unless the caller says otherwise.
    assert.equal(
      toPlatformaticProducerOptions(base, { autocreateTopics: false }).autocreateTopics,
      false,
    );
    assert.throws(
      () => toPlatformaticProducerOptions(base, { 'linger.ms': 5 }),
      /^Error: The producer configuration has librdkafka properties \(linger\.ms\)/,
    );
  });
});

describe('toMessageToProduce', () => {
  it('encodes strings, keeps buffers, and drops absent fields', () => {
    const value = Buffer.from('v');
    assert.deepEqual(toMessageToProduce('t', { key: 'k', value }), {
      topic: 't',
      key: Buffer.from('k'),
      value,
    });
    assert.deepEqual(toMessageToProduce('t', { key: null, value: null }), {
      topic: 't',
    });
  });

  it('maps partition and timestamp, and writes a repeated header once per value', () => {
    const record = toMessageToProduce('t', {
      value: 'v',
      partition: 2,
      timestamp: '1700000000000',
      headers: { a: ['1', Buffer.from('2')], b: '3', skipped: undefined },
    });
    assert.equal(record.partition, 2);
    assert.equal(record.timestamp, 1_700_000_000_000n);
    const headers = [...(record.headers ?? new Map())].map(([name, value]) => [
      name.toString(),
      value.toString(),
    ]);
    assert.deepEqual(headers, [
      ['a', '1'],
      ['a', '2'],
      ['b', '3'],
    ]);
  });
});

describe('findProtocolCode and callClient', () => {
  it('finds the first specific protocol code, however deeply it is wrapped', () => {
    assert.equal(findProtocolCode(protocolFailure(10)), 10);
    assert.equal(
      findProtocolCode({ errors: [{ apiCode: 0 }, { errors: [{ apiCode: 87 }] }] }),
      87,
    );
    assert.equal(findProtocolCode({ errors: [{ apiCode: 0 }] }), undefined);
    // A keyless record on a compacted topic: a code-less record error the
    // client tags -1, then the partition's INVALID_RECORD.
    assert.equal(findProtocolCode({ errors: [{ apiCode: -1 }, { apiCode: 87 }] }), 87);
    assert.equal(findProtocolCode({ errors: [{ apiCode: -1 }] }), -1);
    assert.equal(findProtocolCode({ apiCode: 'x' }), undefined);
    assert.equal(findProtocolCode(null), undefined);
    assert.equal(findProtocolCode('boom'), undefined);
  });

  it('rethrows a broker failure with its numeric code, keeping the original as cause', async () => {
    const original = protocolFailure(29);
    const thrown = await callClient(() => Promise.reject(original)).catch(
      (error: unknown) => error,
    );
    assert.ok(thrown instanceof Error);
    assert.equal((thrown as Error & { code: number }).code, 29);
    assert.equal(thrown.message, 'Produce failed');
    assert.equal((thrown as Error & { cause: unknown }).cause, original);
  });

  it('rethrows anything else untouched', async () => {
    const plain = new Error('network');
    await assert.rejects(callClient(() => Promise.reject(plain)), error => error === plain);
    const notAnError = { apiCode: 10 };
    await assert.rejects(
      callClient(() => Promise.reject(notAnError)),
      error => error === notAnError,
    );
    assert.equal(await callClient(() => Promise.resolve(7)), 7);
  });
});

/** A producer double that records what it was asked to send. */
function fakeProducer(
  result = { offsets: [{ topic: 't', partition: 1, offset: 41n }] },
): PlatformaticProducer & {
  sent: unknown[];
  closed: number;
  transaction: PlatformaticTransaction & { calls: unknown[] };
} {
  const calls: unknown[] = [];
  const transaction = {
    calls,
    send: async (options: unknown) => {
      calls.push(['send', options]);
      return result;
    },
    addConsumer: async (consumer: unknown) => {
      calls.push(['addConsumer', consumer]);
    },
    addOffset: async (message: PlatformaticOffsetMessage) => {
      calls.push(['addOffset', message]);
    },
    commit: async () => {
      calls.push(['commit']);
    },
    abort: async () => {
      calls.push(['abort']);
    },
  };
  const producer = {
    sent: [] as unknown[],
    closed: 0,
    transaction,
    send: async (options: unknown) => {
      producer.sent.push(options);
      return result;
    },
    beginTransaction: async () => transaction,
    close: async () => {
      producer.closed++;
    },
  };
  return producer;
}

describe('PlatformaticProducerAdapter', () => {
  it('sends one record or a batch as one request, and reports each partition offset', async () => {
    const producer = fakeProducer();
    const adapter = new PlatformaticProducerAdapter(producer);
    await adapter.connect();

    const metadata = await adapter.send({ topic: 't', messages: [{ value: 'a' }] });
    assert.deepEqual(metadata, [
      { topicName: 't', partition: 1, errorCode: 0, baseOffset: '41', offset: '41' },
    ]);
    await adapter.sendBatch({
      topicMessages: [
        { topic: 't', messages: [{ value: 'b' }] },
        { topic: 'u', messages: [{ value: 'c' }] },
      ],
    });
    assert.deepEqual(producer.sent[1], {
      messages: [
        { topic: 't', value: Buffer.from('b') },
        { topic: 'u', value: Buffer.from('c') },
      ],
    });

    await adapter.disconnect();
    assert.equal(producer.closed, 1);
  });

  it('sends nothing for an empty batch, and tolerates a result without offsets', async () => {
    const producer = fakeProducer({} as never);
    const adapter = new PlatformaticProducerAdapter(producer);
    assert.deepEqual(await adapter.sendBatch({}), []);
    assert.deepEqual(await adapter.send({ topic: 't', messages: [] }), []);
    assert.equal(producer.sent.length, 0);
    assert.deepEqual(await adapter.send({ topic: 't', messages: [{ value: 'a' }] }), []);
  });

  it('runs a transaction, committing each offset one below the next offset to read', async () => {
    const producer = fakeProducer();
    const adapter = new PlatformaticProducerAdapter(producer);
    const inner = {
      groupId: 'g',
      memberId: 'm',
      generationId: 3,
      coordinatorId: 1,
    };
    const consumer = { [PLATFORMATIC_CONSUMER]: inner } as unknown as KafkaDriverConsumer;

    const transaction = await adapter.transaction();
    await transaction.send({ topic: 'out', messages: [{ value: 'a' }] });
    await transaction.sendBatch({ topicMessages: [{ topic: 'out', messages: [{ value: 'b' }] }] });
    await transaction.sendBatch({});
    await transaction.sendOffsets({
      consumer,
      topics: [{ topic: 'in', partitions: [{ partition: 0, offset: '10' }, { partition: 2, offset: '5' }] }],
    });
    await transaction.commit();
    await transaction.abort();

    const membership = { consumer: { ...inner } };
    assert.deepEqual(producer.transaction.calls, [
      ['send', { messages: [{ topic: 'out', value: Buffer.from('a') }] }],
      ['send', { messages: [{ topic: 'out', value: Buffer.from('b') }] }],
      ['addConsumer', inner],
      ['addOffset', { topic: 'in', partition: 0, offset: 9n, metadata: membership }],
      ['addOffset', { topic: 'in', partition: 2, offset: 4n, metadata: membership }],
      ['commit'],
      ['abort'],
    ]);
  });

  it('refuses offsets for a consumer this driver did not create', async () => {
    const transaction = await new PlatformaticProducerAdapter(fakeProducer()).transaction();
    await assert.rejects(
      transaction.sendOffsets({ consumer: {} as KafkaDriverConsumer, topics: [] }),
      /^Error: sendOffsets needs a consumer created by the @platformatic\/kafka driver\.$/,
    );
  });
});

describe('createPlatformaticDriver', () => {
  afterEach(() => {
    moduleWithLoad._load = realLoad;
  });

  it('builds producers, consumers and an admin from one set of base options', async () => {
    const constructed: [string, unknown][] = [];
    const record = (kind: string) =>
      class {
        assignments = null;
        constructor(options: unknown) {
          constructed.push([kind, options]);
        }
        async listTopics() {
          return ['t'];
        }
        async close() {
          constructed.push([`${kind}.close`, undefined]);
        }
      };
    stubPlatformaticModule({
      Producer: record('Producer'),
      Consumer: record('Consumer'),
      Admin: record('Admin'),
    });

    const driver = createPlatformaticDriver(
      { brokers: ['a:9092'], clientId: 'orders' },
      { transactionalId: 'tx' },
    );
    driver.createProducer();
    driver.createConsumer({ groupId: 'g' });
    assert.throws(() => driver.createConsumer(), /needs a consumer groupId/);
    const admin = driver.createAdmin?.();
    assert.ok(admin);
    await admin.connect();
    assert.deepEqual(await admin.listTopics(), ['t']);
    await admin.disconnect();

    const base = { clientId: 'orders', bootstrapBrokers: ['a:9092'] };
    assert.deepEqual(constructed, [
      ['Producer', { autocreateTopics: true, ...base, transactionalId: 'tx', idempotent: true }],
      ['Consumer', { ...base, groupId: 'g', autocommit: false }],
      ['Admin', base],
      ['Admin.close', undefined],
    ]);
  });

  it('says the peer is missing when it is not installed', () => {
    stubPlatformaticModule(() => {
      throw Object.assign(new Error("Cannot find module '@platformatic/kafka'"), {
        code: 'MODULE_NOT_FOUND',
      });
    });
    assert.throws(
      () => createPlatformaticDriver({ brokers: [] }, {}),
      (error: Error & { cause?: { code?: string } }) => {
        assert.match(
          error.message,
          /^The optional peer "@platformatic\/kafka" is not installed\. Install it to use createPlatformaticDriver\.$/,
        );
        assert.equal(error.cause?.code, 'MODULE_NOT_FOUND');
        return true;
      },
    );
  });

  it('names the Node.js floor when the installed peer fails to load', () => {
    stubPlatformaticModule(() => {
      throw Object.assign(new Error('require() of ES Module'), {
        code: 'ERR_REQUIRE_ESM',
      });
    });
    assert.throws(
      () => createPlatformaticDriver({ brokers: [] }, {}),
      /^Error: The optional peer "@platformatic\/kafka" is installed but failed to load: require\(\) of ES Module\. .* \(running v\d+/,
    );
    stubPlatformaticModule(() => {
      throw 'not an error';
    });
    assert.throws(
      () => createPlatformaticDriver({ brokers: [] }, {}),
      /failed to load: not an error\./,
    );
  });
});
