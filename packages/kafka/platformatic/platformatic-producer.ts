import type {
  KafkaDriverConsumer,
  KafkaDriverProducer,
  KafkaMessageHeaders,
  KafkaProducerMessage,
  KafkaRecordMetadata,
  KafkaSendBatch,
  KafkaSendRecord,
  KafkaTransaction,
  KafkaTransactionOffsets,
} from '../driver';
import type {
  PlatformaticConsumer,
  PlatformaticMessageToProduce,
  PlatformaticProduceResult,
  PlatformaticProducer,
  PlatformaticTransaction,
} from './platformatic-types';

/**
 * Where a driver consumer keeps the client consumer it wraps, so a
 * transaction can commit offsets for it. A symbol, so it stays off the
 * consumer's public surface.
 */
export const PLATFORMATIC_CONSUMER = Symbol('PlatformaticConsumer');

/** A driver consumer that carries the client consumer it wraps. */
export interface PlatformaticBackedConsumer extends KafkaDriverConsumer {
  readonly [PLATFORMATIC_CONSUMER]: PlatformaticConsumer;
}

type Send = (options: {
  messages: PlatformaticMessageToProduce[];
}) => Promise<PlatformaticProduceResult>;

/**
 * The module's producer contract over a `@platformatic/kafka` producer.
 * `connect()` does nothing: the client opens connections on its first request,
 * as Confluent's does.
 */
export class PlatformaticProducerAdapter implements KafkaDriverProducer {
  constructor(private readonly producer: PlatformaticProducer) {}

  async connect(): Promise<void> {}

  async disconnect(): Promise<void> {
    await this.producer.close();
  }

  send(record: KafkaSendRecord): Promise<KafkaRecordMetadata[]> {
    return sendRecords(options => this.producer.send(options), [record]);
  }

  sendBatch(batch: KafkaSendBatch): Promise<KafkaRecordMetadata[]> {
    return sendRecords(
      options => this.producer.send(options),
      batch.topicMessages ?? [],
    );
  }

  async transaction(): Promise<KafkaTransaction> {
    const transaction = await callClient(() => this.producer.beginTransaction());
    return new PlatformaticTransactionAdapter(transaction);
  }
}

class PlatformaticTransactionAdapter implements KafkaTransaction {
  constructor(private readonly transaction: PlatformaticTransaction) {}

  send(record: KafkaSendRecord): Promise<KafkaRecordMetadata[]> {
    return sendRecords(options => this.transaction.send(options), [record]);
  }

  sendBatch(batch: KafkaSendBatch): Promise<KafkaRecordMetadata[]> {
    return sendRecords(
      options => this.transaction.send(options),
      batch.topicMessages ?? [],
    );
  }

  /**
   * The client commits a consumer's offsets inside a transaction one record at
   * a time, as `offset + 1` of the record it is given. The module's offsets are
   * already the next offset to read, so each becomes a record one before it.
   */
  async sendOffsets(offsets: KafkaTransactionOffsets): Promise<void> {
    const consumer = unwrapConsumer(offsets.consumer);
    await callClient(() => this.transaction.addConsumer(consumer));
    // Read when the offsets are added, not when the consumer was created: a
    // rebalance changes the generation, and the coordinator fences a commit
    // made for an older one.
    const membership = {
      groupId: consumer.groupId,
      memberId: consumer.memberId,
      generationId: consumer.generationId,
      coordinatorId: consumer.coordinatorId,
    };
    for (const { topic, partitions } of offsets.topics) {
      for (const { partition, offset } of partitions) {
        await callClient(() =>
          this.transaction.addOffset({
            topic,
            partition,
            offset: BigInt(offset) - 1n,
            metadata: { consumer: membership },
          }),
        );
      }
    }
  }

  commit(): Promise<void> {
    return callClient(() => this.transaction.commit());
  }

  abort(): Promise<void> {
    return callClient(() => this.transaction.abort());
  }
}

async function sendRecords(
  send: Send,
  records: KafkaSendRecord[],
): Promise<KafkaRecordMetadata[]> {
  const messages = records.flatMap(({ topic, messages }) =>
    messages.map(message => toMessageToProduce(topic, message)),
  );
  if (messages.length === 0) {
    return [];
  }
  const result = await callClient(() => send({ messages }));
  return (result.offsets ?? []).map(({ topic, partition, offset }) => ({
    topicName: topic,
    partition,
    errorCode: 0,
    baseOffset: String(offset),
    offset: String(offset),
  }));
}

function unwrapConsumer(consumer: KafkaDriverConsumer): PlatformaticConsumer {
  const inner = (consumer as Partial<PlatformaticBackedConsumer>)[
    PLATFORMATIC_CONSUMER
  ];
  if (inner === undefined) {
    throw new Error(
      'sendOffsets needs a consumer created by the @platformatic/kafka driver.',
    );
  }
  return inner;
}

/** A module message as the record the client's default serializers expect. */
export function toMessageToProduce(
  topic: string,
  message: KafkaProducerMessage,
): PlatformaticMessageToProduce {
  const record: PlatformaticMessageToProduce = { topic };
  const key = toBuffer(message.key);
  const value = toBuffer(message.value);
  if (key !== undefined) {
    record.key = key;
  }
  if (value !== undefined) {
    record.value = value;
  }
  if (message.partition !== undefined) {
    record.partition = message.partition;
  }
  if (message.timestamp !== undefined) {
    record.timestamp = BigInt(message.timestamp);
  }
  if (message.headers !== undefined) {
    record.headers = toHeaderMap(message.headers);
  }
  return record;
}

function toBuffer(value: Buffer | string | null | undefined): Buffer | undefined {
  if (value === null || value === undefined) {
    return undefined;
  }
  return typeof value === 'string' ? Buffer.from(value) : value;
}

/**
 * Headers keyed by `Buffer`. A `Map` compares keys by identity, so a header
 * with several values becomes several entries under equal, distinct buffers,
 * and is written as repeated headers, as Kafka allows.
 */
function toHeaderMap(headers: KafkaMessageHeaders): Map<Buffer, Buffer> {
  const map = new Map<Buffer, Buffer>();
  for (const [name, value] of Object.entries(headers)) {
    const values = Array.isArray(value) ? value : [value];
    for (const one of values) {
      const buffer = toBuffer(one);
      if (buffer !== undefined) {
        map.set(Buffer.from(name), buffer);
      }
    }
  }
  return map;
}

/**
 * Run a client call and rethrow a broker failure with the Kafka protocol's
 * error code as a numeric `code`, as Confluent's client reports it, so code
 * that classifies failures by code (the outbox transport) works with either
 * driver. The client's own error is the `cause`.
 */
export async function callClient<T>(call: () => Promise<T>): Promise<T> {
  try {
    return await call();
  } catch (error) {
    throw withProtocolCode(error);
  }
}

function withProtocolCode(error: unknown): unknown {
  const code = findProtocolCode(error);
  if (code === undefined || !(error instanceof Error)) {
    return error;
  }
  const normalized = new Error(error.message) as Error & {
    code: number;
    cause?: unknown;
  };
  normalized.code = code;
  normalized.cause = error;
  return normalized;
}

/**
 * The Kafka protocol error code of an error, searching the errors it wraps.
 * A specific code wins over `-1` (UNKNOWN_SERVER_ERROR): the client reports a
 * rejected record both as a record error, which the protocol gives no code and
 * the client tags `-1`, and as its partition's error, which carries the code
 * that says why (`INVALID_RECORD`, 87, for a keyless record on a compacted
 * topic).
 */
export function findProtocolCode(error: unknown): number | undefined {
  const codes: number[] = [];
  collectProtocolCodes(error, codes);
  return codes.find(code => code > 0) ?? codes[0];
}

function collectProtocolCodes(error: unknown, codes: number[]): void {
  if (typeof error !== 'object' || error === null) {
    return;
  }
  const { apiCode, errors } = error as { apiCode?: unknown; errors?: unknown };
  if (typeof apiCode === 'number' && apiCode !== 0) {
    codes.push(apiCode);
  }
  if (Array.isArray(errors)) {
    for (const inner of errors) {
      collectProtocolCodes(inner, codes);
    }
  }
}
