import type { KafkaDriverAdmin, KafkaDriverFactory } from '../driver';
import {
  toPlatformaticBaseOptions,
  toPlatformaticConsumerSettings,
  toPlatformaticProducerOptions,
} from './platformatic-config';
import { PlatformaticConsumerAdapter } from './platformatic-consumer';
import { PlatformaticProducerAdapter, callClient } from './platformatic-producer';
import type { PlatformaticAdmin, PlatformaticModule } from './platformatic-types';

/**
 * A driver factory for `@platformatic/kafka`, a Kafka client written in
 * JavaScript with no native addon. Pass it as `driverFactory`:
 *
 * ```ts
 * KafkaModule.forRoot({
 *   client: { brokers: ['localhost:9092'] },
 *   driverFactory: createPlatformaticDriver,
 * });
 * ```
 *
 * Handlers, request-reply, retry backoff, dead letters, graceful shutdown, the
 * health indicator and the outbox transport work as they do on Confluent's
 * client. What differs is listed in the driver's documentation page: topic
 * patterns are refused, `librdkafka` properties are refused, and a paused
 * partition holds its fetched records in memory.
 *
 * The client is loaded when the factory runs, never when this entrypoint is
 * imported. It is published as ECMAScript modules only, so it loads through
 * Node.js's `require(esm)`: Node.js 22.12 or later, and the client's own floor,
 * 22.22.
 */
export const createPlatformaticDriver: KafkaDriverFactory = (
  clientConfig,
  producerConfig,
) => {
  const client = loadPlatformaticModule();
  const base = toPlatformaticBaseOptions(clientConfig);

  return {
    createProducer: () =>
      new PlatformaticProducerAdapter(
        new client.Producer(toPlatformaticProducerOptions(base, producerConfig)),
      ),
    createConsumer: (consumerConfig = {}) =>
      new PlatformaticConsumerAdapter(
        client,
        toPlatformaticConsumerSettings(base, consumerConfig),
      ),
    createAdmin: () => new PlatformaticAdminAdapter(new client.Admin(base)),
  };
};

/**
 * The health indicator's admin over the client's. `listTopics` is a metadata
 * request to a broker, so it fails while the cluster cannot be reached.
 */
class PlatformaticAdminAdapter implements KafkaDriverAdmin {
  constructor(private readonly admin: PlatformaticAdmin) {}

  async connect(): Promise<void> {}

  async disconnect(): Promise<void> {
    await this.admin.close();
  }

  listTopics(): Promise<string[]> {
    return callClient(() => this.admin.listTopics());
  }
}

function loadPlatformaticModule(): PlatformaticModule {
  try {
    return require('@platformatic/kafka') as PlatformaticModule;
  } catch (cause) {
    const error = new Error(describeLoadFailure(cause));
    (error as { cause?: unknown }).cause = cause;
    throw error;
  }
}

function describeLoadFailure(cause: unknown): string {
  const code =
    typeof cause === 'object' && cause !== null
      ? (cause as { code?: unknown }).code
      : undefined;
  if (code === 'MODULE_NOT_FOUND') {
    return (
      'The optional peer "@platformatic/kafka" is not installed. Install it ' +
      'to use createPlatformaticDriver.'
    );
  }
  const detail = cause instanceof Error ? cause.message : String(cause);
  return (
    'The optional peer "@platformatic/kafka" is installed but failed to ' +
    `load: ${detail}. It is published as ECMAScript modules only, which ` +
    'this package loads with require(): that needs Node.js 22.12 or later, ' +
    `and the client itself needs 22.22 or later (running ${process.version}).`
  );
}
