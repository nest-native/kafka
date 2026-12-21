import type {
  KafkaClientConfig,
  KafkaConsumerConfig,
  KafkaProducerConfig,
} from '../driver';

/**
 * The `clientId` sent to the brokers when the module configures none.
 * `@platformatic/kafka` requires one, where Confluent's client defaults it.
 */
export const DEFAULT_PLATFORMATIC_CLIENT_ID = 'nest-native-kafka';

/**
 * The one dotted property the package itself passes to every driver: the
 * request-reply consumer sets it so its throwaway group commits nothing.
 */
const AUTO_COMMIT_PROPERTY = 'enable.auto.commit';

/**
 * Options the client reads per consumer, read here and kept off the client
 * constructor.
 */
export interface PlatformaticConsumerSettings {
  /** Constructor options for `new Consumer(...)`. */
  client: Record<string, unknown>;
  /** Where to start a partition the group has no committed offset for. */
  fallbackMode: 'earliest' | 'latest';
  /** `false` when the caller asked for nothing to be committed. */
  commit: boolean;
}

/**
 * Turn the module's client configuration into `@platformatic/kafka` base
 * options. `brokers`, `clientId`, `ssl` and `sasl` keep the names and shapes
 * the module documents, so the same configuration works with either driver;
 * every other undotted key is the client's own option and passes through.
 *
 * A dotted key is a `librdkafka` property. This client has no `librdkafka`, so
 * it would be silently ignored here, and the tuning it carries with it: the
 * driver refuses it instead.
 */
export function toPlatformaticBaseOptions(
  config: KafkaClientConfig,
): Record<string, unknown> {
  const { brokers, clientId, ssl, sasl, ...rest } = config;
  refuseDottedKeys(rest, 'client');

  const options: Record<string, unknown> = {
    ...rest,
    clientId: clientId ?? DEFAULT_PLATFORMATIC_CLIENT_ID,
    bootstrapBrokers: brokers,
  };
  const tls = toTlsOptions(ssl);
  if (tls !== undefined) {
    options.tls = tls;
  }
  if (sasl !== undefined) {
    options.sasl = toSaslOptions(sasl);
  }
  return options;
}

/**
 * Split a consumer configuration into the client's constructor options and
 * the two settings the driver applies itself.
 */
export function toPlatformaticConsumerSettings(
  base: Record<string, unknown>,
  config: KafkaConsumerConfig,
): PlatformaticConsumerSettings {
  const {
    [AUTO_COMMIT_PROPERTY]: autoCommit,
    fromBeginning,
    groupId,
    ...rest
  } = config;
  refuseDottedKeys(rest, 'consumer');
  if (typeof groupId !== 'string' || groupId === '') {
    throw new Error(
      '@platformatic/kafka needs a consumer groupId. Set one on the ' +
        '@KafkaConsumer or @KafkaHandler options.',
    );
  }

  return {
    // The driver commits each record itself once its handler is done, so the
    // client's own periodic commit stays off whatever the caller sets.
    client: { ...base, ...rest, groupId, autocommit: false },
    fallbackMode: fromBeginning === true ? 'earliest' : 'latest',
    commit: autoCommit !== false,
  };
}

/**
 * Turn the module's producer configuration into constructor options. A
 * `transactionalId` makes the producer transactional and idempotent, as it
 * does on Confluent's client. The producer asks the broker to create a topic
 * it does not know, which `librdkafka`'s producer does by default and this
 * client does not; the broker's `auto.create.topics.enable` still decides, and
 * an `autocreateTopics` the caller sets wins.
 */
export function toPlatformaticProducerOptions(
  base: Record<string, unknown>,
  config: KafkaProducerConfig,
): Record<string, unknown> {
  refuseDottedKeys(config, 'producer');
  const options: Record<string, unknown> = {
    autocreateTopics: true,
    ...base,
    ...config,
  };
  if (config.transactionalId !== undefined) {
    options.idempotent = true;
  }
  return options;
}

function refuseDottedKeys(config: object, scope: string): void {
  const dotted = Object.keys(config).filter(key => key.includes('.'));
  if (dotted.length > 0) {
    throw new Error(
      `The ${scope} configuration has librdkafka properties ` +
        `(${dotted.join(', ')}), which @platformatic/kafka does not read. ` +
        "Use the client's own option names, or Confluent's driver.",
    );
  }
}

function toTlsOptions(ssl: unknown): unknown {
  if (ssl === undefined || ssl === false) {
    return undefined;
  }
  return ssl === true ? {} : ssl;
}

/**
 * KafkaJS spells mechanisms in lower case (`plain`, `scram-sha-256`); the
 * client accepts only upper case.
 */
function toSaslOptions(sasl: unknown): unknown {
  if (typeof sasl !== 'object' || sasl === null) {
    return sasl;
  }
  const { mechanism } = sasl as { mechanism?: unknown };
  return typeof mechanism === 'string'
    ? { ...sasl, mechanism: mechanism.toUpperCase() }
    : sasl;
}
