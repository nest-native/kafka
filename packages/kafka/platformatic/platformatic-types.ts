/**
 * The slice of `@platformatic/kafka` the driver uses, captured locally so the
 * package never imports the optional peer's types. Each member names the
 * client method it mirrors; only the arguments the driver passes are modelled.
 */

/** A record as the client delivers it, with its default `Buffer` deserializers. */
export interface PlatformaticMessage {
  topic: string;
  partition: number;
  offset: bigint;
  timestamp: bigint;
  key?: Buffer | null;
  value?: Buffer | null;
  headerEntries?: [Buffer, Buffer][];
  /** Set by the client when it fetched the record for a consumer group. */
  metadata?: { consumer?: { generationId?: number } };
  commit(): void | Promise<void>;
}

/** The readable stream `Consumer.consume()` resolves with. */
export interface PlatformaticMessagesStream {
  [Symbol.asyncIterator](): AsyncIterator<PlatformaticMessage>;
  close(): Promise<void>;
}

/** A topic and the partitions of it this member owns. */
export interface PlatformaticAssignment {
  topic: string;
  partitions: number[];
}

/** `Consumer` from `@platformatic/kafka`. */
export interface PlatformaticConsumer extends PlatformaticGroupMembership {
  assignments: PlatformaticAssignment[] | null;
  consume(options: Record<string, unknown>): Promise<PlatformaticMessagesStream>;
  close(force?: boolean): Promise<void>;
}

/** A record handed to `Producer.send()`. */
export interface PlatformaticMessageToProduce {
  topic: string;
  key?: Buffer;
  value?: Buffer;
  partition?: number;
  timestamp?: bigint;
  headers?: Map<Buffer, Buffer>;
}

/** What `send()` resolves with: the first offset written to each partition. */
export interface PlatformaticProduceResult {
  offsets?: { topic: string; partition: number; offset: bigint }[];
}

/** A consumer's current place in its group, as the client tracks it. */
export interface PlatformaticGroupMembership {
  groupId: string;
  memberId: string | null;
  generationId: number;
  coordinatorId: number | null;
}

/**
 * The record-like value `Transaction.addOffset()` reads: it commits
 * `offset + 1` for the group, generation and member named in `metadata`, as
 * the consumer stamps them on each record it fetches.
 */
export interface PlatformaticOffsetMessage {
  topic: string;
  partition: number;
  offset: bigint;
  metadata: { consumer: PlatformaticGroupMembership };
}

/** `Transaction` from `@platformatic/kafka`. */
export interface PlatformaticTransaction {
  send(options: {
    messages: PlatformaticMessageToProduce[];
  }): Promise<PlatformaticProduceResult>;
  addConsumer(consumer: PlatformaticConsumer): Promise<void>;
  addOffset(message: PlatformaticOffsetMessage): Promise<void>;
  commit(): Promise<void>;
  abort(): Promise<void>;
}

/** `Producer` from `@platformatic/kafka`. */
export interface PlatformaticProducer {
  send(options: {
    messages: PlatformaticMessageToProduce[];
  }): Promise<PlatformaticProduceResult>;
  beginTransaction(): Promise<PlatformaticTransaction>;
  close(force?: boolean): Promise<void>;
}

/** `Admin` from `@platformatic/kafka`. */
export interface PlatformaticAdmin {
  listTopics(): Promise<string[]>;
  close(force?: boolean): Promise<void>;
}

type ClientConstructor<T> = new (options: Record<string, unknown>) => T;

/** The module exports the driver constructs clients from. */
export interface PlatformaticModule {
  Consumer: ClientConstructor<PlatformaticConsumer>;
  Producer: ClientConstructor<PlatformaticProducer>;
  Admin: ClientConstructor<PlatformaticAdmin>;
}
