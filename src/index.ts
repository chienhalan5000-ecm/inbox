// The Kafka consumer of a NestJS service, with the rules of the Go one (../consumer.go). It is the only file that knows the
// Kafka client, so the client can be replaced here. The reason of every setting and every odd-looking line is in
// infra/labs/kafka-client-nestjs/RESULTS.md.
import { setTimeout as sleep } from 'node:timers/promises';
import { DatabaseUnavailable } from '@chienhalan5000-ecm/nest-platform/database';
import { type BeforeApplicationShutdown, Logger, type OnApplicationBootstrap } from '@nestjs/common';
import { metrics, propagation, ROOT_CONTEXT, SpanKind, SpanStatusCode, trace } from '@opentelemetry/api';
import {
  type CallbackWithPromise,
  Consumer,
  type FetchOptions,
  type Message,
  type MessagesStream,
  MessagesStreamFallbackModes,
  MessagesStreamModes,
  ProduceAcks,
  Producer,
} from '@platformatic/kafka';
import { type Kysely, sql, type Transaction } from 'kysely';

export type Event = { id: string; type: string; payload: unknown };

/**
 * Stores the result of one event. `transaction` also holds the row that marks the event as done, so both commit or neither.
 * Answers false when the event changes nothing because a newer version is already there. It may run again for the same
 * event, so it must not do anything that a rollback does not undo. It needs well below 15 seconds, also when it fails.
 *
 * An error leads to a dead letter after 5 attempts, with two exceptions: `Unreadable` leads to one at once, and
 * `StoreUnavailable` never does, the partition waits. PostgreSQL is recognised without it; for every other store the handler
 * must throw it itself when the store does not answer, or an outage of that store moves good events to the dead-letter topic.
 */
export type Handler<DB> = (transaction: Transaction<DB>, event: Event) => Promise<boolean>;

/** A new attempt cannot help, for example when the payload does not fit its schema. The text must not quote the payload. */
export class Unreadable extends Error {}

/** A store other than PostgreSQL does not answer. */
export class StoreUnavailable extends Error {}

export type ConsumerOptions<DB> = {
  brokers: string[];
  username: string;
  password: string;
  /** The group is `<service>.worker`, the dead-letter topic `<service>.dlq`. */
  service: string;
  topics: string[];
  /** By event type. Other types are skipped and counted. */
  handlers: Record<string, Handler<DB>>;
  /** Has the table processed_event, see migrate.sh. */
  database: Kysely<DB>;
};

const maxAttempts = 5;
const firstPause = 200; // ms, doubles: about 3 seconds for all attempts
const longestPause = 5_000;
// Bytes that are read but not finished. A partition above its limit is not read until it has caught up, so it does not
// stop the others. The limit for all is only reached when about 28 partitions are blocked (16 with events of 1 MB).
const maxWaitingInPartition = 2 ** 20;
const maxWaiting = 32 * 2 ** 20;
const messageCost = 2_000; // the objects around a message
const cleanupInterval = 3_600_000; // ms, between two times that old rows of processed_event are deleted
const stopLimit = 6_000; // ms; Docker kills 10 s after SIGTERM
const uuid = /^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$/i;

type Raw = Message<Buffer, Buffer, Buffer, Buffer>;
type Fetch = FetchOptions<Buffer, Buffer, Buffer, Buffer>;
type FetchResponse = Awaited<ReturnType<Consumer['fetch']>>;
const partitionOf = (topic: string | undefined, partition: number) => `${topic}/${partition}`;

// The client has no way to pause one partition. But its stream asks for all of them through this method, so a full one
// can be left out here; the stream keeps its position. Not a documented use: after an update of the client run
// "lab.py run example-blocked". If it stops working, maxWaiting still bounds the memory.
class PausingConsumer extends Consumer<Buffer, Buffer, Buffer, Buffer> {
  readonly full = new Set<string>();

  override fetch(options: Fetch, done: CallbackWithPromise<FetchResponse>): void;
  override fetch(options: Fetch): Promise<FetchResponse>;
  override fetch(options: Fetch, done?: CallbackWithPromise<FetchResponse>): void | Promise<FetchResponse> {
    if (!this.full.size || !done) return super.fetch(options, done!);
    const names = new Map([...(this.currentMetadata?.topics ?? [])].map(([name, { id }]) => [id, name]));
    const topics = options.topics
      .map((t) => ({
        ...t,
        partitions: t.partitions.filter((p) => !this.full.has(partitionOf(names.get(t.topicId), p.partition))),
      }))
      .filter((t) => t.partitions.length);
    const soon = 100; // ms, instead of maxWaitTime: a partition that has caught up waits for the end of this request
    if (topics.length) return super.fetch({ ...options, topics, maxWaitTime: soon }, done);
    setTimeout(done, soon, null, { throttleTimeMs: 0, errorCode: 0, sessionId: 0, responses: [], nodeEndpoints: [] });
  }
}

/** Provide it once in the worker of a service. It starts and stops with the application. */
export class EventConsumer<DB> implements OnApplicationBootstrap, BeforeApplicationShutdown {
  private readonly logger = new Logger(EventConsumer.name);
  // Made here, because a counter that is made before the OpenTelemetry SDK has started counts nothing.
  private readonly counters = {
    applied: counter('applied', 'Events that changed something'),
    stale: counter('stale', 'Events that came after a newer version'),
    duplicate: counter('duplicate', 'Events that were handled before'),
    unknown: counter('unknown', 'Events of a type this service does not handle'),
    dead_lettered: counter('dead_lettered', 'Events that could not be handled'),
  };
  private readonly consumer: PausingConsumer;
  private readonly producer: Producer<Buffer, Buffer, Buffer, Buffer>;
  private readonly stopping = new AbortController();
  private readonly chains = new Map<string, Promise<void>>();
  private joining?: Promise<MessagesStream<Buffer, Buffer, Buffer, Buffer>>;
  private readonly waiting = new Map<string, number>(); // bytes for each partition
  private allWaiting = 0;
  private oneLess = () => {};
  private cleaner?: NodeJS.Timeout;
  private cleaning = Promise.resolve();

  constructor(private readonly options: ConsumerOptions<DB>) {
    const connection = {
      clientId: options.service,
      bootstrapBrokers: options.brokers,
      sasl: { mechanism: 'SCRAM-SHA-512' as const, username: options.username, password: options.password },
    };
    this.consumer = new PausingConsumer({
      ...connection,
      groupId: `${options.service}.worker`,
      autocommit: false, // the automatic one commits messages that nobody has handled yet
      protocols: [{ name: 'cooperative-sticky', version: 3 }], // partitions that stay do not stop in a rebalance
      keepPositionsOnRebalance: true,
      sessionTimeout: 10_000,
      heartbeatInterval: 1_000,
      rebalanceTimeout: 15_000, // the longest time the group waits for a member that does not join again
      recoverFetchErrors: true,
      groupLostRejoinDelay: 1_000, // go on by itself after a broker outage
      maxWaitTime: 500,
      maxBytesPerPartition: 131_072, // small, so that one fetch holds all partitions; not below the producer's batch size
    });
    this.producer = new Producer({ ...connection, idempotent: true, acks: ProduceAcks.ALL });
  }

  /** Does not wait for the group: joining can take seconds, and SIGTERM must work in that time. */
  onApplicationBootstrap(): void {
    this.consumer.on('error', (error: unknown) => this.fatal(error));
    this.run().catch((error) => this.fatal(error));
    const cleanUp = () => {
      this.cleaning = this.cleaning.then(() => this.cleanUp());
    };
    cleanUp();
    this.cleaner = setInterval(cleanUp, cleanupInterval);
  }

  // Deletes old rows of processed_event, in short transactions, until none is left or another worker is at it. It only logs an
  // error: the rows can wait, the events cannot.
  private async cleanUp() {
    let deleted = 0;
    try {
      for (let rows = 1; rows && !this.stopping.signal.aborted; deleted += rows) {
        const result = await sql<{ rows: string }>`SELECT public.inbox_cleanup() AS rows`.execute(
          this.options.database,
        );
        rows = Number(result.rows[0]!.rows);
      }
    } catch (error) {
      const reason = describe(error);
      this.logger.warn('Old rows of processed_event not deleted, will retry', { reason, retry_in_ms: cleanupInterval });
    }
    if (deleted) this.logger.log('Deleted old rows of processed_event', { rows: deleted });
  }

  private async run() {
    this.joining = this.consumer.consume({
      topics: this.options.topics,
      mode: MessagesStreamModes.COMMITTED,
      fallbackMode: MessagesStreamFallbackModes.EARLIEST,
    });
    await this.read(await this.joining);
  }

  async beforeApplicationShutdown(): Promise<void> {
    this.stopping.abort();
    clearInterval(this.cleaner);
    const close = async () => {
      const stream = await this.joining?.catch(() => undefined); // closing the client before this ends it with an error
      await Promise.allSettled([...this.chains.values(), this.cleaning]); // first the running handlers and their commits, then the client
      await stream?.close();
      await this.consumer.close();
      await this.producer.close();
    };
    // In a rebalance these wait for the whole group. Leaving is safe: what is not committed comes again.
    await Promise.race([close(), sleep(stopLimit, undefined, { ref: false })]);
  }

  /** The loop cannot go on. The container starts again and reads from the last commit. */
  private fatal(error: unknown) {
    if (this.stopping.signal.aborted) return;
    this.logger.fatal('The consumer cannot go on', { reason: describe(error) });
    process.exit(1);
  }

  // One chain of work for each partition keeps the order. Different partitions run side by side, so a message that is
  // tried again holds only its own partition. (stream.process() of the client does this too, but leaks memory in 2.24.0:
  // https://github.com/platformatic/kafka/issues/705)
  private async read(stream: MessagesStream<Buffer, Buffer, Buffer, Buffer>) {
    for await (const message of stream) {
      const partition = partitionOf(message.topic, message.partition);
      const size = messageCost + (message.value?.length ?? 0);
      this.count(partition, size);
      const work = (this.chains.get(partition) ?? Promise.resolve()).then(() => this.finish(message));
      work
        .catch((error) => this.fatal(error))
        .finally(() => {
          this.count(partition, -size);
          this.oneLess();
        });
      this.chains.set(partition, work);
      while (this.allWaiting >= maxWaiting)
        await new Promise<void>((resolve) => {
          this.oneLess = resolve;
        });
    }
  }

  private count(partition: string, size: number) {
    const waiting = (this.waiting.get(partition) ?? 0) + size;
    this.waiting.set(partition, waiting);
    this.allWaiting += size;
    if (waiting >= maxWaitingInPartition) this.consumer.full.add(partition);
    else this.consumer.full.delete(partition);
  }

  // Ends when the event is handled, skipped or a dead letter. It also ends, without a commit, when the process stops or
  // the partition is taken away: the event then comes again, here or at the new owner.
  private async finish(message: Raw) {
    let failures = 0;
    let outages = 0;
    let reason: string | undefined;
    while (!this.stopping.signal.aborted && this.owns(message)) {
      try {
        const outcome = reason ? await this.deadLetter(message, reason) : await this.handle(message);
        this.counters[outcome].add(1, { 'messaging.destination.name': message.topic });
      } catch (error) {
        const outage = reason !== undefined || isOutage(error); // a dead letter that Kafka does not take waits too
        const count = outage ? ++outages : ++failures;
        if (!outage && (error instanceof Unreadable || failures === maxAttempts)) {
          reason = describe(error);
          // Before the attempt: while the topic is missing the client waits in send() and reports nothing.
          this.logger.warn('Event goes to the dead-letter topic', { ...about(message), reason });
          continue;
        }
        const pause = Math.min(firstPause * 2 ** (count - 1), longestPause) * (0.5 + Math.random() / 2);
        this.logger.warn(outage ? 'Event waits for an outage to end' : 'Event failed, will try again', {
          ...about(message),
          reason: describe(error),
          retry_in_ms: Math.round(pause),
        });
        await sleep(pause, undefined, { signal: this.stopping.signal }).catch(() => {});
        continue;
      }
      return message.commit();
    }
  }

  private owns({ topic, partition }: Raw) {
    return this.consumer.assignments?.some((a) => a.topic === topic && a.partitions.includes(partition));
  }

  private async handle(message: Raw) {
    const type = header(message, 'type');
    const handler = Object.hasOwn(this.options.handlers, type ?? '') ? this.options.handlers[type!] : undefined;
    if (type && !handler) return 'unknown';
    return this.traced(message, () => {
      const event = parse(message);
      return this.options.database.transaction().execute(async (transaction) => {
        // A copy that runs at the same time in another process waits here until this transaction ends.
        const first =
          await sql`INSERT INTO processed_event (event_id) VALUES (${event.id}) ON CONFLICT DO NOTHING`.execute(
            transaction,
          );
        if (!first.numAffectedRows) return 'duplicate';
        return (await handler!(transaction, event)) ? 'applied' : 'stale';
      });
    });
  }

  private async deadLetter(message: Raw, reason: string) {
    const headers = new Map(message.headerEntries);
    for (const [name, value] of Object.entries({
      dlq_reason: reason,
      dlq_topic: message.topic,
      dlq_partition: message.partition,
      dlq_offset: message.offset,
    }))
      headers.set(Buffer.from(name), Buffer.from(String(value)));
    await this.producer.send({
      messages: [{ topic: `${this.options.service}.dlq`, key: message.key, value: message.value, headers }],
    });
    this.logger.error('Event moved to the dead-letter topic', { ...about(message), reason });
    return 'dead_lettered' as const;
  }

  // ADR 0013: continues the trace of the request that wrote the event. A saga step, which can run minutes later, starts
  // a new trace instead: pass ROOT_CONTEXT in place of "origin" and add links: [{ context: trace.getSpanContext(origin)! }].
  private traced(message: Raw, work: () => Promise<'applied' | 'stale' | 'duplicate'>) {
    const origin = propagation.extract(ROOT_CONTEXT, { traceparent: header(message, 'traceparent') });
    const options = {
      kind: SpanKind.CONSUMER,
      attributes: {
        'messaging.system': 'kafka',
        'messaging.operation.name': 'process',
        'messaging.operation.type': 'process',
        'messaging.consumer.group.name': `${this.options.service}.worker`,
        'ecm.event_id': about(message).event_id ?? '',
        'ecm.event_type': header(message, 'type') ?? '',
        'messaging.destination.name': message.topic,
        'messaging.destination.partition.id': String(message.partition),
        'messaging.kafka.offset': Number(message.offset),
      },
    };
    return trace.getTracer('ecm/inbox').startActiveSpan(`process ${message.topic}`, options, origin, async (span) => {
      try {
        return await work();
      } catch (error) {
        span.setStatus({ code: SpanStatusCode.ERROR, message: (error as Error).name });
        throw error;
      } finally {
        span.end();
      }
    });
  }
}

const header = (message: Raw, name: string) =>
  message.headerEntries.find(([key]) => key.toString() === name)?.[1]?.toString();

// The names are those of the Go consumer.
const counter = (name: string, description: string) =>
  metrics.getMeter('ecm/inbox').createCounter(`ecm.consumer.${name}`, { description });

/** For the log. An event id that is not one could be anything, so it is left out. */
function about(message: Raw) {
  const id = header(message, 'event_id');
  return {
    event_id: id && uuid.test(id) ? id : undefined,
    type: header(message, 'type'),
    topic: message.topic,
    partition: message.partition,
    offset: Number(message.offset),
  };
}

const sqlState = (error: unknown) =>
  error instanceof Error && 'code' in error && typeof error.code === 'string' ? error.code : undefined;

/**
 * Only errors that the data causes, and errors of the handler on a working connection, count against the event. The classes
 * are those of `BlamesData` in go-platform. In doubt the partition waits: a waiting event can still be handled, order
 * included; one in the dead-letter topic needs a person.
 */
function isOutage(error: unknown): boolean {
  if (error instanceof DatabaseUnavailable || error instanceof StoreUnavailable) return true;
  const state = sqlState(error);
  const fromPostgres = error instanceof Error && 'severity' in error && state !== undefined;
  return fromPostgres && !/^(2[123]|44|54|P0)/.test(state);
}

/**
 * Says what went wrong without the text of the error, which can quote the payload (PostgreSQL and JSON.parse do). Only our
 * own two errors keep their text. For the rest: the name, the code (SQLSTATE), the constraint and the line of our code.
 */
function describe(error: unknown): string {
  if (!(error instanceof Error)) return 'something that is not an Error was thrown';
  if (error instanceof Unreadable || error instanceof StoreUnavailable) {
    return error.message + (error.cause ? `: ${describe(error.cause)}` : '');
  }
  const { code, constraint } = error as { code?: string; constraint?: string }; // set by pg and Node, both as text
  const line = error.stack
    ?.replace(error.message, '')
    .split('\n')
    .find((l) => /^ +at /.test(l) && !/node_modules|node:/.test(l));
  return [error.name, code && `code ${code}`, constraint && `constraint ${constraint}`, line?.trim()]
    .filter(Boolean)
    .join(' ');
}

function parse(message: Raw): Event {
  const id = header(message, 'event_id'),
    type = header(message, 'type'),
    version = header(message, 'version') ?? '';
  if (!type) throw new Unreadable('header type is missing');
  if (!id || !uuid.test(id)) throw new Unreadable('header event_id is missing or not a UUID');
  if (!/^[1-9]\d*$/.test(version) || !Number.isSafeInteger(Number(version))) {
    throw new Unreadable('header version is missing or not an integer from 1 to 2^53-1');
  }
  let payload: unknown;
  try {
    payload = JSON.parse(message.value.toString());
  } catch {
    throw new Unreadable('the value is not JSON');
  }
  return { id, type, payload }; // the handler checks the payload against its schema
}
