import 'reflect-metadata';
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { after, afterEach, before, beforeEach, test } from 'node:test';
import { setTimeout as sleep } from 'node:timers/promises';
import { EventConsumer, type Handler, StoreUnavailable, Unreadable } from '@chienhalan5000-ecm/inbox';
import { Database } from '@chienhalan5000-ecm/nest-platform/database';
import { Proxy } from '@chienhalan5000-ecm/nest-platform/testing/database';
import { NestFactory } from '@nestjs/core';
import { type Meter, metrics, propagation, SpanStatusCode, trace } from '@opentelemetry/api';
import { W3CTraceContextPropagator } from '@opentelemetry/core';
import { InMemorySpanExporter, SimpleSpanProcessor, TracerProvider } from '@opentelemetry/sdk-trace';
import {
  AclOperations,
  AclPermissionTypes,
  Admin,
  Consumer,
  MessagesStreamModes,
  Producer,
  ResourcePatternTypes,
  ResourceTypes,
} from '@platformatic/kafka';
import { sql, type Transaction } from 'kysely';

// A real Kafka and PostgreSQL, set up by run.sh. The tests run one after the other in one consumer group.

const canary = '0901234567'; // in every payload; it must never reach a log or the reason of a dead letter
const plain = { clientId: 'test', bootstrapBrokers: ['kafka:9091'] };
const admin = new Admin(plain);
const producer = new Producer(plain);
const database = new Database<object>(process.env.APP_DATABASE_URL!);
let topic: string;

// What a service would send out: log lines, spans, and how often each counter was raised.
let logs: string[];
let counts: Record<string, number>;
const write = (...line: unknown[]) => void logs.push(JSON.stringify(line));
const logger = { log: write, warn: write, error: write, fatal: write };
metrics.setGlobalMeterProvider({
  getMeter: () =>
    ({
      createCounter: (name: string) => ({ add: () => (counts[name] = (counts[name] ?? 0) + 1) }),
    }) as unknown as Meter,
});
const spans = new InMemorySpanExporter();
trace.setGlobalTracerProvider(new TracerProvider({ spanProcessors: [new SimpleSpanProcessor({ exporter: spans })] }));
propagation.setGlobalPropagator(new W3CTraceContextPropagator());

/** How often an event waited for an outage. An event with an error of its own is a dead letter after 5 attempts. */
const waits = () => logs.filter((line) => line.includes('Event waits for an outage')).length;

type Sent = {
  key: string;
  id?: string;
  type?: string;
  version?: number;
  value?: string;
  partition?: number;
  headers?: Record<string, string>;
};

async function publish(...events: Sent[]): Promise<void> {
  const messages = events.map(
    ({ key, id = randomUUID(), type = 'other.made', version = 1, value, partition = 0, headers }) => ({
      topic,
      partition,
      key: Buffer.from(key),
      value: Buffer.from(value ?? JSON.stringify({ key, version, phone: canary })),
      headers: new Map(
        Object.entries({ event_id: id, type, version: String(version), ...headers }).map(([k, v]) => [
          Buffer.from(k),
          Buffer.from(v),
        ]),
      ),
    }),
  );
  await producer.send({ messages });
}

const store: Handler<object> = async (transaction, { payload }) => {
  const { key, version } = payload as { key: string; version: number };
  await sql`INSERT INTO item (key, version) VALUES (${key}, ${version})`.execute(transaction);
  return true;
};

/** Runs a consumer with this handler while `work` runs, started and stopped by Nest as in the worker of a service. */
async function consuming(handler: Handler<object>, work: () => Promise<void>, db = database): Promise<void> {
  const useFactory = () =>
    new EventConsumer({
      brokers: ['kafka:9092'],
      username: 'sample',
      password: process.env.TEST_KAFKA_PASSWORD!,
      service: 'sample',
      topics: [topic],
      handlers: { 'other.made': handler },
      database: db,
    });
  const worker = { module: class Worker {}, providers: [{ provide: EventConsumer, useFactory }] };
  const app = await NestFactory.createApplicationContext(worker, { logger });
  try {
    await work();
  } finally {
    await app.close();
  }
}

async function stored(key: string): Promise<number[]> {
  const { rows } = await sql<{ version: number }>`SELECT version FROM item WHERE key = ${key} ORDER BY seq`.execute(
    database,
  );
  return rows.map((row) => row.version);
}

async function until(what: string, done: () => Promise<boolean> | boolean, limit = 20_000): Promise<void> {
  for (const end = Date.now() + limit; !(await done()); await sleep(50)) {
    if (Date.now() > end) assert.fail(`timeout: ${what}`);
  }
}

async function deadLetters(): Promise<{ key: string; value: string; headers: Record<string, string> }[]> {
  const reader = new Consumer({ ...plain, groupId: `test-${randomUUID()}` });
  const stream = await reader.consume({ topics: ['sample.dlq'], mode: MessagesStreamModes.EARLIEST, maxWaitTime: 200 });
  const found: { key: string; value: string; headers: Record<string, string> }[] = [];
  stream.on('data', (message) => {
    const headers = Object.fromEntries(message.headerEntries.map(([k, v]) => [k.toString(), v.toString()]));
    if (headers.dlq_topic === topic)
      found.push({ key: message.key.toString(), value: message.value.toString(), headers });
  });
  await sleep(2_000);
  await stream.close();
  await reader.close();
  return found;
}

before(async () => {
  await admin.createTopics({ topics: ['sample.dlq'], partitions: 1, replicas: 1 }).catch(() => {}); // from an earlier run
});

beforeEach(async () => {
  logs = [];
  counts = {};
  spans.reset();
  topic = `other.${randomUUID()}`;
  await admin.createTopics({ topics: [topic], partitions: 5, replicas: 1 });
});

afterEach(() => {
  assert.ok(!logs.join().includes(canary), 'the payload is in the log');
  assert.ok(!logs.join().includes('cannot go on'), logs.join('\n'));
});

after(async () => {
  await producer.close();
  await admin.close();
  await database.destroy();
});

test('an event that comes twice is stored once', async () => {
  const key = randomUUID();
  const id = randomUUID();
  const handler: Handler<object> = async (transaction, event) => {
    await store(transaction, event);
    return (event.payload as { version: number }).version === 1; // as if the second one was older than what is there
  };
  // The third has a type that this service does not handle.
  await publish({ key, id }, { key, id }, { key, type: 'constructor' }, { key, version: 2 });
  await consuming(handler, () => until('the last event', async () => (await stored(key)).includes(2)));
  assert.deepEqual(await stored(key), [1, 2]);
  assert.deepEqual(counts, {
    'ecm.consumer.applied': 1,
    'ecm.consumer.duplicate': 1,
    'ecm.consumer.unknown': 1,
    'ecm.consumer.stale': 1,
  });
});

test('a failing event is tried again, in order, and another partition goes on', async () => {
  const [key, other] = [randomUUID(), randomUUID()];
  let attempts = 0;
  const flaky: Handler<object> = async (transaction, event) => {
    await store(transaction, event);
    if ((event.payload as { key: string }).key === key && ++attempts < 4) throw new Error(canary);
    return true;
  };
  await publish({ key }, { key, version: 2 }, { key: other, partition: 1 });
  await consuming(flaky, async () => {
    await until('the other partition', async () => (await stored(other)).length === 1);
    assert.deepEqual(await stored(key), [], 'the other partition waited for the failing one');
    await until('both events', async () => (await stored(key)).length === 2);
  });
  assert.deepEqual(await stored(key), [1, 2]);
  assert.equal(attempts, 5);
  assert.deepEqual(await deadLetters(), []);
});

test('an event that cannot be handled goes to the dead-letter topic as it is, and the next one is handled', async () => {
  const key = randomUUID();
  const refused = randomUUID();
  const attempts = new Map<number, number>();
  const strict: Handler<object> = async (transaction, event) => {
    const { version } = event.payload as { version: number };
    attempts.set(version, (attempts.get(version) ?? 0) + 1);
    if (version === 1) throw new Unreadable('payload: does not fit the schema');
    return store(transaction, event);
  };
  // refused by the handler; refused by a constraint; no JSON; no id; no type; no version; good
  const broken = `{"phone":"${canary}`;
  await publish(
    { key },
    { key, version: 1000, id: refused },
    { key, value: broken },
    { key, id: canary },
    { key, type: '' },
  );
  await publish({ key, version: 0 }, { key, version: 2 });
  await consuming(strict, () => until('the good event', async () => (await stored(key)).length === 1));
  assert.deepEqual(await stored(key), [2]);
  assert.deepEqual([attempts.get(1), attempts.get(1000)], [1, 5]);
  const letters = await deadLetters();
  assert.equal(letters.length, 6);
  assert.deepEqual(
    letters.map((letter) => letter.headers.dlq_offset),
    ['0', '1', '2', '3', '4', '5'],
  );
  assert.match(letters[0]!.headers.dlq_reason!, /does not fit the schema/);
  assert.match(letters[1]!.headers.dlq_reason!, /code 23514/);
  assert.equal(letters[1]!.headers.event_id, refused);
  assert.equal(letters[2]!.value, broken);
  for (const [i, name] of ['event_id', 'type', 'version'].entries()) {
    assert.match(letters[i + 3]!.headers.dlq_reason!, new RegExp(`^header ${name} is missing`));
  }
  assert.ok(letters.every((letter) => letter.key === key && !letter.headers.dlq_reason!.includes(canary)));
});

type Work = (transaction: Transaction<object>) => Promise<unknown>;

// The second one is a service that runs before its migration.
const outages: [string, Work][] = [
  ['a store that is away', () => Promise.reject(new StoreUnavailable('MongoDB'))],
  ['a missing table', (transaction) => sql`SELECT FROM missing`.execute(transaction)],
];
for (const [what, fail] of outages) {
  test(`${what} makes the event wait, longer than all attempts for a bad event`, async () => {
    const key = randomUUID();
    let attempts = 0;
    const away: Handler<object> = async (transaction, event) => {
      if (++attempts <= 7) await fail(transaction);
      return store(transaction, event);
    };
    await publish({ key });
    await consuming(away, () => until('the event', async () => (await stored(key)).length === 1, 40_000));
    assert.equal(attempts, 8);
    assert.deepEqual(await deadLetters(), []);
  });
}

test('what PostgreSQL refuses because of the data goes to the dead-letter topic', async () => {
  const refused: Record<string, Work> = {
    '21000': (t) => sql`SELECT (SELECT n FROM generate_series(1, 2) n)`.execute(t),
    '22P02': (t) => sql`SELECT ${`${canary}x`}::int`.execute(t),
    '44000': async (t) => {
      await sql`CREATE TEMP TABLE number (n int) ON COMMIT DROP`.execute(t);
      await sql`CREATE TEMP VIEW small AS SELECT n FROM number WHERE n < 100 WITH CHECK OPTION`.execute(t);
      await sql`INSERT INTO small VALUES (100)`.execute(t);
    },
    '54000': (t) =>
      sql`SELECT to_tsvector('simple', string_agg(n::text, ' ')) FROM generate_series(1, 200000) n`.execute(t),
    P0001: (t) => sql`DO $$ BEGIN RAISE EXCEPTION 'no item for 0901234567'; END $$`.execute(t),
  };
  const handler: Handler<object> = async (transaction, event) => {
    await refused[(event.payload as { key: string }).key]!(transaction);
    return true;
  };
  const codes = Object.keys(refused);
  await publish(...codes.map((key, partition) => ({ key, partition })));
  await consuming(handler, () => until('all dead letters', () => counts['ecm.consumer.dead_lettered'] === 5));
  const found = (await deadLetters()).map(
    ({ key, headers }) => `${key} ${/code (\w+)/.exec(headers.dlq_reason!)?.[1]}`,
  );
  assert.deepEqual(found.sort(), codes.map((code) => `${code} ${code}`).sort());
});

test('an event waits while PostgreSQL does not answer, and is stored once when its COMMIT had no answer', async () => {
  const proxy = await Proxy.start();
  const through = new Database<object>(proxy.url(process.env.APP_DATABASE_URL!));
  const key = randomUUID();
  await publish({ key }, { key, version: 2 });
  proxy.freezeAt('commit');
  const work = async () => {
    await until('more attempts than a bad event gets', () => waits() > 5, 60_000);
    proxy.thaw();
    await until('the second event', async () => (await stored(key)).includes(2));
  };
  await consuming(store, work, through);
  assert.deepEqual(await stored(key), [1, 2]);
  assert.equal(counts['ecm.consumer.duplicate'], 1, 'the COMMIT without an answer was carried out');
  assert.deepEqual(await deadLetters(), []);
  await through.destroy();
  proxy.stop();
});

test('a bad event waits while the dead-letter topic is missing', async () => {
  const key = randomUUID();
  await admin.deleteTopics({ topics: ['sample.dlq'] });
  await publish({ key, value: 'no JSON' }, { key, version: 2 });
  await consuming(store, async () => {
    await until('the bad event', () => logs.join().includes('Event goes to the dead-letter topic'));
    await sleep(3_000);
    assert.deepEqual(await stored(key), [], 'the bad event was skipped');
    await admin.createTopics({ topics: ['sample.dlq'], partitions: 1, replicas: 1 });
    await until('the good event', async () => (await stored(key)).length === 1);
  });
  assert.deepEqual(
    (await deadLetters()).map((letter) => letter.value),
    ['no JSON'],
  );
});

test('a bad event waits while Kafka refuses the dead letter', async () => {
  const key = randomUUID();
  const refusal = {
    resourceType: ResourceTypes.TOPIC,
    resourceName: 'sample.dlq',
    resourcePatternType: ResourcePatternTypes.LITERAL,
    principal: 'User:sample',
    host: '*',
    operation: AclOperations.WRITE,
    permissionType: AclPermissionTypes.DENY,
  };
  await admin.createAcls({ creations: [refusal] });
  await publish({ key, value: 'no JSON' }, { key, version: 2 });
  try {
    await consuming(store, async () => {
      await until('more attempts than a bad event gets', () => waits() > 5, 60_000);
      assert.deepEqual(await stored(key), [], 'the bad event was skipped');
      await admin.deleteAcls({ filters: [refusal] });
      await until('the good event', async () => (await stored(key)).length === 1);
    });
  } finally {
    await admin.deleteAcls({ filters: [refusal] });
  }
  assert.equal((await deadLetters()).length, 1);
});

test('a stop lets the running event end, and the next consumer goes on after it', async () => {
  const key = randomUUID();
  const handled: number[] = [];
  const slow: Handler<object> = async (transaction, event) => {
    handled.push((event.payload as { version: number }).version);
    await sleep(1_000);
    return store(transaction, event);
  };
  await publish({ key }, { key, version: 2 }, { key, version: 3 });
  await consuming(slow, () => until('the first event', () => handled.length === 1));
  assert.deepEqual(await stored(key), [1]);
  await consuming(slow, () => until('all events', async () => (await stored(key)).length === 3));
  assert.deepEqual(handled, [1, 2, 3]);
  assert.equal(counts['ecm.consumer.duplicate'], undefined, 'the first event was not committed');
});

test('a stop does not wait for an outage to end, and the event comes again', async () => {
  const key = randomUUID();
  let away = true;
  const handler: Handler<object> = async (transaction, event) => {
    if (away) throw new StoreUnavailable('MongoDB');
    return store(transaction, event);
  };
  await publish({ key });
  let stopped = 0;
  await consuming(handler, async () => {
    await until('a pause of at least 2.5 seconds', () => waits() === 6, 40_000);
    stopped = performance.now();
  });
  assert.ok(performance.now() - stopped < 2_000, 'the stop waited for the pause');
  away = false;
  await consuming(handler, () => until('the event', async () => (await stored(key)).length === 1));
  assert.deepEqual(await deadLetters(), []);
});

test('a stop gives up on a handler that hangs, before the platform ends the process', async () => {
  const key = randomUUID();
  let started = false;
  const hanging: Handler<object> = async (transaction, event) => {
    started = true;
    await sleep(9_000);
    return store(transaction, event);
  };
  await publish({ key });
  let stopped = 0;
  await consuming(hanging, async () => {
    await until('the event', () => started);
    stopped = performance.now();
  });
  const took = performance.now() - stopped;
  assert.ok(took > 5_500 && took < 7_500, `the stop took ${took} ms, the platform waits 8,000`);
  await until('the end of the handler', async () => (await stored(key)).length === 1);
});

test('a second consumer joins and the first one leaves, without a lost, repeated or misplaced event', async () => {
  const keys = [randomUUID(), randomUUID()];
  const versions = Array.from({ length: 200 }, (_, i) => i + 1);
  await publish(...keys.flatMap((key, partition) => versions.map((version) => ({ key, version, partition }))));
  let [first, second] = [0, 0];
  const slow =
    (count: () => void): Handler<object> =>
    async (transaction, event) => {
      count();
      await sleep(20);
      return store(transaction, event);
    };
  const last = async () => (await Promise.all(keys.map(stored))).every((all) => all.includes(200));
  let joined!: Promise<void>;
  await consuming(
    slow(() => first++),
    async () => {
      await until('the first consumer', () => first > 0);
      joined = consuming(
        slow(() => second++),
        () => until('the last events', last, 40_000),
      );
      await until('the second consumer', () => second > 0);
    },
  );
  assert.equal(await last(), false, 'the first consumer left too late to prove anything');
  await joined;
  assert.deepEqual(await Promise.all(keys.map(stored)), [versions, versions]);
});

test('a partition that waits with 40 MB does not stop the other one, and catches up in order', async () => {
  const [key, other] = [randomUUID(), randomUUID()];
  const versions = Array.from({ length: 45 }, (_, i) => i + 1);
  for (const version of versions) {
    await publish({ key, version, value: JSON.stringify({ key, version, text: 'x'.repeat(900_000) }) });
  }
  let away = true;
  const handler: Handler<object> = async (transaction, event) => {
    if (away && (event.payload as { key: string }).key === key) throw new StoreUnavailable('MongoDB');
    return store(transaction, event);
  };
  await consuming(handler, async () => {
    await until('the first event', () => waits() > 0);
    await sleep(5_000); // enough to read all 40 MB, more than the consumer may hold
    await publish({ key: other, partition: 1 });
    await until('the other partition', async () => (await stored(other)).length === 1, 5_000);
    away = false;
    await until('the waiting events', async () => (await stored(key)).length === 45, 40_000);
  });
  assert.deepEqual(await stored(key), versions);
});

test('continues the trace of the event, and an error there does not quote the payload', async () => {
  const [key, traceId, parent] = [randomUUID(), 'a'.repeat(32), 'b'.repeat(16)];
  let attempts = 0;
  const flaky: Handler<object> = async (transaction, event) => {
    if (++attempts === 1) throw new Error(canary);
    return store(transaction, event);
  };
  await publish({ key, headers: { traceparent: `00-${traceId}-${parent}-01` } });
  await consuming(flaky, () => until('the event', async () => (await stored(key)).length === 1));
  const found = spans.getFinishedSpans();
  assert.deepEqual(
    found.map((span) => [span.name, span.spanContext().traceId, span.parentSpanContext?.spanId, span.status.code]),
    [SpanStatusCode.ERROR, SpanStatusCode.UNSET].map((code) => [`process ${topic}`, traceId, parent, code]),
  );
  assert.ok(
    !JSON.stringify(found.map(({ attributes, events, status }) => [attributes, events, status])).includes(canary),
  );
});

test('old rows are deleted at the start and every hour, also after a failure, while events are handled', async (t) => {
  const owner = new Database<object>(process.env.APP_DATABASE_URL!.replace('sample_app', 'sample_migrate'));
  const old = sql<{
    n: number;
  }>`SELECT count(*)::int AS n FROM processed_event WHERE processed_at < now() - interval '30 days'`;
  const oldLeft = async () => (await old.execute(database)).rows[0]!.n;
  const makeOld = sql`INSERT INTO processed_event SELECT uuidv7(), now() - interval '31 days' FROM generate_series(1, 5001)`;
  const [key, again] = [randomUUID(), randomUUID()];
  await makeOld.execute(database);
  await sql`INSERT INTO processed_event VALUES (${again}, now() - interval '29 days')`.execute(database);
  t.mock.timers.enable({ apis: ['setInterval'] }); // the Kafka client and pg use setTimeout
  await consuming(store, async () => {
    await until('the first cleanup', async () => (await oldLeft()) === 0);
    await until('its log line', () => logs.join().includes('"rows":5001'));

    await sql`ALTER FUNCTION inbox_cleanup() RENAME TO away`.execute(owner);
    await makeOld.execute(database);
    t.mock.timers.tick(3_600_000);
    await until('the warning', () => logs.join().includes('Old rows of processed_event not deleted'));
    await publish({ key, id: again }, { key, version: 2 });
    await until('the event', async () => (await stored(key)).length === 1);
    assert.equal(await oldLeft(), 5001);

    await sql`ALTER FUNCTION away() RENAME TO inbox_cleanup`.execute(owner);
    t.mock.timers.tick(3_599_999);
    await sleep(500);
    assert.equal(await oldLeft(), 5001, 'the next try came before the hour was over');
    t.mock.timers.tick(1);
    await until('the next cleanup', async () => (await oldLeft()) === 0);
  });
  assert.deepEqual(await stored(key), [2], 'the event of 29 days ago was handled again');
  await owner.destroy();
});
