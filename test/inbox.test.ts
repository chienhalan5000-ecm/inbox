import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { after, before, beforeEach, test } from 'node:test';
import { setTimeout as sleep } from 'node:timers/promises';
import { EventConsumer, type Handler, StoreUnavailable, Unreadable } from '@chienhalan5000-ecm/inbox';
import { Database } from '@chienhalan5000-ecm/nest-platform/database';
import { Admin, Consumer, MessagesStreamModes, Producer } from '@platformatic/kafka';
import { sql } from 'kysely';

// A real Kafka and PostgreSQL, set up by run.sh. The tests run one after the other in one consumer group.

const canary = '0901234567'; // in every payload; it must never reach a log or the reason of a dead letter
const plain = { clientId: 'test', bootstrapBrokers: ['kafka:9091'] };
const admin = new Admin(plain);
const producer = new Producer(plain);
const database = new Database<object>(process.env.APP_DATABASE_URL!);
let topic: string;

type Sent = { key: string; id?: string; type?: string; version?: number; value?: string; partition?: number };

async function publish(...events: Sent[]): Promise<void> {
  const messages = events.map(({ key, id = randomUUID(), type = 'other.made', version = 1, value, partition = 0 }) => ({
    topic,
    partition,
    key: Buffer.from(key),
    value: Buffer.from(value ?? JSON.stringify({ key, version, phone: canary })),
    headers: new Map(
      Object.entries({ event_id: id, type, version: String(version) }).map(([k, v]) => [
        Buffer.from(k),
        Buffer.from(v),
      ]),
    ),
  }));
  await producer.send({ messages });
}

const store: Handler<object> = async (transaction, { payload }) => {
  const { key, version } = payload as { key: string; version: number };
  await sql`INSERT INTO item (key, version) VALUES (${key}, ${version})`.execute(transaction);
  return true;
};

/** Runs a consumer with this handler while `work` runs. */
async function consuming(handler: Handler<object>, work: () => Promise<void>): Promise<void> {
  const consumer = new EventConsumer({
    brokers: ['kafka:9092'],
    username: 'sample',
    password: process.env.TEST_KAFKA_PASSWORD!,
    service: 'sample',
    topics: [topic],
    handlers: { 'other.made': handler },
    database,
  });
  consumer.onApplicationBootstrap();
  try {
    await work();
  } finally {
    await consumer.beforeApplicationShutdown();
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
  topic = `other.${randomUUID()}`;
  await admin.createTopics({ topics: [topic], partitions: 2, replicas: 1 });
});

after(async () => {
  await producer.close();
  await admin.close();
  await database.destroy();
});

test('an event that comes twice is stored once', async () => {
  const key = randomUUID();
  const id = randomUUID();
  await publish({ key, id }, { key, id }, { key, version: 2 });
  await consuming(store, () => until('the last event', async () => (await stored(key)).includes(2)));
  assert.deepEqual(await stored(key), [1, 2]);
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
  const attempts = new Map<number, number>();
  const strict: Handler<object> = async (transaction, event) => {
    const { version } = event.payload as { version: number };
    attempts.set(version, (attempts.get(version) ?? 0) + 1);
    if (version === 1) throw new Unreadable('payload: does not fit the schema');
    return store(transaction, event);
  };
  // refused by the handler; refused by a constraint; no JSON; no id; good
  const broken = `{"phone":"${canary}`;
  await publish({ key }, { key, version: 1000 }, { key, value: broken }, { key, id: canary }, { key, version: 2 });
  await consuming(strict, () => until('the good event', async () => (await stored(key)).length === 1));
  assert.deepEqual(await stored(key), [2]);
  assert.deepEqual([attempts.get(1), attempts.get(1000)], [1, 5]);
  const letters = await deadLetters();
  assert.equal(letters.length, 4);
  assert.deepEqual(
    letters.map((letter) => letter.headers.dlq_offset),
    ['0', '1', '2', '3'],
  );
  assert.match(letters[0]!.headers.dlq_reason!, /does not fit the schema/);
  assert.match(letters[1]!.headers.dlq_reason!, /code 23514/);
  assert.equal(letters[2]!.value, broken);
  assert.ok(letters.every((letter) => letter.key === key && !letter.headers.dlq_reason!.includes(canary)));
});

test('an outage of a store makes the event wait, longer than all attempts for a bad event', async () => {
  const key = randomUUID();
  let attempts = 0;
  const away: Handler<object> = async (transaction, event) => {
    if (++attempts <= 7) throw new StoreUnavailable('MongoDB');
    return store(transaction, event);
  };
  await publish({ key });
  await consuming(away, () => until('the event', async () => (await stored(key)).length === 1, 40_000));
  assert.equal(attempts, 8);
  assert.deepEqual(await deadLetters(), []);
});
