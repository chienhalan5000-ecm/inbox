<?php

namespace Ecm\Inbox\Test;

use PDO;
use PDOException;
use PDOStatement;
use PHPUnit\Framework\TestCase;
use RdKafka\Conf;
use RdKafka\KafkaConsumer;
use RdKafka\Message;
use RdKafka\Producer;
use RdKafka\TopicPartition;

/**
 * The consumer as a process of its own, with a real Kafka and PostgreSQL and the rights of the platform. All tests share one
 * topic with two partitions and one group, so each uses an event type of its own: what an earlier test left is skipped.
 */
final class ConsumerTest extends TestCase
{
    private const string TOPIC = 'other.php';

    private const string DEAD_LETTERS = 'sample.dlq';

    private const string SECRET = 'canary-in-the-payload';

    private string $type;

    private string $marker;

    public static function setUpBeforeClass(): void
    {
        self::ask('dlq-create');
    }

    protected function setUp(): void
    {
        $this->database()->exec('TRUNCATE item');
        $this->type = 'other.t'.bin2hex(random_bytes(6));
        $this->marker = "/tmp/{$this->type}";
    }

    public function test_an_event_that_comes_twice_is_stored_once(): void
    {
        $id = self::uuid();
        $this->send(0, ['key' => 'a', 'version' => 1], $id);
        $this->send(0, ['key' => 'a', 'version' => 1], $id);
        $this->send(0, ['key' => 'a', 'version' => 2, 'do' => 'change nothing']);
        $this->send(0, ['key' => 'a', 'version' => 9], headers: ['type' => 'other.unknown']);
        $worker = $this->worker();
        $this->waitForStored('a1 a2');
        $this->assertSame(0, $worker->stop());
        $this->assertAllCommitted();
        $this->assertNotContains($this->type, array_column($worker->lines('Event '), 'type'));
    }

    public function test_a_kill_before_the_commit_loses_and_repeats_nothing(): void
    {
        $this->send(0, ['key' => 'a', 'version' => 1, 'do' => 'kill before commit']);
        $this->send(0, ['key' => 'a', 'version' => 2]);
        $this->assertSame(-SIGKILL, $this->worker()->wait(30));
        $this->assertSame('', $this->stored());

        $worker = $this->worker();
        $this->waitForStored('a1 a2');
        $this->assertSame(0, $worker->stop());
        $this->assertAllCommitted();
    }

    public function test_a_kill_after_the_commit_loses_and_repeats_nothing(): void
    {
        $this->send(0, ['key' => 'a', 'version' => 1, 'do' => 'kill after commit']);
        $this->send(0, ['key' => 'a', 'version' => 2]);
        $this->assertSame(-SIGKILL, $this->worker()->wait(30));
        $this->assertSame('a1', $this->stored());
        $this->assertSame(2, $this->end(0) - $this->committed(0), 'Kafka must not know yet that the first is done');

        $worker = $this->worker();
        $this->waitForStored('a1 a2');
        $this->assertSame(0, $worker->stop());
        $this->assertAllCommitted();
    }

    public function test_a_minute_without_the_database_moves_nothing_to_the_dead_letters(): void
    {
        $worker = $this->worker();
        $this->send(0, ['key' => 'a', 'version' => 1]);
        $this->waitForStored('a1');
        $letters = $this->end(0, self::DEAD_LETTERS);

        self::ask('postgres-stop');
        try {
            $start = microtime(true);
            foreach ([2, 3] as $version) {
                $this->send(0, ['key' => 'a', 'version' => $version]);
                $this->send(1, ['key' => 'b', 'version' => $version]);
            }
            $this->waitUntil(fn () => count($worker->lines('Event waits for an outage to end')) >= 4, 'the events wait');
            sleep(60);
            $this->assertTrue($worker->running());
            $this->assertTrue($worker->last('second')['ready']);
        } finally {
            self::ask('postgres-start');
        }
        $this->assertGreaterThan(60, microtime(true) - $start);

        $this->waitUntil(fn () => count(explode(' ', $this->stored())) === 5, 'all events after the outage');
        $this->assertSame(['a1 a2 a3', 'b2 b3'], [$this->stored('a'), $this->stored('b')]);
        $this->assertSame(0, $worker->stop());
        $this->assertSame($letters, $this->end(0, self::DEAD_LETTERS));
        $this->assertAllCommitted();
        $this->assertCount(1, $worker->lines('Joined the group'), 'it stayed in the group');
    }

    public function test_bad_events_go_to_the_dead_letters_and_hold_up_only_their_partition(): void
    {
        $letters = $this->end(0, self::DEAD_LETTERS);
        $fail = ['key' => 'a', 'version' => 1, 'do' => 'fail', 'secret' => self::SECRET];
        $id = self::uuid();
        $offset = $this->end(0);
        $this->send(0, $fail, $id, ['extra' => 'kept']);
        $this->send(0, ['key' => 'a', 'version' => 2]);
        $this->send(0, ['key' => 'a', 'version' => 5000]); // the table refuses it
        $this->send(0, ['key' => 'a', 'version' => 3, 'do' => 'leave a transaction open']);
        $this->send(0, ['key' => 'a', 'version' => 4, 'do' => 'unreadable']);
        $this->send(0, self::SECRET);
        $this->send(0, ['key' => 'a', 'version' => 5], 'not-a-uuid');
        foreach (['', '0', '01', '9007199254740992'] as $version) {
            $this->send(0, ['key' => 'a', 'version' => 6], headers: ['version' => $version]);
        }
        $this->send(0, ['key' => 'a', 'version' => 7], headers: ['type' => '']);
        $this->send(0, null, null, null); // no key, value or header at all
        $this->send(0, str_repeat('x', 1_000_000)); // the largest that the relay sends
        $this->send(0, ['key' => 'a', 'version' => 8]);
        $this->send(1, ['key' => 'b', 'version' => 1]);

        $worker = $this->worker();
        $this->waitUntil(fn () => $this->stored('b') === 'b1', 'the other partition');
        $this->assertSame('', $this->stored('a'), 'the other partition does not wait for the 5 attempts');
        $this->waitUntil(fn () => $this->stored('a') === 'a2 a8', 'the good events');
        $this->assertSame(0, $worker->stop());
        $this->assertAllCommitted();
        $this->assertCount(4 * 3, $worker->lines('Event failed, will try again'));

        $found = $this->deadLetters($letters);
        $reasons = array_map(fn (Message $letter) => $letter->headers['dlq_reason'], $found);
        $this->assertMatchesRegularExpression('/^RuntimeException at .+sample-service\.php:\d+$/', $reasons[0]);
        $this->assertMatchesRegularExpression('/^Illuminate\S+ SQLSTATE 23514 constraint item_version_check at .+sample-service\.php:\d+$/', $reasons[1]);
        $this->assertStringStartsWith('LogicException', $reasons[2]);
        $version = 'header version is missing or not an integer from 1 to 2^53-1';
        $this->assertSame(['the key is not known', 'the value is not a JSON object', 'header event_id is missing or not a UUID',
            $version, $version, $version, $version, 'header type is missing', 'header type is missing',
            'the value is not a JSON object'], array_slice($reasons, 3));

        $this->assertSame(json_encode($fail), $found[0]->payload);
        $this->assertSame('key', $found[0]->key);
        $this->assertEquals(['event_id' => $id, 'type' => $this->type, 'version' => '1', 'extra' => 'kept', 'dlq_reason' => $reasons[0],
            'dlq_topic' => self::TOPIC, 'dlq_partition' => '0', 'dlq_offset' => (string) $offset], $found[0]->headers);
        $this->assertStringNotContainsString(self::SECRET, $worker->output().implode($reasons));
        $this->assertStringNotContainsString('not-a-uuid', $worker->output());
    }

    public function test_an_event_waits_while_kafka_does_not_take_its_dead_letter(): void
    {
        self::ask('dlq-delete');
        $this->send(0, ['key' => 'a', 'version' => 1, 'do' => 'unreadable']);
        $this->send(0, ['key' => 'a', 'version' => 2]);
        $waiting = $this->end(0) - 2;
        $worker = $this->worker();
        $this->waitUntil(fn () => count($worker->lines('Event waits for an outage to end')) >= 2, 'the dead letter fails');
        $this->send(1, ['key' => 'b', 'version' => 1]);
        $this->waitForStored('b1');
        sleep(2); // longer than the interval of commits
        $this->assertSame($waiting, $this->committed(0));

        // A second one. After each attempt there is a pause for the good events, however many letters wait.
        $this->send(1, ['key' => 'b', 'version' => 2, 'do' => 'unreadable']);
        $this->waitUntil(fn () => $worker->last('Event waits')['partition'] === 1, 'the second dead letter fails');
        $first = count($worker->lines('Event waits'));
        $this->waitUntil(fn () => count($worker->lines('Event waits')) >= $first + 3, 'more attempts');
        $seconds = array_map(fn (string $log) => substr_count($log, '"second"'), explode('Event waits', $worker->output()));
        $this->assertGreaterThanOrEqual(2, min([5, ...array_slice($seconds, $first, 3)]), 'seconds between two attempts');

        self::ask('dlq-create');
        $this->waitForStored('b1 a2');
        $this->waitUntil(fn () => count($worker->lines('Event moved')) === 2, 'both dead letters');
        $this->assertSame(0, $worker->stop());
        $this->assertAllCommitted();
        $this->assertCount(2, $this->deadLetters(0));
    }

    /**
     * Kafka answers the producer with an error that is final for it, so only a new producer can go on. The same new producer
     * keeps the late report of one dead letter away from the next one.
     */
    public function test_a_dead_letter_arrives_when_the_right_to_write_it_comes_later(): void
    {
        self::ask('dlq-forbid');
        try {
            $this->send(0, ['key' => 'a', 'version' => 1, 'do' => 'unreadable']);
            $this->send(0, ['key' => 'a', 'version' => 2]);
            $worker = $this->worker();
            $this->waitUntil(fn () => count($worker->lines('Event waits for an outage to end')) >= 2, 'the dead letter fails');
            $this->assertSame('', $this->stored());
        } finally {
            self::ask('dlq-allow');
        }
        $this->waitForStored('a2');
        $this->assertCount(1, $worker->lines('Event moved'));
        $this->assertSame(0, $worker->stop());
        $this->assertAllCommitted();
    }

    public function test_sigterm_finishes_the_running_event_within_10_seconds(): void
    {
        $this->send(1, ['key' => 'b', 'version' => 1, 'do' => 'wait for the marker']);
        $worker = $this->worker();
        $this->waitUntil(fn () => (bool) $worker->lines('Event waits'), 'an event that waits');
        $this->send(0, ['key' => 'a', 'version' => 1, 'do' => 'take 3 seconds']);
        $this->send(0, ['key' => 'a', 'version' => 2]);
        $this->waitUntil(fn () => (bool) $worker->lines('started'), 'the slow event');
        $start = microtime(true);
        $this->assertSame(0, $worker->stop());
        $this->assertLessThan(10, microtime(true) - $start);
        $this->assertSame(1, $worker->last('ended')['threads']);
        $this->assertFalse($worker->last('second')['ready'], 'it has left the group');
        $this->assertSame('a1', $this->stored());
        $this->assertSame([1, 1], [$this->end(0) - $this->committed(0), $this->end(1) - $this->committed(1)]);

        touch($this->marker);
        $start = microtime(true);
        $worker = $this->worker();
        $this->waitUntil(fn () => strlen($this->stored()) === 8, 'the rest');
        $this->assertLessThan(10, microtime(true) - $start, 'the first worker has left the group, so nobody waits for it');
        $this->assertSame(['a1 a2', 'b1'], [$this->stored('a'), $this->stored('b')]);
        $worker->stop();
    }

    public function test_sigterm_between_two_events_begins_no_retry(): void
    {
        $this->send(0, ['key' => 'a', 'version' => 1, 'do' => 'wait for the marker']);
        $worker = $this->worker();
        $this->waitUntil(fn () => (bool) $worker->lines('Event waits'), 'an event that waits');
        touch("{$this->marker}.slow");
        try {
            $this->waitUntil(fn () => (bool) $worker->lines('slow'), 'the slow function');
            touch($this->marker); // the next attempt would store it
            $this->assertSame(0, $worker->stop());
        } finally {
            unlink("{$this->marker}.slow");
        }
        $this->assertSame('', $this->stored());
        $this->assertSame(1, $this->end(0) - $this->committed(0));
    }

    public function test_sigterm_during_a_retry_begins_no_other_event(): void
    {
        $this->send(0, ['key' => 'a', 'version' => 1, 'do' => 'take 2 seconds and fail']);
        $worker = $this->worker();
        $this->waitUntil(fn () => count($worker->lines('started')) === 2, 'the second attempt');
        $this->send(1, ['key' => 'b', 'version' => 1]);
        usleep(500_000);
        $this->assertSame(0, $worker->stop());
        $this->assertSame('', $this->stored());
        $this->assertSame([1, 1], [$this->end(0) - $this->committed(0), $this->end(1) - $this->committed(1)]);
    }

    public function test_two_workers_with_the_same_event_store_it_once(): void
    {
        $workers = [$this->worker(), $this->worker()];
        foreach ($workers as $worker) {
            $this->waitUntil(fn () => array_column($worker->lines('Joined the group'), 'partitions')
                && count($worker->last('Joined the group')['partitions']) === 1, 'one partition each');
        }
        $id = self::uuid();
        $this->send(0, ['key' => 'a', 'version' => 1, 'do' => 'take 3 seconds'], $id);
        $this->send(1, ['key' => 'a', 'version' => 1, 'do' => 'take 3 seconds'], $id);
        $this->waitForStored('a1');
        sleep(1);
        $this->assertSame([0, 0], [$workers[0]->stop(), $workers[1]->stop()]);
        $this->assertSame('a1', $this->stored());
        $this->assertAllCommitted();
        $this->assertCount(1, [...$workers[0]->lines('started'), ...$workers[1]->lines('started')]);
    }

    public function test_a_connection_that_dies_is_replaced(): void
    {
        $this->send(0, ['key' => 'a', 'version' => 1, 'do' => 'lose the connection in the transaction']);
        $this->send(0, ['key' => 'a', 'version' => 2, 'do' => 'lose the connection after the transaction']);
        $worker = $this->worker();
        $this->waitForStored('a1 a2');
        sleep(1);
        $this->send(0, ['key' => 'a', 'version' => 3]);
        $this->waitForStored('a1 a2 a3');
        $this->assertSame(0, $worker->stop());
        $this->assertAllCommitted();
    }

    public function test_an_error_that_the_handler_hides_does_not_lose_the_event(): void
    {
        $this->send(0, ['key' => 'a', 'version' => 1, 'do' => 'hide an error']);
        $worker = $this->worker();
        $this->waitUntil(fn () => count($worker->lines('Event waits for an outage to end')) >= 2, 'the event waits');
        $this->assertStringContainsString('SQLSTATE 25P02', $worker->lines('Event waits')[0]['reason']);
        $this->send(1, ['key' => 'b', 'version' => 1, 'do' => 'wrap an outage']);
        $this->waitUntil(fn () => str_contains($worker->last('Event ')['reason'], 'RuntimeException'), 'the wrapped error');
        $this->assertSame([], $worker->lines('Event failed'));
        $this->assertSame(0, $worker->stop());
        $this->assertSame([1, 1], [$this->end(0) - $this->committed(0), $this->end(1) - $this->committed(1)]);
    }

    public function test_a_partition_that_goes_away_while_it_waits_and_comes_back_is_read(): void
    {
        $this->send(0, ['key' => 'a', 'version' => 1, 'do' => 'wait for the marker']);
        $this->send(1, ['key' => 'b', 'version' => 1, 'do' => 'wait for the marker']);
        $first = $this->worker();
        $this->waitUntil(fn () => count($first->lines('Event waits')) >= 2, 'both partitions wait');
        $second = $this->worker();
        $this->waitUntil(fn () => (bool) $second->lines('Event waits'), 'the second worker has a partition');
        $this->assertSame(0, $second->stop());
        $this->waitUntil(fn () => count($first->last('Joined the group')['partitions']) === 2, 'the first has both again');
        touch($this->marker);
        foreach ([2, 3] as $version) {
            $this->send(0, ['key' => 'a', 'version' => $version]);
            $this->send(1, ['key' => 'b', 'version' => $version]);
        }
        $this->waitUntil(fn () => [$this->stored('a'), $this->stored('b')] === ['a1 a2 a3', 'b1 b2 b3'], 'all events');
        $this->assertSame(0, $first->stop());
        $this->assertAllCommitted();
    }

    public function test_it_deletes_old_rows_at_the_start_and_every_hour(): void
    {
        $owner = $this->database();
        $owner->exec("INSERT INTO processed_event SELECT uuidv7(), now() - interval '30 days 1 minute' FROM generate_series(1, 5001)");
        $old = fn () => self::query($owner, "SELECT count(*) FROM processed_event WHERE processed_at < now() - interval '30 days'")->fetchColumn();
        $source = (string) file_get_contents(__DIR__.'/../../php/Consumer.php');
        $this->assertStringContainsString('$cleanupInterval = 3600.0;', $source);

        // It fails at first: the log says so and the events go on. At a later time it works.
        $owner->exec('ALTER FUNCTION inbox_cleanup() RENAME TO away');
        $worker = $this->worker(cleanupInterval: '1');
        $this->waitUntil(fn () => count($worker->lines('Old rows of processed_event not deleted')) >= 2, 'two failed tries');
        $this->assertSame('warning', $worker->lines('Old rows')[0]['level']);
        $this->send(0, ['key' => 'a', 'version' => 1]);
        $this->waitForStored('a1');
        $this->assertSame(5001, $old());
        $owner->exec('ALTER FUNCTION away() RENAME TO inbox_cleanup');
        $this->waitUntil(fn () => $old() === 0, 'the cleanup');
        $this->waitUntil(fn () => ($worker->lines('Deleted old rows')[0]['rows'] ?? 0) === 5001, 'the log line');
        $worker->stop();

        $owner->exec("INSERT INTO processed_event VALUES (uuidv7(), now() - interval '30 days 1 minute')");
        $worker = $this->worker();
        $this->waitUntil(fn () => $old() === 0, 'the cleanup at the start');
        $worker->stop();
    }

    public function test_the_trace_of_the_sender_goes_on(): void
    {
        $trace = '4bf92f3577b34da6a3ce929d0e0e4736';
        $headers = ['traceparent' => "00-{$trace}-00f067aa0ba902b7-01"];
        $this->send(0, ['key' => 'a', 'version' => 1], headers: $headers);
        $this->send(0, ['key' => 'a', 'version' => 2, 'do' => 'unreadable'], headers: $headers);
        $worker = $this->worker();
        $this->waitUntil(fn () => (bool) $worker->lines('Event moved'), 'the dead letter');
        $worker->stop();
        $spans = $worker->last('second')['spans'];
        $this->assertCount(3, $spans); // the good event, the attempt and the dead letter of the bad one
        foreach ($spans as $span) {
            $this->assertSame(['trace' => $trace, 'parent' => '00f067aa0ba902b7', 'name' => 'process other.php'], $span);
        }
        $this->assertSame([$trace, $trace], array_column($worker->lines('Event '), 'trace_id'));
    }

    public function test_a_waiting_partition_does_not_fill_the_memory(): void
    {
        $this->send(0, ['key' => 'a', 'version' => 1, 'do' => 'wait for the marker']);
        foreach (range(2, 41) as $version) {
            $this->send(0, ['key' => 'a', 'version' => $version, 'filler' => str_repeat('x', 900_000)]);
            $this->send(1, ['key' => 'b', 'version' => $version, 'filler' => str_repeat('x', 900_000)]);
        }
        $worker = $this->worker(); // with memory_limit=32M
        $this->waitUntil(fn () => str_ends_with($this->stored('b'), 'b41'), 'the other partition');
        $this->assertSame('', $this->stored('a'));
        touch($this->marker);
        $this->waitUntil(fn () => str_ends_with($this->stored('a'), 'a41'), 'the partition that waited');
        $worker->stop();
        $this->assertLessThan(64 * 1024, $worker->last('second')['peak_kb']);
    }

    private function worker(string $cleanupInterval = ''): Worker
    {
        return new Worker($this->type, $this->marker, $cleanupInterval);
    }

    /**
     * @param  array<string, mixed>|string|null  $payload
     * @param  ?array<string, string>  $headers  null for none at all
     */
    private function send(int $partition, array|string|null $payload, ?string $id = null, ?array $headers = []): void
    {
        static $producer = null;
        $producer ??= new Producer(self::admin(['message.max.bytes' => '1048576']));
        $producer->newTopic(self::TOPIC)->producev($partition, 0, is_array($payload) ? (string) json_encode($payload) : $payload,
            $headers === null ? null : 'key',
            $headers === null ? null : $headers + ['event_id' => $id ?? self::uuid(), 'type' => $this->type, 'version' => '1']);
        $this->assertSame(RD_KAFKA_RESP_ERR_NO_ERROR, $producer->flush(10_000));
    }

    private static function uuid(): string
    {
        return vsprintf('%s-%s-7%.3s-8%.3s-%s', [...str_split(bin2hex(random_bytes(6)), 8), '000', '000', bin2hex(random_bytes(6))]);
    }

    /**
     * The accepted events of this test in the order of their commits, as "a1 b1 a2". Each test starts with an empty table.
     *
     * @phpstan-impure
     */
    private function stored(string $key = ''): string
    {
        try {
            $rows = self::query($this->database(), 'SELECT key, version FROM item ORDER BY seq')->fetchAll(PDO::FETCH_NUM);
        } catch (PDOException) {
            return 'no database';
        }

        return implode(' ', array_map(implode(...), array_filter($rows, fn (array $row) => $key === '' || $row[0] === $key)));
    }

    private function waitForStored(string $want): void
    {
        $this->waitUntil(fn () => $this->stored() === $want, "stored: {$want}");
    }

    private function waitUntil(callable $done, string $what): void
    {
        $this->assertTrue(Check::until($done, 40), "timeout: {$what}; stored: {$this->stored()}");
    }

    /** As the owner of the tables. */
    private function database(): PDO
    {
        $password = (string) parse_url((string) getenv('APP_DATABASE_URL'), PHP_URL_PASS);

        return new PDO('pgsql:host=postgres;dbname=sample_db', 'sample_migrate', $password, [PDO::ATTR_TIMEOUT => 2]);
    }

    private static function query(PDO $database, string $sql): PDOStatement
    {
        $result = $database->query($sql);
        self::assertInstanceOf(PDOStatement::class, $result);

        return $result;
    }

    /** What only the host can do. The helper in test/run.sh removes the file when it is done. */
    private static function ask(string $what): void
    {
        $file = __DIR__."/../../.run/ask/{$what}";
        touch($file);
        self::assertTrue(Check::until(function () use ($file) {
            clearstatcache();

            return ! file_exists($file);
        }, 60), "nobody did {$what}");
    }

    /** @param  array<string, string>  $settings */
    private static function admin(array $settings = []): Conf
    {
        $conf = new Conf;
        foreach ($settings + ['bootstrap.servers' => (string) getenv('TEST_KAFKA_ADMIN')] as $name => $value) {
            $conf->set($name, $value);
        }

        return $conf;
    }

    private function end(int $partition, string $topic = self::TOPIC): int
    {
        $low = $high = 0;
        (new Producer(self::admin()))->queryWatermarkOffsets($topic, $partition, $low, $high, 10_000);

        return $high;
    }

    private function committed(int $partition): int
    {
        $client = new KafkaConsumer(self::admin(['group.id' => 'sample.worker']));

        return $client->getCommittedOffsets([new TopicPartition(self::TOPIC, $partition)], 10_000)[0]->getOffset();
    }

    private function assertAllCommitted(): void
    {
        $this->assertSame([$this->end(0), $this->end(1)], [$this->committed(0), max(0, $this->committed(1))]);
    }

    /** @return list<Message> */
    private function deadLetters(int $from): array
    {
        $client = new KafkaConsumer(self::admin(['group.id' => 'sample.reader', 'enable.auto.commit' => 'false']));
        $client->assign([new TopicPartition(self::DEAD_LETTERS, 0, $from)]);
        $letters = [];
        for ($left = $this->end(0, self::DEAD_LETTERS) - $from; count($letters) < $left;) {
            $letter = $client->consume(10_000);
            $this->assertSame(RD_KAFKA_RESP_ERR_NO_ERROR, $letter->err);
            $letters[] = $letter;
        }

        return $letters;
    }
}
