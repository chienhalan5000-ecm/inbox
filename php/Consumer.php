<?php

namespace Ecm\Inbox;

use Closure;
use Illuminate\Database\LostConnectionException;
use Illuminate\Support\Facades\DB;
use Illuminate\Support\Facades\Log;
use LogicException;
use OpenTelemetry\API\Trace\Propagation\TraceContextPropagator;
use OpenTelemetry\API\Trace\SpanKind;
use OpenTelemetry\API\Trace\StatusCode;
use OpenTelemetry\API\Trace\TracerProviderInterface;
use PDOException;
use RdKafka\Conf;
use RdKafka\KafkaConsumer;
use RdKafka\Message;
use RdKafka\Producer;
use RdKafka\TopicPartition;
use RuntimeException;
use SensitiveParameter;
use Throwable;

/**
 * The Kafka consumer of a Laravel service, with the rules of the Go one (../consumer.go): every event is handled at least
 * once and its result is stored once, events of one partition stay in order, and what cannot be handled goes to the
 * dead-letter topic. It needs the table processed_event in the default database, see migrate.sh.
 *
 * PHP does one thing at a time. An event that has to wait is therefore put aside and its partition is paused, and the loop
 * goes on with the other partitions and keeps its place in the group.
 *
 * @phpstan-type Work array{message: Message, failures: int, outages: int, reason: ?string, due: float}
 */
final class Consumer
{
    private const int MAX_ATTEMPTS = 5;

    private const float FIRST_PAUSE = 0.2; // seconds, doubles: about 3 seconds for all attempts

    private const float LONGEST_PAUSE = 5.0;

    private const float LONGEST_POLL = 0.5; // a signal to stop waits for it

    private const int LETTER_TIMEOUT = 2_000; // ms. Nothing else is handled meanwhile

    private KafkaConsumer $kafka;

    private ?Producer $producer = null;

    private ?int $delivery = null;

    /** @var array<string, Work> the event that waits, by partition; the partition is paused */
    private array $waiting = [];

    private bool $joined = false;

    private bool $stopping = false;

    private float $cleanupInterval = 3600.0; // seconds, between two times that old rows of processed_event are deleted

    private float $cleanupDue = 0.0;

    private int $cleaned = 0;

    /**
     * A handler stores the result of one event through the facade DB or a model, on the default connection: it runs in the
     * transaction that also holds the row that marks the event as done. It answers false when the event changes nothing
     * because a newer version is already there. It may run again for the same event, so it must not do anything that a
     * rollback does not undo.
     *
     * An error leads to a dead letter after 5 attempts, with two exceptions: Unreadable leads to one at once, and
     * StoreUnavailable never does, the event waits. PostgreSQL is recognised without it; for every other store the handler
     * must throw it itself when the store does not answer, or an outage of that store moves good events to the dead-letter
     * topic.
     *
     * @param  string  $service  the group is "<service>.worker", the dead-letter topic "<service>.dlq"
     * @param  non-empty-list<string>  $topics
     * @param  array<string, callable(Event): bool>  $handlers  by event type; other types are skipped
     */
    public function __construct(
        private readonly string $brokers,
        private readonly string $username,
        #[SensitiveParameter] private readonly string $password,
        private readonly string $service,
        private readonly array $topics,
        private readonly array $handlers,
        private readonly TracerProviderInterface $tracing,
    ) {
        $conf = $this->settings([
            'group.id' => "{$service}.worker",
            'auto.offset.reset' => 'earliest', // a new group reads everything that is there
            'enable.auto.offset.store' => 'false', // the automatic commit takes only what settle() has stored
            'auto.commit.interval.ms' => '1000', // a crash repeats the work of about this long
            'session.timeout.ms' => '15000', // after a crash the partitions wait this long for a new worker
            // What the client reads ahead, for all partitions together. By default 64 MB.
            'queued.max.messages.kbytes' => '1024',
            'queued.min.messages' => '1000',
            'fetch.max.bytes' => '1048576',
            'fetch.message.max.bytes' => '262144',
        ]);
        $conf->setRebalanceCb($this->rebalance(...));
        $this->kafka = new KafkaConsumer($conf);
    }

    /** Whether the worker is a member of its group. */
    public function ready(): bool
    {
        return $this->joined;
    }

    /** Ends run() after the event in work. Call it from a signal handler. */
    public function stop(): void
    {
        $this->stopping = true;
    }

    /**
     * Consumes until stop(). Then it commits and leaves the group.
     *
     * @param  ?Closure(): void  $everySecond  runs between two events, also when none comes: for a health file, and to send traces
     */
    public function run(?Closure $everySecond = null): void
    {
        $this->kafka->subscribe($this->topics);
        $secondDue = 0.0;

        while (! $this->stopping) {
            if ($everySecond && self::now() >= $secondDue) {
                $everySecond();
                $secondDue = self::now() + 1;
            }
            $this->cleanUp();

            // One at a time, so that a signal and the second above never wait for all partitions.
            uasort($this->waiting, fn (array $a, array $b): int => $a['due'] <=> $b['due']);
            $next = reset($this->waiting);
            if (! $this->stopping && $next && self::now() >= $next['due']) {
                $this->work($next);
                $next = null;
            }

            $wait = $next ? min(self::LONGEST_POLL, max(0, $next['due'] - self::now())) : ($this->waiting ? 0 : self::LONGEST_POLL);
            $message = $this->kafka->consume((int) ($wait * 1000));
            if (! $this->stopping) { // otherwise nobody commits it, and it comes again
                $this->receive($message);
            }
        }

        // Commits, leaves the group and ends the threads of the client. Not close(): php-rdkafka 6.0.5 then forgets the client without ending
        // its threads, and about every tenth process crashed at its end (exit code 139).
        unset($this->kafka);
        $this->joined = false; // rebalance() is not called for this
        if ($everySecond) {
            $everySecond();
        }
    }

    private function receive(Message $message): void
    {
        switch ($message->err) {
            case RD_KAFKA_RESP_ERR_NO_ERROR:
                if (isset($this->waiting[self::name($message)])) {
                    // Never seen. Going on would break the order; a new process reads again from the last commit.
                    throw new LogicException('An event came from a paused partition');
                }
                $this->work(['message' => $message, 'failures' => 0, 'outages' => 0, 'reason' => null, 'due' => 0.0]);
                break;
            case RD_KAFKA_RESP_ERR__TIMED_OUT:
            case RD_KAFKA_RESP_ERR__PARTITION_EOF:
                break;
            case RD_KAFKA_RESP_ERR__FATAL:
                throw new RuntimeException('The Kafka client cannot go on: '.$message->errstr());
            default:
                Log::error('Cannot read from Kafka', ['topic' => $message->topic_name, 'reason' => $message->errstr()]);
        }
    }

    /** @param  ?list<TopicPartition>  $partitions */
    private function rebalance(KafkaConsumer $kafka, int $error, ?array $partitions = null): void
    {
        $names = array_map(fn (TopicPartition $p): string => "{$p->getTopic()}/{$p->getPartition()}", $partitions ?? []);

        if ($error === RD_KAFKA_RESP_ERR__ASSIGN_PARTITIONS) {
            $kafka->assign($partitions);
            if ($partitions) {
                // The client remembers a pause when a partition goes away and comes back. Nobody would read it any more.
                $kafka->resumePartitions($partitions);
            }
            $this->joined = true;
            Log::info('Joined the group', ['partitions' => $names]);

            return;
        }

        // The new owner starts at the last commit, which the client makes here, so at the event that waits.
        $this->waiting = [];
        $this->joined = false;
        $kafka->assign();
        Log::info('Gave the partitions away', ['partitions' => $names]);
    }

    /**
     * One attempt. Ends with the event handled, skipped or a dead letter, or puts it aside.
     *
     * @param  Work  $work
     */
    private function work(array $work): void
    {
        $message = $work['message'];
        $type = self::header($message, 'type');
        if ($type !== '' && ! isset($this->handlers[$type])) {
            $this->settle($message);

            return;
        }

        // ADR 0013: continues the trace of the request that wrote the event.
        $span = $this->tracing->getTracer('ecm/inbox')->spanBuilder("process {$message->topic_name}")
            ->setParent(TraceContextPropagator::getInstance()->extract(['traceparent' => self::header($message, 'traceparent')]))
            ->setSpanKind(SpanKind::KIND_CONSUMER)
            ->setAttributes([
                'messaging.system' => 'kafka',
                'messaging.operation.name' => 'process',
                'messaging.operation.type' => 'process',
                'messaging.consumer.group.name' => "{$this->service}.worker",
                'messaging.destination.name' => $message->topic_name,
                'messaging.destination.partition.id' => (string) $message->partition,
                'messaging.kafka.offset' => $message->offset,
                'ecm.event_id' => self::eventId($message) ?? '',
                'ecm.event_type' => $type,
            ])
            ->startSpan();
        $scope = $span->activate();
        try {
            if ($work['reason'] === null) {
                $this->handle($message, $type);
            } else {
                $this->deadLetter($message, $work['reason']);
            }
            $this->settle($message);
        } catch (Throwable $error) {
            $span->setStatus(StatusCode::STATUS_ERROR);
            $this->putAside($work, $error);
        } finally {
            $scope->detach();
            $span->end();
        }
    }

    private function handle(Message $message, string $type): void
    {
        $event = self::read($message, $type);
        try {
            DB::beginTransaction();
        } catch (Throwable $error) {
            DB::purge(); // Laravel knows a lost connection only by the text of its error. One that it misses would stay for ever
            throw new StoreUnavailable('no connection to PostgreSQL', previous: $error);
        }

        try {
            // A copy that runs at the same time in another process waits here until this transaction ends.
            if (DB::affectingStatement('INSERT INTO processed_event (event_id) VALUES (?) ON CONFLICT DO NOTHING', [$event->id])) {
                $this->handlers[$type]($event);
                if (DB::transactionLevel() !== 1) {
                    throw new LogicException('The handler began or ended a transaction and left it so');
                }
                // After an error that the handler has caught, PostgreSQL answers COMMIT with a rollback, and PDO does not say so.
                DB::select('SELECT 1');
            }
            DB::commit();
        } catch (Throwable $error) {
            try {
                DB::rollBack(0);
            } catch (Throwable $lost) {
                $error = new StoreUnavailable('the connection to PostgreSQL was lost', previous: $lost);
            }
            if (self::isOutage($error)) {
                DB::purge();
            }
            throw $error;
        }
    }

    /** The event is done: its offset goes with the next commit, and its partition goes on. */
    private function settle(Message $message): void
    {
        $this->kafka->newTopic((string) $message->topic_name)->offsetStore($message->partition, $message->offset);
        if (isset($this->waiting[self::name($message)])) {
            unset($this->waiting[self::name($message)]);
            $this->kafka->resumePartitions([self::partition($message)]);
        }
    }

    /** @param  Work  $work */
    private function putAside(array $work, Throwable $error): void
    {
        $message = $work['message'];
        $outage = $work['reason'] !== null || self::isOutage($error); // a dead letter that Kafka does not take waits too
        $count = ++$work[$outage ? 'outages' : 'failures'];
        $reason = self::describe($error);
        $about = self::about($message) + ['reason' => $reason];

        if (! $outage && ($error instanceof Unreadable || $count === self::MAX_ATTEMPTS)) {
            Log::warning('Event goes to the dead-letter topic', $about);
            $this->work(['reason' => $reason] + $work); // at once: a pause of the partition costs half a second

            return;
        }

        // A dead letter that fails costs all partitions two seconds, so it always gets the longest pause.
        $pause = $work['reason'] !== null ? self::LONGEST_PAUSE : min(self::FIRST_PAUSE * 2 ** ($count - 1), self::LONGEST_PAUSE);
        $pause *= random_int(500, 1000) / 1000;
        Log::warning($outage ? 'Event waits for an outage to end' : 'Event failed, will try again',
            $about + ['retry_in_ms' => (int) ($pause * 1000)]);

        $work['due'] = self::now() + $pause;
        if ($work['reason'] !== null) {
            // The other letters do not try before this pause is over, and then they go first.
            foreach ($this->waiting as $name => $other) {
                if ($other['reason'] !== null) {
                    $this->waiting[$name]['due'] = max($other['due'], $work['due']);
                }
            }
            $work['due'] += 0.001;
        }
        if (! isset($this->waiting[self::name($message)])) {
            $this->kafka->pausePartitions([self::partition($message)]);
        }
        $this->waiting[self::name($message)] = $work;
    }

    /** Sends the message as it is and adds why and from where. */
    private function deadLetter(Message $message, string $reason): void
    {
        // Only a producer that has delivered its letter is used again. A report that comes too late can then not count for the letter
        // of another event, and an error that is final for one producer ends with it.
        $producer = $this->producer ?? $this->newProducer();
        $this->producer = null;
        $this->delivery = null;
        $producer->newTopic("{$this->service}.dlq")->producev(RD_KAFKA_PARTITION_UA, 0, $message->payload, $message->key, [
            ...$message->headers,
            'dlq_reason' => $reason,
            'dlq_topic' => $message->topic_name,
            'dlq_partition' => (string) $message->partition,
            'dlq_offset' => (string) $message->offset,
        ]);
        $producer->flush(self::LETTER_TIMEOUT + 500);
        /** @var ?int $delivery the callback has set it */
        $delivery = $this->delivery;
        if ($delivery !== RD_KAFKA_RESP_ERR_NO_ERROR) {
            throw new StoreUnavailable('Kafka does not take the dead letter: '.rd_kafka_err2str($delivery ?? RD_KAFKA_RESP_ERR__TIMED_OUT));
        }
        $this->producer = $producer;
        Log::error('Event moved to the dead-letter topic', self::about($message) + ['reason' => $reason]);
    }

    private function newProducer(): Producer
    {
        $conf = $this->settings([
            'enable.idempotence' => 'true',
            'message.timeout.ms' => (string) self::LETTER_TIMEOUT,
            // The relay sends up to 1,000,012 bytes, and a dead letter has more headers. Kafka takes 1,048,588.
            'message.max.bytes' => '1048576',
        ]);
        $conf->setDrMsgCb(function (Producer $producer, Message $letter): void {
            $this->delivery = $letter->err;
        });

        return new Producer($conf);
    }

    /**
     * Deletes old rows of processed_event at the start and then every hour. One short call between two events, until nothing
     * is left or another worker is at it. It only logs an error: the rows can wait, the events cannot.
     */
    private function cleanUp(): void
    {
        if (self::now() < $this->cleanupDue) {
            return;
        }
        $rows = 0;
        try {
            $rows = (int) DB::scalar('SELECT public.inbox_cleanup()');
        } catch (Throwable $error) {
            Log::warning('Old rows of processed_event not deleted, will retry',
                ['reason' => self::describe($error), 'retry_in_ms' => (int) ($this->cleanupInterval * 1000)]);
        }
        $this->cleaned += $rows;
        if ($rows === 0) {
            $this->cleanupDue = self::now() + $this->cleanupInterval;
            if ($this->cleaned) {
                Log::info('Deleted old rows of processed_event', ['rows' => $this->cleaned]);
                $this->cleaned = 0;
            }
        }
    }

    /** @param  array<string, string>  $settings */
    private function settings(array $settings): Conf
    {
        $conf = new Conf;
        foreach ($settings + [
            'bootstrap.servers' => $this->brokers,
            'security.protocol' => 'SASL_PLAINTEXT',
            'sasl.mechanisms' => 'SCRAM-SHA-512',
            'sasl.username' => $this->username,
            'sasl.password' => $this->password,
            'client.id' => $this->service,
            'log_level' => (string) LOG_WARNING,
        ] as $name => $value) {
            $conf->set($name, $value);
        }
        // They name brokers and topics, never the content of a message.
        $conf->setLogCb(function (object $client, int $level, string $facility, string $text): void {
            Log::warning('Kafka client', ['reason' => $text]);
        });

        return $conf;
    }

    private static function read(Message $message, string $type): Event
    {
        if ($type === '') {
            throw new Unreadable('header type is missing');
        }
        $id = self::eventId($message) ?? throw new Unreadable('header event_id is missing or not a UUID');
        if (! preg_match('/^[1-9]\d{0,15}$/D', $version = self::header($message, 'version')) || (int) $version >= 2 ** 53) {
            throw new Unreadable('header version is missing or not an integer from 1 to 2^53-1');
        }
        $payload = json_decode((string) $message->payload, true);
        if (! is_array($payload)) {
            throw new Unreadable('the value is not a JSON object');
        }

        return new Event($id, $type, $payload);
    }

    /**
     * Only errors that the data causes, and errors of the handler on a working connection, count against the event. The classes
     * are those of BlamesData in go-platform. In doubt the event waits: one that waits can still be handled, order included; one
     * in the dead-letter topic needs a person.
     */
    private static function isOutage(Throwable $error): bool
    {
        for ($e = $error; $e && ! $e instanceof Unreadable; $e = $e->getPrevious()) {
            if ($e instanceof StoreUnavailable || $e instanceof LostConnectionException) {
                return true;
            }
            if ($e instanceof PDOException) {
                return ! preg_match('/^(2[123]|44|54|P0)/', self::sqlState($e));
            }
        }

        return false;
    }

    private static function sqlState(PDOException $error): string
    {
        return (string) ($error->errorInfo[0] ?? $error->getCode());
    }

    /**
     * Says what went wrong without the text of the error, which can quote the payload (PostgreSQL does). Only our own two
     * errors keep their text. For the rest: the class, the SQLSTATE, the constraint and the line of the service.
     */
    private static function describe(Throwable $error): string
    {
        if ($error instanceof Unreadable || $error instanceof StoreUnavailable) {
            return $error->getMessage().($error->getPrevious() ? ': '.self::describe($error->getPrevious()) : '');
        }
        $text = get_debug_type($error);
        if ($error instanceof PDOException) {
            $text .= ' SQLSTATE '.self::sqlState($error);
            // Only the first line, and only of a violated constraint: the next lines and other errors quote values.
            if (str_starts_with(self::sqlState($error), '23') && preg_match('/\A[^\n]*?constraint "(\w+)"/', $error->getMessage(), $match)) {
                $text .= " constraint {$match[1]}";
            }
        }
        foreach ([['file' => $error->getFile(), 'line' => $error->getLine()], ...$error->getTrace()] as $frame) {
            if (isset($frame['file'], $frame['line']) && ! preg_match('~/\.?vendor/~', $frame['file'])) {
                return "{$text} at {$frame['file']}:{$frame['line']}";
            }
        }

        return $text;
    }

    /** @return array<string, int|string|null> */
    private static function about(Message $message): array
    {
        return [
            'event_id' => self::eventId($message),
            'type' => self::header($message, 'type'),
            'topic' => $message->topic_name,
            'partition' => $message->partition,
            'offset' => $message->offset,
        ];
    }

    /** Only a real id may reach logs and traces, not whatever is in the header. */
    private static function eventId(Message $message): ?string
    {
        $id = self::header($message, 'event_id');

        return preg_match('/^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$/iD', $id) ? $id : null;
    }

    private static function header(Message $message, string $name): string
    {
        return (string) ($message->headers[$name] ?? '');
    }

    private static function partition(Message $message): TopicPartition
    {
        return new TopicPartition((string) $message->topic_name, $message->partition);
    }

    private static function name(Message $message): string
    {
        return "{$message->topic_name}/{$message->partition}";
    }

    /** Seconds of a clock that nobody sets. */
    private static function now(): float
    {
        return hrtime(true) / 1e9;
    }
}
