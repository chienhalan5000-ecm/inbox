<?php

// The worker of a sample service, as its own process, for ConsumerTest. What an event does is in its payload.

use Ecm\Inbox\Consumer;
use Ecm\Inbox\Event;
use Ecm\Inbox\StoreUnavailable;
use Ecm\Inbox\Unreadable;
use Illuminate\Container\Container;
use Illuminate\Database\Capsule\Manager;
use Illuminate\Database\Events\TransactionCommitted;
use Illuminate\Events\Dispatcher;
use Illuminate\Support\Facades\DB;
use Illuminate\Support\Facades\Facade;
use Illuminate\Support\Facades\Log;
use OpenTelemetry\API\Trace\Span;
use OpenTelemetry\SDK\Trace\SpanExporter\InMemoryExporter;
use OpenTelemetry\SDK\Trace\SpanProcessor\SimpleSpanProcessor;
use OpenTelemetry\SDK\Trace\TracerProvider;
use Psr\Log\AbstractLogger;

require __DIR__.'/../../.vendor/autoload.php';

[, $type, $marker, $cleanupInterval] = (array) $_SERVER['argv'];

$container = new Container;
$container->instance('log', new class extends AbstractLogger
{
    public function log($level, string|Stringable $message, array $context = []): void
    {
        $line = ['level' => $level, 'msg' => $message, 'trace_id' => Span::getCurrent()->getContext()->getTraceId()] + $context;
        file_put_contents('php://stdout', json_encode($line, JSON_THROW_ON_ERROR)."\n");
    }
});
$events = new Dispatcher($container);
$manager = new Manager($container);
$manager->addConnection(['driver' => 'pgsql', 'url' => getenv('APP_DATABASE_URL'), 'options' => [PDO::ATTR_TIMEOUT => 2]]);
$manager->setEventDispatcher($events);
$container->instance('db', $manager->getDatabaseManager());
Facade::setFacadeApplication($container); // @phpstan-ignore argument.type (only the container is needed)

$store = fn (Event $event): bool => DB::table('item')->insert([
    'key' => $event->payload['key'], 'version' => $event->payload['version'],
]);
$handler = function (Event $event) use ($store, $events, $marker): bool {
    $store($event);
    switch ($event->payload['do'] ?? '') {
        case 'kill before commit':
            if (! file_exists($marker)) {
                touch($marker);
                posix_kill((int) getmypid(), SIGKILL);
            }
            break;
        case 'kill after commit':
            $events->listen(TransactionCommitted::class, fn () => posix_kill((int) getmypid(), SIGKILL));
            break;
        case 'take 3 seconds':
            Log::info('started');
            DB::select('SELECT pg_sleep(3)');
            break;
        case 'take 2 seconds and fail':
            Log::info('started');
            DB::select('SELECT pg_sleep(2)');
            throw new RuntimeException('no');
        case 'fail':
            throw new RuntimeException($event->payload['secret']);
        case 'unreadable':
            throw new Unreadable('the key is not known');
        case 'wait for the marker':
            if (! file_exists($marker)) {
                throw new StoreUnavailable('the other store is away');
            }
            break;
        case 'hide an error':
            try {
                DB::statement('SELECT 1 / 0');
            } catch (PDOException) {
            }
            break;
        case 'lose the connection in the transaction':
            if (! file_exists($marker)) {
                touch($marker);
                DB::statement("SET LOCAL idle_in_transaction_session_timeout = '100ms'");
                usleep(500_000);
            }
            break;
        case 'lose the connection after the transaction':
            DB::statement("SET idle_session_timeout = '100ms'");
            break;
        case 'wrap an outage':
            DB::statement("SET LOCAL statement_timeout = '50ms'");
            try {
                DB::select('SELECT pg_sleep(1)');
            } catch (PDOException $e) {
                throw new RuntimeException('not stored', previous: $e);
            }
            break;
        case 'leave a transaction open':
            DB::beginTransaction();
            break;
        case 'change nothing':
            return false;
    }

    return true;
};

$tracing = new TracerProvider(new SimpleSpanProcessor($exporter = new InMemoryExporter));
$consumer = new Consumer('kafka:9092', 'sample', (string) getenv('TEST_KAFKA_PASSWORD'), 'sample', ['other.php'], [$type => $handler], $tracing);
if ($cleanupInterval !== '') {
    (new ReflectionProperty($consumer, 'cleanupInterval'))->setValue($consumer, (float) $cleanupInterval);
}
pcntl_async_signals(true);
pcntl_signal(SIGTERM, $consumer->stop(...));

$consumer->run(function () use ($consumer, $exporter, $marker) {
    if (file_exists("{$marker}.slow")) { // like a trace collector that does not answer
        Log::info('slow');
        for ($end = microtime(true) + 2; microtime(true) < $end;) {
            usleep(50_000); // a signal ends one usleep
        }
    }
    $spans = array_map(fn ($span) => ['trace' => $span->getTraceId(), 'parent' => $span->getParentSpanId(), 'name' => $span->getName()], $exporter->getSpans());
    Log::info('second', ['ready' => $consumer->ready(), 'spans' => $spans, 'peak_kb' => (int) preg_replace('/.*VmHWM:\s+(\d+).*/s', '$1', (string) file_get_contents('/proc/self/status'))]);
});
// With a thread of the Kafka client left, the process can crash at its end.
Log::info('ended', ['threads' => (int) preg_replace('/.*Threads:\s+(\d+).*/s', '$1', (string) file_get_contents('/proc/self/status'))]);
