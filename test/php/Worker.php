<?php

namespace Ecm\Inbox\Test;

use PHPUnit\Framework\Assert;

/** The process of sample-service.php. */
final class Worker
{
    /** @var resource */
    private $process;

    private readonly string $log;

    /** @var array{signaled: bool, termsig: int, exitcode: int, running: bool, ...}|null only the first answer after the end is complete */
    private ?array $ended = null;

    public function __construct(string $type, public readonly string $marker = '', string $cleanupInterval = '')
    {
        $this->log = (string) tempnam('/tmp', 'worker');
        $process = proc_open(
            ['php', '-d', 'memory_limit=32M', __DIR__.'/sample-service.php', $type, $marker, $cleanupInterval],
            [1 => ['file', $this->log, 'a'], 2 => ['file', $this->log, 'a']],
            $pipes,
        );
        Assert::assertIsResource($process);
        $this->process = $process;
    }

    public function signal(int $signal): void
    {
        proc_terminate($this->process, $signal);
    }

    /** @phpstan-impure */
    public function running(): bool
    {
        if ($this->ended) {
            return false;
        }
        $status = proc_get_status($this->process);
        if (! $status['running']) {
            $this->ended = $status;
        }

        return $status['running'];
    }

    /** Waits for the end. @return int the exit code, or minus the signal */
    public function wait(float $seconds = 20): int
    {
        Assert::assertTrue(Check::until(fn () => ! $this->running(), $seconds), 'the worker does not end: '.$this->output());
        Assert::assertNotNull($this->ended);

        return $this->ended['signaled'] ? -$this->ended['termsig'] : $this->ended['exitcode'];
    }

    public function stop(): int
    {
        $this->signal(SIGTERM);

        return $this->wait();
    }

    public function output(): string
    {
        return (string) file_get_contents($this->log);
    }

    /** @return list<array<string, mixed>> the lines of the log with this message */
    public function lines(string $message): array
    {
        $lines = array_map(function (string $line): array {
            $decoded = json_decode($line, true);
            Assert::assertIsArray($decoded, "not JSON: {$line}");

            return $decoded;
        }, array_filter(explode("\n", $this->output())));

        return array_values(array_filter($lines, fn (array $line) => str_contains($line['msg'], $message)));
    }

    /** @return array<string, mixed> the newest line with this message */
    public function last(string $message): array
    {
        return array_last($this->lines($message)) ?? Assert::fail("no line {$message}");
    }

    public function __destruct()
    {
        if ($this->running()) {
            $this->signal(SIGKILL);
        }
        proc_close($this->process);
        @unlink($this->log);
    }
}
