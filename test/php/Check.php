<?php

namespace Ecm\Inbox\Test;

final class Check
{
    /** @param  callable(): bool  $done */
    public static function until(callable $done, float $seconds): bool
    {
        for ($end = microtime(true) + $seconds; ! $done(); usleep(50_000)) {
            if (microtime(true) > $end) {
                return false;
            }
        }

        return true;
    }
}
