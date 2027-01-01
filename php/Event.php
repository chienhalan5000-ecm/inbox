<?php

namespace Ecm\Inbox;

/** One message of the outbox relay. */
final readonly class Event
{
    /** @param  array<mixed>  $payload  not checked: the handler compares it with its schema and throws Unreadable */
    public function __construct(
        public string $id,
        public string $type,
        public array $payload,
    ) {}
}
