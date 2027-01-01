<?php

namespace Ecm\Inbox;

use RuntimeException;

/** A store other than PostgreSQL does not answer. The event waits for it. */
final class StoreUnavailable extends RuntimeException {}
