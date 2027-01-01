<?php

namespace Ecm\Inbox;

use RuntimeException;

/** A new attempt cannot help, for example when the payload does not fit its schema. The text must not quote the payload. */
final class Unreadable extends RuntimeException {}
