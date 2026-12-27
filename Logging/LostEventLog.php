<?php

declare(strict_types=1);

namespace MauticPlugin\KafkaEmailEventsBundle\Logging;

use Psr\Clock\ClockInterface;

final class LostEventLog
{
    public const SECONDS_BETWEEN_LINES = 60;

    /**
     * Events lost since the last line.
     */
    private int $lostCount = 0;

    /**
     * When the last line was written, null before the first one.
     */
    private ?\DateTimeImmutable $lastLineAt = null;

    /**
     * Log events that could not be collected, at most one line a minute, so a fault met by every email of a send cannot fill the disk.
     *
     * @param FailureLog     $failureLog Log that never causes a failure
     * @param ClockInterface $clock      Clock for the time between lines
     */
    public function __construct(
        private readonly FailureLog $failureLog,
        private readonly ClockInterface $clock,
    ) {
    }

    /**
     * Count a lost event, and write a line when the last one is old enough. The line has the error's class and place, never its message, which can quote contact data.
     *
     * @param \Throwable $exception Error that stopped the event
     *
     * @return void
     */
    public function add(\Throwable $exception): void
    {
        ++$this->lostCount;
        $now = $this->clock->now();
        if (null !== $this->lastLineAt && $now->getTimestamp() - $this->lastLineAt->getTimestamp() < self::SECONDS_BETWEEN_LINES) {
            return;
        }

        $this->failureLog->write('Kafka email events: {count} events were not collected, the last one because of {error} in {file}:{line}', [
            'count' => $this->lostCount,
            'error' => $exception::class,
            'file'  => basename($exception->getFile()),
            'line'  => $exception->getLine(),
        ]);
        $this->lostCount  = 0;
        $this->lastLineAt = $now;
    }
}
