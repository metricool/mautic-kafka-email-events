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
     * Class and place of the last error, empty before the first one.
     *
     * @var array<string, int|string>
     */
    private array $lastErrorPlace = [];

    /**
     * Log events that could not be collected, at most one line a minute and one at the end of the work, so a fault met by every email of a send cannot fill the disk.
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
     * Count lost events, and write a line when the last one is old enough. The line has the error's class and place, never its message, which can quote contact data.
     *
     * @param \Throwable $exception  Error that stopped the events
     * @param int        $eventCount How many events it stopped
     *
     * @return void
     */
    public function add(\Throwable $exception, int $eventCount = 1): void
    {
        $this->lostCount += $eventCount;
        $this->lastErrorPlace = [
            'error' => $exception::class,
            'file'  => basename($exception->getFile()),
            'line'  => $exception->getLine(),
        ];
        if (null === $this->lastLineAt || $this->clock->now()->getTimestamp() - $this->lastLineAt->getTimestamp() >= self::SECONDS_BETWEEN_LINES) {
            $this->writeLostCount();
        }
    }

    /**
     * Write a line with the events lost since the last one, if there are any, so the lines add up to every lost event.
     *
     * @return void
     */
    public function writeLostCount(): void
    {
        if (0 === $this->lostCount) {
            return;
        }

        $this->failureLog->write('Kafka email events: {count} events were not collected, the last one because of {error} in {file}:{line}', ['count' => $this->lostCount] + $this->lastErrorPlace);
        $this->lostCount  = 0;
        $this->lastLineAt = $this->clock->now();
    }
}
