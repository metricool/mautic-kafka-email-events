<?php

declare(strict_types=1);

namespace MauticPlugin\KafkaEmailEventsBundle\Buffer;

use MauticPlugin\KafkaEmailEventsBundle\Database\MauticRecords;
use MauticPlugin\KafkaEmailEventsBundle\Event\EmailEvent;
use MauticPlugin\KafkaEmailEventsBundle\Logging\FailureLog;
use Psr\Clock\ClockInterface;

final class UnconfirmedSends
{
    public const SECONDS_TO_FAIL = 10;

    public const RECORDS_PER_QUERY = 500;

    /**
     * Sends added since the last check, by send record id.
     *
     * @var array<int, EmailEvent>
     */
    private array $recentSends = [];

    /**
     * Sends that already waited through one check, by send record id.
     *
     * @var array<int, EmailEvent>
     */
    private array $olderSends = [];

    /**
     * When the wait for the next check began, null when nothing waits.
     */
    private ?\DateTimeImmutable $waitingSince = null;

    /**
     * Hold sends until it is certain that they happened. Mautic saves the record of a send first, and takes it back when the send fails.
     *
     * @param EventBuffer    $buffer     Buffer for the sends that happened
     * @param MauticRecords  $records    Mautic's records
     * @param ClockInterface $clock      Clock for the wait
     * @param FailureLog     $failureLog Log for sends that could not be checked
     */
    public function __construct(
        private readonly EventBuffer $buffer,
        private readonly MauticRecords $records,
        private readonly ClockInterface $clock,
        private readonly FailureLog $failureLog,
    ) {
    }

    /**
     * Add a send whose record was just saved.
     *
     * @param int        $recordId Send record id
     * @param EmailEvent $event    Event of the send
     *
     * @return void
     */
    public function add(int $recordId, EmailEvent $event): void
    {
        $this->recentSends[$recordId] = $event;
        $this->waitingSince ??= $this->clock->now();
    }

    /**
     * Pass on the sends that had their time to fail and still have a record. Every send waits through at least one full check, and nothing is checked inside a transaction, which could still be rolled back.
     *
     * @return void
     */
    public function confirmWhenDue(): void
    {
        if (null === $this->waitingSince || $this->clock->now()->getTimestamp() - $this->waitingSince->getTimestamp() < self::SECONDS_TO_FAIL || $this->records->isInTransaction()) {
            return;
        }

        $sends              = $this->olderSends;
        $this->olderSends   = $this->recentSends;
        $this->recentSends  = [];
        $this->waitingSince = [] === $this->olderSends ? null : $this->clock->now();
        $this->confirm($sends);
    }

    /**
     * Pass on every waiting send that has a record, for the end of a request, a command or a message, when no send can fail any more.
     *
     * @return void
     */
    public function confirmAll(): void
    {
        if (null === $this->waitingSince || $this->records->isInTransaction()) {
            return;
        }

        $sends              = $this->olderSends + $this->recentSends;
        $this->olderSends   = [];
        $this->recentSends  = [];
        $this->waitingSince = null;
        $this->confirm($sends);
    }

    /**
     * Return how many sends wait.
     *
     * @return int Number of waiting sends
     */
    public function waitingCount(): int
    {
        return count($this->olderSends) + count($this->recentSends);
    }

    /**
     * Pass on the sends whose record is in the database, and log how many could not be checked.
     *
     * @param array<int, EmailEvent> $sends Sends by send record id
     *
     * @return void
     */
    private function confirm(array $sends): void
    {
        foreach (array_chunk($sends, self::RECORDS_PER_QUERY, true) as $sendsOfQuery) {
            try {
                $savedIds = $this->records->savedSendRecordIds(array_keys($sendsOfQuery));
            } catch (\Throwable $exception) {
                $this->failureLog->write('Kafka email events: {count} sends could not be checked and are dropped: {error}', [
                    'count' => count($sendsOfQuery),
                    'error' => $exception::class,
                ]);

                continue;
            }

            foreach (array_intersect_key($sendsOfQuery, array_flip($savedIds)) as $event) {
                $this->buffer->add($event);
            }
        }
    }
}
