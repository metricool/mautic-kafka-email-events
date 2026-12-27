<?php

declare(strict_types=1);

namespace MauticPlugin\KafkaEmailEventsBundle\Buffer;

use MauticPlugin\KafkaEmailEventsBundle\Event\EmailEvent;
use MauticPlugin\KafkaEmailEventsBundle\Logging\FailureLog;
use MauticPlugin\KafkaEmailEventsBundle\Message\EmailEventBatch;
use MauticPlugin\KafkaEmailEventsBundle\Settings\EventSettings;
use Psr\Clock\ClockInterface;
use Symfony\Component\Messenger\MessageBusInterface;

final class EventBuffer
{
    /**
     * Events waiting for their batch to be queued.
     *
     * @var list<EmailEvent>
     */
    private array $events = [];

    /**
     * When the oldest waiting event was added, null when nothing waits.
     */
    private ?\DateTimeImmutable $oldestAddedAt = null;

    /**
     * Keep events in memory and queue them in batches, so the send never waits on a queue per event.
     *
     * @param EventSettings       $settings   Batch size, age limit and the on/off switch
     * @param MessageBusInterface $bus        Bus that routes batches to the plugin's transport
     * @param ClockInterface      $clock      Clock for the age of the oldest event
     * @param FailureLog          $failureLog Log for batches the queue did not take
     */
    public function __construct(
        private readonly EventSettings $settings,
        private readonly MessageBusInterface $bus,
        private readonly ClockInterface $clock,
        private readonly FailureLog $failureLog,
    ) {
    }

    /**
     * Add one event, and queue the batch once it is full or its oldest event is too old. Does nothing while the plugin is off.
     *
     * @param EmailEvent $event Event to add
     *
     * @return void
     */
    public function add(EmailEvent $event): void
    {
        if (!$this->settings->isEnabled()) {
            return;
        }

        $this->events[] = $event;
        $this->oldestAddedAt ??= $this->clock->now();

        if (count($this->events) >= $this->settings->batchSize()) {
            $this->flush();
        }

        $this->flushWhenDue();
    }

    /**
     * Queue the waiting events if the oldest one has waited longer than the age limit.
     *
     * @return void
     */
    public function flushWhenDue(): void
    {
        if (null === $this->oldestAddedAt) {
            return;
        }

        $waited = $this->clock->now()->getTimestamp() - $this->oldestAddedAt->getTimestamp();
        if ($waited >= $this->settings->batchMaxAgeSeconds()) {
            $this->flush();
        }
    }

    /**
     * Queue every waiting event as one batch. A batch the queue does not take is logged and dropped, so a full or missing queue never stops a send.
     *
     * @return void
     */
    public function flush(): void
    {
        if ([] === $this->events) {
            return;
        }

        $batch               = new EmailEventBatch($this->events);
        $this->events        = [];
        $this->oldestAddedAt = null;

        try {
            $this->bus->dispatch($batch);
        } catch (\Throwable $exception) {
            $this->failureLog->write('Kafka email events: a batch of {count} events was not queued and is dropped: {error}', [
                'count' => count($batch->events),
                'error' => $exception->getMessage(),
            ]);
        }
    }

    /**
     * Return how many events wait for their batch.
     *
     * @return int Number of waiting events
     */
    public function waitingCount(): int
    {
        return count($this->events);
    }
}
