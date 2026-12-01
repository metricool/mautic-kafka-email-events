<?php

declare(strict_types=1);

namespace MauticPlugin\KafkaEmailEventsBundle\Tests\Unit;

use Symfony\Component\Messenger\Envelope;
use Symfony\Component\Messenger\Transport\Receiver\ReceiverInterface;

final class QueueStub implements ReceiverInterface
{
    /**
     * Messages still in the queue.
     *
     * @var list<Envelope>
     */
    private array $waiting;

    /**
     * Messages acknowledged.
     *
     * @var list<Envelope>
     */
    public array $acknowledged = [];

    /**
     * Messages rejected.
     *
     * @var list<Envelope>
     */
    public array $rejected = [];

    /**
     * Messages handed out and neither acknowledged nor rejected.
     *
     * @var list<Envelope>
     */
    public array $unacknowledged = [];

    /**
     * A queue that hands out one message per call, as RabbitMQ does.
     *
     * @param list<object> $messages Messages in the queue, in order
     */
    public function __construct(array $messages)
    {
        $this->waiting = array_map(static fn (object $message): Envelope => new Envelope($message), $messages);
    }

    /**
     * Hand out the next message, or nothing when the queue is empty.
     *
     * @return list<Envelope> Zero or one message
     */
    public function get(): iterable
    {
        $next = array_shift($this->waiting);
        if (null === $next) {
            return [];
        }

        $this->unacknowledged[] = $next;

        return [$next];
    }

    /**
     * Acknowledge a message handed out.
     *
     * @param Envelope $envelope Message to acknowledge
     *
     * @return void
     */
    public function ack(Envelope $envelope): void
    {
        $this->acknowledged[] = $envelope;
        $this->settle($envelope);
    }

    /**
     * Reject a message handed out.
     *
     * @param Envelope $envelope Message to reject
     *
     * @return void
     */
    public function reject(Envelope $envelope): void
    {
        $this->rejected[] = $envelope;
        $this->settle($envelope);
    }

    /**
     * Return how many messages are still in the queue.
     *
     * @return int Waiting messages
     */
    public function waitingCount(): int
    {
        return count($this->waiting);
    }

    /**
     * Remove a message from the ones handed out and not yet settled.
     *
     * @param Envelope $envelope Settled message
     *
     * @return void
     */
    private function settle(Envelope $envelope): void
    {
        $this->unacknowledged = array_values(array_filter($this->unacknowledged, static fn (Envelope $handedOut): bool => $handedOut !== $envelope));
    }
}
