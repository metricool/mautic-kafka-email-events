<?php

declare(strict_types=1);

namespace MauticPlugin\KafkaEmailEventsBundle\Tests\Unit;

use Symfony\Component\Clock\MockClock;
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
     * Number of times the queue was read, empty reads included.
     */
    public int $readCount = 0;

    /**
     * A queue that hands out one message per call, as RabbitMQ does.
     *
     * @param list<object>   $messages   Messages in the queue, in order. An exception is thrown when its turn comes, as the AMQP transport does
     * @param MockClock|null $clock      Clock moved one second forward on every read, as a read takes time, or null to leave time alone
     * @param bool           $isYielding Whether reads hand out a generator, as the AMQP transport does, instead of an array
     */
    public function __construct(
        array $messages,
        private readonly ?MockClock $clock = null,
        private readonly bool $isYielding = false,
    ) {
        $this->waiting = array_map(static fn (object $message): Envelope => new Envelope($message), $messages);
    }

    /**
     * Hand out the next message, or nothing when the queue is empty.
     *
     * @return iterable<Envelope> Zero or one message
     *
     * @throws \Throwable When the next message is an exception
     */
    public function get(): iterable
    {
        ++$this->readCount;
        $this->clock?->sleep(1);

        $next    = array_shift($this->waiting);
        $message = $next?->getMessage();
        if ($message instanceof \Throwable) {
            throw $message;
        }

        $envelopes = null === $next ? [] : [$next];
        array_push($this->unacknowledged, ...$envelopes);

        return $this->isYielding ? self::generatorOf($envelopes) : $envelopes;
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

    /**
     * Return a generator that yields the given messages one by one.
     *
     * @param list<Envelope> $envelopes Messages to yield
     *
     * @return \Generator<int, Envelope> The messages
     */
    private static function generatorOf(array $envelopes): \Generator
    {
        yield from $envelopes;
    }
}
