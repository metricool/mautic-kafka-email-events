<?php

declare(strict_types=1);

namespace MauticPlugin\KafkaEmailEventsBundle\Tests\Unit;

use Symfony\Component\Messenger\Envelope;
use Symfony\Component\Messenger\MessageBusInterface;

final class BusSpy implements MessageBusInterface
{
    /**
     * Messages dispatched, in order.
     *
     * @var list<object>
     */
    public array $dispatched = [];

    /**
     * A bus that keeps what it is given, or throws when told to.
     *
     * @param \Throwable|null $failure Thrown on every dispatch when set
     */
    public function __construct(private readonly ?\Throwable $failure = null)
    {
    }

    /**
     * Keep the message, or throw the configured failure.
     *
     * @param object $message Message or envelope
     * @param array<mixed> $stamps Stamps, unused
     *
     * @return Envelope The message in an envelope
     *
     * @throws \Throwable The configured failure
     */
    public function dispatch(object $message, array $stamps = []): Envelope
    {
        if (null !== $this->failure) {
            throw $this->failure;
        }

        $this->dispatched[] = $message;

        return Envelope::wrap($message);
    }
}
