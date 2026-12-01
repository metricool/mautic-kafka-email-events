<?php

declare(strict_types=1);

namespace MauticPlugin\KafkaEmailEventsBundle\Messenger;

use MauticPlugin\KafkaEmailEventsBundle\Event\EmailEvent;
use MauticPlugin\KafkaEmailEventsBundle\Event\InvalidEventException;
use MauticPlugin\KafkaEmailEventsBundle\Message\EmailEventBatch;
use Symfony\Component\Messenger\Envelope;
use Symfony\Component\Messenger\Exception\MessageDecodingFailedException;
use Symfony\Component\Messenger\Transport\Serialization\SerializerInterface;

final class EmailEventBatchSerializer implements SerializerInterface
{
    public const TYPE = 'kafka-email-events.batch';

    /**
     * Turn a queue message body back into a batch of events.
     *
     * @param array<mixed> $encodedEnvelope Body and headers read from the queue
     *
     * @return Envelope Envelope holding the batch
     *
     * @throws MessageDecodingFailedException When the body is not a batch of valid events
     */
    public function decode(array $encodedEnvelope): Envelope
    {
        $body = $encodedEnvelope['body'] ?? null;
        if (!is_string($body)) {
            throw new MessageDecodingFailedException('The message has no body.');
        }

        try {
            $decoded = json_decode($body, true, 512, JSON_THROW_ON_ERROR);
            $events  = is_array($decoded) && is_array($decoded['events'] ?? null) ? $decoded['events'] : null;
            if (null === $events || !array_is_list($events)) {
                throw new MessageDecodingFailedException('The message body holds no list of events.');
            }

            return new Envelope(new EmailEventBatch(array_map(EmailEvent::fromArray(...), $events)));
        } catch (\JsonException|InvalidEventException $exception) {
            throw new MessageDecodingFailedException('The message body is not a batch of events: '.$exception->getMessage(), 0, $exception);
        }
    }

    /**
     * Turn a batch of events into a JSON body any consumer can read, with no PHP serialization.
     *
     * @param Envelope $envelope Envelope holding the batch
     *
     * @return array{body: string, headers: array<string, string>} Body and headers for the queue
     *
     * @throws \InvalidArgumentException When the envelope does not hold a batch of events
     * @throws \JsonException            When an event cannot be written as JSON
     */
    public function encode(Envelope $envelope): array
    {
        $batch = $envelope->getMessage();
        if (!$batch instanceof EmailEventBatch) {
            throw new \InvalidArgumentException(sprintf('Only %s messages go to this transport.', EmailEventBatch::class));
        }

        $events = array_map(static fn (EmailEvent $event): array => $event->toArray(), $batch->events);

        return [
            'body'    => json_encode(['events' => $events], JSON_THROW_ON_ERROR | JSON_PRESERVE_ZERO_FRACTION | JSON_UNESCAPED_SLASHES | JSON_UNESCAPED_UNICODE),
            'headers' => ['type' => self::TYPE, 'Content-Type' => 'application/json'],
        ];
    }
}
