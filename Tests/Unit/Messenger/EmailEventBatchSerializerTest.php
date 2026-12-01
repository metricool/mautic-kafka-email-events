<?php

declare(strict_types=1);

namespace MauticPlugin\KafkaEmailEventsBundle\Tests\Unit\Messenger;

use MauticPlugin\KafkaEmailEventsBundle\Message\EmailEventBatch;
use MauticPlugin\KafkaEmailEventsBundle\Messenger\EmailEventBatchSerializer;
use MauticPlugin\KafkaEmailEventsBundle\Tests\Unit\Events;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Symfony\Component\Messenger\Envelope;
use Symfony\Component\Messenger\Exception\MessageDecodingFailedException;

final class EmailEventBatchSerializerTest extends TestCase
{
    /**
     * A batch comes back from the queue as it went in.
     *
     * @return void
     */
    public function testBatchSurvivesTheQueue(): void
    {
        $serializer = new EmailEventBatchSerializer();
        $batch      = new EmailEventBatch([Events::opened(1), Events::opened(2)]);

        $decoded = $serializer->decode($serializer->encode(new Envelope($batch)))->getMessage();

        self::assertEquals($batch, $decoded);
    }

    /**
     * The body is plain JSON with the events in order, readable without PHP.
     *
     * @return void
     */
    public function testBodyIsPlainJson(): void
    {
        $encoded = (new EmailEventBatchSerializer())->encode(new Envelope(new EmailEventBatch([Events::opened(1)])));
        $body    = json_decode($encoded['body'], true, 512, JSON_THROW_ON_ERROR);

        self::assertIsArray($body);
        self::assertSame([Events::opened(1)->toArray()], $body['events']);
        self::assertSame(EmailEventBatchSerializer::TYPE, $encoded['headers']['type']);
        self::assertSame('application/json', $encoded['headers']['Content-Type']);
    }

    /**
     * Only batches of events go to this transport.
     *
     * @return void
     */
    public function testOtherMessagesAreNotEncoded(): void
    {
        $this->expectException(\InvalidArgumentException::class);

        (new EmailEventBatchSerializer())->encode(new Envelope(new \stdClass()));
    }

    /**
     * A body that is not a batch of valid events fails to decode.
     *
     * @param array<mixed> $encoded Body and headers read from the queue
     *
     * @return void
     */
    #[DataProvider('unreadableMessages')]
    public function testUnreadableMessageFailsToDecode(array $encoded): void
    {
        $this->expectException(MessageDecodingFailedException::class);

        (new EmailEventBatchSerializer())->decode($encoded);
    }

    /**
     * Return queue messages that are not batches of valid events.
     *
     * @return iterable<string, array{array<mixed>}> Messages by case
     */
    public static function unreadableMessages(): iterable
    {
        yield 'no body' => [['headers' => []]];
        yield 'not JSON' => [['body' => 'O:8:"stdClass":0:{}']];
        yield 'no events' => [['body' => '{"batch":[]}']];
        yield 'events not a list' => [['body' => '{"events":{"a":1}}']];
        yield 'invalid event' => [['body' => '{"events":[{"eventId":"x"}]}']];
    }
}
