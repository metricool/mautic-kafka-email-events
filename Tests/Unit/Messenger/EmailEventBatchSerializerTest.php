<?php

declare(strict_types=1);

namespace MauticPlugin\KafkaEmailEventsBundle\Tests\Unit\Messenger;

use MauticPlugin\KafkaEmailEventsBundle\Event\EmailEvent;
use MauticPlugin\KafkaEmailEventsBundle\Event\InvalidEventException;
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
        self::assertSame(['type' => EmailEventBatchSerializer::TYPE, 'Content-Type' => 'application/json'], $encoded['headers']);
    }

    /**
     * The body writes whole floats, slashes and accented text as they are, with no escaping.
     *
     * @param array<string, mixed> $properties     Properties of the event
     * @param string               $propertiesJson The properties as the body must write them
     *
     * @return void
     */
    #[DataProvider('propertiesAsWritten')]
    public function testBodyWritesPropertiesAsTheyAre(array $properties, string $propertiesJson): void
    {
        $encoded = (new EmailEventBatchSerializer())->encode(new Envelope(new EmailEventBatch([Events::opened(1, $properties)])));

        self::assertSame(
            '{"events":[{"eventId":"00000000-0000-5000-8000-000000000001","eventName":"email_opened","eventTime":1796116500001,"userId":"user-1","contactId":987655,"properties":'.$propertiesJson.'}]}',
            $encoded['body'],
        );
    }

    /**
     * Return properties with the JSON the body must hold for them.
     *
     * @return iterable<string, array{array<string, mixed>, string}> Properties and their JSON by case
     */
    public static function propertiesAsWritten(): iterable
    {
        yield 'whole float keeps its fraction' => [['score' => 1.0], '{"score":1.0}'];
        yield 'slashes stay unescaped' => [['url' => 'https://example.com/a/b'], '{"url":"https://example.com/a/b"}'];
        yield 'unicode stays unescaped' => [['subject' => 'Ñandú ✓'], '{"subject":"Ñandú ✓"}'];
    }

    /**
     * An event that is not valid UTF-8 fails to encode instead of queueing an empty body.
     *
     * @return void
     */
    public function testEventWithInvalidUtf8IsNotEncoded(): void
    {
        $this->expectException(\JsonException::class);
        $this->expectExceptionMessage('Malformed UTF-8 characters, possibly incorrectly encoded');

        (new EmailEventBatchSerializer())->encode(new Envelope(new EmailEventBatch([Events::opened(1, ['subject' => "\xB1\x31"])])));
    }

    /**
     * Only batches of events go to this transport.
     *
     * @return void
     */
    public function testOtherMessagesAreNotEncoded(): void
    {
        $this->expectException(\InvalidArgumentException::class);
        $this->expectExceptionMessage('Only '.EmailEventBatch::class.' messages go to this transport.');

        (new EmailEventBatchSerializer())->encode(new Envelope(new \stdClass()));
    }

    /**
     * A body that is not a batch of valid events fails to decode, with the reason in the message.
     *
     * @param array<mixed> $encoded      Body and headers read from the queue
     * @param string       $message      Message the failure must carry
     * @param string       $previousType Type of the failure's cause, null when it has none
     *
     * @return void
     */
    #[DataProvider('unreadableMessages')]
    public function testUnreadableMessageFailsToDecode(array $encoded, string $message, string $previousType): void
    {
        $failure = self::decodingFailure($encoded);

        self::assertSame($message, $failure->getMessage());
        self::assertSame(0, $failure->getCode());
        self::assertSame($previousType, get_debug_type($failure->getPrevious()));
    }

    /**
     * Return queue messages that are not batches of valid events, with the failure each must raise.
     *
     * @return iterable<string, array{array<mixed>, string, string}> Messages, failure messages and cause types by case
     */
    public static function unreadableMessages(): iterable
    {
        yield 'no body' => [['headers' => []], 'The message has no body.', 'null'];
        yield 'not JSON' => [['body' => 'O:8:"stdClass":0:{}'], 'The message body is not a batch of events: Syntax error', \JsonException::class];
        yield 'no events' => [['body' => '{"batch":[]}'], 'The message body holds no list of events.', 'null'];
        yield 'events not a list' => [['body' => '{"events":{"a":1}}'], 'The message body holds no list of events.', 'null'];
        yield 'invalid event' => [['body' => '{"events":[{"eventId":"x"}]}'], 'The message body is not a batch of events: An event\'s eventName must be a string.', InvalidEventException::class];
        yield 'needs depth 513' => [['body' => self::queueBody(self::eventNeedingDepth(513))], 'The message body is not a batch of events: Maximum stack depth exceeded', \JsonException::class];
    }

    /**
     * A body that needs json_decode depth 512 still decodes.
     *
     * @return void
     */
    public function testBodyNeedingDepth512Decodes(): void
    {
        $event = self::eventNeedingDepth(512);

        $decoded = (new EmailEventBatchSerializer())->decode(['body' => self::queueBody($event)])->getMessage();

        self::assertEquals(new EmailEventBatch([$event]), $decoded);
    }

    /**
     * Decode a queue message that must fail and return the failure.
     *
     * @param array<mixed> $encoded Body and headers read from the queue
     *
     * @return MessageDecodingFailedException The failure the serializer raised
     */
    private static function decodingFailure(array $encoded): MessageDecodingFailedException
    {
        try {
            (new EmailEventBatchSerializer())->decode($encoded);
        } catch (MessageDecodingFailedException $failure) {
            return $failure;
        }

        self::fail('The message decoded.');
    }

    /**
     * Return an event whose queue message body needs the given json_decode depth, nested inside its properties.
     *
     * The body object, the events list, the event and its properties take four levels, and json_decode needs one level more than the deepest value.
     *
     * @param int $depth Depth json_decode needs to read the body
     *
     * @return EmailEvent The event
     */
    private static function eventNeedingDepth(int $depth): EmailEvent
    {
        $properties = [];
        for ($level = 5; $level < $depth; ++$level) {
            $properties = ['level' => $properties];
        }

        return Events::opened(1, $properties);
    }

    /**
     * Return the queue message body holding one event, written as plain JSON.
     *
     * @param EmailEvent $event The event
     *
     * @return string The body
     */
    private static function queueBody(EmailEvent $event): string
    {
        return json_encode(['events' => [$event->toArray()]], JSON_THROW_ON_ERROR);
    }
}
