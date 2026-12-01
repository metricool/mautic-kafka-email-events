<?php

declare(strict_types=1);

namespace MauticPlugin\KafkaEmailEventsBundle\Tests\Unit\Event;

use MauticPlugin\KafkaEmailEventsBundle\Event\EmailEvent;
use MauticPlugin\KafkaEmailEventsBundle\Event\InvalidEventException;
use MauticPlugin\KafkaEmailEventsBundle\Tests\Unit\Events;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

final class EmailEventTest extends TestCase
{
    /**
     * The message key is the user id when the contact has one.
     *
     * @return void
     */
    public function testMessageKeyIsTheUserId(): void
    {
        self::assertSame('user-1', Events::opened()->messageKey());
    }

    /**
     * The message key falls back to the contact id when the contact has no user.
     *
     * @return void
     */
    public function testMessageKeyFallsBackToTheContact(): void
    {
        $event = new EmailEvent('00000000-0000-5000-8000-000000000001', 'email_sent', 1, null, 42, []);

        self::assertSame('contact:42', $event->messageKey());
    }

    /**
     * An event survives the plain array a queue message holds, empty properties included.
     *
     * @return void
     */
    public function testEventSurvivesItsArrayForm(): void
    {
        $event = Events::opened();
        $empty = new EmailEvent('00000000-0000-5000-8000-000000000002', 'email_sent', 2, null, 7, []);

        self::assertEquals($event, EmailEvent::fromArray($event->toArray()));
        self::assertEquals($empty, EmailEvent::fromArray($empty->toArray()));
    }

    /**
     * A decoded event with a missing or wrongly typed field is rejected.
     *
     * @param mixed $data Decoded event
     *
     * @return void
     */
    #[DataProvider('invalidEvents')]
    public function testInvalidEventIsRejected(mixed $data): void
    {
        $this->expectException(InvalidEventException::class);

        EmailEvent::fromArray($data);
    }

    /**
     * Return decoded events that break one rule each.
     *
     * @return iterable<string, array{mixed}> Invalid events by case
     */
    public static function invalidEvents(): iterable
    {
        $valid = Events::opened()->toArray();

        yield 'not an object' => ['email_opened'];
        yield 'no event id' => [array_diff_key($valid, ['eventId' => true])];
        yield 'event name not a string' => [['eventName' => 5] + $valid];
        yield 'event time not an integer' => [['eventTime' => '1796116500001'] + $valid];
        yield 'contact id not an integer' => [['contactId' => null] + $valid];
        yield 'user id not a string' => [['userId' => 100] + $valid];
        yield 'properties missing' => [array_diff_key($valid, ['properties' => true])];
        yield 'properties a list' => [['properties' => ['a', 'b']] + $valid];
    }
}
