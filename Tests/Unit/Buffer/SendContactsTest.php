<?php

declare(strict_types=1);

namespace MauticPlugin\KafkaEmailEventsBundle\Tests\Unit\Buffer;

use MauticPlugin\KafkaEmailEventsBundle\Buffer\SendContacts;
use MauticPlugin\KafkaEmailEventsBundle\DataObject\SendContact;
use PHPUnit\Framework\TestCase;

final class SendContactsTest extends TestCase
{
    /**
     * A contact is given once, to the send with its tracking hash.
     *
     * @return void
     */
    public function testGivesAContactOnce(): void
    {
        $contacts = new SendContacts();
        $contacts->keep('hash-1', new SendContact('user-1'));
        $contacts->keep('hash-2', new SendContact('user-2'));

        self::assertSame('user-2', $contacts->take('hash-2')?->userId);
        self::assertNull($contacts->take('hash-2'));
        self::assertSame('user-1', $contacts->take('hash-1')?->userId);
        self::assertNull($contacts->take('hash-3'));
    }

    /**
     * Sends that end without a record cannot fill the memory: the oldest contact goes first.
     *
     * @return void
     */
    public function testDropsTheOldestContactWhenTooManyWait(): void
    {
        $contacts = new SendContacts();
        for ($number = 0; $number <= SendContacts::MAX_CONTACTS; ++$number) {
            $contacts->keep('hash-'.$number, new SendContact('user-'.$number));
        }

        self::assertNull($contacts->take('hash-0'));
        self::assertSame('user-1', $contacts->take('hash-1')?->userId);
        self::assertSame('user-'.SendContacts::MAX_CONTACTS, $contacts->take('hash-'.SendContacts::MAX_CONTACTS)?->userId);
    }
}
