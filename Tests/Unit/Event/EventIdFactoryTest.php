<?php

declare(strict_types=1);

namespace MauticPlugin\KafkaEmailEventsBundle\Tests\Unit\Event;

use MauticPlugin\KafkaEmailEventsBundle\Event\EventIdFactory;
use MauticPlugin\KafkaEmailEventsBundle\Event\EventName;
use PHPUnit\Framework\TestCase;

final class EventIdFactoryTest extends TestCase
{
    /**
     * A send's id is the UUID version 5 of its environment and stat, the same every time.
     *
     * @return void
     */
    public function testSendIdComesFromTheStat(): void
    {
        $factory = new EventIdFactory();

        self::assertSame('9fbc5aa7-2350-5eef-b3f0-25a897ffae09', $factory->emailSent('lab', 55500001));
        self::assertSame($factory->emailSent('lab', 55500001), $factory->emailSent('lab', 55500001));
        self::assertNotSame($factory->emailSent('lab', 55500001), $factory->emailSent('production', 55500001));
    }

    /**
     * An open's id comes from the stat and the open time, so two opens of one email differ.
     *
     * @return void
     */
    public function testOpenIdComesFromTheStatAndTheOpenTime(): void
    {
        $factory = new EventIdFactory();

        self::assertSame('b90045e4-da22-5a26-9a98-61d805dfdf21', $factory->emailOpened('lab', 55500001, 1796116500000));
        self::assertNotSame($factory->emailOpened('lab', 55500001, 1796116500000), $factory->emailOpened('lab', 55500001, 1796116500001));
    }

    /**
     * A click's id comes from its page hit.
     *
     * @return void
     */
    public function testClickIdComesFromThePageHit(): void
    {
        self::assertSame('ed338541-47dd-59e4-824b-1ab88841c556', (new EventIdFactory())->emailLinkClicked('lab', 88800042));
    }

    /**
     * A bounce, complaint or unsubscribe id comes from the contact, the email and the time added, with 0 for no email.
     *
     * @return void
     */
    public function testContactChangeIdComesFromTheContactTheEmailAndTheTime(): void
    {
        $factory = new EventIdFactory();

        self::assertSame('98cfc001-c300-54ce-b4c1-4f1623023dba', $factory->contactChange('lab', EventName::EmailBounced, 987656, 4321, 1796116000000));
        self::assertSame('7fd6e348-6b0f-5c2a-85a2-83642bf12354', $factory->contactChange('lab', EventName::EmailMarkedAsSpam, 987657, 4321, 1796120000000));
        self::assertSame('434d9778-cdc4-5db5-8bbd-fad2bee3f77e', $factory->contactChange('lab', EventName::EmailUnsubscribed, 987654, null, 1796119380000));
    }
}
