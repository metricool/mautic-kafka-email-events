<?php

declare(strict_types=1);

namespace MauticPlugin\KafkaEmailEventsBundle\Tests\Unit\Event;

use MauticPlugin\KafkaEmailEventsBundle\Event\BounceType;
use MauticPlugin\KafkaEmailEventsBundle\Event\EventName;
use MauticPlugin\KafkaEmailEventsBundle\Event\PropertyKey;
use MauticPlugin\KafkaEmailEventsBundle\Event\SendType;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

final class EventContractTest extends TestCase
{
    /**
     * The names and keys readers depend on. Renaming or removing one breaks their queries, so it needs a new contract version. A new one does not.
     *
     * @param class-string<\BackedEnum> $enumClass      Enum of the contract
     * @param list<string>              $expectedValues Values expected, in order
     *
     * @return void
     */
    #[DataProvider('contractValues')]
    public function testNamesAndKeysAreTheOnesReadersKnow(string $enumClass, array $expectedValues): void
    {
        self::assertSame($expectedValues, array_column($enumClass::cases(), 'value'));
    }

    /**
     * Return the names and keys of contract version 1.
     *
     * @return iterable<string, array{class-string<\BackedEnum>, list<string>}> Enum and its values by case
     */
    public static function contractValues(): iterable
    {
        yield 'event names' => [EventName::class, ['email_sent', 'email_opened', 'email_link_clicked', 'email_bounced', 'email_marked_as_spam', 'email_unsubscribed']];
        yield 'property keys' => [PropertyKey::class, [
            'source', 'environment', 'contractVersion', 'mauticContactId', 'emailId', 'emailName', 'emailLanguage', 'emailCategory', 'sendType', 'segmentId', 'campaignId', 'campaignEventId', 'statId',
            'plan', 'deviceType', 'linkUrl', 'linkHost', 'bounceType', 'bounceSubtype', 'smtpStatus', 'complaintType', 'unsubscribeSource', 'unsubscribeReason',
        ]];
        yield 'send types' => [SendType::class, ['segment', 'campaign', 'api', 'form', 'other']];
        yield 'bounce types' => [BounceType::class, ['hard', 'undetermined', 'invalid_address']];
    }

    /**
     * The type of a send comes from the source Mautic saved, and an email send without a segment is not a segment send.
     *
     * @param string|null $source       Source of the send record
     * @param bool        $hasSegment   Whether the record names a segment
     * @param SendType    $expectedType Type expected
     *
     * @return void
     */
    #[DataProvider('sendSources')]
    public function testSendTypeComesFromTheSource(?string $source, bool $hasSegment, SendType $expectedType): void
    {
        self::assertSame($expectedType, SendType::fromSource($source, $hasSegment));
    }

    /**
     * Return the sources Mautic saves, with the type each one gives.
     *
     * @return iterable<string, array{string|null, bool, SendType}> Source, segment and type by case
     */
    public static function sendSources(): iterable
    {
        yield 'segment email' => ['email', true, SendType::Segment];
        yield 'email without a segment' => ['email', false, SendType::Other];
        yield 'campaign step' => ['campaign.event', false, SendType::Campaign];
        yield 'API' => ['api', false, SendType::Api];
        yield 'form' => ['form', false, SendType::Form];
        yield 'point trigger' => ['trigger', false, SendType::Other];
        yield 'no source' => [null, false, SendType::Other];
        yield 'no source, with a segment' => [null, true, SendType::Other];
    }
}
