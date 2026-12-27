<?php

declare(strict_types=1);

namespace MauticPlugin\KafkaEmailEventsBundle\Tests\Unit\Mapping;

use Mautic\LeadBundle\Entity\DoNotContact;
use Mautic\LeadBundle\Entity\Lead;
use Mautic\LeadBundle\Event\ChannelSubscriptionChange;
use MauticPlugin\KafkaEmailEventsBundle\Event\EmailEvent;
use MauticPlugin\KafkaEmailEventsBundle\Event\EventIdFactory;
use MauticPlugin\KafkaEmailEventsBundle\Mapping\DoNotContactCommentReader;
use MauticPlugin\KafkaEmailEventsBundle\Mapping\DoNotContactEventMapper;
use MauticPlugin\KafkaEmailEventsBundle\Mapping\EmailEventBuilder;
use MauticPlugin\KafkaEmailEventsBundle\Settings\EventSettings;
use MauticPlugin\KafkaEmailEventsBundle\Settings\MappingSettings;
use MauticPlugin\KafkaEmailEventsBundle\Tests\Unit\AbstractRecordsTestCase;
use MauticPlugin\KafkaEmailEventsBundle\Tests\Unit\TranslatorStub;
use PHPUnit\Framework\Attributes\DataProvider;
use Symfony\Component\Clock\MockClock;

final class DoNotContactEventMapperTest extends AbstractRecordsTestCase
{
    /**
     * A bounce belongs to its email and has no send.
     *
     * @return void
     */
    public function testMapsABounceOfAnEmail(): void
    {
        $this->savedEmails = [4321 => self::email(4321)];
        $contact           = self::contact(987656, null);
        self::addEntry($contact, DoNotContact::BOUNCED, 'HARD: AWS: NoEmail: smtp; 550 5.1.1 <ana@example.com> user unknown', '2026-12-01 09:06:40.750', '4321');

        self::assertSame([
            'eventId'    => '98cfc001-c300-54ce-b4c1-4f1623023dba',
            'eventName'  => 'email_bounced',
            'eventTime'  => 1796116000000,
            'userId'     => null,
            'contactId'  => 987656,
            'properties' => self::properties(987656, 4321) + ['bounceType' => 'hard', 'bounceSubtype' => 'NoEmail', 'smtpStatus' => '5.1.1'],
        ], $this->event($contact, DoNotContact::BOUNCED, '2026-12-01 09:06:41')?->toArray());
    }

    /**
     * An unsubscribe that names no email still counts.
     *
     * @param mixed $channelId Channel id of the entry
     *
     * @return void
     */
    #[DataProvider('channelIdsOfNoEmail')]
    public function testMapsAnUnsubscribeWithoutAnEmail(mixed $channelId): void
    {
        $contact = self::contact();
        self::addEntry($contact, DoNotContact::UNSUBSCRIBED, 'page:saved Too many emails', '2026-12-01 10:03:00', $channelId);

        self::assertSame([
            'eventId'    => '434d9778-cdc4-5db5-8bbd-fad2bee3f77e',
            'eventName'  => 'email_unsubscribed',
            'eventTime'  => 1796119380000,
            'userId'     => '100200300',
            'contactId'  => 987654,
            'properties' => self::properties(987654, null) + ['unsubscribeSource' => 'preference_center', 'unsubscribeReason' => 'too_many_emails'],
        ], $this->event($contact, DoNotContact::UNSUBSCRIBED, '2026-12-01 10:03:00')?->toArray());
    }

    /**
     * Return channel ids that name no email.
     *
     * @return iterable<string, array{mixed}> Channel id by case
     */
    public static function channelIdsOfNoEmail(): iterable
    {
        yield 'nothing' => [null];
        yield 'zero' => [0];
        yield 'text' => ['none'];
    }

    /**
     * The id of an email that was deleted meanwhile is kept.
     *
     * @return void
     */
    public function testKeepsTheIdOfADeletedEmail(): void
    {
        $contact = self::contact(987657);
        self::addEntry($contact, DoNotContact::UNSUBSCRIBED, 'abuse', '2026-12-01 10:13:20', 4321);

        $event = $this->event($contact, DoNotContact::UNSUBSCRIBED, '2026-12-01 10:13:20');

        self::assertSame('7fd6e348-6b0f-5c2a-85a2-83642bf12354', $event?->eventId);
        self::assertSame(4321, $event->properties['emailId']);
        self::assertNull($event->properties['emailName']);
        self::assertSame('abuse', $event->properties['complaintType']);
    }

    /**
     * A contact can have several entries: the newest one with the change's reason is the change.
     *
     * @return void
     */
    public function testTakesTheNewestEntryWithTheReason(): void
    {
        $contact = self::contact();
        self::addEntry($contact, DoNotContact::BOUNCED, 'HARD: x', '2026-12-01 10:00:03', null);
        self::addEntry($contact, DoNotContact::UNSUBSCRIBED, 'virus', '2026-12-01 10:00:03', null, 'soft_bounce');
        self::addEntry($contact, DoNotContact::UNSUBSCRIBED, 'abuse', '2026-12-01 10:00:01', null);
        self::addEntry($contact, DoNotContact::UNSUBSCRIBED, 'User unsubscribed.', '2026-12-01 10:00:02', null);
        self::addEntry($contact, DoNotContact::UNSUBSCRIBED, 'fraud', '2026-12-01 10:00:00', null);

        self::assertSame('email_unsubscribed', $this->event($contact, DoNotContact::UNSUBSCRIBED, '2026-12-01 10:00:03')?->eventName);
    }

    /**
     * An entry counts for one minute. A contact merge copies older ones with their date, and those were sent before for the other contact.
     *
     * @return void
     */
    public function testLeavesOutACopiedEntry(): void
    {
        $contact = self::contact();
        self::addEntry($contact, DoNotContact::UNSUBSCRIBED, 'abuse', '2026-12-01 10:00:00', 4321);

        self::assertNotNull($this->event($contact, DoNotContact::UNSUBSCRIBED, '2026-12-01 10:01:00'));
        self::assertNull($this->event($contact, DoNotContact::UNSUBSCRIBED, '2026-12-01 10:01:01'));
    }

    /**
     * A change on another channel, a contact who can be emailed again and an entry nobody asked for give no event.
     *
     * @return void
     */
    public function testMapsOnlyActsOnAnEmail(): void
    {
        $contact = self::contact();
        self::addEntry($contact, DoNotContact::BOUNCED, 'SOFT: AWS: MailboxFull: x', '2026-12-01 10:00:00', 4321, 'soft_bounce');
        self::addEntry($contact, DoNotContact::MANUAL, 'By a colleague', '2026-12-01 10:00:00', null);

        self::assertNull($this->event($contact, DoNotContact::BOUNCED, '2026-12-01 10:00:00', 'soft_bounce'));
        self::assertNull($this->event($contact, DoNotContact::BOUNCED, '2026-12-01 10:00:00'));
        self::assertNull($this->event($contact, DoNotContact::MANUAL, '2026-12-01 10:00:00'));
        self::assertNull($this->event($contact, DoNotContact::IS_CONTACTABLE, '2026-12-01 10:00:00'));
        self::assertNull($this->event(self::contact(), DoNotContact::UNSUBSCRIBED, '2026-12-01 10:00:00'));
    }

    /**
     * No event carries the address or the server's answer of a bounce.
     *
     * @return void
     */
    public function testNoEventCarriesTheComment(): void
    {
        $contact = self::contact();
        self::addEntry($contact, DoNotContact::BOUNCED, 'HARD: AWS: NoEmail: smtp; 550 5.1.1 <ana@example.com> user unknown', '2026-12-01 10:00:00', null);

        $event = json_encode($this->event($contact, DoNotContact::BOUNCED, '2026-12-01 10:00:00')?->toArray(), JSON_THROW_ON_ERROR);

        self::assertStringContainsString('"smtpStatus":"5.1.1"', $event);
        self::assertStringNotContainsString('ana@example.com', $event);
        self::assertStringNotContainsString('user unknown', $event);
    }

    /**
     * Return the event of a change at a time.
     *
     * @param Lead   $contact Contact with its entries
     * @param int    $reason  New reason
     * @param string $now     Time of the change, UTC
     * @param string $channel Channel of the change
     *
     * @return EmailEvent|null The event
     */
    private function event(Lead $contact, int $reason, string $now, string $channel = 'email'): ?EmailEvent
    {
        $settings = new EventSettings($this->parameters(self::SETTINGS));
        $mapper   = new DoNotContactEventMapper(
            $settings,
            new EventIdFactory(),
            new EmailEventBuilder($settings),
            $this->contactReader(),
            new DoNotContactCommentReader(new TranslatorStub(), new MappingSettings($this->parameters(self::SETTINGS))),
            $this->records(),
            new MockClock($now, 'UTC'),
        );

        return $mapper->event(new ChannelSubscriptionChange($contact, $channel, DoNotContact::IS_CONTACTABLE, $reason));
    }

    /**
     * Add a Do Not Contact entry to a contact, beside the ones it has.
     *
     * @param Lead   $contact   Contact
     * @param int    $reason    Reason
     * @param string $comment   Comment
     * @param string $addedAt   Time added, UTC
     * @param mixed  $channelId Channel id
     * @param string $channel   Channel
     *
     * @return void
     */
    private static function addEntry(Lead $contact, int $reason, string $comment, string $addedAt, mixed $channelId, string $channel = 'email'): void
    {
        $entry = new DoNotContact();
        $entry->setChannel($channel);
        $entry->setChannelId($channelId);
        $entry->setReason($reason);
        $entry->setComments($comment);
        $entry->setDateAdded(new \DateTime($addedAt, new \DateTimeZone('UTC')));
        $contact->getDoNotContact()->add($entry);
    }

    /**
     * Return the properties every event of a contact's change has.
     *
     * @param int      $contactId Contact id
     * @param int|null $emailId   Email id, null for no email
     *
     * @return array<string, int|string|null> Properties by key
     */
    private static function properties(int $contactId, ?int $emailId): array
    {
        return [
            'source'          => 'mautic',
            'environment'     => 'lab',
            'contractVersion' => 1,
            'mauticContactId' => $contactId,
            'emailId'         => $emailId,
            'emailName'       => null === $emailId ? null : 'DEC-1 FREE-ES',
            'emailLanguage'   => null === $emailId ? null : 'es',
            'emailCategory'   => null === $emailId ? null : 'new-features',
            'sendType'        => null,
            'segmentId'       => null,
            'campaignId'      => null,
            'campaignEventId' => null,
            'statId'          => null,
        ];
    }
}
