<?php

declare(strict_types=1);

namespace MauticPlugin\KafkaEmailEventsBundle\Tests\Unit\Mapping;

use Mautic\EmailBundle\Entity\Stat;
use Mautic\EmailBundle\Event\EmailOpenEvent;
use Mautic\PageBundle\Entity\Hit;
use Mautic\PageBundle\Entity\Redirect;
use Mautic\PageBundle\Event\PageHitEvent;
use MauticPlugin\KafkaEmailEventsBundle\DataObject\SendContact;
use MauticPlugin\KafkaEmailEventsBundle\Event\EventIdFactory;
use MauticPlugin\KafkaEmailEventsBundle\Mapping\DeviceTypeReader;
use MauticPlugin\KafkaEmailEventsBundle\Mapping\EmailEventBuilder;
use MauticPlugin\KafkaEmailEventsBundle\Mapping\SendDetailsReader;
use MauticPlugin\KafkaEmailEventsBundle\Mapping\SendEventMapper;
use MauticPlugin\KafkaEmailEventsBundle\Settings\EventSettings;
use MauticPlugin\KafkaEmailEventsBundle\Tests\Unit\AbstractRecordsTestCase;
use MauticPlugin\KafkaEmailEventsBundle\Tests\Unit\DeviceDetectorFactoryStub;
use PHPUnit\Framework\Attributes\DataProvider;
use Symfony\Component\HttpFoundation\Request;

final class SendEventMapperTest extends AbstractRecordsTestCase
{
    /**
     * A new send record becomes a send with the plan the contact had, at the second the database keeps.
     *
     * @return void
     */
    public function testMapsASend(): void
    {
        $event = $this->mapper()->sentEvent(self::sendRecord(55500001, self::contact()), new SendContact('100200300', 'free'));

        self::assertSame([
            'eventId'    => '9fbc5aa7-2350-5eef-b3f0-25a897ffae09',
            'eventName'  => 'email_sent',
            'eventTime'  => 1796115603000,
            'userId'     => '100200300',
            'contactId'  => 987654,
            'properties' => self::properties() + ['plan' => 'free'],
        ], $event?->toArray());
    }

    /**
     * A send that was not seen before its record still counts, without the user id and the plan.
     *
     * @return void
     */
    public function testMapsASendThatWasNotSeen(): void
    {
        $event = $this->mapper()->sentEvent(self::sendRecord(55500001, self::contact()), null);

        self::assertNotNull($event);
        self::assertNull($event->userId);
        self::assertSame(self::properties() + ['plan' => null], $event->properties);
    }

    /**
     * A send without an email, such as one typed on the contact's page, has no email properties.
     *
     * @return void
     */
    public function testMapsASendWithoutAnEmail(): void
    {
        $sendRecord = self::sendRecord(55500001, self::contact());
        $sendRecord->setEmail(null);
        $sendRecord->setSource(null);
        $sendRecord->setList(null);

        $event = $this->mapper()->sentEvent($sendRecord, null);

        $expectedProperties = array_replace(self::properties(), ['emailId' => null, 'emailName' => null, 'emailLanguage' => null, 'emailCategory' => null, 'sendType' => 'other', 'segmentId' => null]);
        self::assertSame($expectedProperties + ['plan' => null], $event?->properties);
    }

    /**
     * An email needs no category.
     *
     * @return void
     */
    public function testMapsASendOfAnEmailWithoutACategory(): void
    {
        $sendRecord = self::sendRecord(55500001, self::contact());
        $sendRecord->getEmail()?->setCategory(null);

        $event = $this->mapper()->sentEvent($sendRecord, null);

        self::assertSame(array_replace(self::properties(), ['emailCategory' => null]) + ['plan' => null], $event?->properties);
    }

    /**
     * A record that is not a new send of an email to a contact gives no event.
     *
     * @param Stat             $sendRecord Send record
     * @param SendContact|null $contact    Contact as the send held it
     *
     * @return void
     */
    #[DataProvider('recordsThatAreNoNewSend')]
    public function testMapsOnlyNewSendsToAContact(Stat $sendRecord, ?SendContact $contact): void
    {
        self::assertNull($this->mapper()->sentEvent($sendRecord, $contact));
    }

    /**
     * Return saved records that are no new send to a contact.
     *
     * @return iterable<string, array{Stat, SendContact|null}> Record and contact by case
     */
    public static function recordsThatAreNoNewSend(): iterable
    {
        yield 'record saved again' => [self::savedAgain(), null];
        yield 'email to a colleague' => [self::sendRecord(55500001, self::contact()), new SendContact(isInternalSend: true)];
        yield 'no contact' => [self::sendRecord(), null];
        yield 'record without an id' => [self::withoutId(), null];
        yield 'no send date' => [self::withoutSendDate(), null];
    }

    /**
     * An open belongs to its send, at the time and on the device of this open.
     *
     * @return void
     */
    public function testMapsAnOpen(): void
    {
        $sendRecord = self::sendRecord(55500001, self::contact());
        $sendRecord->setLastOpened(new \DateTime('2026-12-01 10:15:00.900', new \DateTimeZone('Europe/Madrid')));

        self::assertSame([
            'eventId'    => 'b90045e4-da22-5a26-9a98-61d805dfdf21',
            'eventName'  => 'email_opened',
            'eventTime'  => 1796116500000,
            'userId'     => '100200300',
            'contactId'  => 987654,
            'properties' => self::properties() + ['deviceType' => 'desktop'],
        ], $this->mapper()->openedEvent(self::open($sendRecord))?->toArray());
    }

    /**
     * An open without a time, a contact or a saved record gives no event.
     *
     * @return void
     */
    public function testMapsNoOpenOfAnUnknownSend(): void
    {
        $withoutContact = self::sendRecord();
        $withoutContact->setLastOpened(new \DateTime());
        $withoutId = self::withoutId();
        $withoutId->setLastOpened(new \DateTime());

        self::assertNull($this->mapper()->openedEvent(self::open(self::sendRecord(55500001, self::contact()))));
        self::assertNull($this->mapper()->openedEvent(self::open($withoutContact)));
        self::assertNull($this->mapper()->openedEvent(self::open($withoutId)));
    }

    /**
     * A click names its link without private values, and its send by the tracking hash in the link.
     *
     * @return void
     */
    public function testMapsAClick(): void
    {
        $this->database->saveSendRecord(55500001, 'hash-55500001', 'email', 4321, 1224);

        $event = $this->mapper()->clickedEvent(self::pageHit(self::clickHit(), ['stat' => 'hash-55500001', 'email' => 4321]));

        self::assertSame([
            'eventId'    => 'ed338541-47dd-59e4-824b-1ab88841c556',
            'eventName'  => 'email_link_clicked',
            'eventTime'  => 1796117465000,
            'userId'     => '100200300',
            'contactId'  => 987654,
            'properties' => self::properties() + ['linkUrl' => 'https://example.com/pricing?utm_source=mautic', 'linkHost' => 'example.com'],
        ], $event?->toArray());
    }

    /**
     * A click without a readable tracking hash still counts, without the values of its send.
     *
     * @param mixed $clickthrough Values the link carried
     *
     * @return void
     */
    #[DataProvider('clickthroughsWithoutASend')]
    public function testMapsAClickOfAnUnknownSend(mixed $clickthrough): void
    {
        $properties = $this->mapper()->clickedEvent(self::pageHit(self::clickHit(), $clickthrough))->properties ?? [];

        self::assertSame(4321, $properties['emailId']);
        self::assertNull($properties['sendType']);
        self::assertNull($properties['segmentId']);
        self::assertNull($properties['statId']);
    }

    /**
     * Return link values that lead to no send record.
     *
     * @return iterable<string, array{mixed}> Values by case
     */
    public static function clickthroughsWithoutASend(): iterable
    {
        yield 'deleted record' => [['stat' => 'hash-1']];
        yield 'no hash' => [['email' => 4321]];
        yield 'hash is no text' => [['stat' => ['hash-1']]];
        yield 'nothing' => [null];
    }

    /**
     * A page hit that is no click on an email's link gives no event: a landing page can carry the same link values.
     *
     * @return void
     */
    public function testMapsOnlyClicksOnAnEmailsLink(): void
    {
        $this->database->saveSendRecord(55500001, 'hash-55500001');
        $withoutLink = self::clickHit();
        (new \ReflectionProperty(Hit::class, 'redirect'))->setValue($withoutLink, null);
        $withoutEmail = self::clickHit();
        $withoutEmail->setEmail(null);
        $withoutContact = self::clickHit();
        (new \ReflectionProperty(Hit::class, 'lead'))->setValue($withoutContact, null);
        $notSaved = self::clickHit();
        (new \ReflectionProperty(Hit::class, 'id'))->setValue($notSaved, null);

        foreach ([$withoutLink, $withoutEmail, $withoutContact, $notSaved] as $hit) {
            self::assertNull($this->mapper()->clickedEvent(self::pageHit($hit, ['stat' => 'hash-55500001'])));
        }
    }

    /**
     * No event carries the contact's address or name, the tracking hash or the subject.
     *
     * @return void
     */
    public function testNoEventCarriesPersonalData(): void
    {
        $this->database->saveSendRecord(55500001, 'hash-55500001');
        $sendRecord = self::sendRecord(55500001, self::contact());
        $sendRecord->setLastOpened(new \DateTime('2026-12-01 09:15:00'));
        $mapper = $this->mapper();

        $events = json_encode([
            $mapper->sentEvent($sendRecord, new SendContact('100200300', 'free'))?->toArray(),
            $mapper->openedEvent(self::open($sendRecord))?->toArray(),
            $mapper->clickedEvent(self::pageHit(self::clickHit(), ['stat' => 'hash-55500001']))?->toArray(),
        ], JSON_THROW_ON_ERROR);

        self::assertStringContainsString('email_link_clicked', $events);
        foreach (['ana@example.com', 'Ana', 'hash-', 'Hello', '192.0.2.1', 'Mozilla', 'secret'] as $privateText) {
            self::assertStringNotContainsString($privateText, $events);
        }
    }

    /**
     * Return the mapper with the test's settings and database.
     *
     * @return SendEventMapper The mapper
     */
    private function mapper(): SendEventMapper
    {
        $settings = new EventSettings($this->parameters(self::SETTINGS));
        $records  = $this->records();

        return new SendEventMapper($settings, new EventIdFactory(), new EmailEventBuilder($settings), $this->contactReader(), new SendDetailsReader($records), new DeviceTypeReader(new DeviceDetectorFactoryStub()), $records);
    }

    /**
     * Return Mautic's event of an open in a browser of a computer.
     *
     * @param Stat $sendRecord Send record of the opened email
     *
     * @return EmailOpenEvent The event
     */
    private static function open(Stat $sendRecord): EmailOpenEvent
    {
        return new EmailOpenEvent($sendRecord, new Request(server: [
            'HTTP_USER_AGENT' => 'Mozilla/5.0 (X11; Linux x86_64; rv:140.0) Gecko/20100101 Firefox/140.0',
            'REMOTE_ADDR'     => '192.0.2.1',
        ]));
    }

    /**
     * Return the properties every event of the test's segment send has.
     *
     * @return array<string, int|string|null> Properties by key
     */
    private static function properties(): array
    {
        return [
            'source'          => 'mautic',
            'environment'     => 'lab',
            'contractVersion' => 1,
            'mauticContactId' => 987654,
            'emailId'         => 4321,
            'emailName'       => 'DEC-1 FREE-ES',
            'emailLanguage'   => 'es',
            'emailCategory'   => 'new-features',
            'sendType'        => 'segment',
            'segmentId'       => 1224,
            'campaignId'      => null,
            'campaignEventId' => null,
            'statId'          => 55500001,
        ];
    }

    /**
     * Return a page hit that is a click on a link of the test's email.
     *
     * @return Hit The hit
     */
    private static function clickHit(): Hit
    {
        $link = new Redirect();
        $link->setUrl('https://example.com/pricing?utm_source=mautic&token=secret');

        $hit = new Hit();
        (new \ReflectionProperty(Hit::class, 'id'))->setValue($hit, '88800042');
        $hit->setDateHit(new \DateTime('2026-12-01 09:31:05.500', new \DateTimeZone('UTC')));
        $hit->setRedirect($link);
        $hit->setEmail(self::email());
        $hit->setLead(self::contact());
        $hit->setUrl('https://example.com/pricing?utm_source=mautic&token=secret&email=ana@example.com');
        $hit->setUserAgent('Mozilla/5.0');

        return $hit;
    }

    /**
     * Return Mautic's event of a page hit.
     *
     * @param Hit   $hit          Page hit
     * @param mixed $clickthrough Values the link carried
     *
     * @return PageHitEvent The event
     */
    private static function pageHit(Hit $hit, mixed $clickthrough): PageHitEvent
    {
        $pageHit = new PageHitEvent($hit, null, 200);
        (new \ReflectionProperty(PageHitEvent::class, 'clickthroughData'))->setValue($pageHit, $clickthrough);

        return $pageHit;
    }

    /**
     * Return a send record read from the database and saved again, which has no new send date.
     *
     * @return Stat The send record
     */
    private static function savedAgain(): Stat
    {
        $sendRecord = self::sendRecord(55500001, self::contact());
        (new \ReflectionProperty(Stat::class, 'changes'))->setValue($sendRecord, []);
        $sendRecord->setIsRead(true);

        return $sendRecord;
    }

    /**
     * Return a send record the database did not take.
     *
     * @return Stat The send record
     */
    private static function withoutId(): Stat
    {
        $sendRecord = self::sendRecord(55500001, self::contact());
        (new \ReflectionProperty(Stat::class, 'id'))->setValue($sendRecord, null);

        return $sendRecord;
    }

    /**
     * Return a send record whose send date was taken away.
     *
     * @return Stat The send record
     */
    private static function withoutSendDate(): Stat
    {
        $sendRecord = self::sendRecord(55500001, self::contact());
        $sendRecord->setDateSent(null);

        return $sendRecord;
    }
}
