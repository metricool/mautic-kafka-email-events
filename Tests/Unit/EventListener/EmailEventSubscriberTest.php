<?php

declare(strict_types=1);

namespace MauticPlugin\KafkaEmailEventsBundle\Tests\Unit\EventListener;

use Mautic\EmailBundle\EmailEvents;
use Mautic\EmailBundle\Entity\Stat;
use Mautic\EmailBundle\Event\EmailOpenEvent;
use Mautic\EmailBundle\Event\EmailSendEvent;
use Mautic\EmailBundle\Event\EmailStatEvent;
use Mautic\LeadBundle\Entity\DoNotContact;
use Mautic\LeadBundle\Entity\Lead;
use Mautic\LeadBundle\Event\ChannelSubscriptionChange;
use Mautic\LeadBundle\LeadEvents;
use Mautic\PageBundle\Entity\Hit;
use Mautic\PageBundle\Entity\Redirect;
use Mautic\PageBundle\Event\PageHitEvent;
use Mautic\PageBundle\PageEvents;
use MauticPlugin\KafkaEmailEventsBundle\Buffer\EventBuffer;
use MauticPlugin\KafkaEmailEventsBundle\Buffer\SendContacts;
use MauticPlugin\KafkaEmailEventsBundle\Buffer\UnconfirmedSends;
use MauticPlugin\KafkaEmailEventsBundle\Event\EmailEvent;
use MauticPlugin\KafkaEmailEventsBundle\Event\EventIdFactory;
use MauticPlugin\KafkaEmailEventsBundle\EventListener\EmailEventSubscriber;
use MauticPlugin\KafkaEmailEventsBundle\Logging\FailureLog;
use MauticPlugin\KafkaEmailEventsBundle\Logging\LostEventLog;
use MauticPlugin\KafkaEmailEventsBundle\Mapping\DeviceTypeReader;
use MauticPlugin\KafkaEmailEventsBundle\Mapping\DoNotContactCommentReader;
use MauticPlugin\KafkaEmailEventsBundle\Mapping\DoNotContactEventMapper;
use MauticPlugin\KafkaEmailEventsBundle\Mapping\EmailEventBuilder;
use MauticPlugin\KafkaEmailEventsBundle\Mapping\SendDetailsReader;
use MauticPlugin\KafkaEmailEventsBundle\Mapping\SendEventMapper;
use MauticPlugin\KafkaEmailEventsBundle\Message\EmailEventBatch;
use MauticPlugin\KafkaEmailEventsBundle\Settings\EventSettings;
use MauticPlugin\KafkaEmailEventsBundle\Settings\MappingSettings;
use MauticPlugin\KafkaEmailEventsBundle\Tests\Unit\AbstractRecordsTestCase;
use MauticPlugin\KafkaEmailEventsBundle\Tests\Unit\BusSpy;
use MauticPlugin\KafkaEmailEventsBundle\Tests\Unit\DeviceDetectorFactoryStub;
use MauticPlugin\KafkaEmailEventsBundle\Tests\Unit\SpyLogger;
use MauticPlugin\KafkaEmailEventsBundle\Tests\Unit\TranslatorStub;
use Symfony\Component\Clock\MockClock;
use Symfony\Component\EventDispatcher\EventDispatcher;
use Symfony\Component\HttpFoundation\Request;

final class EmailEventSubscriberTest extends AbstractRecordsTestCase
{
    private const NOW = '2026-12-01 09:00:00';

    private BusSpy $bus;

    private MockClock $clock;

    private SpyLogger $logger;

    private EventBuffer $buffer;

    private UnconfirmedSends $unconfirmedSends;

    /**
     * Every listener runs after Mautic's own, so it sees what Mautic recorded.
     *
     * @return void
     */
    public function testListensAfterMautic(): void
    {
        self::assertSame([
            'mautic.email_on_send'                      => ['onSend', -1024],
            'mautic.email.on_email_stat_post_save'      => ['onSendRecordsSaved', -1024],
            'mautic.email_on_open'                      => ['onOpen', -1024],
            'mautic.page_on_hit'                        => ['onPageHit', -1024],
            'mautic.lead_channel_subscription_changed'  => ['onSubscriptionChange', -1024],
        ], EmailEventSubscriber::getSubscribedEvents());
    }

    /**
     * Each send gets the plan of its own contact, also when many records are saved at once.
     *
     * @return void
     */
    public function testCollectsSendsSavedTogether(): void
    {
        $dispatcher = $this->dispatcher();
        $dispatcher->dispatch(self::send('hash-1', ['id' => 1, 'userid' => 'user-1', 'has_paid' => 1, 'is_free' => 0]), EmailEvents::EMAIL_ON_SEND);
        $dispatcher->dispatch(self::send('hash-2', ['id' => 2, 'userid' => 'user-2', 'has_paid' => 0, 'is_free' => 1]), EmailEvents::EMAIL_ON_SEND);
        $dispatcher->dispatch(new EmailStatEvent([$this->savedSendRecord(2, 2), $this->savedSendRecord(1, 1)]), EmailEvents::ON_EMAIL_STAT_POST_SAVE);

        self::assertSame(0, $this->buffer->waitingCount());

        self::assertSame(
            [['email_sent', 2, 'user-2', 'free'], ['email_sent', 1, 'user-1', 'paid']],
            array_map(static fn (EmailEvent $event): array => [$event->eventName, $event->contactId, $event->userId, $event->properties['plan']], $this->collectedEvents()),
        );
    }

    /**
     * An email to a colleague is no send to the contact it is about.
     *
     * @return void
     */
    public function testLeavesOutAnInternalSend(): void
    {
        $dispatcher = $this->dispatcher();
        $dispatcher->dispatch(self::send('hash-1', ['id' => 1], true), EmailEvents::EMAIL_ON_SEND);
        $dispatcher->dispatch(new EmailStatEvent([$this->savedSendRecord(1, 1)]), EmailEvents::ON_EMAIL_STAT_POST_SAVE);

        self::assertSame([], $this->collectedEvents());
    }

    /**
     * A long send passes on its earlier sends between two contacts, while it goes on.
     *
     * @return void
     */
    public function testPassesOnEarlierSendsDuringASend(): void
    {
        $dispatcher = $this->dispatcher();
        $dispatcher->dispatch(new EmailStatEvent([$this->savedSendRecord(1, 1)]), EmailEvents::ON_EMAIL_STAT_POST_SAVE);
        $this->clock->sleep(10);
        $dispatcher->dispatch(self::send('hash-2', ['id' => 2]), EmailEvents::EMAIL_ON_SEND);
        self::assertSame(0, $this->buffer->waitingCount());

        $this->clock->sleep(10);
        $dispatcher->dispatch(self::send('hash-3', ['id' => 3]), EmailEvents::EMAIL_ON_SEND);
        self::assertSame(1, $this->buffer->waitingCount());
    }

    /**
     * A send event without a tracking hash, such as a preview, is left out.
     *
     * @return void
     */
    public function testLeavesOutASendWithoutAHash(): void
    {
        $this->dispatcher()->dispatch(self::send(null, ['id' => 1]), EmailEvents::EMAIL_ON_SEND);

        self::assertSame([], $this->collectedEvents());
        self::assertSame([], $this->logger->records);
    }

    /**
     * Opens, clicks and unsubscribes are collected at once.
     *
     * @return void
     */
    public function testCollectsOpensClicksAndUnsubscribes(): void
    {
        $dispatcher = $this->dispatcher();
        $sendRecord = $this->savedSendRecord(1, 1);
        $sendRecord->setLastOpened(new \DateTime());
        $dispatcher->dispatch(new EmailOpenEvent($sendRecord, new Request()), EmailEvents::EMAIL_ON_OPEN);
        $dispatcher->dispatch(new PageHitEvent(self::clickHit(), null, 200, ['stat' => 'hash-1']), PageEvents::PAGE_ON_HIT);
        $dispatcher->dispatch(self::unsubscribe(), LeadEvents::CHANNEL_SUBSCRIPTION_CHANGED);

        self::assertSame(3, $this->buffer->waitingCount());
        self::assertSame(['email_opened', 'email_link_clicked', 'email_unsubscribed'], array_column($this->collectedEvents(), 'eventName'));
    }

    /**
     * An open, a page hit and a change that are no email event leave the buffer empty.
     *
     * @return void
     */
    public function testLeavesOutWhatIsNoEmailEvent(): void
    {
        $dispatcher = $this->dispatcher();
        $dispatcher->dispatch(new EmailOpenEvent(self::sendRecord(1), new Request()), EmailEvents::EMAIL_ON_OPEN);
        $dispatcher->dispatch(new PageHitEvent(new Hit(), null, 200), PageEvents::PAGE_ON_HIT);
        $dispatcher->dispatch(new ChannelSubscriptionChange(new Lead(), 'sms', 0, 1), LeadEvents::CHANNEL_SUBSCRIPTION_CHANGED);

        self::assertSame([], $this->collectedEvents());
        self::assertSame([], $this->logger->records);
    }

    /**
     * While the plugin is off nothing is read or kept.
     *
     * @return void
     */
    public function testDoesNothingWhileOff(): void
    {
        $dispatcher = $this->dispatcher([EventSettings::ENABLED => false]);
        $this->database->connection->executeStatement('DROP TABLE test_campaign_events');
        $dispatcher->dispatch(self::send('hash-1', ['id' => 1]), EmailEvents::EMAIL_ON_SEND);
        $dispatcher->dispatch(new EmailStatEvent([$this->savedSendRecord(1, 1)]), EmailEvents::ON_EMAIL_STAT_POST_SAVE);
        $dispatcher->dispatch(new PageHitEvent(self::clickHit(), null, 200, ['stat' => 'hash-1']), PageEvents::PAGE_ON_HIT);
        $dispatcher->dispatch(self::unsubscribe(), LeadEvents::CHANNEL_SUBSCRIPTION_CHANGED);

        self::assertSame(0, $this->unconfirmedSends->waitingCount());
        self::assertSame(0, $this->buffer->waitingCount());
        self::assertSame([], $this->logger->records);
    }

    /**
     * An error costs one event and is logged, and Mautic goes on with the next records.
     *
     * @return void
     */
    public function testAnErrorNeverReachesMautic(): void
    {
        $dispatcher   = $this->dispatcher();
        $campaignSend = $this->savedSendRecord(1, 1);
        $campaignSend->setSource('campaign.event');
        $campaignSend->setSourceId(12);
        $this->database->connection->executeStatement('DROP TABLE test_campaign_events');

        $dispatcher->dispatch(new EmailStatEvent([$campaignSend, $this->savedSendRecord(2, 2)]), EmailEvents::ON_EMAIL_STAT_POST_SAVE);

        self::assertSame([2], array_column($this->collectedEvents(), 'contactId'));
        self::assertCount(1, $this->logger->recordsAt('error'));
    }

    /**
     * Return a dispatcher with the subscriber registered, and keep what it collects.
     *
     * @param array<string, mixed> $settings Settings to change
     *
     * @return EventDispatcher The dispatcher
     */
    private function dispatcher(array $settings = []): EventDispatcher
    {
        $parameters             = $this->parameters($settings + self::SETTINGS);
        $eventSettings          = new EventSettings($parameters);
        $records                = $this->records();
        $contactReader          = $this->contactReader($settings);
        $eventBuilder           = new EmailEventBuilder($eventSettings);
        $this->bus              = new BusSpy();
        $this->clock            = new MockClock(self::NOW);
        $this->logger           = new SpyLogger();
        $failureLog             = new FailureLog($this->logger);
        $lostEventLog           = new LostEventLog($failureLog, $this->clock);
        $this->buffer           = new EventBuffer($eventSettings, $this->bus, $this->clock, $failureLog);
        $this->unconfirmedSends = new UnconfirmedSends($this->buffer, $records, $this->clock, $lostEventLog);

        $dispatcher = new EventDispatcher();
        $dispatcher->addSubscriber(new EmailEventSubscriber(
            $eventSettings,
            $contactReader,
            new SendContacts(),
            new SendEventMapper($eventSettings, new EventIdFactory(), $eventBuilder, $contactReader, new SendDetailsReader($records), new DeviceTypeReader(new DeviceDetectorFactoryStub()), $records),
            new DoNotContactEventMapper($eventSettings, new EventIdFactory(), $eventBuilder, $contactReader, new DoNotContactCommentReader(new TranslatorStub(), new MappingSettings($parameters)), $records, $this->clock),
            $this->unconfirmedSends,
            $this->buffer,
            $lostEventLog,
        ));

        return $dispatcher;
    }

    /**
     * Return every event collected so far, after the end of the work.
     *
     * @return list<EmailEvent> The events
     */
    private function collectedEvents(): array
    {
        $this->unconfirmedSends->confirmAll();
        $this->buffer->flush();
        $events = [];
        foreach ($this->bus->dispatchedMessages() as $batch) {
            self::assertInstanceOf(EmailEventBatch::class, $batch);
            array_push($events, ...$batch->events);
        }

        return $events;
    }

    /**
     * Return a send record that is in the database, with a contact that is only referred to.
     *
     * @param int $recordId  Send record id
     * @param int $contactId Contact id
     *
     * @return Stat The send record
     */
    private function savedSendRecord(int $recordId, int $contactId): Stat
    {
        $this->database->saveSendRecord($recordId, 'hash-'.$recordId);
        $contact = new Lead();
        $contact->setId($contactId);
        $contact->setFields(['core' => ['userid' => ['alias' => 'userid', 'type' => 'text', 'value' => 'user-'.$contactId]]]);

        return self::sendRecord($recordId, $contact);
    }

    /**
     * Return Mautic's event of a send to one contact.
     *
     * @param string|null  $trackingHash   Tracking hash
     * @param array<mixed> $contact        Contact fields
     * @param bool         $isInternalSend Whether the email goes to a colleague
     *
     * @return EmailSendEvent The event
     */
    private static function send(?string $trackingHash, array $contact, bool $isInternalSend = false): EmailSendEvent
    {
        return new EmailSendEvent(null, ['email' => self::email(), 'idHash' => $trackingHash, 'lead' => $contact, 'internalSend' => $isInternalSend]);
    }

    /**
     * Return a page hit that is a click on a link of the test's email.
     *
     * @return Hit The hit
     */
    private static function clickHit(): Hit
    {
        $link = new Redirect();
        $link->setUrl('https://example.com/pricing');

        $hit = new Hit();
        (new \ReflectionProperty(Hit::class, 'id'))->setValue($hit, '88800042');
        $hit->setDateHit(new \DateTime());
        $hit->setRedirect($link);
        $hit->setEmail(self::email());
        $hit->setLead(self::contact());

        return $hit;
    }

    /**
     * Return Mautic's event of a contact who just used the unsubscribe link.
     *
     * @return ChannelSubscriptionChange The event
     */
    private static function unsubscribe(): ChannelSubscriptionChange
    {
        $entry = new DoNotContact();
        $entry->setChannel('email');
        $entry->setReason(DoNotContact::UNSUBSCRIBED);
        $entry->setComments('User unsubscribed.');
        $entry->setDateAdded(new \DateTime(self::NOW));
        $contact = self::contact();
        $contact->getDoNotContact()->add($entry);

        return new ChannelSubscriptionChange($contact, 'email', DoNotContact::IS_CONTACTABLE, DoNotContact::UNSUBSCRIBED);
    }
}
