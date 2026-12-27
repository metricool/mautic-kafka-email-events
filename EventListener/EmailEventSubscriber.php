<?php

declare(strict_types=1);

namespace MauticPlugin\KafkaEmailEventsBundle\EventListener;

use Mautic\EmailBundle\EmailEvents;
use Mautic\EmailBundle\Event\EmailOpenEvent;
use Mautic\EmailBundle\Event\EmailSendEvent;
use Mautic\EmailBundle\Event\EmailStatEvent;
use Mautic\LeadBundle\Event\ChannelSubscriptionChange;
use Mautic\LeadBundle\LeadEvents;
use Mautic\PageBundle\Event\PageHitEvent;
use Mautic\PageBundle\PageEvents;
use MauticPlugin\KafkaEmailEventsBundle\Buffer\EventBuffer;
use MauticPlugin\KafkaEmailEventsBundle\Buffer\SendContacts;
use MauticPlugin\KafkaEmailEventsBundle\Buffer\UnconfirmedSends;
use MauticPlugin\KafkaEmailEventsBundle\DataObject\SendContact;
use MauticPlugin\KafkaEmailEventsBundle\Event\EmailEvent;
use MauticPlugin\KafkaEmailEventsBundle\Logging\LostEventLog;
use MauticPlugin\KafkaEmailEventsBundle\Mapping\ContactReader;
use MauticPlugin\KafkaEmailEventsBundle\Mapping\DoNotContactEventMapper;
use MauticPlugin\KafkaEmailEventsBundle\Mapping\SendEventMapper;
use MauticPlugin\KafkaEmailEventsBundle\Settings\EventSettings;
use Symfony\Component\EventDispatcher\EventSubscriberInterface;

final class EmailEventSubscriber implements EventSubscriberInterface
{
    private const AFTER_MAUTIC = -1024;

    /**
     * Collect an event from each thing Mautic does with an email. Every Mautic event the plugin listens to is here.
     *
     * @param EventSettings           $settings           Tells whether events are collected
     * @param ContactReader           $contactReader      Reads the contact of a send
     * @param SendContacts            $sendContacts       Contacts of the sends whose record is not saved yet
     * @param SendEventMapper         $sendEventMapper    Maps sends, opens and clicks
     * @param DoNotContactEventMapper $doNotContactMapper Maps bounces, complaints and unsubscribes
     * @param UnconfirmedSends        $unconfirmedSends   Sends that can still fail
     * @param EventBuffer             $buffer             Buffer for the events
     * @param LostEventLog            $lostEventLog       Log for events that could not be collected
     */
    public function __construct(
        private readonly EventSettings $settings,
        private readonly ContactReader $contactReader,
        private readonly SendContacts $sendContacts,
        private readonly SendEventMapper $sendEventMapper,
        private readonly DoNotContactEventMapper $doNotContactMapper,
        private readonly UnconfirmedSends $unconfirmedSends,
        private readonly EventBuffer $buffer,
        private readonly LostEventLog $lostEventLog,
    ) {
    }

    /**
     * Return Mautic's events, each handled after Mautic's own listeners.
     *
     * @return array<string, array{0: string, 1: int}> Event names with their handler and priority
     */
    public static function getSubscribedEvents(): array
    {
        return [
            EmailEvents::EMAIL_ON_SEND               => ['onSend', self::AFTER_MAUTIC],
            EmailEvents::ON_EMAIL_STAT_POST_SAVE     => ['onSendRecordsSaved', self::AFTER_MAUTIC],
            EmailEvents::EMAIL_ON_OPEN               => ['onOpen', self::AFTER_MAUTIC],
            PageEvents::PAGE_ON_HIT                  => ['onPageHit', self::AFTER_MAUTIC],
            LeadEvents::CHANNEL_SUBSCRIPTION_CHANGED => ['onSubscriptionChange', self::AFTER_MAUTIC],
        ];
    }

    /**
     * Keep the contact of a send for its record, and pass on earlier sends that are certain by now. This runs between two sends, outside the transaction that saves their records.
     *
     * @param EmailSendEvent $event Send of one email to one contact
     *
     * @return void
     */
    public function onSend(EmailSendEvent $event): void
    {
        $this->collect(function () use ($event): void {
            $this->unconfirmedSends->confirmWhenDue();
            $trackingHash = $event->getIdHash();
            if (null !== $trackingHash) {
                $this->sendContacts->keep($trackingHash, $event->isInternalSend() ? new SendContact(isInternalSend: true) : $this->contactReader->sendContact($event->getLead()));
            }
        });
    }

    /**
     * Collect the sends whose records were just saved.
     *
     * @param EmailStatEvent $event Saved send records
     *
     * @return void
     */
    public function onSendRecordsSaved(EmailStatEvent $event): void
    {
        foreach ($event->getStats() as $sendRecord) {
            $this->collect(function () use ($sendRecord): void {
                $sentEvent = $this->sendEventMapper->sentEvent($sendRecord, $this->sendContacts->take((string) $sendRecord->getTrackingHash()));
                if (null !== $sentEvent) {
                    $this->unconfirmedSends->add((int) $sendRecord->getId(), $sentEvent);
                }
            });
        }
    }

    /**
     * Collect an open.
     *
     * @param EmailOpenEvent $event Open Mautic recorded
     *
     * @return void
     */
    public function onOpen(EmailOpenEvent $event): void
    {
        $this->collect(fn () => $this->addToBuffer($this->sendEventMapper->openedEvent($event->getStat())));
    }

    /**
     * Collect a click on a link of an email.
     *
     * @param PageHitEvent $event Page hit Mautic recorded
     *
     * @return void
     */
    public function onPageHit(PageHitEvent $event): void
    {
        $this->collect(fn () => $this->addToBuffer($this->sendEventMapper->clickedEvent($event)));
    }

    /**
     * Collect a bounce, a spam complaint or an unsubscribe.
     *
     * @param ChannelSubscriptionChange $event Change of a contact's subscription
     *
     * @return void
     */
    public function onSubscriptionChange(ChannelSubscriptionChange $event): void
    {
        $this->collect(fn () => $this->addToBuffer($this->doNotContactMapper->event($event)));
    }

    /**
     * Add an event to the buffer.
     *
     * @param EmailEvent|null $event Event, null when there is nothing to collect
     *
     * @return void
     */
    private function addToBuffer(?EmailEvent $event): void
    {
        if (null !== $event) {
            $this->buffer->add($event);
        }
    }

    /**
     * Run a step only while the plugin is on, and log its errors instead of passing them to Mautic, so an event can be lost but a send, an open or an unsubscribe never fails.
     *
     * @param \Closure(): void $step Step to run
     *
     * @return void
     */
    private function collect(\Closure $step): void
    {
        if (!$this->settings->isEnabled()) {
            return;
        }

        try {
            $step();
        } catch (\Throwable $exception) {
            $this->lostEventLog->add($exception);
        }
    }
}
