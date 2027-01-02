<?php

declare(strict_types=1);

namespace MauticPlugin\KafkaEmailEventsBundle\Mapping;

use Mautic\EmailBundle\Entity\Stat;
use Mautic\EmailBundle\Event\EmailOpenEvent;
use Mautic\LeadBundle\Entity\Lead;
use Mautic\PageBundle\Event\PageHitEvent;
use MauticPlugin\KafkaEmailEventsBundle\Database\MauticRecords;
use MauticPlugin\KafkaEmailEventsBundle\DataObject\EventSubject;
use MauticPlugin\KafkaEmailEventsBundle\DataObject\SendContact;
use MauticPlugin\KafkaEmailEventsBundle\DataObject\SendDetails;
use MauticPlugin\KafkaEmailEventsBundle\DataObject\TrackedLink;
use MauticPlugin\KafkaEmailEventsBundle\Event\EmailEvent;
use MauticPlugin\KafkaEmailEventsBundle\Event\EventIdFactory;
use MauticPlugin\KafkaEmailEventsBundle\Event\EventName;
use MauticPlugin\KafkaEmailEventsBundle\Event\PropertyKey;
use MauticPlugin\KafkaEmailEventsBundle\Settings\EventSettings;
use Symfony\Component\HttpFoundation\Request;

final class SendEventMapper
{
    /**
     * Turn Mautic's sends, opens and clicks into events.
     *
     * @param EventSettings     $settings         Names the environment
     * @param EventIdFactory    $eventIdFactory   Makes the event ids
     * @param EmailEventBuilder $eventBuilder     Builds the events
     * @param ContactReader     $contactReader    Reads the contact's user id
     * @param SendDetailsReader $sendReader       Reads what sent the email
     * @param DeviceTypeReader  $deviceTypeReader Reads the device of an open
     * @param MauticRecords     $records          Mautic's records
     */
    public function __construct(
        private readonly EventSettings $settings,
        private readonly EventIdFactory $eventIdFactory,
        private readonly EmailEventBuilder $eventBuilder,
        private readonly ContactReader $contactReader,
        private readonly SendDetailsReader $sendReader,
        private readonly DeviceTypeReader $deviceTypeReader,
        private readonly MauticRecords $records,
    ) {
    }

    /**
     * Return the event of a send whose record was just saved.
     *
     * @param Stat             $sendRecord Send record
     * @param SendContact|null $contact    Contact as the send held it, null when the send was not seen
     *
     * @return EmailEvent|null The event, null when the record is not new, has no contact or belongs to an email to a colleague
     */
    public function sentEvent(Stat $sendRecord, ?SendContact $contact): ?EmailEvent
    {
        $sentAt = $sendRecord->getDateSent();
        if (null === $sentAt || !array_key_exists('dateSent', $sendRecord->getChanges()) || true === $contact?->isInternalSend) {
            return null;
        }

        $subject = $this->subjectOf($sendRecord, $contact?->userId);
        if (null === $subject || null === $subject->send->recordId) {
            return null;
        }

        return $this->eventBuilder->build(
            EventName::EmailSent,
            $this->eventIdFactory->emailSent($this->settings->environment(), $subject->send->recordId),
            EmailEventBuilder::epochMilliseconds($sentAt),
            $subject,
            [PropertyKey::Plan->value => $contact?->plan],
        );
    }

    /**
     * Return the event of an open Mautic just recorded.
     *
     * @param EmailOpenEvent $open Open with the send record of the email and the request it came from
     *
     * @return EmailEvent|null The event, null when the send record has no contact any more
     */
    public function openedEvent(EmailOpenEvent $open): ?EmailEvent
    {
        $sendRecord = $open->getStat();
        $openedAt   = $sendRecord->getLastOpened();
        $contact    = $sendRecord->getLead();
        if (null === $openedAt || null === $contact) {
            return null;
        }

        $subject = $this->subjectOf($sendRecord, $this->contactReader->userIdOf($contact));
        if (null === $subject || null === $subject->send->recordId) {
            return null;
        }

        $openTime = EmailEventBuilder::epochMilliseconds($openedAt);
        /** @var Request $request */
        $request = $open->getRequest();

        return $this->eventBuilder->build(
            EventName::EmailOpened,
            $this->eventIdFactory->emailOpened($this->settings->environment(), $subject->send->recordId, $openTime),
            $openTime,
            $subject,
            [PropertyKey::DeviceType->value => $this->deviceTypeReader->deviceTypeOf($request)],
        );
    }

    /**
     * Return the event of a click on a link of an email.
     *
     * @param PageHitEvent $pageHit Page hit Mautic just recorded
     *
     * @return EmailEvent|null The event, null when the hit is no click on an email's link
     */
    public function clickedEvent(PageHitEvent $pageHit): ?EmailEvent
    {
        $hit     = $pageHit->getHit();
        $link    = $hit->getRedirect();
        $email   = $hit->getEmail();
        $contact = $hit->getLead();
        if (null === $link || null === $email || !$contact instanceof Lead || 0 === $hit->getId()) {
            return null;
        }

        $clickthrough = $pageHit->getClickthroughData();
        $trackingHash = is_array($clickthrough) ? $clickthrough['stat'] ?? null : null;
        $trackedLink  = TrackedLink::fromUrl($link->getUrl());

        return $this->eventBuilder->build(
            EventName::EmailLinkClicked,
            $this->eventIdFactory->emailLinkClicked($this->settings->environment(), $hit->getId()),
            EmailEventBuilder::epochMilliseconds($hit->getDateHit()),
            new EventSubject(
                $contact->getId(),
                $this->contactReader->userIdOf($contact),
                $email->getId(),
                $email,
                is_string($trackingHash) ? $this->sendReader->fromTrackingHash($trackingHash) : new SendDetails(),
            ),
            [PropertyKey::LinkUrl->value => $trackedLink->url, PropertyKey::LinkHost->value => $trackedLink->host],
        );
    }

    /**
     * Return the contact, the email and the send of a send record.
     *
     * @param Stat        $sendRecord Send record
     * @param string|null $userId     User id of the contact
     *
     * @return EventSubject|null The subject, null when the record is not saved or has no contact
     */
    private function subjectOf(Stat $sendRecord, ?string $userId): ?EventSubject
    {
        $contact   = $sendRecord->getLead();
        $contactId = null === $contact ? null : $this->records->idOf($contact);
        if (null === $contactId || null === $sendRecord->getId()) {
            return null;
        }

        $email = $sendRecord->getEmail();

        return new EventSubject($contactId, $userId, $email?->getId(), $email, $this->sendReader->fromRecord($sendRecord));
    }
}
