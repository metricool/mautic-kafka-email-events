<?php

declare(strict_types=1);

namespace MauticPlugin\KafkaEmailEventsBundle\DataObject;

use MauticPlugin\KafkaEmailEventsBundle\Event\SendType;

final class SendDetails
{
    /**
     * What Mautic knows about the send an event belongs to. Every value is null when it is not known.
     *
     * @param int|null      $recordId        Id of the send record
     * @param SendType|null $type            What sent the email
     * @param int|null      $segmentId       Segment the email went to
     * @param int|null      $campaignId      Campaign that sent it
     * @param int|null      $campaignEventId Campaign step that sent it
     */
    public function __construct(
        public readonly ?int $recordId = null,
        public readonly ?SendType $type = null,
        public readonly ?int $segmentId = null,
        public readonly ?int $campaignId = null,
        public readonly ?int $campaignEventId = null,
    ) {
    }
}
