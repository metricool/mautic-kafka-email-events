<?php

declare(strict_types=1);

namespace MauticPlugin\KafkaEmailEventsBundle\Mapping;

use Mautic\EmailBundle\Entity\Stat;
use MauticPlugin\KafkaEmailEventsBundle\Database\MauticRecords;
use MauticPlugin\KafkaEmailEventsBundle\DataObject\SendDetails;
use MauticPlugin\KafkaEmailEventsBundle\Event\SendType;

final class SendDetailsReader
{
    /**
     * Read what sent an email: a segment, a campaign, the API or a form.
     *
     * @param MauticRecords $records Mautic's records
     */
    public function __construct(private readonly MauticRecords $records)
    {
    }

    /**
     * Return the details of a send whose record is in memory.
     *
     * @param Stat $sendRecord Send record
     *
     * @return SendDetails The details
     */
    public function fromRecord(Stat $sendRecord): SendDetails
    {
        $segment = $sendRecord->getList();

        return $this->details(
            (int) $sendRecord->getId(),
            $sendRecord->getSource(),
            $sendRecord->getSourceId(),
            null === $segment ? null : $this->records->idOf($segment),
        );
    }

    /**
     * Return the details of the send with a tracking hash.
     *
     * @param string $trackingHash Tracking hash of the send
     *
     * @return SendDetails The details, all unknown when the send record is gone
     */
    public function fromTrackingHash(string $trackingHash): SendDetails
    {
        $sendRecord = $this->records->sendRecord($trackingHash);
        if (null === $sendRecord) {
            return new SendDetails();
        }

        return $this->details($sendRecord['id'], $sendRecord['source'], $sendRecord['sourceId'], $sendRecord['segmentId']);
    }

    /**
     * Return the details of a send from the values of its record.
     *
     * @param int|null    $recordId  Send record id
     * @param string|null $source    Source of the send
     * @param int|null    $sourceId  Id of the source, the campaign step for a campaign
     * @param int|null    $segmentId Segment id
     *
     * @return SendDetails The details
     */
    private function details(?int $recordId, ?string $source, ?int $sourceId, ?int $segmentId): SendDetails
    {
        $type            = SendType::fromSource($source, null !== $segmentId);
        $campaignEventId = SendType::Campaign === $type ? $sourceId : null;

        return new SendDetails(
            $recordId,
            $type,
            $segmentId,
            null === $campaignEventId ? null : $this->records->campaignId($campaignEventId),
            $campaignEventId,
        );
    }
}
