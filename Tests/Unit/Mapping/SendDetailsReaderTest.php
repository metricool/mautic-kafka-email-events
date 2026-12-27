<?php

declare(strict_types=1);

namespace MauticPlugin\KafkaEmailEventsBundle\Tests\Unit\Mapping;

use MauticPlugin\KafkaEmailEventsBundle\DataObject\SendDetails;
use MauticPlugin\KafkaEmailEventsBundle\Event\SendType;
use MauticPlugin\KafkaEmailEventsBundle\Mapping\SendDetailsReader;
use MauticPlugin\KafkaEmailEventsBundle\Tests\Unit\AbstractRecordsTestCase;

final class SendDetailsReaderTest extends AbstractRecordsTestCase
{
    /**
     * A segment send names its segment and no campaign.
     *
     * @return void
     */
    public function testReadsASegmentSend(): void
    {
        $this->database->saveSendRecord(55500001, 'hash-55500001', 'email', 4321, 1224);
        $expectedDetails = new SendDetails(55500001, SendType::Segment, 1224);
        $reader          = new SendDetailsReader($this->records());

        self::assertEquals($expectedDetails, $reader->fromRecord(self::sendRecord()));
        self::assertEquals($expectedDetails, $reader->fromTrackingHash('hash-55500001'));
    }

    /**
     * A campaign send names its step and the step's campaign.
     *
     * @return void
     */
    public function testReadsACampaignSend(): void
    {
        $this->database->saveCampaignEvent(12, 7);
        $this->database->saveSendRecord(55500001, 'hash-55500001', 'campaign.event', 12, null);
        $sendRecord = self::sendRecord();
        $sendRecord->setSource('campaign.event');
        $sendRecord->setSourceId(12);
        $sendRecord->setList(null);
        $expectedDetails = new SendDetails(55500001, SendType::Campaign, null, 7, 12);
        $reader          = new SendDetailsReader($this->records());

        self::assertEquals($expectedDetails, $reader->fromRecord($sendRecord));
        self::assertEquals($expectedDetails, $reader->fromTrackingHash('hash-55500001'));
    }

    /**
     * The source id of any other send is no campaign step.
     *
     * @return void
     */
    public function testReadsNoCampaignFromAnotherSend(): void
    {
        $this->database->saveCampaignEvent(12, 7);
        $this->database->saveSendRecord(1, 'hash-1', 'form', 12, null);

        self::assertEquals(new SendDetails(1, SendType::Form), (new SendDetailsReader($this->records()))->fromTrackingHash('hash-1'));
    }

    /**
     * Nothing is known about a send whose record was deleted.
     *
     * @return void
     */
    public function testKnowsNothingWithoutARecord(): void
    {
        self::assertEquals(new SendDetails(), (new SendDetailsReader($this->records()))->fromTrackingHash('hash-1'));
    }
}
