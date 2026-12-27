<?php

declare(strict_types=1);

namespace MauticPlugin\KafkaEmailEventsBundle\Tests\Unit\Database;

use Mautic\EmailBundle\Entity\Email;
use MauticPlugin\KafkaEmailEventsBundle\Tests\Unit\AbstractRecordsTestCase;

final class MauticRecordsTest extends AbstractRecordsTestCase
{
    /**
     * Only the send records in the database come back, as integers.
     *
     * @return void
     */
    public function testFindsWhichSendRecordsAreSaved(): void
    {
        $this->database->saveSendRecord(1);
        $this->database->saveSendRecord(3);

        self::assertSame([1, 3], $this->records()->savedSendRecordIds([1, 2, 3]));
        self::assertSame([], $this->records()->savedSendRecordIds([2]));
    }

    /**
     * A send record is found by its tracking hash, with null for what it does not say.
     *
     * @return void
     */
    public function testReadsASendRecordByItsTrackingHash(): void
    {
        $this->database->saveSendRecord(1, 'hash-1', 'email', 4321, 1224);
        $this->database->saveSendRecord(2, 'hash-2', null, null, null);

        self::assertSame(['id' => 1, 'source' => 'email', 'sourceId' => 4321, 'segmentId' => 1224], $this->records()->sendRecord('hash-1'));
        self::assertSame(['id' => 2, 'source' => null, 'sourceId' => null, 'segmentId' => null], $this->records()->sendRecord('hash-2'));
        self::assertNull($this->records()->sendRecord('hash-3'));
    }

    /**
     * The campaign of a step is read once, a deleted step's too.
     *
     * @return void
     */
    public function testReadsTheCampaignOfAStepOnce(): void
    {
        $this->database->saveCampaignEvent(12, 7);
        $records = $this->records();

        self::assertSame(7, $records->campaignId(12));
        self::assertNull($records->campaignId(13));

        $this->database->connection->executeStatement('DROP TABLE test_campaign_events');

        self::assertSame(7, $records->campaignId(12));
        self::assertNull($records->campaignId(13));
    }

    /**
     * A contact field is read by its alias, null when the contact or the value is missing.
     *
     * @return void
     */
    public function testReadsOneContactField(): void
    {
        $this->database->saveContact(1, '100200300');
        $this->database->saveContact(2, null);

        self::assertSame('100200300', $this->records()->contactFieldValue(1, 'userid'));
        self::assertNull($this->records()->contactFieldValue(2, 'userid'));
        self::assertNull($this->records()->contactFieldValue(3, 'userid'));
    }

    /**
     * A field alias is quoted, so a wrong one is an unknown column and never a piece of SQL.
     *
     * @return void
     */
    public function testQuotesTheFieldAlias(): void
    {
        $this->database->saveContact(1, '100200300');

        self::assertNotSame(1, $this->records()->contactFieldValue(1, '1 --'));
        self::assertNotSame(2, $this->records()->contactFieldValue(1, '1 + 1'));
    }

    /**
     * An open transaction is seen until it ends.
     *
     * @return void
     */
    public function testSeesAnOpenTransaction(): void
    {
        $records = $this->records();

        self::assertFalse($records->isInTransaction());
        $this->database->connection->beginTransaction();
        self::assertTrue($records->isInTransaction());
        $this->database->connection->rollBack();
        self::assertFalse($records->isInTransaction());
    }

    /**
     * The id of an entity is an integer, and null before it is saved.
     *
     * @return void
     */
    public function testReadsTheIdOfAnEntity(): void
    {
        self::assertSame(987654, $this->records()->idOf(self::contact(987654)));
        self::assertNull($this->records()->idOf(new Email()));
    }

    /**
     * An email is found by its id.
     *
     * @return void
     */
    public function testFindsAnEmail(): void
    {
        $this->savedEmails = [4321 => self::email(4321)];

        self::assertSame($this->savedEmails[4321], $this->records()->email(4321));
        self::assertNull($this->records()->email(4322));
    }
}
