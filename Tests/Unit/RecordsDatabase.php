<?php

declare(strict_types=1);

namespace MauticPlugin\KafkaEmailEventsBundle\Tests\Unit;

use Doctrine\DBAL\Connection;
use Doctrine\DBAL\DriverManager;
use Mautic\CampaignBundle\Entity\Event as CampaignEvent;
use Mautic\EmailBundle\Entity\Stat;
use Mautic\LeadBundle\Entity\Lead;

final class RecordsDatabase
{
    public const TABLES = [
        Stat::class          => 'test_email_stats',
        Lead::class          => 'test_leads',
        CampaignEvent::class => 'test_campaign_events',
    ];

    public readonly Connection $connection;

    /**
     * A database in memory with the tables and columns the plugin reads.
     */
    public function __construct()
    {
        $this->connection = DriverManager::getConnection(['driver' => 'pdo_sqlite', 'memory' => true]);
        $this->connection->executeStatement('CREATE TABLE test_email_stats (id INTEGER PRIMARY KEY, tracking_hash TEXT, source TEXT, source_id INTEGER, list_id INTEGER)');
        $this->connection->executeStatement('CREATE TABLE test_leads (id INTEGER PRIMARY KEY, userid TEXT)');
        $this->connection->executeStatement('CREATE TABLE test_campaign_events (id INTEGER PRIMARY KEY, campaign_id INTEGER)');
    }

    /**
     * Save a send record.
     *
     * @param int         $recordId     Send record id
     * @param string      $trackingHash Tracking hash
     * @param string|null $source       Source of the send
     * @param int|null    $sourceId     Id of the source
     * @param int|null    $segmentId    Segment id
     *
     * @return void
     */
    public function saveSendRecord(int $recordId, string $trackingHash = 'hash', ?string $source = 'email', ?int $sourceId = 4321, ?int $segmentId = 1224): void
    {
        $this->connection->insert('test_email_stats', ['id' => $recordId, 'tracking_hash' => $trackingHash, 'source' => $source, 'source_id' => $sourceId, 'list_id' => $segmentId]);
    }

    /**
     * Save a contact with a user id.
     *
     * @param int         $contactId Contact id
     * @param string|null $userId    Value of the user id field
     *
     * @return void
     */
    public function saveContact(int $contactId, ?string $userId): void
    {
        $this->connection->insert('test_leads', ['id' => $contactId, 'userid' => $userId]);
    }

    /**
     * Save a campaign step.
     *
     * @param int $campaignEventId Campaign step id
     * @param int $campaignId      Campaign id
     *
     * @return void
     */
    public function saveCampaignEvent(int $campaignEventId, int $campaignId): void
    {
        $this->connection->insert('test_campaign_events', ['id' => $campaignEventId, 'campaign_id' => $campaignId]);
    }
}
