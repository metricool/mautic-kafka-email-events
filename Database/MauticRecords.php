<?php

declare(strict_types=1);

namespace MauticPlugin\KafkaEmailEventsBundle\Database;

use Doctrine\DBAL\ArrayParameterType;
use Doctrine\ORM\EntityManagerInterface;
use Mautic\CampaignBundle\Entity\Event as CampaignEvent;
use Mautic\EmailBundle\Entity\Email;
use Mautic\EmailBundle\Entity\Stat;
use Mautic\LeadBundle\Entity\Lead;

final class MauticRecords
{
    /**
     * Campaign ids already read, by campaign step id.
     *
     * @var array<int, int|null>
     */
    private array $campaignIds = [];

    /**
     * Read the few values an event needs that Mautic does not hold in memory, each by an indexed column.
     *
     * @param EntityManagerInterface $entityManager Mautic's entity manager
     */
    public function __construct(private readonly EntityManagerInterface $entityManager)
    {
    }

    /**
     * Whether a database transaction is open, so records saved in it can still be taken back.
     *
     * @return bool True inside a transaction
     */
    public function isInTransaction(): bool
    {
        return $this->entityManager->getConnection()->isTransactionActive();
    }

    /**
     * Return the id of an entity without loading it, since a send refers to its contact without reading it.
     *
     * @param object $entity Mautic entity
     *
     * @return int|null The id, null when the entity has none
     */
    public function idOf(object $entity): ?int
    {
        return self::intOrNull($this->entityManager->getUnitOfWork()->getSingleIdentifierValue($entity));
    }

    /**
     * Return an email.
     *
     * @param int $emailId Email id
     *
     * @return Email|null The email, null when it was deleted
     */
    public function email(int $emailId): ?Email
    {
        return $this->entityManager->find(Email::class, $emailId);
    }

    /**
     * Return which send records are in the database.
     *
     * @param list<int> $recordIds Send record ids to look for
     *
     * @return list<int> The ids found
     */
    public function savedSendRecordIds(array $recordIds): array
    {
        $savedIds = $this->entityManager->getConnection()->fetchFirstColumn(
            sprintf('SELECT id FROM %s WHERE id IN (?)', $this->tableOf(Stat::class)),
            [$recordIds],
            [ArrayParameterType::INTEGER],
        );

        return array_map(intval(...), array_values(array_filter($savedIds, is_numeric(...))));
    }

    /**
     * Return what a send record says about its send.
     *
     * @param string $trackingHash Tracking hash of the send
     *
     * @return array{id: int|null, source: string|null, sourceId: int|null, segmentId: int|null}|null The values, null when there is no such record
     */
    public function sendRecord(string $trackingHash): ?array
    {
        $row = $this->entityManager->getConnection()->fetchAssociative(
            sprintf('SELECT id, source, source_id, list_id FROM %s WHERE tracking_hash = ?', $this->tableOf(Stat::class)),
            [$trackingHash],
        );
        if (false === $row) {
            return null;
        }

        return [
            'id'        => self::intOrNull($row['id']),
            'source'    => is_string($row['source']) ? $row['source'] : null,
            'sourceId'  => self::intOrNull($row['source_id']),
            'segmentId' => self::intOrNull($row['list_id']),
        ];
    }

    /**
     * Return the campaign a campaign step belongs to. It never changes, so it is read once.
     *
     * @param int $campaignEventId Campaign step id
     *
     * @return int|null Campaign id, null when the step was deleted
     */
    public function campaignId(int $campaignEventId): ?int
    {
        if (!array_key_exists($campaignEventId, $this->campaignIds)) {
            $this->campaignIds[$campaignEventId] = self::intOrNull($this->entityManager->getConnection()->fetchOne(
                sprintf('SELECT campaign_id FROM %s WHERE id = ?', $this->tableOf(CampaignEvent::class)),
                [$campaignEventId],
            ));
        }

        return $this->campaignIds[$campaignEventId];
    }

    /**
     * Return the value of one contact field.
     *
     * @param int    $contactId  Contact id
     * @param string $fieldAlias Field alias, which is also its column
     *
     * @return mixed The value, null when the contact or the value is missing
     */
    public function contactFieldValue(int $contactId, string $fieldAlias): mixed
    {
        $connection = $this->entityManager->getConnection();
        $value      = $connection->fetchOne(
            sprintf('SELECT %s FROM %s WHERE id = ?', $connection->quoteIdentifier($fieldAlias), $this->tableOf(Lead::class)),
            [$contactId],
        );

        return false === $value ? null : $value;
    }

    /**
     * Return the table of an entity, with the prefix of this Mautic.
     *
     * @param class-string $entityClass Entity class
     *
     * @return string Table name
     */
    private function tableOf(string $entityClass): string
    {
        return $this->entityManager->getClassMetadata($entityClass)->getTableName();
    }

    /**
     * Return a database value as an integer.
     *
     * @param mixed $value Database value
     *
     * @return int|null The integer, null when the value is not a number
     */
    private static function intOrNull(mixed $value): ?int
    {
        return is_numeric($value) ? (int) $value : null;
    }
}
