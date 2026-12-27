<?php

declare(strict_types=1);

namespace MauticPlugin\KafkaEmailEventsBundle\Tests\Unit;

use Doctrine\ORM\EntityManagerInterface;
use Doctrine\ORM\Mapping\ClassMetadata;
use Doctrine\ORM\UnitOfWork;
use Mautic\CategoryBundle\Entity\Category;
use Mautic\EmailBundle\Entity\Email;
use Mautic\EmailBundle\Entity\Stat;
use Mautic\LeadBundle\Entity\Lead;
use Mautic\LeadBundle\Entity\LeadList;
use MauticPlugin\KafkaEmailEventsBundle\Database\MauticRecords;
use MauticPlugin\KafkaEmailEventsBundle\Mapping\ContactReader;
use MauticPlugin\KafkaEmailEventsBundle\Settings\EventSettings;
use MauticPlugin\KafkaEmailEventsBundle\Settings\MappingSettings;

abstract class AbstractRecordsTestCase extends AbstractParametersTestCase
{
    protected const SETTINGS = [
        EventSettings::ENABLED               => true,
        EventSettings::ENVIRONMENT           => 'lab',
        EventSettings::USER_ID_FIELD         => 'userid',
        MappingSettings::PLAN_FIELDS         => ['paid' => 'has_paid', 'free' => 'is_free'],
        MappingSettings::UNSUBSCRIBE_SOURCES => ['page:saved' => 'preference_center'],
        MappingSettings::UNSUBSCRIBE_REASONS => ['Too many emails' => 'too_many_emails'],
    ];

    protected RecordsDatabase $database;

    /**
     * Emails the entity manager finds, by id.
     *
     * @var array<int, Email>
     */
    protected array $savedEmails = [];

    /**
     * Start every test with an empty database.
     *
     * @return void
     */
    protected function setUp(): void
    {
        $this->database    = new RecordsDatabase();
        $this->savedEmails = [];
    }

    /**
     * Return the plugin's reader on the test's database.
     *
     * @return MauticRecords The reader
     */
    protected function records(): MauticRecords
    {
        $unitOfWork = $this->createStub(UnitOfWork::class);
        $unitOfWork->method('getSingleIdentifierValue')->willReturnCallback(static fn (Email|Lead|LeadList $entity): mixed => $entity->getId());

        $entityManager = $this->createStub(EntityManagerInterface::class);
        $entityManager->method('getConnection')->willReturn($this->database->connection);
        $entityManager->method('getUnitOfWork')->willReturn($unitOfWork);
        $entityManager->method('find')->willReturnCallback(fn (string $entityClass, int $id): ?Email => Email::class === $entityClass ? $this->savedEmails[$id] ?? null : null);
        $entityManager->method('getClassMetadata')->willReturnCallback(static function (string $entityClass): ClassMetadata {
            self::assertTrue(class_exists($entityClass));
            $metadata = new ClassMetadata($entityClass);
            $metadata->setPrimaryTable(['name' => RecordsDatabase::TABLES[$entityClass] ?? '']);

            return $metadata;
        });

        return new MauticRecords($entityManager);
    }

    /**
     * Return a contact reader with the test's settings.
     *
     * @param array<string, mixed> $settings Settings to change
     *
     * @return ContactReader The reader
     */
    protected function contactReader(array $settings = []): ContactReader
    {
        $parameters = $this->parameters($settings + self::SETTINGS);

        return new ContactReader(new EventSettings($parameters), new MappingSettings($parameters), $this->records());
    }

    /**
     * Return an email with a category.
     *
     * @param int $emailId Email id
     *
     * @return Email The email
     */
    protected static function email(int $emailId = 4321): Email
    {
        $category = new Category();
        $category->setAlias('new-features');

        $email = new Email();
        $email->setId($emailId);
        $email->setName('DEC-1 FREE-ES');
        $email->setSubject('Hello {contactfield=firstname}');
        $email->setLanguage('es');
        $email->setCategory($category);

        return $email;
    }

    /**
     * Return a contact whose fields are in memory, with fake personal data that must never leave Mautic.
     *
     * @param int         $contactId Contact id
     * @param string|null $userId    Value of the user id field
     *
     * @return Lead The contact
     */
    protected static function contact(int $contactId = 987654, ?string $userId = '100200300'): Lead
    {
        $contact = new Lead();
        $contact->setId($contactId);
        $contact->setFields(['core' => [
            'email'     => ['alias' => 'email', 'type' => 'email', 'value' => 'ana@example.com'],
            'firstname' => ['alias' => 'firstname', 'type' => 'text', 'value' => 'Ana'],
            'userid'    => ['alias' => 'userid', 'type' => 'text', 'value' => $userId],
            'has_paid'  => ['alias' => 'has_paid', 'type' => 'boolean', 'value' => 0],
            'is_free'   => ['alias' => 'is_free', 'type' => 'boolean', 'value' => 1],
        ]]);

        return $contact;
    }

    /**
     * Return the record of a segment send that was just saved.
     *
     * @param int       $recordId Send record id
     * @param Lead|null $contact  Contact, null when it was deleted
     *
     * @return Stat The send record
     */
    protected static function sendRecord(int $recordId = 55500001, ?Lead $contact = null): Stat
    {
        $segment = new LeadList();
        $segment->setId(1224);

        $sendRecord = new Stat();
        (new \ReflectionProperty(Stat::class, 'id'))->setValue($sendRecord, (string) $recordId);
        $sendRecord->setEmail(self::email());
        $sendRecord->setEmailAddress('ana@example.com');
        $sendRecord->setLead($contact);
        $sendRecord->setList($segment);
        $sendRecord->setSource('email');
        $sendRecord->setSourceId(4321);
        $sendRecord->setTrackingHash('hash-'.$recordId);
        $sendRecord->setDateSent(new \DateTime('2026-12-01 09:00:03.654', new \DateTimeZone('UTC')));

        return $sendRecord;
    }
}
