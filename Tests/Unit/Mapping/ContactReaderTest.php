<?php

declare(strict_types=1);

namespace MauticPlugin\KafkaEmailEventsBundle\Tests\Unit\Mapping;

use Mautic\LeadBundle\Entity\Lead;
use MauticPlugin\KafkaEmailEventsBundle\DataObject\SendContact;
use MauticPlugin\KafkaEmailEventsBundle\Settings\EventSettings;
use MauticPlugin\KafkaEmailEventsBundle\Settings\MappingSettings;
use MauticPlugin\KafkaEmailEventsBundle\Tests\Unit\AbstractRecordsTestCase;
use PHPUnit\Framework\Attributes\DataProvider;

final class ContactReaderTest extends AbstractRecordsTestCase
{
    /**
     * The first plan field that says yes names the plan, and a missing field means the plan is not known.
     *
     * @param array<string, mixed> $fields       Contact fields the send holds
     * @param string|null          $expectedPlan Plan expected
     *
     * @return void
     */
    #[DataProvider('planFields')]
    public function testPlanIsTheFirstFieldThatSaysYes(array $fields, ?string $expectedPlan): void
    {
        self::assertSame($expectedPlan, $this->contactReader()->sendContact($fields)->plan);
    }

    /**
     * Return contact fields with the plan they give.
     *
     * @return iterable<string, array{array<string, mixed>, string|null}> Fields and plan by case
     */
    public static function planFields(): iterable
    {
        yield 'paid' => [['has_paid' => 1, 'is_free' => 0], 'paid'];
        yield 'free' => [['has_paid' => 0, 'is_free' => 1], 'free'];
        yield 'both' => [['has_paid' => '1', 'is_free' => '1'], 'paid'];
        yield 'neither' => [['has_paid' => '0', 'is_free' => null], 'none'];
        yield 'empty values' => [['has_paid' => '', 'is_free' => ''], 'none'];
        yield 'booleans' => [['has_paid' => false, 'is_free' => true], 'free'];
        yield 'first field missing' => [['is_free' => 1], null];
        yield 'second field missing' => [['has_paid' => 0], null];
        yield 'second field missing, first says yes' => [['has_paid' => 1], 'paid'];
        yield 'no fields' => [[], null];
    }

    /**
     * Without plan fields in the settings the plan is not known.
     *
     * @return void
     */
    public function testPlanIsUnknownWithoutPlanFields(): void
    {
        self::assertNull($this->contactReader([MappingSettings::PLAN_FIELDS => []])->sendContact(['has_paid' => 1, 'is_free' => 1])->plan);
    }

    /**
     * A plan named with a number is still text, although PHP turns such a name into a number.
     *
     * @return void
     */
    public function testAPlanNamedWithANumberIsText(): void
    {
        self::assertSame('2', $this->contactReader([MappingSettings::PLAN_FIELDS => ['1' => 'has_paid', '2' => 'is_free']])->sendContact(['has_paid' => 0, 'is_free' => 1])->plan);
    }

    /**
     * An empty user id and 0 mean the contact has no user.
     *
     * @param mixed       $fieldValue     Value of the user id field
     * @param string|null $expectedUserId User id expected
     *
     * @return void
     */
    #[DataProvider('userIdValues')]
    public function testUserIdIsTextOrNull(mixed $fieldValue, ?string $expectedUserId): void
    {
        self::assertSame($expectedUserId, $this->contactReader()->sendContact(['userid' => $fieldValue])->userId);
    }

    /**
     * Return values of a user id field with the user id each one gives.
     *
     * @return iterable<string, array{mixed, string|null}> Value and user id by case
     */
    public static function userIdValues(): iterable
    {
        yield 'text' => ['100200300', '100200300'];
        yield 'text with spaces' => [' 100200300 ', '100200300'];
        yield 'integer' => [100200300, '100200300'];
        yield 'number field' => [100200300.0, '100200300'];
        yield 'large number field' => [1.0e16, '10000000000000000'];
        yield 'zero' => [0, null];
        yield 'zero in a number field' => [0.0, null];
        yield 'zero as text' => ['0', null];
        yield 'empty' => ['', null];
        yield 'nothing' => [null, null];
        yield 'list' => [['100200300'], null];
    }

    /**
     * A send holds its contact as an array or as an entity, and both give the same.
     *
     * @return void
     */
    public function testReadsASendsContactFromAnArrayOrAnEntity(): void
    {
        $expectedContact = new SendContact('100200300', 'free');

        self::assertEquals($expectedContact, $this->contactReader()->sendContact(['id' => 1, 'email' => 'ana@example.com', 'userid' => '100200300', 'has_paid' => 0, 'is_free' => 1]));
        self::assertEquals($expectedContact, $this->contactReader()->sendContact(self::contact()));
        self::assertEquals(new SendContact(), $this->contactReader()->sendContact(null));
        self::assertEquals(new SendContact(), $this->contactReader()->sendContact([]));
    }

    /**
     * The user id of a contact comes from its fields in memory, and from the database only when they are not there.
     *
     * @return void
     */
    public function testReadsTheUserIdFromMemoryFirst(): void
    {
        $this->database->saveContact(1, 'from-database');
        $contactWithoutFields = new Lead();
        $contactWithoutFields->setId(1);

        self::assertSame('from-memory', $this->contactReader()->userIdOf(self::contact(1, 'from-memory')));
        self::assertNull($this->contactReader()->userIdOf(self::contact(1, null)));
        self::assertSame('from-database', $this->contactReader()->userIdOf($contactWithoutFields));
    }

    /**
     * Without a user id field in the settings nothing is read, not even from the database.
     *
     * @return void
     */
    public function testReadsNoUserIdWithoutAField(): void
    {
        $contactWithoutFields = new Lead();
        $contactWithoutFields->setId(1);
        $this->database->connection->executeStatement('DROP TABLE test_leads');

        self::assertNull($this->contactReader([EventSettings::USER_ID_FIELD => ''])->userIdOf($contactWithoutFields));
        self::assertNull($this->contactReader([EventSettings::USER_ID_FIELD => ''])->userIdOf(self::contact()));
        self::assertNull($this->contactReader([EventSettings::USER_ID_FIELD => ''])->sendContact(['userid' => '1'])->userId);
    }
}
