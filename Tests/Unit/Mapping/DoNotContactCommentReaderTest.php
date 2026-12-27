<?php

declare(strict_types=1);

namespace MauticPlugin\KafkaEmailEventsBundle\Tests\Unit\Mapping;

use Mautic\LeadBundle\Entity\DoNotContact;
use MauticPlugin\KafkaEmailEventsBundle\DataObject\ContactChange;
use MauticPlugin\KafkaEmailEventsBundle\Event\EventName;
use MauticPlugin\KafkaEmailEventsBundle\Mapping\DoNotContactCommentReader;
use MauticPlugin\KafkaEmailEventsBundle\Settings\MappingSettings;
use MauticPlugin\KafkaEmailEventsBundle\Tests\Unit\AbstractRecordsTestCase;
use MauticPlugin\KafkaEmailEventsBundle\Tests\Unit\TranslatorStub;
use PHPUnit\Framework\Attributes\DataProvider;

final class DoNotContactCommentReaderTest extends AbstractRecordsTestCase
{
    /**
     * Every bounce is told apart, and only the status code is taken from the server's answer.
     *
     * @param string      $comment         Comment of the entry
     * @param string      $expectedType    Bounce type expected
     * @param string|null $expectedSubtype Subtype expected
     * @param string|null $expectedStatus  Status code expected
     *
     * @return void
     */
    #[DataProvider('bounceComments')]
    public function testReadsABounce(string $comment, string $expectedType, ?string $expectedSubtype, ?string $expectedStatus): void
    {
        self::assertEquals(
            new ContactChange(EventName::EmailBounced, ['bounceType' => $expectedType, 'bounceSubtype' => $expectedSubtype, 'smtpStatus' => $expectedStatus]),
            $this->reader()->contactChange(DoNotContact::BOUNCED, $comment),
        );
    }

    /**
     * Return bounce comments with what each one tells.
     *
     * @return iterable<string, array{string, string, string|null, string|null}> Comment, type, subtype and status by case
     */
    public static function bounceComments(): iterable
    {
        yield 'hard' => ['HARD: AWS: NoEmail: smtp; 550 5.1.1 <ana@example.com> user unknown', 'hard', 'NoEmail', '5.1.1'];
        yield 'hard, no answer' => ['HARD: AWS: OnAccountSuppressionList: unknown', 'hard', 'OnAccountSuppressionList', null];
        yield 'hard, answer on two lines' => ["HARD: AWS: General: smtp; 550\n5.7.26 rejected", 'hard', 'General', '5.7.26'];
        yield 'hard, address in the answer' => ['HARD: AWS: General: smtp; 550 rejected from 5.22.100.4', 'hard', 'General', null];
        yield 'hard, address before the code' => ['HARD: AWS: General: 54.5.1.1 said 550 5.7.1.', 'hard', 'General', '5.7.1'];
        yield 'undetermined' => ['OTHER: AWS: Undetermined: unknown', 'undetermined', 'Undetermined', null];
        yield 'hard from another sender' => ['HARD: 5.1.1 user unknown', 'hard', null, '5.1.1'];
        yield 'bad address' => ['Incorrectly formatted email address', 'invalid_address', null, null];
        yield 'bad address in the language in use' => ['Dirección mal escrita', 'invalid_address', null, null];
        yield 'anything else' => ['Mailbox is full 5.2.2', 'undetermined', null, null];
        yield 'type in the middle' => ['Not HARD: 5.1.1', 'undetermined', null, null];
        yield 'no comment' => ['', 'undetermined', null, null];
    }

    /**
     * A spam complaint names its type when the sender told it.
     *
     * @param string      $comment      Comment of the entry
     * @param string|null $expectedType Complaint type expected
     *
     * @return void
     */
    #[DataProvider('complaintComments')]
    public function testReadsAComplaint(string $comment, ?string $expectedType): void
    {
        self::assertEquals(new ContactChange(EventName::EmailMarkedAsSpam, ['complaintType' => $expectedType]), $this->reader()->contactChange(DoNotContact::UNSUBSCRIBED, $comment));
    }

    /**
     * Return complaint comments with the type each one names.
     *
     * @return iterable<string, array{string, string|null}> Comment and type by case
     */
    public static function complaintComments(): iterable
    {
        foreach (['abuse', 'auth-failure', 'fraud', 'not-spam', 'other', 'virus', 'unknown'] as $complaintType) {
            yield $complaintType => [$complaintType, $complaintType];
        }

        yield 'read from the inbox' => ['Marked as spam', null];
    }

    /**
     * Only a person who unsubscribes from an email counts, by Mautic's link, the mail app's button or a page named in the settings.
     *
     * @param string      $comment        Comment of the entry
     * @param string      $expectedSource Source expected
     * @param string|null $expectedReason Reason expected
     *
     * @return void
     */
    #[DataProvider('unsubscribeComments')]
    public function testReadsAnUnsubscribe(string $comment, string $expectedSource, ?string $expectedReason): void
    {
        self::assertEquals(
            new ContactChange(EventName::EmailUnsubscribed, ['unsubscribeSource' => $expectedSource, 'unsubscribeReason' => $expectedReason]),
            $this->reader()->contactChange(DoNotContact::UNSUBSCRIBED, $comment),
        );
    }

    /**
     * Return unsubscribe comments with the source and the reason of each one.
     *
     * @return iterable<string, array{string, string, string|null}> Comment, source and reason by case
     */
    public static function unsubscribeComments(): iterable
    {
        yield 'link' => ['User unsubscribed.', 'mautic_link', null];
        yield 'link in the language in use' => ['Usuario dado de baja.', 'mautic_link', null];
        yield 'mail to the unsubscribe address' => ['Contact unsubscribed via email', 'mautic_link', null];
        yield 'page without a reason' => ['page:saved', 'preference_center', null];
        yield 'page with a known reason' => ['page:saved Too many emails', 'preference_center', 'too_many_emails'];
        yield 'page with a new reason' => ['page:saved Ana wrote this', 'preference_center', 'other'];
    }

    /**
     * A comment and a reason that are numbers are read like any other text, although PHP turns such names in the settings into numbers.
     *
     * @return void
     */
    public function testReadsCommentsAndReasonsThatAreNumbers(): void
    {
        $reader = $this->reader([MappingSettings::UNSUBSCRIBE_SOURCES => ['2026' => 'preference_center'], MappingSettings::UNSUBSCRIBE_REASONS => ['3' => 'too_many_emails']]);

        self::assertEquals(
            new ContactChange(EventName::EmailUnsubscribed, ['unsubscribeSource' => 'preference_center', 'unsubscribeReason' => null]),
            $reader->contactChange(DoNotContact::UNSUBSCRIBED, '2026'),
        );
        self::assertEquals(
            new ContactChange(EventName::EmailUnsubscribed, ['unsubscribeSource' => 'preference_center', 'unsubscribeReason' => 'too_many_emails']),
            $reader->contactChange(DoNotContact::UNSUBSCRIBED, '2026 3'),
        );
    }

    /**
     * An entry nobody asked for from an email gives nothing: a form without the consent box, an import, a rule, a colleague, the API, and a contact who can be emailed again.
     *
     * @param int    $reason  Reason of the entry
     * @param string $comment Comment of the entry
     *
     * @return void
     */
    #[DataProvider('commentsOfNoPerson')]
    public function testReadsNothingElse(int $reason, string $comment): void
    {
        self::assertNull($this->reader()->contactChange($reason, $comment));
    }

    /**
     * Return entries that are no act of a person on an email.
     *
     * @return iterable<string, array{int, string}> Reason and comment by case
     */
    public static function commentsOfNoPerson(): iterable
    {
        yield 'by hand' => [DoNotContact::MANUAL, 'User unsubscribed.'];
        yield 'by hand, with a page comment' => [DoNotContact::MANUAL, 'page:saved'];
        yield 'contactable again' => [DoNotContact::IS_CONTACTABLE, 'User unsubscribed.'];
        yield 'another rule' => [DoNotContact::UNSUBSCRIBED, 'page:all-off'];
        yield 'longer word' => [DoNotContact::UNSUBSCRIBED, 'page:saved-by-import'];
        yield 'complaint type in a sentence' => [DoNotContact::UNSUBSCRIBED, 'other list'];
        yield 'no comment' => [DoNotContact::UNSUBSCRIBED, ''];
    }

    /**
     * Without settings a page of another plugin is no unsubscribe.
     *
     * @return void
     */
    public function testKnowsNoPageWithoutSettings(): void
    {
        self::assertNull($this->reader([MappingSettings::UNSUBSCRIBE_SOURCES => []])->contactChange(DoNotContact::UNSUBSCRIBED, 'page:saved'));
    }

    /**
     * Return the reader with the test's settings and texts.
     *
     * @param array<string, mixed> $settings Settings to change
     *
     * @return DoNotContactCommentReader The reader
     */
    private function reader(array $settings = []): DoNotContactCommentReader
    {
        return new DoNotContactCommentReader(new TranslatorStub(), new MappingSettings($this->parameters($settings + self::SETTINGS)));
    }
}
