<?php

declare(strict_types=1);

namespace MauticPlugin\KafkaEmailEventsBundle\Tests\Functional;

use Mautic\CategoryBundle\Entity\Category;
use Mautic\CoreBundle\Test\MauticMysqlTestCase;
use Mautic\EmailBundle\Entity\Email;
use Mautic\EmailBundle\Model\TransportCallback;
use Mautic\LeadBundle\Entity\DoNotContact;
use Mautic\LeadBundle\Entity\Lead;
use Mautic\LeadBundle\Entity\LeadList;
use Mautic\LeadBundle\Entity\ListLead;
use Mautic\LeadBundle\Model\DoNotContact as DoNotContactModel;
use Mautic\LeadBundle\Model\LeadModel;
use MauticPlugin\KafkaEmailEventsBundle\Event\EmailEvent;
use MauticPlugin\KafkaEmailEventsBundle\EventListener\BufferFlushSubscriber;
use MauticPlugin\KafkaEmailEventsBundle\Message\EmailEventBatch;
use MauticPlugin\KafkaEmailEventsBundle\Settings\EventSettings;
use MauticPlugin\KafkaEmailEventsBundle\Settings\MappingSettings;
use PHPUnit\Framework\Attributes\Group;
use Symfony\Component\HttpFoundation\Request;
use Symfony\Component\Messenger\Transport\InMemory\InMemoryTransport;
use Symfony\Component\Mime\Email as MimeEmail;

#[Group('functional')]
final class EmailActivityTest extends MauticMysqlTestCase
{
    private const FAILING_SEND_TEST = 'testAFailedSendGivesNoEvent';

    private const BROWSER = ['HTTP_USER_AGENT' => 'Mozilla/5.0 (X11; Linux x86_64; rv:140.0) Gecko/20100101 Firefox/140.0'];

    protected $useCleanupRollback = false;

    private Email $email;

    private LeadList $segment;

    /**
     * Start Mautic with the plugin on, a queue in memory, and three of Mautic's own text fields as the user id and the two plans.
     *
     * @return void
     */
    protected function setUp(): void
    {
        $this->configParams[EventSettings::ENABLED]               = true;
        $this->configParams[EventSettings::ENVIRONMENT]           = 'lab';
        $this->configParams[EventSettings::USER_ID_FIELD]         = 'fax';
        $this->configParams[MappingSettings::PLAN_FIELDS]         = ['paid' => 'address1', 'free' => 'address2'];
        $this->configParams[MappingSettings::UNSUBSCRIBE_SOURCES] = ['page:saved' => 'preference_center'];
        $this->configParams['messenger_dsn_email_events']         = 'in-memory://';
        if (self::FAILING_SEND_TEST === $this->name()) {
            $this->configParams['messenger_dsn_email'] = 'sync://';
            $this->configParams['mailer_dsn']          = 'smtp://127.0.0.1:1';
        }

        parent::setUp();
        $this->client->restart();
    }

    /**
     * A segment send gives one event for each of Mautic's send records, with the plan of each contact, all in one queue message.
     *
     * @return void
     */
    public function testASendGivesOneEventForEachSendRecord(): void
    {
        $contactIds = $this->sendToContacts(['paid' => ['fax' => '101', 'address1' => '1'], 'free' => ['fax' => '102', 'address2' => '1'], 'none' => []]);
        $batches    = $this->takeBatches();

        self::assertCount(1, $batches);
        $events = $this->eventsByContact($batches);
        self::assertSame([$contactIds['paid'], $contactIds['free'], $contactIds['none']], array_keys($events));
        self::assertSame(['101', '102', null], array_column($events, 'userId'));
        self::assertSame(['paid', 'free', 'none'], array_map(static fn (EmailEvent $event): mixed => $event->properties['plan'], array_values($events)));

        $sendRecords = $this->sendRecordsByContact();
        self::assertSame(array_keys($events), array_keys($sendRecords));
        foreach ($sendRecords as $contactId => $sendRecord) {
            $event = $events[$contactId];
            self::assertSame('email_sent', $event->eventName);
            self::assertSame($sendRecord['sentAt'] * 1000, $event->eventTime);
            self::assertSame([
                'source'          => 'mautic',
                'environment'     => 'lab',
                'contractVersion' => 1,
                'mauticContactId' => $contactId,
                'emailId'         => $sendRecord['emailId'],
                'emailName'       => 'December news',
                'emailLanguage'   => 'es',
                'emailCategory'   => 'news',
                'sendType'        => 'segment',
                'segmentId'       => $sendRecord['segmentId'],
                'campaignId'      => null,
                'campaignEventId' => null,
                'statId'          => $sendRecord['id'],
            ], array_diff_key($event->properties, ['plan' => true]));
        }
    }

    /**
     * Mautic saves the record of a send first and deletes it when the mail server does not answer, and then there is no event.
     *
     * @return void
     */
    public function testAFailedSendGivesNoEvent(): void
    {
        $this->sendToContacts(['one' => [], 'two' => []]);

        self::assertSame(0, $this->countRows('email_stats'));
        self::assertSame([], $this->takeBatches());
    }

    /**
     * An open and a click by the links of the email give one event each, with the user id and the send they belong to. The click is no second open.
     *
     * @return void
     */
    public function testOpensAndClicksBelongToTheirSend(): void
    {
        $contactId = $this->sendToContacts(['ana' => ['fax' => '101']])['ana'];
        $this->takeBatches();
        $body       = $this->lastMessageBody();
        $sendRecord = $this->sendRecordsByContact()[$contactId];

        $this->client->request(Request::METHOD_GET, '/email/'.$sendRecord['trackingHash'].'.gif', [], [], self::BROWSER);
        $openEvent = $this->eventsByContact($this->takeBatches())[$contactId];

        self::assertSame(1, preg_match('~https?://[^"\s]+(/r/[^"\s]+)~', $body, $link));
        $this->client->followRedirects(false);
        $this->client->request(Request::METHOD_GET, html_entity_decode($link[1]), [], [], self::BROWSER);
        $clickEvent = $this->eventsByContact($this->takeBatches())[$contactId];

        self::assertSame(['email_opened', 'email_link_clicked'], [$openEvent->eventName, $clickEvent->eventName]);
        foreach ([$openEvent, $clickEvent] as $event) {
            self::assertSame('101', $event->userId);
            self::assertSame(
                [$sendRecord['emailId'], $sendRecord['id'], $sendRecord['segmentId'], 'segment'],
                self::propertyValues($event, ['emailId', 'statId', 'segmentId', 'sendType']),
            );
        }

        self::assertSame(['https://example.com/pricing?utm_source=mautic', 'example.com'], self::propertyValues($clickEvent, ['linkUrl', 'linkHost']));
        self::assertSame(1, $this->countRows('page_hits'));
        self::assertSame(1, $this->countRows('email_stats', 'open_count = 1'));
    }

    /**
     * The mail app's unsubscribe button gives an unsubscribe of this email, and pressing it again in a later request gives none.
     *
     * @return void
     */
    public function testTheUnsubscribeButtonGivesOneUnsubscribe(): void
    {
        $contactIds = $this->sendToContacts(['ana' => []]);
        $this->takeBatches();
        $header = $this->lastMessage()->getHeaders()->get('List-Unsubscribe')?->getBodyAsString() ?? '';
        self::assertSame(1, preg_match('~<https?://[^/]+(/email/unsubscribe/[^>]+)>~', $header, $link));

        $this->client->request(Request::METHOD_POST, $link[1], ['List-Unsubscribe' => 'One-Click'], [], self::BROWSER);
        self::assertResponseIsSuccessful();
        $event = $this->eventsByContact($this->takeBatches())[$contactIds['ana']];

        $this->setUpSymfony($this->configParams);
        $this->client->request(Request::METHOD_POST, $link[1], ['List-Unsubscribe' => 'One-Click'], [], self::BROWSER);
        self::assertResponseIsSuccessful();

        self::assertSame('email_unsubscribed', $event->eventName);
        self::assertSame((int) $this->email->getId(), $event->properties['emailId']);
        self::assertSame('December news', $event->properties['emailName']);
        self::assertSame('mautic_link', $event->properties['unsubscribeSource']);
        self::assertSame([], $this->takeBatches());
        self::assertSame(1, $this->countRows('lead_donotcontact'));
    }

    /**
     * A bounce, a complaint and an unsubscribe on another plugin's page are told apart, and a contact a colleague stops gives nothing.
     *
     * @return void
     */
    public function testDoNotContactEntriesAreToldApart(): void
    {
        $contactIds   = $this->sendToContacts(['bounced' => [], 'complained' => [], 'page' => [], 'by hand' => []]);
        $emailId      = (int) $this->email->getId();
        $callback     = self::getContainer()->get(TransportCallback::class);
        $doNotContact = self::getContainer()->get(DoNotContactModel::class);
        self::assertInstanceOf(TransportCallback::class, $callback);
        self::assertInstanceOf(DoNotContactModel::class, $doNotContact);
        $this->takeBatches();

        $callback->addFailureByContactId($contactIds['bounced'], 'HARD: AWS: NoEmail: smtp; 550 5.1.1 <bounced@example.com> user unknown', DoNotContact::BOUNCED, $emailId);
        $callback->addFailureByAddress('complained@example.com', 'abuse', DoNotContact::UNSUBSCRIBED, $emailId);
        $doNotContact->addDncForContact($contactIds['page'], 'email', DoNotContact::UNSUBSCRIBED, 'page:saved');
        $doNotContact->addDncForContact($contactIds['by hand'], 'email', DoNotContact::MANUAL, 'By a colleague');
        $events = $this->eventsByContact($this->takeBatches());

        self::assertSame([$contactIds['bounced'], $contactIds['complained'], $contactIds['page']], array_keys($events));
        self::assertSame(['email_bounced', 'email_marked_as_spam', 'email_unsubscribed'], array_column($events, 'eventName'));
        self::assertSame(['hard', 'NoEmail', '5.1.1'], self::propertyValues($events[$contactIds['bounced']], ['bounceType', 'bounceSubtype', 'smtpStatus']));
        self::assertSame([$emailId, 'abuse'], self::propertyValues($events[$contactIds['complained']], ['emailId', 'complaintType']));
        self::assertSame([null, 'preference_center', null], self::propertyValues($events[$contactIds['page']], ['emailId', 'unsubscribeSource', 'unsubscribeReason']));
        self::assertSame(4, $this->countRows('lead_donotcontact'));
    }

    /**
     * Make contacts, a segment and an email, and send the email to them with Mautic's own command.
     *
     * @param array<string, array<string, string>> $fieldsByName Field values of each contact, by the name in its address
     *
     * @return array<string, int> Contact ids by name
     */
    private function sendToContacts(array $fieldsByName): array
    {
        $contacts = array_map($this->saveContact(...), array_keys($fieldsByName), array_values($fieldsByName));

        $this->segment = new LeadList();
        $this->segment->setName('Readers');
        $this->segment->setPublicName('Readers');
        $this->segment->setAlias('readers');
        $this->em->persist($this->segment);
        foreach ($contacts as $contact) {
            $member = new ListLead();
            $member->setLead($contact);
            $member->setList($this->segment);
            $member->setDateAdded(new \DateTime('-1 week'));
            $this->em->persist($member);
        }

        $this->saveEmail();
        $contactIds = array_combine(array_keys($fieldsByName), array_map(static fn (Lead $contact): int => $contact->getId(), $contacts));
        $this->em->clear();

        self::assertSame(0, $this->testSymfonyCommand('mautic:broadcasts:send')->getStatusCode());

        return $contactIds;
    }

    /**
     * Save a contact.
     *
     * @param string                $name   Name in its address
     * @param array<string, string> $fields Field values by alias
     *
     * @return Lead The contact
     */
    private function saveContact(string $name, array $fields): Lead
    {
        $contactModel = self::getContainer()->get(LeadModel::class);
        self::assertInstanceOf(LeadModel::class, $contactModel);

        $contact = new Lead();
        $contact->setEmail(str_replace(' ', '-', $name).'@example.com');
        foreach ($fields as $alias => $value) {
            $contact->addUpdatedField($alias, $value);
        }
        $contactModel->saveEntity($contact);

        return $contact;
    }

    /**
     * Save a segment email with a link to a page and the unsubscribe link.
     *
     * @return void
     */
    private function saveEmail(): void
    {
        $category = new Category();
        $category->setTitle('News');
        $category->setAlias('news');
        $category->setBundle('email');
        $this->em->persist($category);

        $this->email = new Email();
        $this->email->setName('December news');
        $this->email->setSubject('Hello {contactfield=email}');
        $this->email->setCustomHtml('<html><body><a href="https://example.com/pricing?utm_source=mautic&amp;contact={contactfield=email}">Pricing</a> <a href="{unsubscribe_url}">Unsubscribe</a></body></html>');
        $this->email->setEmailType('list');
        $this->email->setLanguage('es');
        $this->email->setPublishUp(new \DateTime('-1 day'));
        $this->email->setIsPublished(true);
        $this->email->setCategory($category);
        $this->email->addList($this->segment);
        $this->em->persist($this->email);
        $this->em->flush();
    }

    /**
     * End the work as Mautic's console does, and return the queue messages since the last call.
     *
     * @return list<EmailEventBatch> The messages
     */
    private function takeBatches(): array
    {
        $flushSubscriber = self::getContainer()->get(BufferFlushSubscriber::class);
        $transport       = self::getContainer()->get('messenger.transport.email_events');
        self::assertInstanceOf(BufferFlushSubscriber::class, $flushSubscriber);
        self::assertInstanceOf(InMemoryTransport::class, $transport);

        $flushSubscriber->flush();
        $batches = [];
        foreach ($transport->getSent() as $envelope) {
            $batch = $envelope->getMessage();
            self::assertInstanceOf(EmailEventBatch::class, $batch);
            $batches[] = $batch;
        }
        $transport->reset();

        return $batches;
    }

    /**
     * Return events by their contact, and fail when a contact has more than one.
     *
     * @param list<EmailEventBatch> $batches Queue messages
     *
     * @return array<int, EmailEvent> Events by contact id
     */
    private function eventsByContact(array $batches): array
    {
        $events = [];
        foreach ($batches as $batch) {
            foreach ($batch->events as $event) {
                self::assertArrayNotHasKey($event->contactId, $events);
                $events[$event->contactId] = $event;
            }
        }
        ksort($events);

        return $events;
    }

    /**
     * Return Mautic's own records of the sends.
     *
     * @return array<int, array{id: int, emailId: int, segmentId: int, sentAt: int, trackingHash: string}> Send records by contact id
     */
    private function sendRecordsByContact(): array
    {
        $sendRecords = [];
        foreach ($this->connection->fetchAllNumeric('SELECT lead_id, id, email_id, list_id, UNIX_TIMESTAMP(date_sent), tracking_hash FROM '.MAUTIC_TABLE_PREFIX.'email_stats ORDER BY lead_id') as $row) {
            $trackingHash = array_pop($row);
            self::assertIsString($trackingHash);
            [$contactId, $recordId, $emailId, $segmentId, $sentAt] = array_map(static fn (mixed $value): int => is_numeric($value) ? (int) $value : 0, $row);
            $sendRecords[$contactId]                               = ['id' => $recordId, 'emailId' => $emailId, 'segmentId' => $segmentId, 'sentAt' => $sentAt, 'trackingHash' => $trackingHash];
        }

        return $sendRecords;
    }

    /**
     * Return the last email Mautic gave to its mailer.
     *
     * @return MimeEmail The email
     */
    private function lastMessage(): MimeEmail
    {
        $messages = self::getMailerMessages();
        $message  = end($messages);
        self::assertInstanceOf(MimeEmail::class, $message);

        return $message;
    }

    /**
     * Return the HTML of the last email.
     *
     * @return string The HTML
     */
    private function lastMessageBody(): string
    {
        $body = $this->lastMessage()->getHtmlBody();
        self::assertIsString($body);

        return $body;
    }

    /**
     * Return some properties of an event.
     *
     * @param EmailEvent   $event Event
     * @param list<string> $keys  Property keys
     *
     * @return list<mixed> The values, in the order of the keys
     */
    private static function propertyValues(EmailEvent $event, array $keys): array
    {
        return array_map(static fn (string $key): mixed => $event->properties[$key], $keys);
    }

    /**
     * Count the rows of one of Mautic's tables.
     *
     * @param string $table     Table without its prefix
     * @param string $condition SQL condition
     *
     * @return int Number of rows
     */
    private function countRows(string $table, string $condition = '1 = 1'): int
    {
        $count = $this->connection->fetchOne('SELECT COUNT(*) FROM '.MAUTIC_TABLE_PREFIX.$table.' WHERE '.$condition);
        self::assertIsNumeric($count);

        return (int) $count;
    }
}
