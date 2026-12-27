<?php

declare(strict_types=1);

namespace MauticPlugin\KafkaEmailEventsBundle\Tests\Unit\Buffer;

use MauticPlugin\KafkaEmailEventsBundle\Buffer\EventBuffer;
use MauticPlugin\KafkaEmailEventsBundle\Buffer\UnconfirmedSends;
use MauticPlugin\KafkaEmailEventsBundle\Event\EmailEvent;
use MauticPlugin\KafkaEmailEventsBundle\Logging\FailureLog;
use MauticPlugin\KafkaEmailEventsBundle\Logging\LostEventLog;
use MauticPlugin\KafkaEmailEventsBundle\Message\EmailEventBatch;
use MauticPlugin\KafkaEmailEventsBundle\Settings\EventSettings;
use MauticPlugin\KafkaEmailEventsBundle\Tests\Unit\AbstractRecordsTestCase;
use MauticPlugin\KafkaEmailEventsBundle\Tests\Unit\BusSpy;
use MauticPlugin\KafkaEmailEventsBundle\Tests\Unit\Events;
use MauticPlugin\KafkaEmailEventsBundle\Tests\Unit\SpyLogger;
use Symfony\Component\Clock\MockClock;

final class UnconfirmedSendsTest extends AbstractRecordsTestCase
{
    private BusSpy $bus;

    private MockClock $clock;

    private SpyLogger $logger;

    private EventBuffer $buffer;

    private LostEventLog $lostEventLog;

    private UnconfirmedSends $sends;

    /**
     * Start every test with an empty buffer and no waiting sends.
     *
     * @return void
     */
    protected function setUp(): void
    {
        parent::setUp();
        $this->bus          = new BusSpy();
        $this->clock        = new MockClock('2026-12-01 10:00:00');
        $this->logger       = new SpyLogger();
        $failureLog         = new FailureLog($this->logger);
        $this->buffer       = new EventBuffer(new EventSettings($this->parameters(self::SETTINGS)), $this->bus, $this->clock, $failureLog);
        $this->lostEventLog = new LostEventLog($failureLog, $this->clock);
        $this->sends        = new UnconfirmedSends($this->buffer, $this->records(), $this->clock, $this->lostEventLog);
    }

    /**
     * At the end only the sends whose record is still there happened.
     *
     * @return void
     */
    public function testPassesOnOnlySendsWithARecord(): void
    {
        $this->database->saveSendRecord(1);
        $this->database->saveSendRecord(3);
        $this->addSends(1, 2, 3);

        $this->sends->confirmAll();

        self::assertSame([1, 3], $this->sentNumbers());
        self::assertSame(0, $this->sends->waitingCount());
    }

    /**
     * Every send gets at least ten seconds to fail, and one added later waits for the next check.
     *
     * @return void
     */
    public function testGivesEverySendTimeToFail(): void
    {
        $this->database->saveSendRecord(1);
        $this->database->saveSendRecord(2);
        $this->addSends(1);
        $this->clock->sleep(9);
        $this->addSends(2);

        $this->sends->confirmWhenDue();
        self::assertSame(2, $this->sends->waitingCount());

        $this->clock->sleep(1);
        $this->sends->confirmWhenDue();
        self::assertSame([2, 0], [$this->sends->waitingCount(), $this->buffer->waitingCount()]);

        $this->database->saveSendRecord(3);
        $this->addSends(3);
        $this->clock->sleep(9);
        $this->sends->confirmWhenDue();
        self::assertSame([3, 0], [$this->sends->waitingCount(), $this->buffer->waitingCount()]);

        $this->clock->sleep(1);
        $this->sends->confirmWhenDue();
        self::assertSame([1, 2], [$this->sends->waitingCount(), $this->buffer->waitingCount()]);

        $this->clock->sleep(10);
        $this->sends->confirmWhenDue();
        self::assertSame(0, $this->sends->waitingCount());
        self::assertSame([1, 2, 3], $this->sentNumbers());
    }

    /**
     * The wait starts again with the next send after everything was passed on.
     *
     * @return void
     */
    public function testStartsANewWaitAfterAnEmptyOne(): void
    {
        $this->database->saveSendRecord(1);
        $this->database->saveSendRecord(2);
        $this->addSends(1);
        $this->clock->sleep(10);
        $this->sends->confirmWhenDue();
        $this->clock->sleep(10);
        $this->sends->confirmWhenDue();
        $this->clock->sleep(60);

        $this->addSends(2);
        $this->sends->confirmWhenDue();
        self::assertSame(1, $this->sends->waitingCount());

        $this->sends->confirmAll();
        $this->clock->sleep(60);
        $this->addSends(2);
        $this->sends->confirmWhenDue();
        self::assertSame(1, $this->sends->waitingCount());

        $this->clock->sleep(10);
        $this->sends->confirmWhenDue();
        $this->clock->sleep(10);
        $this->sends->confirmWhenDue();
        self::assertSame(0, $this->sends->waitingCount());
    }

    /**
     * Inside a transaction a record can still be taken back, so nothing is checked until it ends.
     *
     * @return void
     */
    public function testWaitsForTheEndOfATransaction(): void
    {
        $this->database->saveSendRecord(1);
        $this->database->connection->beginTransaction();
        $this->database->saveSendRecord(2);
        $this->addSends(1, 2);
        $this->clock->sleep(30);

        $this->sends->confirmWhenDue();
        $this->sends->confirmAll();
        self::assertSame([2, 0], [$this->sends->waitingCount(), $this->buffer->waitingCount()]);

        $this->database->connection->rollBack();
        $this->sends->confirmAll();
        self::assertSame([1], $this->sentNumbers());
    }

    /**
     * Many sends are checked in groups, in the order they were sent.
     *
     * @return void
     */
    public function testChecksManySendsInGroups(): void
    {
        $numbers = range(1, UnconfirmedSends::RECORDS_PER_QUERY + 1);
        array_walk($numbers, fn (int $number) => $this->database->saveSendRecord($number));
        $this->addSends(...$numbers);

        $this->sends->confirmAll();

        self::assertSame($numbers, $this->sentNumbers());
    }

    /**
     * Sends that cannot be checked are dropped and counted in the log, without the database's message.
     *
     * @return void
     */
    public function testLogsSendsItCannotCheck(): void
    {
        $this->database->connection->executeStatement('DROP TABLE test_email_stats');
        $this->addSends(1, 2);

        $this->sends->confirmAll();

        self::assertSame([], $this->sentNumbers());
        $records = $this->logger->recordsAt('error');
        self::assertCount(1, $records);
        self::assertSame(2, $records[0]['context']['count']);
        self::assertSame(\Doctrine\DBAL\Exception\TableNotFoundException::class, $records[0]['context']['error']);
    }

    /**
     * Many groups that cannot be checked do not give a line each, and every send of every group is counted, so no send is dropped unseen.
     *
     * @return void
     */
    public function testCountsEveryGroupItCannotCheckWithoutALineEach(): void
    {
        $this->database->connection->executeStatement('DROP TABLE test_email_stats');
        $this->addSends(...range(1, 3 * UnconfirmedSends::RECORDS_PER_QUERY + 1));

        $this->sends->confirmAll();
        $linesOfTheCheck = count($this->logger->recordsAt('error'));
        $this->lostEventLog->writeLostCount();

        self::assertSame(1, $linesOfTheCheck);
        self::assertSame([UnconfirmedSends::RECORDS_PER_QUERY, 2 * UnconfirmedSends::RECORDS_PER_QUERY + 1], array_map(static fn (array $record): mixed => $record['context']['count'], $this->logger->recordsAt('error')));
    }

    /**
     * Nothing is read when nothing waits.
     *
     * @return void
     */
    public function testReadsNothingWhenNothingWaits(): void
    {
        $this->database->connection->executeStatement('DROP TABLE test_email_stats');

        $this->sends->confirmWhenDue();
        $this->sends->confirmAll();

        self::assertSame([], $this->logger->records);
    }

    /**
     * Add sends with these numbers as record ids.
     *
     * @param int ...$numbers Numbers of the sends
     *
     * @return void
     */
    private function addSends(int ...$numbers): void
    {
        foreach ($numbers as $number) {
            $this->sends->add($number, Events::opened($number));
        }
    }

    /**
     * Return the numbers of the sends that reached the queue, after queueing what still waits.
     *
     * @return list<int> The numbers
     */
    private function sentNumbers(): array
    {
        $this->buffer->flush();
        $numbers = [];
        foreach ($this->bus->dispatchedMessages() as $batch) {
            self::assertInstanceOf(EmailEventBatch::class, $batch);
            array_push($numbers, ...array_map(static fn (EmailEvent $event): int => $event->contactId - 987654, $batch->events));
        }

        return $numbers;
    }
}
