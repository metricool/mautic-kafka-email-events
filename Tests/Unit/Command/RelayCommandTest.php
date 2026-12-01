<?php

declare(strict_types=1);

namespace MauticPlugin\KafkaEmailEventsBundle\Tests\Unit\Command;

use MauticPlugin\KafkaEmailEventsBundle\Command\RelayCommand;
use MauticPlugin\KafkaEmailEventsBundle\Kafka\AvroEncoder;
use MauticPlugin\KafkaEmailEventsBundle\Message\EmailEventBatch;
use MauticPlugin\KafkaEmailEventsBundle\Settings\EventSettings;
use MauticPlugin\KafkaEmailEventsBundle\Settings\KafkaSettings;
use MauticPlugin\KafkaEmailEventsBundle\Tests\Unit\Events;
use MauticPlugin\KafkaEmailEventsBundle\Tests\Unit\Parameters;
use MauticPlugin\KafkaEmailEventsBundle\Tests\Unit\ProducerStub;
use MauticPlugin\KafkaEmailEventsBundle\Tests\Unit\QueueStub;
use MauticPlugin\KafkaEmailEventsBundle\Tests\Unit\SpyLogger;
use PHPUnit\Framework\TestCase;
use Psr\Log\LogLevel;
use Symfony\Component\Clock\MockClock;
use Symfony\Component\Console\Command\Command;
use Symfony\Component\Console\Tester\CommandTester;

final class RelayCommandTest extends TestCase
{
    use Parameters;

    private const ENABLED = [
        EventSettings::ENABLED     => true,
        EventSettings::ENVIRONMENT => 'lab',
        KafkaSettings::BROKERS     => 'kafka:9092',
        KafkaSettings::TOPIC       => 'email-events',
        KafkaSettings::SCHEMA_ID   => 7,
    ];

    /**
     * While the plugin is off the relay reads nothing and succeeds.
     *
     * @return void
     */
    public function testSwitchedOffRelayReadsNothing(): void
    {
        $queue    = new QueueStub([new EmailEventBatch([Events::opened(1)])]);
        $producer = new ProducerStub();
        $tester   = $this->tester($queue, $producer, new SpyLogger(), [EventSettings::ENABLED => false]);

        self::assertSame(Command::SUCCESS, $tester->execute([]));
        self::assertStringContainsString('switched off', $tester->getDisplay());
        self::assertSame(1, $queue->waitingCount());
        self::assertSame([], $producer->delivered);
    }

    /**
     * Without brokers, topic or schema id the relay reads nothing and fails.
     *
     * @return void
     */
    public function testIncompleteKafkaSettingsFail(): void
    {
        $queue  = new QueueStub([new EmailEventBatch([Events::opened(1)])]);
        $tester = $this->tester($queue, new ProducerStub(), new SpyLogger(), [KafkaSettings::SCHEMA_ID => 0]);

        self::assertSame(Command::FAILURE, $tester->execute([]));
        self::assertSame(1, $queue->waitingCount());
    }

    /**
     * Every batch is written to Kafka, in order, and only then acknowledged.
     *
     * @return void
     */
    public function testBatchesAreWrittenThenAcknowledged(): void
    {
        $queue    = new QueueStub([new EmailEventBatch([Events::opened(1), Events::opened(2)]), new EmailEventBatch([Events::opened(3)])]);
        $producer = new ProducerStub();
        $tester   = $this->tester($queue, $producer, new SpyLogger());

        self::assertSame(Command::SUCCESS, $tester->execute([]));
        self::assertSame(['user-1', 'user-2', 'user-3'], array_map(static fn ($record): string => $record->key, $producer->delivered));
        self::assertCount(2, $queue->acknowledged);
        self::assertSame([], $queue->unacknowledged);
        self::assertStringContainsString('3 events relayed.', $tester->getDisplay());
    }

    /**
     * A batch Kafka does not take stays unacknowledged, the run stops and fails, and the stop is logged.
     *
     * @return void
     */
    public function testBatchKafkaDoesNotTakeStaysInTheQueue(): void
    {
        $queue  = new QueueStub([new EmailEventBatch([Events::opened(1)]), new EmailEventBatch([Events::opened(2)])]);
        $logger = new SpyLogger();
        $tester = $this->tester($queue, new ProducerStub(isFailing: true), $logger);

        self::assertSame(Command::FAILURE, $tester->execute([]));
        self::assertCount(1, $queue->unacknowledged);
        self::assertSame([], $queue->acknowledged);
        self::assertSame([], $queue->rejected);
        self::assertSame(1, $queue->waitingCount());
        self::assertCount(1, $logger->recordsAt(LogLevel::ERROR));
    }

    /**
     * A message that is not a batch is rejected and logged, and the relay goes on.
     *
     * @return void
     */
    public function testForeignMessageIsRejected(): void
    {
        $queue    = new QueueStub([new \stdClass(), new EmailEventBatch([Events::opened(1)])]);
        $logger   = new SpyLogger();
        $producer = new ProducerStub();
        $tester   = $this->tester($queue, $producer, $logger);

        self::assertSame(Command::SUCCESS, $tester->execute([]));
        self::assertCount(1, $queue->rejected);
        self::assertCount(1, $queue->acknowledged);
        self::assertCount(1, $producer->delivered);
        self::assertCount(1, $logger->recordsAt(LogLevel::ERROR));
    }

    /**
     * A batch with an event that does not encode is rejected and logged with its size, so it cannot block the queue.
     *
     * @return void
     */
    public function testBatchThatDoesNotEncodeIsRejected(): void
    {
        $queue    = new QueueStub([new EmailEventBatch([Events::opened(1), Events::opened(2, ['score' => NAN])])]);
        $logger   = new SpyLogger();
        $producer = new ProducerStub();
        $tester   = $this->tester($queue, $producer, $logger);

        self::assertSame(Command::SUCCESS, $tester->execute([]));
        self::assertCount(1, $queue->rejected);
        self::assertSame([], $producer->delivered);
        self::assertSame(2, $logger->recordsAt(LogLevel::ERROR)[0]['context']['count']);
    }

    /**
     * No new batch is started once the time limit has passed.
     *
     * @return void
     */
    public function testNoBatchStartsAfterTheTimeLimit(): void
    {
        $clock    = new MockClock('2026-12-01 10:00:00');
        $queue    = new QueueStub([new EmailEventBatch([Events::opened(1)]), new EmailEventBatch([Events::opened(2)])]);
        $producer = new ProducerStub(onDelivery: static fn () => $clock->sleep(5));
        $tester   = $this->tester($queue, $producer, new SpyLogger(), [], $clock);

        self::assertSame(Command::SUCCESS, $tester->execute(['--time-limit' => '5']));
        self::assertCount(1, $producer->delivered);
        self::assertSame(1, $queue->waitingCount());
    }

    /**
     * Return a command tester for the relay, switched on and fully set up unless overridden.
     *
     * @param QueueStub            $queue     The plugin's queue
     * @param ProducerStub         $producer  Kafka stand-in
     * @param SpyLogger            $logger    Logger
     * @param array<string, mixed> $overrides Settings that replace the defaults
     * @param MockClock|null       $clock     Clock for the time limit
     *
     * @return CommandTester The tester
     */
    private function tester(QueueStub $queue, ProducerStub $producer, SpyLogger $logger, array $overrides = [], ?MockClock $clock = null): CommandTester
    {
        $parameters = $this->parameters($overrides + self::ENABLED);
        $command    = new RelayCommand(
            new EventSettings($parameters),
            new KafkaSettings($parameters),
            $queue,
            new AvroEncoder(),
            $producer,
            $clock ?? new MockClock(),
            $logger,
        );

        return new CommandTester($command);
    }
}
