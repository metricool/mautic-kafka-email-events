<?php

declare(strict_types=1);

namespace MauticPlugin\KafkaEmailEventsBundle\Tests\Unit\Command;

use MauticPlugin\KafkaEmailEventsBundle\Command\RelayCommand;
use MauticPlugin\KafkaEmailEventsBundle\Kafka\AvroEncoder;
use MauticPlugin\KafkaEmailEventsBundle\Kafka\KafkaRecord;
use MauticPlugin\KafkaEmailEventsBundle\Logging\FailureLog;
use MauticPlugin\KafkaEmailEventsBundle\Message\EmailEventBatch;
use MauticPlugin\KafkaEmailEventsBundle\Settings\EventSettings;
use MauticPlugin\KafkaEmailEventsBundle\Settings\KafkaSettings;
use MauticPlugin\KafkaEmailEventsBundle\Tests\Unit\AbstractParametersTestCase;
use MauticPlugin\KafkaEmailEventsBundle\Tests\Unit\Events;
use MauticPlugin\KafkaEmailEventsBundle\Tests\Unit\ProducerStub;
use MauticPlugin\KafkaEmailEventsBundle\Tests\Unit\QueueStub;
use MauticPlugin\KafkaEmailEventsBundle\Tests\Unit\SpyLogger;
use PHPUnit\Framework\Attributes\DataProvider;
use Psr\Log\LogLevel;
use Symfony\Component\Clock\MockClock;
use Symfony\Component\Console\Command\Command;
use Symfony\Component\Console\Formatter\OutputFormatter;
use Symfony\Component\Console\Tester\CommandTester;
use Symfony\Component\Messenger\Exception\MessageDecodingFailedException;
use Symfony\Component\Messenger\Exception\TransportException;

final class RelayCommandTest extends AbstractParametersTestCase
{
    private const START_TIME = '2026-12-01 10:00:00';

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
        $clock    = new MockClock(self::START_TIME);
        $queue    = new QueueStub([new EmailEventBatch([Events::opened(1)])], $clock);
        $producer = new ProducerStub();
        $tester   = $this->tester($queue, $producer, new SpyLogger(), $clock, [EventSettings::ENABLED => false]);

        self::assertSame(Command::SUCCESS, $tester->execute([]));
        self::assertSame("Kafka email events are switched off.\n", $tester->getDisplay());
        self::assertSame(0, $queue->readCount);
        self::assertSame(1, $queue->waitingCount());
        self::assertSame([], $producer->delivered);
    }

    /**
     * Without brokers, topic or schema id the relay reads nothing, says what is missing and fails.
     *
     * @return void
     */
    public function testIncompleteKafkaSettingsFail(): void
    {
        $clock  = new MockClock(self::START_TIME);
        $queue  = new QueueStub([new EmailEventBatch([Events::opened(1)])], $clock);
        $tester = $this->tester($queue, new ProducerStub(), new SpyLogger(), $clock, [KafkaSettings::SCHEMA_ID => 0]);

        self::assertSame(Command::FAILURE, $tester->execute([]));
        self::assertSame("Kafka email events need brokers, a topic and a schema id.\n", $tester->getDisplay());
        self::assertSame(0, $queue->readCount);
        self::assertSame(1, $queue->waitingCount());
    }

    /**
     * Every batch is written to Kafka, in order, and only then acknowledged, and the relay stops at the first empty read.
     *
     * @return void
     */
    public function testBatchesAreWrittenThenAcknowledged(): void
    {
        $clock    = new MockClock(self::START_TIME);
        $queue    = new QueueStub([new EmailEventBatch([Events::opened(1), Events::opened(2)]), new EmailEventBatch([Events::opened(3)])], $clock);
        $producer = new ProducerStub();
        $tester   = $this->tester($queue, $producer, new SpyLogger(), $clock);

        self::assertSame(Command::SUCCESS, $tester->execute([]));
        self::assertSame(['user-1', 'user-2', 'user-3'], array_map(static fn (KafkaRecord $record): string => $record->key, $producer->delivered));
        self::assertCount(2, $queue->acknowledged);
        self::assertSame([], $queue->unacknowledged);
        self::assertSame(3, $queue->readCount);
        self::assertSame("3 events relayed.\n", $tester->getDisplay());
    }

    /**
     * An empty queue is read once, and the relay succeeds with nothing written.
     *
     * @return void
     */
    public function testEmptyQueueIsReadOnce(): void
    {
        $clock    = new MockClock(self::START_TIME);
        $queue    = new QueueStub([], $clock);
        $producer = new ProducerStub();
        $tester   = $this->tester($queue, $producer, new SpyLogger(), $clock);

        self::assertSame(Command::SUCCESS, $tester->execute([]));
        self::assertSame(1, $queue->readCount);
        self::assertSame([], $producer->delivered);
        self::assertSame("0 events relayed.\n", $tester->getDisplay());
    }

    /**
     * A queue that hands out its messages from a generator is relayed to the end, and the relay stops at the first empty read.
     *
     * @return void
     */
    public function testGeneratorQueueIsRelayedUntilEmpty(): void
    {
        $clock    = new MockClock(self::START_TIME);
        $queue    = new QueueStub([new EmailEventBatch([Events::opened(1)]), new EmailEventBatch([Events::opened(2)])], $clock, isYielding: true);
        $producer = new ProducerStub();
        $tester   = $this->tester($queue, $producer, new SpyLogger(), $clock);

        self::assertSame(Command::SUCCESS, $tester->execute([]));
        self::assertSame(['user-1', 'user-2'], array_map(static fn (KafkaRecord $record): string => $record->key, $producer->delivered));
        self::assertCount(2, $queue->acknowledged);
        self::assertSame(3, $queue->readCount);
        self::assertSame("2 events relayed.\n", $tester->getDisplay());
    }

    /**
     * A batch Kafka does not take stays unacknowledged, the run stops and fails, and the stop is logged with Kafka's reason.
     *
     * @return void
     */
    public function testBatchKafkaDoesNotTakeStaysInTheQueue(): void
    {
        $clock  = new MockClock(self::START_TIME);
        $queue  = new QueueStub([new EmailEventBatch([Events::opened(1)]), new EmailEventBatch([Events::opened(2)])], $clock);
        $logger = new SpyLogger();
        $tester = $this->tester($queue, new ProducerStub(isFailing: true), $logger, $clock);

        self::assertSame(Command::FAILURE, $tester->execute([]));
        self::assertCount(1, $queue->unacknowledged);
        self::assertSame([], $queue->acknowledged);
        self::assertSame([], $queue->rejected);
        self::assertSame(1, $queue->waitingCount());
        self::assertSame(1, $queue->readCount);
        self::assertSame("Kafka is down.\n", $tester->getDisplay());
        self::assertSame([
            [
                'level'   => LogLevel::ERROR,
                'message' => 'Kafka email events: the relay stopped, the batch stays in the queue: {error}',
                'context' => ['error' => 'Kafka is down.'],
            ],
        ], $logger->records);
    }

    /**
     * Kafka's reason is shown as one line in the error style, closed so the output after it is plain.
     *
     * @return void
     */
    public function testKafkaFailureIsShownAsOneClosedErrorLine(): void
    {
        $clock  = new MockClock(self::START_TIME);
        $queue  = new QueueStub([new EmailEventBatch([Events::opened(1)])], $clock);
        $tester = $this->tester($queue, new ProducerStub(isFailing: true), new SpyLogger(), $clock);

        self::assertSame(Command::FAILURE, $tester->execute([], ['decorated' => true]));
        $tester->getOutput()->writeln('next line');
        self::assertSame((new OutputFormatter(true))->format('<error>Kafka is down.</error>')."\nnext line\n", $tester->getDisplay());
    }

    /**
     * A message that is not a batch is rejected and logged with its type, counts as no event, and the relay goes on.
     *
     * @return void
     */
    public function testForeignMessageIsRejected(): void
    {
        $clock    = new MockClock(self::START_TIME);
        $queue    = new QueueStub([new \stdClass(), new EmailEventBatch([Events::opened(1)])], $clock);
        $logger   = new SpyLogger();
        $producer = new ProducerStub();
        $tester   = $this->tester($queue, $producer, $logger, $clock);

        self::assertSame(Command::SUCCESS, $tester->execute([]));
        self::assertCount(1, $queue->rejected);
        self::assertCount(1, $queue->acknowledged);
        self::assertCount(1, $producer->delivered);
        self::assertSame("1 events relayed.\n", $tester->getDisplay());
        self::assertSame([
            [
                'level'   => LogLevel::ERROR,
                'message' => 'Kafka email events: a {type} message in the queue was rejected.',
                'context' => ['type' => 'stdClass'],
            ],
        ], $logger->records);
    }

    /**
     * A batch with an event that does not encode is rejected and logged with its size and the reason, counts as no event, and cannot block the queue.
     *
     * @return void
     */
    public function testBatchThatDoesNotEncodeIsRejected(): void
    {
        $clock    = new MockClock(self::START_TIME);
        $queue    = new QueueStub([new EmailEventBatch([Events::opened(1), Events::opened(2, ['score' => NAN])])], $clock);
        $logger   = new SpyLogger();
        $producer = new ProducerStub();
        $tester   = $this->tester($queue, $producer, $logger, $clock);

        self::assertSame(Command::SUCCESS, $tester->execute([]));
        self::assertCount(1, $queue->rejected);
        self::assertSame([], $queue->acknowledged);
        self::assertSame([], $producer->delivered);
        self::assertSame("0 events relayed.\n", $tester->getDisplay());
        self::assertSame([
            [
                'level'   => LogLevel::ERROR,
                'message' => 'Kafka email events: a batch of {count} events was rejected: {error}',
                'context' => [
                    'count' => 2,
                    'error' => 'Event 00000000-0000-5000-8000-000000000002 does not fit the schema: Inf and NaN cannot be JSON encoded',
                ],
            ],
        ], $logger->records);
    }

    /**
     * A message that cannot be read is logged with the reason, and the relay goes on with the next one.
     *
     * @return void
     */
    public function testMessageThatCannotBeReadIsPassedOver(): void
    {
        $clock    = new MockClock(self::START_TIME);
        $queue    = new QueueStub([new MessageDecodingFailedException('The message has no body.'), new EmailEventBatch([Events::opened(1)])], $clock);
        $logger   = new SpyLogger();
        $producer = new ProducerStub();
        $tester   = $this->tester($queue, $producer, $logger, $clock);

        self::assertSame(Command::SUCCESS, $tester->execute([]));
        self::assertCount(1, $producer->delivered);
        self::assertCount(1, $queue->acknowledged);
        self::assertSame("1 events relayed.\n", $tester->getDisplay());
        self::assertSame([
            [
                'level'   => LogLevel::ERROR,
                'message' => 'Kafka email events: a message in the queue cannot be read and was rejected: {error}',
                'context' => ['error' => 'The message has no body.'],
            ],
        ], $logger->records);
    }

    /**
     * A queue that does not answer stops the run, which fails, and the stop is logged and shown with the reason.
     *
     * @return void
     */
    public function testQueueThatDoesNotAnswerStopsTheRelay(): void
    {
        $clock    = new MockClock(self::START_TIME);
        $queue    = new QueueStub([new EmailEventBatch([Events::opened(1)]), new TransportException('No connection.'), new EmailEventBatch([Events::opened(2)])], $clock);
        $logger   = new SpyLogger();
        $producer = new ProducerStub();
        $tester   = $this->tester($queue, $producer, $logger, $clock);

        self::assertSame(Command::FAILURE, $tester->execute([]));
        self::assertCount(1, $producer->delivered);
        self::assertSame(2, $queue->readCount);
        self::assertSame("No connection.\n", $tester->getDisplay());
        self::assertSame([
            [
                'level'   => LogLevel::ERROR,
                'message' => 'Kafka email events: the relay stopped, the queue does not answer: {error}',
                'context' => ['error' => 'No connection.'],
            ],
        ], $logger->records);
    }

    /**
     * A record too large for Kafka does not hold back its batch, which is acknowledged, and only the written events count.
     *
     * @return void
     */
    public function testRecordLeftOutDoesNotHoldBackItsBatch(): void
    {
        $clock    = new MockClock(self::START_TIME);
        $queue    = new QueueStub([new EmailEventBatch([Events::opened(1), Events::opened(2), Events::opened(3)])], $clock);
        $producer = new ProducerStub(tooLargeKey: 'user-2');
        $tester   = $this->tester($queue, $producer, new SpyLogger(), $clock);

        self::assertSame(Command::SUCCESS, $tester->execute([]));
        self::assertSame(['user-1', 'user-3'], array_map(static fn (KafkaRecord $record): string => $record->key, $producer->delivered));
        self::assertCount(1, $queue->acknowledged);
        self::assertSame("2 events relayed.\n", $tester->getDisplay());
    }

    /**
     * No new batch is started once the time limit has passed, time spent writing to Kafka included.
     *
     * @return void
     */
    public function testNoBatchStartsAfterTheTimeLimit(): void
    {
        $clock    = new MockClock(self::START_TIME);
        $queue    = new QueueStub([new EmailEventBatch([Events::opened(1)]), new EmailEventBatch([Events::opened(2)])], $clock);
        $producer = new ProducerStub(onDelivery: static function () use ($clock): void {
            $clock->sleep(5);
        });
        $tester   = $this->tester($queue, $producer, new SpyLogger(), $clock);

        self::assertSame(Command::SUCCESS, $tester->execute(['--time-limit' => '5']));
        self::assertCount(1, $producer->delivered);
        self::assertSame(1, $queue->waitingCount());
    }

    /**
     * The time limit is read as whole seconds, at least 1, and 50 when it is missing or not a number.
     *
     * @param array<string, string> $options         Command line options
     * @param int                   $expectedRelayed Events relayed when every read takes one second
     *
     * @return void
     */
    #[DataProvider('timeLimits')]
    public function testTimeLimitBoundsTheRun(array $options, int $expectedRelayed): void
    {
        $clock    = new MockClock(self::START_TIME);
        $queue    = new QueueStub(array_map(static fn (int $number): EmailEventBatch => new EmailEventBatch([Events::opened($number)]), range(1, 60)), $clock);
        $producer = new ProducerStub();
        $tester   = $this->tester($queue, $producer, new SpyLogger(), $clock);

        self::assertSame(Command::SUCCESS, $tester->execute($options));
        self::assertCount($expectedRelayed, $producer->delivered);
        self::assertSame($expectedRelayed, $queue->readCount);
        self::assertSame(60 - $expectedRelayed, $queue->waitingCount());
        self::assertSame(sprintf("%d events relayed.\n", $expectedRelayed), $tester->getDisplay());
    }

    /**
     * Return time limit options with the number of one-second reads each allows.
     *
     * @return iterable<string, array{array<string, string>, int}> Options and events relayed
     */
    public static function timeLimits(): iterable
    {
        yield 'no option' => [[], 50];
        yield 'not a number' => [['--time-limit' => 'soon'], 50];
        yield 'zero' => [['--time-limit' => '0'], 1];
        yield 'negative' => [['--time-limit' => '-5'], 1];
        yield 'one' => [['--time-limit' => '1'], 1];
        yield 'two' => [['--time-limit' => '2'], 2];
        yield 'fraction' => [['--time-limit' => '2.9'], 2];
    }

    /**
     * Return a command tester for the relay, switched on and fully set up unless overridden.
     *
     * @param QueueStub            $queue     The plugin's queue
     * @param ProducerStub         $producer  Kafka stand-in
     * @param SpyLogger            $logger    Logger
     * @param MockClock            $clock     Clock for the time limit
     * @param array<string, mixed> $overrides Settings that replace the defaults
     *
     * @return CommandTester The tester
     */
    private function tester(QueueStub $queue, ProducerStub $producer, SpyLogger $logger, MockClock $clock, array $overrides = []): CommandTester
    {
        $parameters = $this->parameters($overrides + self::ENABLED);
        $command    = new RelayCommand(
            new EventSettings($parameters),
            new KafkaSettings($parameters),
            $queue,
            new AvroEncoder(),
            $producer,
            $clock,
            new FailureLog($logger),
        );

        return new CommandTester($command);
    }
}
