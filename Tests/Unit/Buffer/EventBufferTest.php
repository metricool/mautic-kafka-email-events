<?php

declare(strict_types=1);

namespace MauticPlugin\KafkaEmailEventsBundle\Tests\Unit\Buffer;

use MauticPlugin\KafkaEmailEventsBundle\Buffer\EventBuffer;
use MauticPlugin\KafkaEmailEventsBundle\Logging\FailureLog;
use MauticPlugin\KafkaEmailEventsBundle\Message\EmailEventBatch;
use MauticPlugin\KafkaEmailEventsBundle\Settings\EventSettings;
use MauticPlugin\KafkaEmailEventsBundle\Tests\Unit\AbstractParametersTestCase;
use MauticPlugin\KafkaEmailEventsBundle\Tests\Unit\BusSpy;
use MauticPlugin\KafkaEmailEventsBundle\Tests\Unit\Events;
use MauticPlugin\KafkaEmailEventsBundle\Tests\Unit\SpyLogger;
use Psr\Log\LogLevel;
use Symfony\Component\Clock\MockClock;

final class EventBufferTest extends AbstractParametersTestCase
{
    /**
     * Nothing is kept while the plugin is switched off.
     *
     * @return void
     */
    public function testNothingIsKeptWhileSwitchedOff(): void
    {
        $bus    = new BusSpy();
        $buffer = $this->buffer($bus, new MockClock(), new SpyLogger(), [EventSettings::ENABLED => false]);

        $buffer->add(Events::opened());
        $buffer->flush();

        self::assertSame(0, $buffer->waitingCount());
        self::assertSame([], $bus->dispatchedMessages());
    }

    /**
     * A full batch is queued as one message, in the order the events came, and the next event starts a new batch.
     *
     * @return void
     */
    public function testFullBatchIsQueued(): void
    {
        $bus    = new BusSpy();
        $buffer = $this->buffer($bus, new MockClock(), new SpyLogger());

        $buffer->add(Events::opened(1));
        $buffer->add(Events::opened(2));
        self::assertSame(2, $buffer->waitingCount());

        $buffer->add(Events::opened(3));
        self::assertSame(0, $buffer->waitingCount());

        $buffer->add(Events::opened(4));

        self::assertSame(1, $buffer->waitingCount());
        self::assertEquals([new EmailEventBatch([Events::opened(1), Events::opened(2), Events::opened(3)])], $bus->dispatchedMessages());
    }

    /**
     * A batch is queued once its oldest event has waited the age limit, and not a second before.
     *
     * @return void
     */
    public function testBatchIsQueuedWhenItsOldestEventIsDue(): void
    {
        $bus    = new BusSpy();
        $clock  = new MockClock('2026-12-01 10:00:00');
        $buffer = $this->buffer($bus, $clock, new SpyLogger());

        $buffer->add(Events::opened(1));
        $clock->sleep(9);
        $buffer->flushWhenDue();
        self::assertSame(1, $buffer->waitingCount());

        $clock->sleep(1);
        $buffer->flushWhenDue();

        self::assertSame(0, $buffer->waitingCount());
        self::assertEquals([new EmailEventBatch([Events::opened(1)])], $bus->dispatchedMessages());
    }

    /**
     * Adding an event to a due batch queues it at once.
     *
     * @return void
     */
    public function testAddingToADueBatchQueuesIt(): void
    {
        $bus    = new BusSpy();
        $clock  = new MockClock('2026-12-01 10:00:00');
        $buffer = $this->buffer($bus, $clock, new SpyLogger());

        $buffer->add(Events::opened(1));
        $clock->sleep(10);
        $buffer->add(Events::opened(2));

        self::assertEquals([new EmailEventBatch([Events::opened(1), Events::opened(2)])], $bus->dispatchedMessages());
    }

    /**
     * The age of the next batch counts from its own first event, not from an event already queued.
     *
     * @return void
     */
    public function testNextBatchAgeCountsFromItsOwnFirstEvent(): void
    {
        $bus    = new BusSpy();
        $clock  = new MockClock('2026-12-01 10:00:00');
        $buffer = $this->buffer($bus, $clock, new SpyLogger());

        $buffer->add(Events::opened(1));
        $clock->sleep(9);
        $buffer->flush();
        $buffer->add(Events::opened(2));
        $clock->sleep(9);
        $buffer->flushWhenDue();
        self::assertSame(1, $buffer->waitingCount());

        $clock->sleep(1);
        $buffer->flushWhenDue();

        self::assertEquals([new EmailEventBatch([Events::opened(1)]), new EmailEventBatch([Events::opened(2)])], $bus->dispatchedMessages());
    }

    /**
     * An empty buffer queues nothing.
     *
     * @return void
     */
    public function testEmptyBufferQueuesNothing(): void
    {
        $bus    = new BusSpy();
        $buffer = $this->buffer($bus, new MockClock(), new SpyLogger());

        $buffer->flush();
        $buffer->flushWhenDue();

        self::assertSame([], $bus->dispatchedMessages());
    }

    /**
     * A batch the queue does not take is logged once with its size and the reason, and dropped, so the send goes on.
     *
     * @return void
     */
    public function testBatchTheQueueDoesNotTakeIsLoggedAndDropped(): void
    {
        $logger = new SpyLogger();
        $buffer = $this->buffer(new BusSpy(new \RuntimeException('queue full')), new MockClock(), $logger);

        $buffer->add(Events::opened(1));
        $buffer->add(Events::opened(2));
        $buffer->flush();

        self::assertSame([[
            'level'   => LogLevel::ERROR,
            'message' => 'Kafka email events: a batch of {count} events was not queued and is dropped: {error}',
            'context' => ['count' => 2, 'error' => 'queue full'],
        ]], $logger->records);
        self::assertSame(0, $buffer->waitingCount());
    }

    /**
     * Return a buffer switched on, with a batch size of 3 and an age limit of 10 seconds unless overridden.
     *
     * @param BusSpy               $bus       Bus that receives the batches
     * @param MockClock            $clock     Clock for the batch age
     * @param SpyLogger            $logger    Logger for dropped batches
     * @param array<string, mixed> $overrides Settings that replace the defaults
     *
     * @return EventBuffer The buffer
     */
    private function buffer(BusSpy $bus, MockClock $clock, SpyLogger $logger, array $overrides = []): EventBuffer
    {
        $settings = new EventSettings($this->parameters($overrides + [
            EventSettings::ENABLED               => true,
            EventSettings::ENVIRONMENT           => 'lab',
            EventSettings::BATCH_SIZE            => 3,
            EventSettings::BATCH_MAX_AGE_SECONDS => 10,
        ]));

        return new EventBuffer($settings, $bus, $clock, new FailureLog($logger));
    }
}
