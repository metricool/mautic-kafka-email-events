<?php

declare(strict_types=1);

namespace MauticPlugin\KafkaEmailEventsBundle\Tests\Unit\EventListener;

use MauticPlugin\KafkaEmailEventsBundle\Buffer\EventBuffer;
use MauticPlugin\KafkaEmailEventsBundle\EventListener\BufferFlushSubscriber;
use MauticPlugin\KafkaEmailEventsBundle\Settings\EventSettings;
use MauticPlugin\KafkaEmailEventsBundle\Tests\Unit\BusSpy;
use MauticPlugin\KafkaEmailEventsBundle\Tests\Unit\Events;
use MauticPlugin\KafkaEmailEventsBundle\Tests\Unit\Parameters;
use MauticPlugin\KafkaEmailEventsBundle\Tests\Unit\SpyLogger;
use PHPUnit\Framework\TestCase;
use Symfony\Component\Clock\MockClock;
use Symfony\Component\Console\ConsoleEvents;
use Symfony\Component\HttpKernel\KernelEvents;
use Symfony\Component\Messenger\Event\WorkerMessageHandledEvent;
use Symfony\Component\Messenger\Event\WorkerRunningEvent;
use Symfony\Component\Messenger\Event\WorkerStoppedEvent;
use Symfony\Component\Messenger\Worker;

final class BufferFlushSubscriberTest extends TestCase
{
    use Parameters;

    /**
     * The end of a request, a command or a worker queues everything, and worker activity checks the batch age.
     *
     * @return void
     */
    public function testSubscribesToTheEndOfEveryUnitOfWork(): void
    {
        $events = BufferFlushSubscriber::getSubscribedEvents();

        self::assertSame('flush', $events[KernelEvents::TERMINATE][0]);
        self::assertSame('flush', $events[ConsoleEvents::TERMINATE][0]);
        self::assertSame('flush', $events[WorkerStoppedEvent::class][0]);
        self::assertSame('flushWhenDue', $events[WorkerMessageHandledEvent::class][0]);
        self::assertSame('onWorkerRunning', $events[WorkerRunningEvent::class][0]);
    }

    /**
     * An idle worker queues every waiting event, a busy one only a due batch.
     *
     * @return void
     */
    public function testIdleWorkerQueuesEverythingAndBusyWorkerOnlyDueBatches(): void
    {
        $bus        = new BusSpy();
        $clock      = new MockClock('2026-12-01 10:00:00');
        $buffer     = new EventBuffer(new EventSettings($this->parameters([EventSettings::ENABLED => true, EventSettings::ENVIRONMENT => 'lab'])), $bus, $clock, new SpyLogger());
        $subscriber = new BufferFlushSubscriber($buffer);
        $worker     = new Worker([], $bus);

        $buffer->add(Events::opened(1));
        $subscriber->onWorkerRunning(new WorkerRunningEvent($worker, false));
        self::assertSame([], $bus->dispatched);

        $clock->sleep(10);
        $subscriber->onWorkerRunning(new WorkerRunningEvent($worker, false));
        self::assertCount(1, $bus->dispatched);

        $buffer->add(Events::opened(2));
        $subscriber->onWorkerRunning(new WorkerRunningEvent($worker, true));
        self::assertCount(2, $bus->dispatched);

        $buffer->add(Events::opened(3));
        $subscriber->flush();
        self::assertCount(3, $bus->dispatched);

        $buffer->add(Events::opened(4));
        $clock->sleep(10);
        $subscriber->flushWhenDue();
        self::assertCount(4, $bus->dispatched);
    }
}
