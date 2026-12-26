<?php

declare(strict_types=1);

namespace MauticPlugin\KafkaEmailEventsBundle\Tests\Unit\EventListener;

use MauticPlugin\KafkaEmailEventsBundle\Buffer\EventBuffer;
use MauticPlugin\KafkaEmailEventsBundle\EventListener\BufferFlushSubscriber;
use MauticPlugin\KafkaEmailEventsBundle\Logging\FailureLog;
use MauticPlugin\KafkaEmailEventsBundle\Message\EmailEventBatch;
use MauticPlugin\KafkaEmailEventsBundle\Settings\EventSettings;
use MauticPlugin\KafkaEmailEventsBundle\Tests\Unit\AbstractParametersTestCase;
use MauticPlugin\KafkaEmailEventsBundle\Tests\Unit\BusSpy;
use MauticPlugin\KafkaEmailEventsBundle\Tests\Unit\Events;
use MauticPlugin\KafkaEmailEventsBundle\Tests\Unit\SpyLogger;
use PHPUnit\Framework\Attributes\DataProvider;
use Symfony\Component\Clock\MockClock;
use Symfony\Component\Console\ConsoleEvents;
use Symfony\Component\EventDispatcher\EventDispatcher;
use Symfony\Component\HttpKernel\KernelEvents;
use Symfony\Component\Messenger\Envelope;
use Symfony\Component\Messenger\Event\WorkerMessageHandledEvent;
use Symfony\Component\Messenger\Event\WorkerRunningEvent;
use Symfony\Component\Messenger\Event\WorkerStoppedEvent;
use Symfony\Component\Messenger\Worker;
use Symfony\Contracts\EventDispatcher\Event;

final class BufferFlushSubscriberTest extends AbstractParametersTestCase
{
    /**
     * The end of a request, a command or a worker queues everything, worker activity checks the batch age, and every handler runs after the other listeners.
     *
     * @return void
     */
    public function testListensLastToTheEndOfEveryUnitOfWorkAndToWorkerActivity(): void
    {
        self::assertSame([
            KernelEvents::TERMINATE          => ['flush', -1024],
            ConsoleEvents::TERMINATE         => ['flush', -1024],
            WorkerStoppedEvent::class        => ['flush', -1024],
            WorkerMessageHandledEvent::class => ['flushWhenDue', -1024],
            WorkerRunningEvent::class        => ['onWorkerRunning', -1024],
        ], BufferFlushSubscriber::getSubscribedEvents());
    }

    /**
     * The end of a unit of work queues every waiting event, those added by the listeners that run before it included.
     *
     * @param string $eventName Name of the event that ends the unit of work
     *
     * @return void
     */
    #[DataProvider('endOfWorkEventNames')]
    public function testEndOfWorkQueuesEveryWaitingEvent(string $eventName): void
    {
        $bus        = new BusSpy();
        $buffer     = $this->buffer($bus, new MockClock('2026-12-01 10:00:00'));
        $dispatcher = $this->dispatcher($buffer);
        $dispatcher->addListener($eventName, static function () use ($buffer): void {
            $buffer->add(Events::opened(2));
        });

        $buffer->add(Events::opened(1));
        $dispatcher->dispatch(new Event(), $eventName);

        self::assertEquals([new EmailEventBatch([Events::opened(1), Events::opened(2)])], $bus->dispatchedMessages());
        self::assertSame(0, $buffer->waitingCount());
    }

    /**
     * Return the names of the events that end a request, a command and a worker.
     *
     * @return iterable<string, array{string}> Event names by case
     */
    public static function endOfWorkEventNames(): iterable
    {
        yield 'request' => [KernelEvents::TERMINATE];
        yield 'command' => [ConsoleEvents::TERMINATE];
        yield 'worker' => [WorkerStoppedEvent::class];
    }

    /**
     * A handled message queues the waiting events only once the oldest one is due.
     *
     * @return void
     */
    public function testHandledMessageQueuesOnlyADueBatch(): void
    {
        $bus                 = new BusSpy();
        $clock               = new MockClock('2026-12-01 10:00:00');
        $buffer              = $this->buffer($bus, $clock);
        $dispatcher          = $this->dispatcher($buffer);
        $messageHandledEvent = new WorkerMessageHandledEvent(new Envelope(new \stdClass()), 'lab');

        $buffer->add(Events::opened(1));
        $clock->sleep(9);
        $dispatcher->dispatch($messageHandledEvent);
        self::assertSame(1, $buffer->waitingCount());

        $clock->sleep(1);
        $dispatcher->dispatch($messageHandledEvent);

        self::assertEquals([new EmailEventBatch([Events::opened(1)])], $bus->dispatchedMessages());
        self::assertSame(0, $buffer->waitingCount());
    }

    /**
     * A busy worker queues the waiting events only once the oldest one is due.
     *
     * @return void
     */
    public function testBusyWorkerQueuesOnlyADueBatch(): void
    {
        $bus             = new BusSpy();
        $clock           = new MockClock('2026-12-01 10:00:00');
        $buffer          = $this->buffer($bus, $clock);
        $dispatcher      = $this->dispatcher($buffer);
        $busyWorkerEvent = new WorkerRunningEvent(new Worker([], $bus), false);

        $buffer->add(Events::opened(1));
        $clock->sleep(9);
        $dispatcher->dispatch($busyWorkerEvent);
        self::assertSame(1, $buffer->waitingCount());

        $clock->sleep(1);
        $dispatcher->dispatch($busyWorkerEvent);

        self::assertEquals([new EmailEventBatch([Events::opened(1)])], $bus->dispatchedMessages());
        self::assertSame(0, $buffer->waitingCount());
    }

    /**
     * An idle worker queues every waiting event at once, due or not.
     *
     * @return void
     */
    public function testIdleWorkerQueuesEveryWaitingEvent(): void
    {
        $bus        = new BusSpy();
        $buffer     = $this->buffer($bus, new MockClock('2026-12-01 10:00:00'));
        $dispatcher = $this->dispatcher($buffer);

        $buffer->add(Events::opened(1));
        $buffer->add(Events::opened(2));
        $dispatcher->dispatch(new WorkerRunningEvent(new Worker([], $bus), true));

        self::assertEquals([new EmailEventBatch([Events::opened(1), Events::opened(2)])], $bus->dispatchedMessages());
        self::assertSame(0, $buffer->waitingCount());
    }

    /**
     * Return a buffer switched on, with a batch size of 3 and an age limit of 10 seconds.
     *
     * @param BusSpy    $bus   Bus that receives the batches
     * @param MockClock $clock Clock for the batch age
     *
     * @return EventBuffer The buffer
     */
    private function buffer(BusSpy $bus, MockClock $clock): EventBuffer
    {
        $settings = new EventSettings($this->parameters([
            EventSettings::ENABLED               => true,
            EventSettings::ENVIRONMENT           => 'lab',
            EventSettings::BATCH_SIZE            => 3,
            EventSettings::BATCH_MAX_AGE_SECONDS => 10,
        ]));

        return new EventBuffer($settings, $bus, $clock, new FailureLog(new SpyLogger()));
    }

    /**
     * Return an event dispatcher with the subscriber registered on the buffer.
     *
     * @param EventBuffer $buffer Buffer the subscriber queues
     *
     * @return EventDispatcher The dispatcher
     */
    private function dispatcher(EventBuffer $buffer): EventDispatcher
    {
        $dispatcher = new EventDispatcher();
        $dispatcher->addSubscriber(new BufferFlushSubscriber($buffer));

        return $dispatcher;
    }
}
