<?php

declare(strict_types=1);

namespace MauticPlugin\KafkaEmailEventsBundle\Tests\Unit\EventListener;

use MauticPlugin\KafkaEmailEventsBundle\Buffer\EventBuffer;
use MauticPlugin\KafkaEmailEventsBundle\Buffer\UnconfirmedSends;
use MauticPlugin\KafkaEmailEventsBundle\EventListener\BufferFlushSubscriber;
use MauticPlugin\KafkaEmailEventsBundle\Logging\FailureLog;
use MauticPlugin\KafkaEmailEventsBundle\Logging\LostEventLog;
use MauticPlugin\KafkaEmailEventsBundle\Message\EmailEventBatch;
use MauticPlugin\KafkaEmailEventsBundle\Settings\EventSettings;
use MauticPlugin\KafkaEmailEventsBundle\Tests\Unit\AbstractRecordsTestCase;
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

final class BufferFlushSubscriberTest extends AbstractRecordsTestCase
{
    /**
     * The end of a request, a command or a worker queues everything, worker activity checks the batch age, and every handler runs after the other listeners.
     *
     * @return void
     */
    public function testListensLastToTheEndOfEveryUnitOfWorkAndToWorkerActivity(): void
    {
        self::assertSame([
            KernelEvents::TERMINATE          => ['finishWork', -1024],
            ConsoleEvents::TERMINATE         => ['finishWork', -1024],
            WorkerStoppedEvent::class        => ['finishWork', -1024],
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
     * The end of a request, a command or a worker, and an idle worker, check the waiting sends before they queue, so the last sends go out too.
     *
     * @param object      $event     Event that ends the work
     * @param string|null $eventName Name of the event, its class when null
     *
     * @return void
     */
    #[DataProvider('endsOfWork')]
    public function testEndOfWorkChecksTheWaitingSendsFirst(object $event, ?string $eventName): void
    {
        $bus              = new BusSpy();
        $clock            = new MockClock('2026-12-01 10:00:00');
        $buffer           = $this->buffer($bus, $clock);
        $unconfirmedSends = $this->unconfirmedSends($buffer, $clock);
        $this->database->saveSendRecord(1);
        $unconfirmedSends->add(1, Events::opened(1));
        $unconfirmedSends->add(2, Events::opened(2));

        $this->dispatcher($buffer, $unconfirmedSends)->dispatch($event, $eventName);

        self::assertEquals([new EmailEventBatch([Events::opened(1)])], $bus->dispatchedMessages());
        self::assertSame(0, $unconfirmedSends->waitingCount());
    }

    /**
     * Return the events after which no send can fail any more.
     *
     * @return iterable<string, array{object, string|null}> Event and name by case
     */
    public static function endsOfWork(): iterable
    {
        yield 'request' => [new Event(), KernelEvents::TERMINATE];
        yield 'command' => [new Event(), ConsoleEvents::TERMINATE];
        yield 'worker' => [new Event(), WorkerStoppedEvent::class];
        yield 'idle worker' => [new WorkerRunningEvent(new Worker([], new BusSpy()), true), null];
    }

    /**
     * A busy worker checks only the sends that had their time to fail.
     *
     * @param object $event Event of a busy worker
     *
     * @return void
     */
    #[DataProvider('busyWorkerEvents')]
    public function testBusyWorkerChecksOnlySendsThatAreDue(object $event): void
    {
        $clock            = new MockClock('2026-12-01 10:00:00');
        $buffer           = $this->buffer(new BusSpy(), $clock);
        $unconfirmedSends = $this->unconfirmedSends($buffer, $clock);
        $dispatcher       = $this->dispatcher($buffer, $unconfirmedSends);
        $this->database->saveSendRecord(1);
        $unconfirmedSends->add(1, Events::opened(1));

        $clock->sleep(10);
        $dispatcher->dispatch($event);
        $waitingAfterTenSeconds = $unconfirmedSends->waitingCount();
        $clock->sleep(10);
        $dispatcher->dispatch($event);

        self::assertSame([1, 0, 1], [$waitingAfterTenSeconds, $unconfirmedSends->waitingCount(), $buffer->waitingCount()]);
    }

    /**
     * Return the events of a worker that has more to do.
     *
     * @return iterable<string, array{object}> Event by case
     */
    public static function busyWorkerEvents(): iterable
    {
        yield 'message handled' => [new WorkerMessageHandledEvent(new Envelope(new \stdClass()), 'lab')];
        yield 'loop' => [new WorkerRunningEvent(new Worker([], new BusSpy()), false)];
    }

    /**
     * The end of the work logs every lost event the log does not have yet, those its last check loses included.
     *
     * @param string $eventName Name of the event that ends the unit of work
     *
     * @return void
     */
    #[DataProvider('endOfWorkEventNames')]
    public function testEndOfWorkLogsTheRestOfTheLostEvents(string $eventName): void
    {
        $logger           = new SpyLogger();
        $clock            = new MockClock('2026-12-01 10:00:00');
        $buffer           = $this->buffer(new BusSpy(), $clock);
        $lostEventLog     = new LostEventLog(new FailureLog($logger), $clock);
        $unconfirmedSends = new UnconfirmedSends($buffer, $this->records(), $clock, $lostEventLog);
        $this->database->connection->executeStatement('DROP TABLE test_email_stats');
        $lostEventLog->add(new \RuntimeException());
        $unconfirmedSends->add(1, Events::opened(1));
        $unconfirmedSends->add(2, Events::opened(2));

        $this->dispatcher($buffer, $unconfirmedSends, $lostEventLog)->dispatch(new Event(), $eventName);

        self::assertSame([1, 2], array_map(static fn (array $record): mixed => $record['context']['count'], $logger->records));
    }

    /**
     * A worker that goes on, idle or not, keeps to one line a minute.
     *
     * @param object $event Event of a worker that goes on
     *
     * @return void
     */
    #[DataProvider('workerEvents')]
    public function testAWorkerThatGoesOnLogsNoRest(object $event): void
    {
        $logger       = new SpyLogger();
        $clock        = new MockClock('2026-12-01 10:00:00');
        $lostEventLog = new LostEventLog(new FailureLog($logger), $clock);
        $lostEventLog->add(new \RuntimeException());
        $lostEventLog->add(new \RuntimeException());

        $this->dispatcher($this->buffer(new BusSpy(), $clock), null, $lostEventLog)->dispatch($event);

        self::assertCount(1, $logger->records);
    }

    /**
     * Return the events of a worker that goes on.
     *
     * @return iterable<string, array{object}> Event by case
     */
    public static function workerEvents(): iterable
    {
        yield from self::busyWorkerEvents();
        yield 'idle' => [new WorkerRunningEvent(new Worker([], new BusSpy()), true)];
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
     * @param EventBuffer           $buffer           Buffer the subscriber queues
     * @param UnconfirmedSends|null $unconfirmedSends Sends the subscriber checks, none when null
     * @param LostEventLog|null     $lostEventLog     Log of the lost events, an empty one when null
     *
     * @return EventDispatcher The dispatcher
     */
    private function dispatcher(EventBuffer $buffer, ?UnconfirmedSends $unconfirmedSends = null, ?LostEventLog $lostEventLog = null): EventDispatcher
    {
        $dispatcher = new EventDispatcher();
        $dispatcher->addSubscriber(new BufferFlushSubscriber(
            $unconfirmedSends ?? $this->unconfirmedSends($buffer, new MockClock()),
            $buffer,
            $lostEventLog ?? new LostEventLog(new FailureLog(new SpyLogger()), new MockClock()),
        ));

        return $dispatcher;
    }

    /**
     * Return sends that wait for their check on the test's database.
     *
     * @param EventBuffer $buffer Buffer for the sends that happened
     * @param MockClock   $clock  Clock for the wait
     *
     * @return UnconfirmedSends The sends
     */
    private function unconfirmedSends(EventBuffer $buffer, MockClock $clock): UnconfirmedSends
    {
        return new UnconfirmedSends($buffer, $this->records(), $clock, new LostEventLog(new FailureLog(new SpyLogger()), $clock));
    }
}
