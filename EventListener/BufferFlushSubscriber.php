<?php

declare(strict_types=1);

namespace MauticPlugin\KafkaEmailEventsBundle\EventListener;

use MauticPlugin\KafkaEmailEventsBundle\Buffer\EventBuffer;
use MauticPlugin\KafkaEmailEventsBundle\Buffer\UnconfirmedSends;
use MauticPlugin\KafkaEmailEventsBundle\Logging\LostEventLog;
use Symfony\Component\Console\ConsoleEvents;
use Symfony\Component\EventDispatcher\EventSubscriberInterface;
use Symfony\Component\HttpKernel\KernelEvents;
use Symfony\Component\Messenger\Event\WorkerMessageHandledEvent;
use Symfony\Component\Messenger\Event\WorkerRunningEvent;
use Symfony\Component\Messenger\Event\WorkerStoppedEvent;

final class BufferFlushSubscriber implements EventSubscriberInterface
{
    /**
     * Queue buffered events when a request, a command or a worker ends, and when a worker goes idle or its batch is due.
     *
     * @param UnconfirmedSends $unconfirmedSends Sends that can still fail, checked before each queueing
     * @param EventBuffer      $buffer           Buffer of waiting events
     * @param LostEventLog     $lostEventLog     Log for events that could not be collected
     */
    public function __construct(
        private readonly UnconfirmedSends $unconfirmedSends,
        private readonly EventBuffer $buffer,
        private readonly LostEventLog $lostEventLog,
    ) {
    }

    /**
     * Return the events that end a unit of work, and the worker events that check the batch age.
     *
     * @return array<string, array{0: string, 1: int}> Event names with their handler and priority
     */
    public static function getSubscribedEvents(): array
    {
        return [
            KernelEvents::TERMINATE           => ['finishWork', -1024],
            ConsoleEvents::TERMINATE          => ['finishWork', -1024],
            WorkerStoppedEvent::class         => ['finishWork', -1024],
            WorkerMessageHandledEvent::class  => ['flushWhenDue', -1024],
            WorkerRunningEvent::class         => ['onWorkerRunning', -1024],
        ];
    }

    /**
     * Queue every waiting event, and log the lost ones the log does not have yet.
     *
     * @return void
     */
    public function finishWork(): void
    {
        $this->flush();
        $this->lostEventLog->writeLostCount();
    }

    /**
     * Queue the waiting events if the oldest one is due.
     *
     * @return void
     */
    public function flushWhenDue(): void
    {
        $this->unconfirmedSends->confirmWhenDue();
        $this->buffer->flushWhenDue();
    }

    /**
     * Queue every waiting event when the worker has nothing to do, otherwise only when the batch is due.
     *
     * @param WorkerRunningEvent $event Worker loop event
     *
     * @return void
     */
    public function onWorkerRunning(WorkerRunningEvent $event): void
    {
        if ($event->isWorkerIdle()) {
            $this->flush();
        }

        $this->flushWhenDue();
    }

    /**
     * Queue every waiting event.
     *
     * @return void
     */
    private function flush(): void
    {
        $this->unconfirmedSends->confirmAll();
        $this->buffer->flush();
    }
}
