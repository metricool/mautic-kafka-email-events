<?php

declare(strict_types=1);

namespace MauticPlugin\KafkaEmailEventsBundle\Tests\Unit\DependencyInjection;

use MauticPlugin\KafkaEmailEventsBundle\Buffer\EventBuffer;
use MauticPlugin\KafkaEmailEventsBundle\Command\RelayCommand;
use MauticPlugin\KafkaEmailEventsBundle\DependencyInjection\KafkaEmailEventsExtension;
use MauticPlugin\KafkaEmailEventsBundle\Event\EmailEvent;
use MauticPlugin\KafkaEmailEventsBundle\Event\EventIdFactory;
use MauticPlugin\KafkaEmailEventsBundle\EventListener\BufferFlushSubscriber;
use MauticPlugin\KafkaEmailEventsBundle\Kafka\EventProducer;
use MauticPlugin\KafkaEmailEventsBundle\Kafka\KafkaRecord;
use MauticPlugin\KafkaEmailEventsBundle\Kafka\RdKafkaEventProducer;
use MauticPlugin\KafkaEmailEventsBundle\Message\EmailEventBatch;
use MauticPlugin\KafkaEmailEventsBundle\Messenger\EmailEventBatchSerializer;
use PHPUnit\Framework\TestCase;
use Symfony\Component\DependencyInjection\ContainerBuilder;
use Symfony\Component\DependencyInjection\Reference;

final class KafkaEmailEventsExtensionTest extends TestCase
{
    /**
     * Batches go to the plugin's own transport, never to Mautic's email, hit or failed queues.
     *
     * @return void
     */
    public function testBatchesAreRoutedToTheirOwnTransport(): void
    {
        $container = new ContainerBuilder();
        (new KafkaEmailEventsExtension())->prepend($container);

        self::assertSame([
            [
                'messenger' => [
                    'transports' => ['email_events' => KafkaEmailEventsExtension::transportConfiguration()],
                    'routing'    => [EmailEventBatch::class => 'email_events'],
                ],
            ],
        ], $container->getExtensionConfig('framework'));
    }

    /**
     * The services are registered, value objects are not, the id factory is despite Mautic excluding Event folders, the relay reads the plugin's own transport and writes through librdkafka.
     *
     * @return void
     */
    public function testServicesAreRegistered(): void
    {
        $container = new ContainerBuilder();
        (new KafkaEmailEventsExtension())->load([], $container);

        self::assertTrue($this->isService($container, EventBuffer::class));
        self::assertTrue($this->isService($container, BufferFlushSubscriber::class));
        self::assertTrue($this->isService($container, EventIdFactory::class));
        self::assertFalse($this->isService($container, EmailEvent::class));
        self::assertFalse($this->isService($container, EmailEventBatch::class));
        self::assertFalse($this->isService($container, KafkaRecord::class));
        self::assertSame(RdKafkaEventProducer::class, (string) $container->getAlias(EventProducer::class));

        $receiver = $container->getDefinition(RelayCommand::class)->getArgument('$receiver');
        self::assertInstanceOf(Reference::class, $receiver);
        self::assertSame('messenger.transport.email_events', (string) $receiver);
    }

    /**
     * The transport has its own exchange and queue, the queue is capped by size and rejects new batches when full, publishes are confirmed, failures are never retried through delay queues, and the body is plain JSON.
     *
     * @return void
     */
    public function testTransportHasItsOwnCappedAndConfirmedQueue(): void
    {
        self::assertSame([
            'dsn'        => '%env(messenger-nullable:MAUTIC_MESSENGER_DSN_EMAIL_EVENTS)%',
            'serializer' => EmailEventBatchSerializer::class,
            'options'    => [
                'exchange' => ['name' => 'email_events'],
                'queues'   => [
                    'email_events' => [
                        'arguments' => [
                            'x-max-length-bytes' => 500_000_000,
                            'x-overflow'         => 'reject-publish',
                        ],
                    ],
                ],
                'confirm_timeout' => 5,
            ],
            'retry_strategy' => ['max_retries' => 0],
        ], KafkaEmailEventsExtension::transportConfiguration());
    }

    /**
     * Whether a class is a real service, not missing and not one Symfony registered only to mark it excluded.
     *
     * @param ContainerBuilder $container Container with the plugin's services loaded
     * @param string           $id        Service id
     *
     * @return bool True when the class is a service
     */
    private function isService(ContainerBuilder $container, string $id): bool
    {
        return $container->hasDefinition($id) && !$container->getDefinition($id)->hasTag('container.excluded');
    }
}
