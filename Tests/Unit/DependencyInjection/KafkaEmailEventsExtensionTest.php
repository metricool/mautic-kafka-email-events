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

        $messenger = $container->getExtensionConfig('framework')[0]['messenger'];

        self::assertSame(['email_events' => KafkaEmailEventsExtension::transportConfiguration()], $messenger['transports']);
        self::assertSame([EmailEventBatch::class => 'email_events'], $messenger['routing']);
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
        self::assertSame('messenger.transport.email_events', (string) $container->getDefinition(RelayCommand::class)->getArgument('$receiver'));
    }

    /**
     * The queue is capped and rejects new batches when full, publishes are confirmed, failures are never retried through delay queues, and the body is plain JSON.
     *
     * @return void
     */
    public function testQueueIsCappedAndConfirmed(): void
    {
        $transport = KafkaEmailEventsExtension::transportConfiguration();

        self::assertSame('%env(messenger-nullable:MAUTIC_MESSENGER_DSN_EMAIL_EVENTS)%', $transport['dsn']);
        self::assertSame(EmailEventBatchSerializer::class, $transport['serializer']);
        self::assertSame(['x-max-length' => 200, 'x-overflow' => 'reject-publish'], $transport['options']['queues']['email_events']['arguments']);
        self::assertSame(5, $transport['options']['confirm_timeout']);
        self::assertSame(['max_retries' => 0], $transport['retry_strategy']);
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
