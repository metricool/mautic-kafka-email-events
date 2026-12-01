<?php

declare(strict_types=1);

use Mautic\CoreBundle\DependencyInjection\MauticCoreExtension;
use MauticPlugin\KafkaEmailEventsBundle\Command\RelayCommand;
use MauticPlugin\KafkaEmailEventsBundle\DependencyInjection\KafkaEmailEventsExtension;
use MauticPlugin\KafkaEmailEventsBundle\Event\EventIdFactory;
use MauticPlugin\KafkaEmailEventsBundle\Kafka\EventProducer;
use MauticPlugin\KafkaEmailEventsBundle\Kafka\RdKafkaEventProducer;
use Symfony\Component\DependencyInjection\Loader\Configurator\ContainerConfigurator;

use function Symfony\Component\DependencyInjection\Loader\Configurator\service;

return function (ContainerConfigurator $configurator): void {
    $services = $configurator->services()
        ->defaults()
        ->autowire()
        ->autoconfigure()
        ->public();

    $excludes = [
        'Tests',
        'Kafka/DeliveryFailedException.php',
        'Kafka/EncodingFailedException.php',
        'Kafka/KafkaRecord.php',
        'Message/EmailEventBatch.php',
        'vendor',
    ];

    $services->load('MauticPlugin\\KafkaEmailEventsBundle\\', '../')
        ->exclude('../{'.implode(',', array_merge(MauticCoreExtension::DEFAULT_EXCLUDES, $excludes)).'}');

    $services->set(EventIdFactory::class);

    $services->alias(EventProducer::class, RdKafkaEventProducer::class);

    $services->get(RelayCommand::class)
        ->arg('$receiver', service('messenger.transport.'.KafkaEmailEventsExtension::TRANSPORT));
};
