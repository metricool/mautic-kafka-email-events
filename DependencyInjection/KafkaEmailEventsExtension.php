<?php

declare(strict_types=1);

namespace MauticPlugin\KafkaEmailEventsBundle\DependencyInjection;

use MauticPlugin\KafkaEmailEventsBundle\Message\EmailEventBatch;
use MauticPlugin\KafkaEmailEventsBundle\Messenger\EmailEventBatchSerializer;
use Symfony\Component\Config\FileLocator;
use Symfony\Component\DependencyInjection\ContainerBuilder;
use Symfony\Component\DependencyInjection\Extension\Extension;
use Symfony\Component\DependencyInjection\Extension\PrependExtensionInterface;
use Symfony\Component\DependencyInjection\Loader\PhpFileLoader;

final class KafkaEmailEventsExtension extends Extension implements PrependExtensionInterface
{
    public const TRANSPORT = 'email_events';

    public const QUEUE_MAX_BYTES = 500_000_000;

    public const CONFIRM_TIMEOUT_SECONDS = 5;

    /**
     * Load the plugin's service definitions.
     *
     * @param mixed[]          $configs   Merged bundle configuration, unused
     * @param ContainerBuilder $container Container to register the services in
     *
     * @return void
     */
    public function load(array $configs, ContainerBuilder $container): void
    {
        $loader = new PhpFileLoader($container, new FileLocator(__DIR__.'/../Config'));
        $loader->load('services.php');
    }

    /**
     * Add the plugin's own Messenger transport, with a capped queue, and route event batches to it.
     *
     * @param ContainerBuilder $container Container whose framework configuration gets the transport
     *
     * @return void
     */
    public function prepend(ContainerBuilder $container): void
    {
        $container->prependExtensionConfig('framework', [
            'messenger' => [
                'transports' => [
                    self::TRANSPORT => self::transportConfiguration(),
                ],
                'routing' => [
                    EmailEventBatch::class => self::TRANSPORT,
                ],
            ],
        ]);
    }

    /**
     * Return the transport configuration: its own exchange and queue, a size cap that rejects new batches, and publish confirms.
     *
     * @return array<string, mixed> Messenger transport configuration
     */
    public static function transportConfiguration(): array
    {
        return [
            'dsn'        => '%env(messenger-nullable:MAUTIC_MESSENGER_DSN_EMAIL_EVENTS)%',
            'serializer' => EmailEventBatchSerializer::class,
            'options'    => [
                'exchange' => ['name' => self::TRANSPORT],
                'queues'   => [
                    self::TRANSPORT => [
                        'arguments' => [
                            'x-max-length-bytes' => self::QUEUE_MAX_BYTES,
                            'x-overflow'         => 'reject-publish',
                        ],
                    ],
                ],
                'confirm_timeout' => self::CONFIRM_TIMEOUT_SECONDS,
            ],
            'retry_strategy' => ['max_retries' => 0],
        ];
    }
}
