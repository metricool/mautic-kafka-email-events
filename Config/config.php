<?php

declare(strict_types=1);

return [
    'name'        => 'Kafka Email Events',
    'description' => 'Sends Mautic\'s email events to Apache Kafka as Avro records.',
    'version'     => '0.1.0',
    'author'      => 'Metricool',
    'parameters'  => [
        'messenger_dsn_email_events'               => '',
        'kafka_email_events_enabled'               => false,
        'kafka_email_events_environment'           => '',
        'kafka_email_events_batch_size'            => 500,
        'kafka_email_events_batch_max_age_seconds' => 10,
        'kafka_email_events_user_id_field'         => '',
        'kafka_email_events_plan_fields'           => [],
        'kafka_email_events_unsubscribe_sources'   => [],
        'kafka_email_events_unsubscribe_reasons'   => [],
        'kafka_email_events_brokers'               => '',
        'kafka_email_events_topic'                 => '',
        'kafka_email_events_schema_id'             => 0,
        'kafka_email_events_security_protocol'     => 'plaintext',
        'kafka_email_events_sasl_mechanism'        => '',
        'kafka_email_events_ca_file'               => '',
        'kafka_email_events_delivery_timeout_ms'   => 30000,
    ],
];
