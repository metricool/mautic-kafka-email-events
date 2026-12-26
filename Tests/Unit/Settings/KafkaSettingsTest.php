<?php

declare(strict_types=1);

namespace MauticPlugin\KafkaEmailEventsBundle\Tests\Unit\Settings;

use MauticPlugin\KafkaEmailEventsBundle\Settings\KafkaSettings;
use MauticPlugin\KafkaEmailEventsBundle\Tests\Unit\AbstractParametersTestCase;
use PHPUnit\Framework\Attributes\DataProvider;

final class KafkaSettingsTest extends AbstractParametersTestCase
{
    /**
     * SASL values the environment held before the test, put back afterwards.
     *
     * @var array<string, array{env: mixed, server: mixed, process: string|false}>
     */
    private array $saslValuesBeforeTest = [];

    /**
     * Keep the SASL values the environment already holds, then start every test without them.
     *
     * @return void
     */
    protected function setUp(): void
    {
        foreach ([KafkaSettings::SASL_USERNAME_ENV, KafkaSettings::SASL_PASSWORD_ENV] as $name) {
            $this->saslValuesBeforeTest[$name] = ['env' => $_ENV[$name] ?? null, 'server' => $_SERVER[$name] ?? null, 'process' => getenv($name)];
            $this->removeVariable($name);
        }
    }

    /**
     * Remove the SASL values a test set and put back the ones the environment held before.
     *
     * @return void
     */
    protected function tearDown(): void
    {
        foreach ($this->saslValuesBeforeTest as $name => $valuesBeforeTest) {
            $this->removeVariable($name);
            if (null !== $valuesBeforeTest['env']) {
                $_ENV[$name] = $valuesBeforeTest['env'];
            }
            if (null !== $valuesBeforeTest['server']) {
                $_SERVER[$name] = $valuesBeforeTest['server'];
            }
            if (false !== $valuesBeforeTest['process']) {
                putenv($name.'='.$valuesBeforeTest['process']);
            }
        }
    }

    /**
     * Nothing is set by default: no brokers, no topic, no schema id, plaintext security and a 30 second timeout.
     *
     * @return void
     */
    public function testNothingIsSetByDefault(): void
    {
        $settings = new KafkaSettings($this->parameters([]));

        self::assertFalse($settings->isComplete());
        self::assertSame('', $settings->brokers());
        self::assertSame('', $settings->topic());
        self::assertSame(0, $settings->schemaId());
        self::assertSame('plaintext', $settings->securityProtocol());
        self::assertSame('', $settings->saslMechanism());
        self::assertSame('', $settings->caFile());
        self::assertSame(30000, $settings->deliveryTimeoutMs());
        self::assertSame('', $settings->saslUsername());
        self::assertSame('', $settings->saslPassword());
    }

    /**
     * The relay needs brokers, a topic and a schema id, and nothing else.
     *
     * @return void
     */
    public function testCompleteNeedsBrokersTopicAndSchemaId(): void
    {
        $completeValues = [KafkaSettings::BROKERS => 'kafka:9092', KafkaSettings::TOPIC => 'email-events', KafkaSettings::SCHEMA_ID => '7'];

        self::assertTrue((new KafkaSettings($this->parameters($completeValues)))->isComplete());
        self::assertTrue((new KafkaSettings($this->parameters([KafkaSettings::SCHEMA_ID => 1] + $completeValues)))->isComplete());
        self::assertFalse((new KafkaSettings($this->parameters([KafkaSettings::BROKERS => ' '] + $completeValues)))->isComplete());
        self::assertFalse((new KafkaSettings($this->parameters([KafkaSettings::TOPIC => ''] + $completeValues)))->isComplete());
        self::assertFalse((new KafkaSettings($this->parameters([KafkaSettings::TOPIC => '  '] + $completeValues)))->isComplete());
        self::assertFalse((new KafkaSettings($this->parameters([KafkaSettings::SCHEMA_ID => 0] + $completeValues)))->isComplete());
        self::assertFalse((new KafkaSettings($this->parameters([KafkaSettings::SCHEMA_ID => -3] + $completeValues)))->isComplete());
        self::assertFalse((new KafkaSettings($this->parameters([KafkaSettings::SCHEMA_ID => 'abc'] + $completeValues)))->isComplete());
    }

    /**
     * Brokers, topic, SASL mechanism and CA file are trimmed, and the mechanism is upper case.
     *
     * @return void
     */
    public function testTextValuesAreTrimmed(): void
    {
        $settings = new KafkaSettings($this->parameters([
            KafkaSettings::BROKERS        => ' kafka-1:9092,kafka-2:9092 ',
            KafkaSettings::TOPIC          => ' email-events ',
            KafkaSettings::SASL_MECHANISM => ' plain ',
            KafkaSettings::CA_FILE        => ' /etc/kafka/ca.crt ',
        ]));

        self::assertSame('kafka-1:9092,kafka-2:9092', $settings->brokers());
        self::assertSame('email-events', $settings->topic());
        self::assertSame('PLAIN', $settings->saslMechanism());
        self::assertSame('/etc/kafka/ca.crt', $settings->caFile());
    }

    /**
     * Without a CA file and a SASL mechanism the producer gets neither, even when the environment holds credentials.
     *
     * @return void
     */
    public function testProducerConfigurationLeavesOutWhatIsNotSet(): void
    {
        $_ENV[KafkaSettings::SASL_USERNAME_ENV] = 'example-user';

        $settings = new KafkaSettings($this->parameters([KafkaSettings::BROKERS => 'kafka:9092']));

        self::assertSame([
            'metadata.broker.list' => 'kafka:9092',
            'security.protocol'    => 'plaintext',
            'acks'                 => 'all',
            'enable.idempotence'   => 'true',
            'compression.type'     => 'lz4',
            'linger.ms'            => '20',
            'message.timeout.ms'   => '30000',
        ], $settings->producerConfiguration());
    }

    /**
     * With a sign-in the producer gets the CA file, the mechanism and the credentials from the environment.
     *
     * @return void
     */
    public function testProducerConfigurationHoldsTheSignIn(): void
    {
        $_ENV[KafkaSettings::SASL_USERNAME_ENV] = 'example-user';
        $_ENV[KafkaSettings::SASL_PASSWORD_ENV] = 'example-password-not-real';

        $configuration = (new KafkaSettings($this->parameters([
            KafkaSettings::BROKERS             => 'kafka:9092',
            KafkaSettings::SECURITY_PROTOCOL   => 'SASL_SSL',
            KafkaSettings::SASL_MECHANISM      => 'SCRAM-SHA-512',
            KafkaSettings::CA_FILE             => '/etc/kafka/ca.crt',
            KafkaSettings::DELIVERY_TIMEOUT_MS => 5000,
        ])))->producerConfiguration();

        self::assertSame('sasl_ssl', $configuration['security.protocol']);
        self::assertSame('/etc/kafka/ca.crt', $configuration['ssl.ca.location']);
        self::assertSame('SCRAM-SHA-512', $configuration['sasl.mechanisms']);
        self::assertSame('example-user', $configuration['sasl.username']);
        self::assertSame('example-password-not-real', $configuration['sasl.password']);
        self::assertSame('5000', $configuration['message.timeout.ms']);
    }

    /**
     * Number values of the text settings come back as their text, and lists are ignored.
     *
     * @return void
     */
    public function testScalarTextValuesAreReadAsText(): void
    {
        $settings = new KafkaSettings($this->parameters([
            KafkaSettings::BROKERS => ['kafka:9092'],
            KafkaSettings::TOPIC   => 2026,
        ]));

        self::assertSame('', $settings->brokers());
        self::assertSame('2026', $settings->topic());
    }

    /**
     * Security defaults to plaintext, names are normalised, and the timeout is at least one second.
     *
     * @return void
     */
    public function testSecurityAndTimeoutAreNormalised(): void
    {
        $settingsWithValues = new KafkaSettings($this->parameters([
            KafkaSettings::SECURITY_PROTOCOL   => ' SASL_SSL ',
            KafkaSettings::SASL_MECHANISM      => 'scram-sha-512',
            KafkaSettings::DELIVERY_TIMEOUT_MS => 10,
        ]));

        self::assertSame('plaintext', (new KafkaSettings($this->parameters([KafkaSettings::SECURITY_PROTOCOL => '  '])))->securityProtocol());
        self::assertSame('sasl_ssl', $settingsWithValues->securityProtocol());
        self::assertSame('SCRAM-SHA-512', $settingsWithValues->saslMechanism());
        self::assertSame(1000, $settingsWithValues->deliveryTimeoutMs());
    }

    /**
     * The schema id is a whole number of at least 0, and 0 when it is not numeric.
     *
     * @param mixed $configuredValue  Configured schema id
     * @param int   $expectedSchemaId Schema id expected
     *
     * @return void
     */
    #[DataProvider('schemaIds')]
    public function testSchemaIdIsNeverNegative(mixed $configuredValue, int $expectedSchemaId): void
    {
        self::assertSame($expectedSchemaId, (new KafkaSettings($this->parameters([KafkaSettings::SCHEMA_ID => $configuredValue])))->schemaId());
    }

    /**
     * Return configured schema ids with the schema id each one gives.
     *
     * @return iterable<string, array{mixed, int}> Configured value and schema id by case
     */
    public static function schemaIds(): iterable
    {
        yield 'numeric text' => ['7', 7];
        yield 'number' => [7, 7];
        yield 'one' => [1, 1];
        yield 'zero' => [0, 0];
        yield 'negative' => [-3, 0];
        yield 'not numeric' => ['abc', 0];
        yield 'empty' => [null, 0];
    }

    /**
     * The delivery timeout keeps numeric values of at least 1000 and falls back to 30000 otherwise.
     *
     * @param mixed $configuredValue   Configured timeout
     * @param int   $expectedTimeoutMs Timeout in milliseconds expected
     *
     * @return void
     */
    #[DataProvider('deliveryTimeouts')]
    public function testDeliveryTimeoutIsAtLeastOneSecond(mixed $configuredValue, int $expectedTimeoutMs): void
    {
        self::assertSame($expectedTimeoutMs, (new KafkaSettings($this->parameters([KafkaSettings::DELIVERY_TIMEOUT_MS => $configuredValue])))->deliveryTimeoutMs());
    }

    /**
     * Return configured delivery timeouts with the timeout each one gives.
     *
     * @return iterable<string, array{mixed, int}> Configured value and timeout by case
     */
    public static function deliveryTimeouts(): iterable
    {
        yield 'below the minimum' => [999, 1000];
        yield 'the minimum' => [1000, 1000];
        yield 'above the minimum' => [1001, 1001];
        yield 'numeric text' => ['5000', 5000];
        yield 'not numeric' => ['soon', 30000];
        yield 'empty' => [null, 30000];
    }

    /**
     * SASL credentials come only from the environment, never from Mautic's configuration.
     *
     * @return void
     */
    public function testSaslCredentialsComeOnlyFromTheEnvironment(): void
    {
        $settings = new KafkaSettings($this->parameters([KafkaSettings::SASL_USERNAME_ENV => 'example-config-user']));
        self::assertSame('', $settings->saslUsername());

        $_ENV[KafkaSettings::SASL_USERNAME_ENV] = 'example-user';
        putenv(KafkaSettings::SASL_PASSWORD_ENV.'=example-password-not-real');

        self::assertSame('example-user', $settings->saslUsername());
        self::assertSame('example-password-not-real', $settings->saslPassword());
    }

    /**
     * A SASL value is read from $_ENV first, then $_SERVER, then the process, and an empty value is skipped.
     *
     * @return void
     */
    public function testSaslValuesFollowTheEnvironmentOrder(): void
    {
        $settings = new KafkaSettings($this->parameters([]));

        putenv(KafkaSettings::SASL_USERNAME_ENV.'=example-process-user');
        self::assertSame('example-process-user', $settings->saslUsername());

        $_SERVER[KafkaSettings::SASL_USERNAME_ENV] = 'example-server-user';
        $_ENV[KafkaSettings::SASL_USERNAME_ENV]    = '';
        self::assertSame('example-server-user', $settings->saslUsername());

        $_ENV[KafkaSettings::SASL_USERNAME_ENV] = 'example-env-user';
        self::assertSame('example-env-user', $settings->saslUsername());
        self::assertSame('', $settings->saslPassword());
    }

    /**
     * Remove a variable from the process, $_ENV and $_SERVER.
     *
     * @param string $name Variable name
     *
     * @return void
     */
    private function removeVariable(string $name): void
    {
        unset($_ENV[$name], $_SERVER[$name]);
        putenv($name);
    }
}
