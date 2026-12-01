<?php

declare(strict_types=1);

namespace MauticPlugin\KafkaEmailEventsBundle\Tests\Unit\Settings;

use MauticPlugin\KafkaEmailEventsBundle\Settings\KafkaSettings;
use MauticPlugin\KafkaEmailEventsBundle\Tests\Unit\Parameters;
use PHPUnit\Framework\TestCase;

final class KafkaSettingsTest extends TestCase
{
    use Parameters;

    /**
     * SASL values the environment held before the test, put back afterwards.
     *
     * @var array<string, array{env: mixed, server: mixed, process: string|false}>
     */
    private array $saved = [];

    /**
     * Keep the SASL values the environment already holds, then start every test without them.
     *
     * @return void
     */
    protected function setUp(): void
    {
        foreach ([KafkaSettings::SASL_USERNAME_ENV, KafkaSettings::SASL_PASSWORD_ENV] as $name) {
            $this->saved[$name] = ['env' => $_ENV[$name] ?? null, 'server' => $_SERVER[$name] ?? null, 'process' => getenv($name)];
            $this->clear($name);
        }
    }

    /**
     * Remove the SASL values a test set and put back the ones the environment held before.
     *
     * @return void
     */
    protected function tearDown(): void
    {
        foreach ($this->saved as $name => $saved) {
            $this->clear($name);
            if (null !== $saved['env']) {
                $_ENV[$name] = $saved['env'];
            }
            if (null !== $saved['server']) {
                $_SERVER[$name] = $saved['server'];
            }
            if (false !== $saved['process']) {
                putenv($name.'='.$saved['process']);
            }
        }
    }

    /**
     * The relay needs brokers, a topic and a schema id, and nothing else.
     *
     * @return void
     */
    public function testCompleteNeedsBrokersTopicAndSchemaId(): void
    {
        $complete = [KafkaSettings::BROKERS => 'kafka:9092', KafkaSettings::TOPIC => 'email-events', KafkaSettings::SCHEMA_ID => '7'];

        self::assertTrue((new KafkaSettings($this->parameters($complete)))->isComplete());
        self::assertFalse((new KafkaSettings($this->parameters([KafkaSettings::BROKERS => ' '] + $complete)))->isComplete());
        self::assertFalse((new KafkaSettings($this->parameters([KafkaSettings::TOPIC => ''] + $complete)))->isComplete());
        self::assertFalse((new KafkaSettings($this->parameters([KafkaSettings::SCHEMA_ID => -3] + $complete)))->isComplete());
        self::assertFalse((new KafkaSettings($this->parameters([KafkaSettings::SCHEMA_ID => 'abc'] + $complete)))->isComplete());
    }

    /**
     * Security defaults to plaintext, names are normalised, and the timeout is at least one second.
     *
     * @return void
     */
    public function testSecurityAndTimeoutAreNormalised(): void
    {
        $defaults = new KafkaSettings($this->parameters([]));
        $set      = new KafkaSettings($this->parameters([
            KafkaSettings::SECURITY_PROTOCOL   => ' SASL_SSL ',
            KafkaSettings::SASL_MECHANISM      => 'scram-sha-512',
            KafkaSettings::DELIVERY_TIMEOUT_MS => 10,
        ]));

        self::assertSame('plaintext', $defaults->securityProtocol());
        self::assertSame('', $defaults->saslMechanism());
        self::assertSame(30000, $defaults->deliveryTimeoutMs());
        self::assertSame('sasl_ssl', $set->securityProtocol());
        self::assertSame('SCRAM-SHA-512', $set->saslMechanism());
        self::assertSame(1000, $set->deliveryTimeoutMs());
    }

    /**
     * SASL credentials come only from the environment, never from Mautic's configuration.
     *
     * @return void
     */
    public function testSaslCredentialsComeOnlyFromTheEnvironment(): void
    {
        $settings = new KafkaSettings($this->parameters([KafkaSettings::SASL_USERNAME_ENV => 'from-config']));
        self::assertSame('', $settings->saslUsername());

        $_ENV[KafkaSettings::SASL_USERNAME_ENV] = 'mautic';
        putenv(KafkaSettings::SASL_PASSWORD_ENV.'=secret-from-process');

        self::assertSame('mautic', $settings->saslUsername());
        self::assertSame('secret-from-process', $settings->saslPassword());
    }

    /**
     * Remove a variable from the process, $_ENV and $_SERVER.
     *
     * @param string $name Variable name
     *
     * @return void
     */
    private function clear(string $name): void
    {
        unset($_ENV[$name], $_SERVER[$name]);
        putenv($name);
    }
}
