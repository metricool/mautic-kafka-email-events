<?php

declare(strict_types=1);

namespace MauticPlugin\KafkaEmailEventsBundle\Tests\Unit;

use Mautic\CoreBundle\Helper\CoreParametersHelper;

trait Parameters
{
    /**
     * Return a configuration stub that answers from a fixed list and falls back to the caller's default.
     *
     * @param array<string, mixed> $values Parameter values by name
     *
     * @return CoreParametersHelper Stubbed configuration
     */
    private function parameters(array $values): CoreParametersHelper
    {
        $stub = $this->createStub(CoreParametersHelper::class);
        $stub->method('get')->willReturnCallback(static fn (string $name, mixed $default = null): mixed => array_key_exists($name, $values) ? $values[$name] : $default);

        return $stub;
    }
}
