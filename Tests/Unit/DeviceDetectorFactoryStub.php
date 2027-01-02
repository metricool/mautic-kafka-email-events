<?php

declare(strict_types=1);

namespace MauticPlugin\KafkaEmailEventsBundle\Tests\Unit;

use DeviceDetector\DeviceDetector;
use Mautic\LeadBundle\Tracker\Factory\DeviceDetectorFactory\DeviceDetectorFactoryInterface;

final class DeviceDetectorFactoryStub implements DeviceDetectorFactoryInterface
{
    /**
     * Return Mautic's detector without Mautic's cache.
     *
     * @param string $userAgent User agent
     *
     * @return DeviceDetector The detector
     */
    public function create($userAgent): DeviceDetector
    {
        return new DeviceDetector($userAgent);
    }
}
