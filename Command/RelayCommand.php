<?php

declare(strict_types=1);

namespace MauticPlugin\KafkaEmailEventsBundle\Command;

use MauticPlugin\KafkaEmailEventsBundle\Event\EmailEvent;
use MauticPlugin\KafkaEmailEventsBundle\Kafka\AvroEncoder;
use MauticPlugin\KafkaEmailEventsBundle\Kafka\DeliveryFailedException;
use MauticPlugin\KafkaEmailEventsBundle\Kafka\EncodingFailedException;
use MauticPlugin\KafkaEmailEventsBundle\Kafka\EventProducer;
use MauticPlugin\KafkaEmailEventsBundle\Kafka\KafkaRecord;
use MauticPlugin\KafkaEmailEventsBundle\Logging\FailureLog;
use MauticPlugin\KafkaEmailEventsBundle\Message\EmailEventBatch;
use MauticPlugin\KafkaEmailEventsBundle\Settings\EventSettings;
use MauticPlugin\KafkaEmailEventsBundle\Settings\KafkaSettings;
use Psr\Clock\ClockInterface;
use Symfony\Component\Console\Attribute\AsCommand;
use Symfony\Component\Console\Command\Command;
use Symfony\Component\Console\Input\InputInterface;
use Symfony\Component\Console\Input\InputOption;
use Symfony\Component\Console\Output\OutputInterface;
use Symfony\Component\Messenger\Envelope;
use Symfony\Component\Messenger\Exception\MessageDecodingFailedException;
use Symfony\Component\Messenger\Exception\TransportException;
use Symfony\Component\Messenger\Transport\Receiver\ReceiverInterface;

#[AsCommand(name: RelayCommand::NAME, description: 'Writes the queued email event batches to Kafka')]
final class RelayCommand extends Command
{
    public const NAME = 'mautic:kafka-email-events:relay';

    private const TIME_LIMIT = 'time-limit';

    /**
     * Relay batches from the plugin's queue to Kafka, acknowledging a batch only after Kafka has every event of it.
     *
     * @param EventSettings     $eventSettings The on/off switch
     * @param KafkaSettings     $kafkaSettings Brokers, topic and schema id
     * @param ReceiverInterface $receiver      The plugin's queue
     * @param AvroEncoder       $encoder       Turns events into Kafka records
     * @param EventProducer     $producer      Writes records to Kafka
     * @param ClockInterface    $clock         Clock for the time limit
     * @param FailureLog        $failureLog    Log for rejected messages and stopped runs
     */
    public function __construct(
        private readonly EventSettings $eventSettings,
        private readonly KafkaSettings $kafkaSettings,
        private readonly ReceiverInterface $receiver,
        private readonly AvroEncoder $encoder,
        private readonly EventProducer $producer,
        private readonly ClockInterface $clock,
        private readonly FailureLog $failureLog,
    ) {
        parent::__construct();
    }

    /**
     * Declare the time limit option.
     *
     * @return void
     */
    protected function configure(): void
    {
        $this->addOption(self::TIME_LIMIT, null, InputOption::VALUE_REQUIRED, 'Seconds after which no new batch is started', '50');
    }

    /**
     * Relay batches until the queue is empty or the time limit is reached. A batch Kafka does not take stays unacknowledged, so the queue gives it back on the next run.
     *
     * @param InputInterface  $input  Command input
     * @param OutputInterface $output Command output
     *
     * @return int Success, or failure when the settings are incomplete, Kafka did not take a batch or the queue does not answer
     */
    protected function execute(InputInterface $input, OutputInterface $output): int
    {
        if (!$this->eventSettings->isEnabled()) {
            $output->writeln('Kafka email events are switched off.');

            return Command::SUCCESS;
        }

        if (!$this->kafkaSettings->isComplete()) {
            $output->writeln('<error>Kafka email events need brokers, a topic and a schema id.</error>');

            return Command::FAILURE;
        }

        try {
            $relayed = $this->relayUntil($this->clock->now()->getTimestamp() + $this->timeLimit($input));
        } catch (DeliveryFailedException $exception) {
            $this->reportStop('Kafka email events: the relay stopped, the batch stays in the queue: {error}', $exception, $output);

            return Command::FAILURE;
        } catch (TransportException $exception) {
            $this->reportStop('Kafka email events: the relay stopped, the queue does not answer: {error}', $exception, $output);

            return Command::FAILURE;
        }

        $output->writeln(sprintf('%d events relayed.', $relayed));

        return Command::SUCCESS;
    }

    /**
     * Log and show why the relay stopped.
     *
     * @param string          $message   Log message with an error placeholder
     * @param \Throwable      $exception What stopped the relay
     * @param OutputInterface $output    Command output
     *
     * @return void
     */
    private function reportStop(string $message, \Throwable $exception, OutputInterface $output): void
    {
        $this->failureLog->write($message, ['error' => $exception->getMessage()]);
        $output->writeln('<error>'.$exception->getMessage().'</error>');
    }

    /**
     * Relay batches until the queue is empty or the deadline has passed. A message that cannot be read is logged and passed over, the queue has already dropped it.
     *
     * @param int $deadline Unix time after which no new batch is started
     *
     * @return int Number of events written to Kafka
     *
     * @throws DeliveryFailedException When Kafka did not take a batch
     * @throws TransportException      When the queue does not answer
     */
    private function relayUntil(int $deadline): int
    {
        $relayed = 0;
        while ($this->clock->now()->getTimestamp() < $deadline) {
            try {
                $envelopes = [...$this->receiver->get()];
            } catch (MessageDecodingFailedException $exception) {
                $this->failureLog->write('Kafka email events: a message in the queue cannot be read and was rejected: {error}', ['error' => $exception->getMessage()]);

                continue;
            }

            if ([] === $envelopes) {
                break;
            }

            foreach ($envelopes as $envelope) {
                $relayed += $this->relay($envelope);
            }
        }

        return $relayed;
    }

    /**
     * Write one batch to Kafka and acknowledge it. A message that is not a batch, or a batch with an event that does not fit the schema, is logged and rejected, so it cannot block the queue.
     *
     * @param Envelope $envelope Queue message
     *
     * @return int Number of events written
     *
     * @throws DeliveryFailedException When Kafka did not take the batch, which then stays unacknowledged
     * @throws TransportException      When the queue does not answer
     */
    private function relay(Envelope $envelope): int
    {
        $batch = $envelope->getMessage();
        if (!$batch instanceof EmailEventBatch) {
            $this->failureLog->write('Kafka email events: a {type} message in the queue was rejected.', ['type' => get_debug_type($batch)]);
            $this->receiver->reject($envelope);

            return 0;
        }

        try {
            $records = $this->records($batch);
        } catch (EncodingFailedException $exception) {
            $this->failureLog->write('Kafka email events: a batch of {count} events was rejected: {error}', ['count' => count($batch->events), 'error' => $exception->getMessage()]);
            $this->receiver->reject($envelope);

            return 0;
        }

        $relayed = $this->producer->deliver($records);
        $this->receiver->ack($envelope);

        return $relayed;
    }

    /**
     * Return the batch's events as Kafka records.
     *
     * @param EmailEventBatch $batch Batch to encode
     *
     * @return list<KafkaRecord> Records in the batch's order
     *
     * @throws EncodingFailedException When an event does not fit the schema
     */
    private function records(EmailEventBatch $batch): array
    {
        $schemaId = $this->kafkaSettings->schemaId();

        return array_map(fn (EmailEvent $event): KafkaRecord => $this->encoder->record($event, $schemaId), $batch->events);
    }

    /**
     * Return the time limit option as seconds.
     *
     * @param InputInterface $input Command input
     *
     * @return int Seconds, at least 1
     */
    private function timeLimit(InputInterface $input): int
    {
        $value = $input->getOption(self::TIME_LIMIT);

        return is_numeric($value) ? max(1, (int) $value) : 50;
    }
}
