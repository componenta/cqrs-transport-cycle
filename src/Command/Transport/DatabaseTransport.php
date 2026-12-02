<?php

declare(strict_types=1);

namespace Componenta\CQRS\Command\Transport;

use Cycle\Database\Database;
use Cycle\Database\DatabaseInterface;
use Cycle\Database\Driver\SQLite\SQLiteDriver;
use Cycle\Database\Exception\StatementException;
use Cycle\Database\Exception\StatementException\ConstrainException;
use Cycle\Database\Query\BuilderInterface;
use Cycle\Database\Query\OnConflict;
use Cycle\Database\Query\SelectQuery;
use DateTimeImmutable;
use InvalidArgumentException;
use Throwable;

/**
 * Cycle-backed transport implementation.
 *
 * Uses an opaque `<row-id>:<lease-token>` receipt handle for claimed messages.
 * Completed and failed rows are retained as idempotency tombstones.
 *
 * All queue reads are executed through the write driver. Queue consistency
 * relies on read-your-write semantics and must not depend on replica lag.
 *
 * The reference schema below is MySQL-oriented. Identity fields and opaque wire
 * payloads use binary types because send/ack/reject compare them byte-for-byte.
 * Adapt types/index syntax for other databases while preserving exact equality,
 * uniqueness, and lookup invariants.
 *
 * Schema:
 * ```sql
 * CREATE TABLE command_transport (
 *     id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
 *     queue VARBINARY(64) NOT NULL,
 *     operation_id VARBINARY(36) NOT NULL,
 *     command_class VARBINARY(255) NOT NULL,
 *     payload LONGBLOB NOT NULL,
 *     context_payload LONGBLOB NOT NULL,
 *     available_at TIMESTAMP NOT NULL,
 *     delivered_at TIMESTAMP NULL,
 *     lease_token BINARY(32) NULL,
 *     completed_at TIMESTAMP NULL,
 *     failed_at TIMESTAMP NULL,
 *     created_at TIMESTAMP NOT NULL,
 *     UNIQUE KEY uq_command_transport_operation (queue, operation_id),
 *     INDEX idx_queue_fetch (queue, completed_at, failed_at, available_at, delivered_at)
 * );
 *
 * CREATE TABLE command_transport_failed (
 *     id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
 *     queue VARBINARY(64) NOT NULL,
 *     operation_id VARBINARY(36) NOT NULL,
 *     command_class VARBINARY(255) NOT NULL,
 *     payload LONGBLOB NOT NULL,
 *     context_payload LONGBLOB NOT NULL,
 *     failed_at TIMESTAMP NOT NULL,
 *     UNIQUE KEY uq_command_transport_failed_operation (queue, operation_id),
 *     INDEX idx_failed_queue (queue, failed_at)
 * );
 * ```
 */
final readonly class DatabaseTransport implements TransportInterface
{
    private const string TABLE = 'command_transport';
    private const string FAILED_TABLE = 'command_transport_failed';
    private const int CLAIM_ATTEMPTS = 3;
    private const int MAX_QUEUE_BYTES = 64;
    private const int MAX_OPERATION_ID_BYTES = 36;
    private const int MAX_COMMAND_CLASS_BYTES = 255;

    /**
     * @param DatabaseInterface $database Cycle connection
     * @param string $name Transport/queue name
     * @param int $redeliverTimeout Seconds before unacknowledged message becomes available again
     *
     * @throws InvalidArgumentException If adapter/schema invariants are invalid
     */
    public function __construct(
        private DatabaseInterface $database,
        private string $name,
        private int $redeliverTimeout = 300,
    ) {
        if (trim($this->name) === '') {
            throw new InvalidArgumentException('Transport name cannot be empty');
        }

        self::assertMaxBytes(
            $this->name,
            self::MAX_QUEUE_BYTES,
            'Transport name',
        );

        if ($this->redeliverTimeout <= 0) {
            throw new InvalidArgumentException('Redeliver timeout must be positive');
        }
    }

    public function send(Envelope $envelope, int $delay = 0): Envelope
    {
        if ($delay < 0) {
            throw new InvalidArgumentException('Transport delay must be non-negative.');
        }

        self::assertEnvelopeIdentity($envelope);

        $now = $this->databaseNow();
        $availableAt = $delay > 0
            ? self::shiftSeconds($now, $delay, 'Transport delay')
            : $now;

        $this->database->insert(self::TABLE)->values([
            'queue' => $this->name,
            'operation_id' => $envelope->operationId,
            'command_class' => $envelope->commandClass,
            'payload' => $envelope->payload,
            'context_payload' => $envelope->contextPayload,
            'available_at' => self::format($availableAt),
            'delivered_at' => null,
            'lease_token' => null,
            'completed_at' => null,
            'failed_at' => null,
            'created_at' => self::format($now),
        ])->onConflict(
            OnConflict::target(['queue', 'operation_id'])->doNothing(),
        )->run();

        $statement = $this->writeQueryBuilder()->selectQuery($this->database->getPrefix(), [], ['id', 'command_class', 'payload', 'context_payload'])
            ->from(self::TABLE)
            ->where('queue', $this->name)
            ->where('operation_id', $envelope->operationId)
            ->limit(1)
            ->run();
        try {
            $row = $statement->fetch();
        } finally {
            $statement->close();
        }

        if (!is_array($row)) {
            throw new TransportException('Transport operation was not persisted.');
        }

        $id = self::rowId($row);
        $commandClass = self::rowString($row, 'command_class');
        $payload = self::rowString($row, 'payload');
        $contextPayload = self::rowString($row, 'context_payload');

        if ($commandClass !== $envelope->commandClass
            || $payload !== $envelope->payload
            || $contextPayload !== $envelope->contextPayload
        ) {
            throw new TransportException(sprintf(
                'Operation ID "%s" is already used by a different command payload or context in queue "%s".',
                $envelope->operationId,
                $this->name,
            ));
        }

        return $envelope->withReceiptHandle($id);
    }

    public function get(): ?Envelope
    {
        for ($attempt = 0; $attempt < self::CLAIM_ATTEMPTS; ++$attempt) {
            $result = $this->getAttempt();

            if ($result !== false) {
                return $result;
            }
        }

        return null;
    }

    /** @return Envelope|false|null False means that another consumer won the claim race. */
    private function getAttempt(): Envelope|false|null
    {
        $now = $this->databaseNow();
        $redeliverLimit = self::format(self::shiftSeconds(
            $now,
            -$this->redeliverTimeout,
            'Redelivery timeout',
        ));
        $nowFormatted = self::format($now);

        $statement = $this->writeQueryBuilder()->selectQuery($this->database->getPrefix(), [], [
            'id',
            'operation_id',
            'command_class',
            'payload',
            'context_payload',
            'delivered_at',
            'lease_token',
        ])
            ->from(self::TABLE)
            ->where('queue', $this->name)
            ->where('completed_at', null)
            ->where('failed_at', null)
            ->where('available_at', '<=', $nowFormatted)
            ->where(static function (SelectQuery $query) use ($redeliverLimit): void {
                $query->where('delivered_at', null)
                    ->orWhere('delivered_at', '<', $redeliverLimit);
            })
            ->orderBy('available_at', 'ASC')
            ->limit(1)
            ->run();
        try {
            $row = $statement->fetch();
        } finally {
            $statement->close();
        }

        if (!is_array($row)) {
            return null;
        }

        $id = self::rowId($row);
        $operationId = self::rowString($row, 'operation_id');
        $commandClass = self::rowString($row, 'command_class');
        $payload = self::rowString($row, 'payload');
        $contextPayload = self::rowString($row, 'context_payload');
        $oldDeliveredAt = self::rowNullableString($row, 'delivered_at');
        $oldLeaseToken = self::rowNullableString($row, 'lease_token');

        try {
            $leaseToken = bin2hex(random_bytes(16));
        } catch (Throwable $exception) {
            throw new TransportException(
                'Failed to generate a transport lease token.',
                previous: $exception,
            );
        }

        if ($this->claim(
            $id,
            $oldDeliveredAt,
            $oldLeaseToken,
            $nowFormatted,
            $leaseToken,
        ) === 0) {
            return false;
        }

        return new Envelope(
            operationId: $operationId,
            commandClass: $commandClass,
            payload: $payload,
            receiptHandle: "{$id}:{$leaseToken}",
            contextPayload: $contextPayload,
        );
    }

    public function ack(Envelope $envelope): void
    {
        self::assertEnvelopeIdentity($envelope);
        [$id, $leaseToken] = self::parseReceiptHandle($envelope->receiptHandle);

        $updated = $this->database->update(self::TABLE)
            ->where('id', $id)
            ->where('queue', $this->name)
            ->where('operation_id', $envelope->operationId)
            ->where('command_class', $envelope->commandClass)
            ->where('payload', $envelope->payload)
            ->where('context_payload', $envelope->contextPayload)
            ->where('lease_token', $leaseToken)
            ->where('completed_at', null)
            ->where('failed_at', null)
            ->values([
                'completed_at' => self::format($this->databaseNow()),
                'lease_token' => null,
            ])
            ->run();

        if ($updated === 0 && !$this->hasDisposition($id, $envelope, 'completed_at')) {
            throw new TransportException('Cannot acknowledge a stale or invalid transport receipt handle.');
        }
    }

    public function reject(Envelope $envelope): void
    {
        self::assertEnvelopeIdentity($envelope);
        [$id, $leaseToken] = self::parseReceiptHandle($envelope->receiptHandle);
        $failedAt = self::format($this->databaseNow());

        if (!$this->database->begin()) {
            throw new TransportException('Failed to begin the transport rejection transaction.');
        }

        $committing = false;
        try {
            $updated = $this->database->update(self::TABLE)
                ->where('id', $id)
                ->where('queue', $this->name)
                ->where('operation_id', $envelope->operationId)
                ->where('command_class', $envelope->commandClass)
                ->where('payload', $envelope->payload)
                ->where('context_payload', $envelope->contextPayload)
                ->where('lease_token', $leaseToken)
                ->where('completed_at', null)
                ->where('failed_at', null)
                ->values([
                    'failed_at' => $failedAt,
                    'lease_token' => null,
                ])
                ->run();

            if ($updated === 0) {
                if ($this->hasDisposition($id, $envelope, 'failed_at')) {
                    $committing = true;
                    if (!$this->database->commit()) {
                        throw new TransportException(
                            'Failed to commit the idempotent transport rejection transaction.',
                        );
                    }

                    return;
                }

                throw new TransportException('Cannot reject a stale or invalid transport receipt handle.');
            }

            $this->database->insert(self::FAILED_TABLE)->values([
                'queue' => $this->name,
                'operation_id' => $envelope->operationId,
                'command_class' => $envelope->commandClass,
                'payload' => $envelope->payload,
                'context_payload' => $envelope->contextPayload,
                'failed_at' => $failedAt,
            ])->onConflict(
                OnConflict::target(['queue', 'operation_id'])->doNothing(),
            )->run();

            $committing = true;
            if (!$this->database->commit()) {
                throw new TransportException('Failed to commit the transport rejection transaction.');
            }
        } catch (Throwable $exception) {
            try {
                if (!$this->rollbackRejection($committing, $exception)) {
                    throw new TransportException(
                        'Transport rejection rollback returned false.',
                    );
                }
            } catch (Throwable $rollbackFailure) {
                throw new DatabaseTransportRollbackException(
                    $exception,
                    $rollbackFailure,
                );
            }

            throw $exception;
        }
    }

    private function rollbackRejection(bool $committing, Throwable $failure): bool
    {
        if ($failure instanceof StatementException && $this->database instanceof Database) {
            $driver = $this->database->getDriver(DatabaseInterface::WRITE);
            if ($driver instanceof SQLiteDriver) {
                // A failed PDO step can leave a cached SQLite statement unusable for the next execution.
                $driver->clearCache();
                if ($committing && $failure instanceof ConstrainException && $driver->getTransactionLevel() === 0) {
                    // Cycle has lowered its transaction level, but SQLite has kept the transaction open.
                    $driver->execute('ROLLBACK');

                    return true;
                }
            }
        }

        return $this->database->rollback();
    }

    private function claim(
        string $id,
        ?string $oldDeliveredAt,
        ?string $oldLeaseToken,
        string $newDeliveredAt,
        string $newLeaseToken,
    ): int {
        $query = $this->database->update(self::TABLE)
            ->where('id', $id)
            ->where('queue', $this->name)
            ->where('completed_at', null)
            ->where('failed_at', null);

        $oldDeliveredAt === null
            ? $query->where('delivered_at', null)
            : $query->where('delivered_at', $oldDeliveredAt);
        $oldLeaseToken === null
            ? $query->where('lease_token', null)
            : $query->where('lease_token', $oldLeaseToken);

        return $query->values([
            'delivered_at' => $newDeliveredAt,
            'lease_token' => $newLeaseToken,
        ])->run();
    }

    private function hasDisposition(string $id, Envelope $envelope, string $column): bool
    {
        $statement = $this->writeQueryBuilder()->selectQuery($this->database->getPrefix(), [], [$column])
            ->from(self::TABLE)
            ->where('id', $id)
            ->where('queue', $this->name)
            ->where('operation_id', $envelope->operationId)
            ->where('command_class', $envelope->commandClass)
            ->where('payload', $envelope->payload)
            ->where('context_payload', $envelope->contextPayload)
            ->limit(1)
            ->run();
        try {
            $row = $statement->fetch();
        } finally {
            $statement->close();
        }

        return is_array($row) && is_string($row[$column] ?? null);
    }

    private function writeQueryBuilder(): BuilderInterface
    {
        return $this->database
            ->getDriver(DatabaseInterface::WRITE)
            ->getQueryBuilder();
    }

    private static function assertEnvelopeIdentity(Envelope $envelope): void
    {
        self::assertMaxBytes(
            $envelope->operationId,
            self::MAX_OPERATION_ID_BYTES,
            'Transport operation ID',
        );
        self::assertMaxBytes(
            $envelope->commandClass,
            self::MAX_COMMAND_CLASS_BYTES,
            'Transport command class',
        );
    }

    private static function assertMaxBytes(string $value, int $maximum, string $description): void
    {
        $length = strlen($value);

        if ($length > $maximum) {
            throw new InvalidArgumentException(sprintf(
                '%s exceeds the reference schema limit of %d bytes; got %d bytes.',
                $description,
                $maximum,
                $length,
            ));
        }
    }

    /**
     * @param array<array-key, mixed> $row
     * @return non-empty-string
     */
    private static function rowId(array $row): string
    {
        $id = $row['id'] ?? null;

        if (is_int($id) && $id > 0) {
            return (string) $id;
        }

        if (is_string($id) && preg_match('/^[1-9][0-9]*$/D', $id) === 1) {
            return $id;
        }

        throw new TransportException('Transport row contains an invalid ID.');
    }

    /** @param array<array-key, mixed> $row */
    private static function rowString(array $row, string $column): string
    {
        $value = $row[$column] ?? null;

        if (!is_string($value)) {
            throw new TransportException(sprintf(
                'Transport row column "%s" must be a string.',
                $column,
            ));
        }

        return $value;
    }

    /** @param array<array-key, mixed> $row */
    private static function rowNullableString(array $row, string $column): ?string
    {
        $value = $row[$column] ?? null;

        if ($value !== null && !is_string($value)) {
            throw new TransportException(sprintf(
                'Transport row column "%s" must be a string or null.',
                $column,
            ));
        }

        return $value;
    }

    /** @return array{non-empty-string, non-empty-string} */
    private static function parseReceiptHandle(string|int|null $receiptHandle): array
    {
        if (!is_string($receiptHandle)
            || preg_match('/^([1-9][0-9]*):([a-f0-9]{32})$/D', $receiptHandle, $match) !== 1
        ) {
            throw new TransportException('Transport receipt handle is missing or invalid.');
        }

        return [$match[1], $match[2]];
    }

    private function databaseNow(): DateTimeImmutable
    {
        $driver = $this->database->getDriver(DatabaseInterface::WRITE);
        $statement = $driver->query('SELECT CURRENT_TIMESTAMP');

        try {
            $value = $statement->fetchColumn();
        } finally {
            $statement->close();
        }

        if (!is_string($value) || trim($value) === '') {
            throw new TransportException(sprintf(
                'Database CURRENT_TIMESTAMP must return a non-empty string; %s given.',
                get_debug_type($value),
            ));
        }

        try {
            // DateTimeImmutable accepts relative and incomplete dates and can
            // normalize impossible dates. A database clock must supply a
            // complete, valid absolute timestamp, never PHP's current date.
            $parsed = date_parse($value);
            if ($parsed['warning_count'] !== 0
                || $parsed['error_count'] !== 0
                || isset($parsed['relative'])
                || $parsed['year'] === false
                || $parsed['month'] === false
                || $parsed['day'] === false
                || $parsed['hour'] === false
                || $parsed['minute'] === false
                || $parsed['second'] === false
            ) {
                throw new InvalidArgumentException('Expected a complete absolute timestamp.');
            }

            return new DateTimeImmutable($value, $driver->getTimezone());
        } catch (Throwable $exception) {
            throw new TransportException(sprintf(
                'Database CURRENT_TIMESTAMP returned an invalid timestamp "%s".',
                $value,
            ), previous: $exception);
        }
    }

    private static function shiftSeconds(
        DateTimeImmutable $time,
        int $seconds,
        string $description,
    ): DateTimeImmutable {
        $timestamp = $time->getTimestamp();

        if (($seconds > 0 && $timestamp > PHP_INT_MAX - $seconds)
            || ($seconds < 0 && $timestamp < PHP_INT_MIN - $seconds)
        ) {
            throw new InvalidArgumentException(sprintf(
                '%s exceeds the supported timestamp range.',
                $description,
            ));
        }

        return $time->setTimestamp($timestamp + $seconds);
    }

    private static function format(DateTimeImmutable $time): string
    {
        return $time->format('Y-m-d H:i:s');
    }
}
