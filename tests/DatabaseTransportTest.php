<?php

declare(strict_types=1);

use Componenta\CQRS\Command\Transport\DatabaseTransport;
use Componenta\CQRS\Command\Transport\Envelope;
use Componenta\CQRS\Command\Transport\TransportException;
use Cycle\Database\Config\DatabaseConfig;
use Cycle\Database\Config\SQLite\FileConnectionConfig;
use Cycle\Database\Config\SQLiteDriverConfig;
use Cycle\Database\Database;
use Cycle\Database\DatabaseInterface;
use Cycle\Database\DatabaseManager;
use Cycle\Database\Driver\SQLite\SQLiteDriver;
use Cycle\Database\Exception\StatementException\ConstrainException;
use Cycle\Database\StatementInterface;

final class TransportFixedClockSQLiteDriver extends SQLiteDriver
{
    public static string $now = '2040-01-02 03:04:05';

    public function query(string $statement, array $parameters = []): StatementInterface
    {
        if (trim($statement) === 'SELECT CURRENT_TIMESTAMP') {
            return parent::query('SELECT ?', [self::$now]);
        }

        return parent::query($statement, $parameters);
    }
}

function createTransportSchema(DatabaseInterface $database): void
{
    $database->execute(<<<'SQL'
CREATE TABLE command_transport (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    queue VARCHAR(64) NOT NULL,
    operation_id VARCHAR(36) NOT NULL,
    command_class VARCHAR(255) NOT NULL,
    payload TEXT NOT NULL,
    context_payload TEXT NOT NULL,
    available_at TIMESTAMP NOT NULL,
    delivered_at TIMESTAMP NULL,
    lease_token VARCHAR(32) NULL,
    completed_at TIMESTAMP NULL,
    failed_at TIMESTAMP NULL,
    created_at TIMESTAMP NOT NULL,
    UNIQUE (queue, operation_id)
)
SQL);
    $database->execute(
        'CREATE INDEX idx_queue_fetch ON command_transport '
        . '(queue, completed_at, failed_at, available_at, delivered_at)',
    );
    $database->execute(<<<'SQL'
CREATE TABLE command_transport_failed (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    queue VARCHAR(64) NOT NULL,
    operation_id VARCHAR(36) NOT NULL,
    command_class VARCHAR(255) NOT NULL,
    payload TEXT NOT NULL,
    context_payload TEXT NOT NULL,
    failed_at TIMESTAMP NOT NULL,
    UNIQUE (queue, operation_id)
)
SQL);
}

function transportDatabase(?SQLiteDriver $driver = null): DatabaseInterface
{
    if ($driver === null) {
        $manager = new DatabaseManager(new DatabaseConfig([
            'default' => 'default',
            'databases' => [
                'default' => ['connection' => 'sqlite'],
            ],
            'connections' => [
                'sqlite' => new SQLiteDriverConfig(),
            ],
        ]));
        $database = $manager->database();
    } else {
        $database = new Database('default', '', $driver);
    }

    createTransportSchema($database);

    return $database;
}

function databaseEnvelope(
    string $operationId = 'operation-id',
    string $payload = '{}',
    string $contextPayload = '{}',
): Envelope {
    return new Envelope(
        operationId: $operationId,
        commandClass: stdClass::class,
        payload: $payload,
        contextPayload: $contextPayload,
    );
}

function requireDatabaseEnvelope(?Envelope $envelope): Envelope
{
    if ($envelope === null) {
        throw new RuntimeException('Expected a transport envelope.');
    }

    return $envelope;
}

it('lets separate SQLite connections alternate sends and acknowledgements with query caching', function (): void {
    $file = tempnam(sys_get_temp_dir(), 'cycle_transport_');
    if ($file === false) {
        throw new RuntimeException('Unable to allocate the queue database.');
    }

    $connection = static fn (): Database => new Database('default', '', SQLiteDriver::create(new SQLiteDriverConfig(
        connection: new FileConnectionConfig(database: $file, options: [PDO::ATTR_TIMEOUT => 2]),
        queryCache: true,
    )));
    $publisherDatabase = $connection();
    $consumerDatabase = $connection();
    try {
        createTransportSchema($publisherDatabase);
        $publisher = new DatabaseTransport($publisherDatabase, 'reports');
        $consumer = new DatabaseTransport($consumerDatabase, 'reports');

        foreach (['first', 'second'] as $operation) {
            $publisher->send(databaseEnvelope($operation));
            $delivery = requireDatabaseEnvelope($consumer->get());
            expect($delivery->operationId)->toBe($operation);
            $consumer->ack($delivery);
            $consumer->ack($delivery);
        }

        expect($consumer->get())->toBeNull();
    } finally {
        $publisherDatabase->getDriver()->disconnect();
        $consumerDatabase->getDriver()->disconnect();
        unlink($file);
    }
});

it('deduplicates sends and retains a completed operation tombstone', function (): void {
    $database = transportDatabase();
    $transport = new DatabaseTransport($database, 'commands');
    $envelope = databaseEnvelope(contextPayload: '{"tenant":"main"}');

    $first = $transport->send($envelope);
    $second = $transport->send($envelope);

    expect($second->receiptHandle)->toBe($first->receiptHandle)
        ->and($database->select()->from('command_transport')->count())->toBe(1);

    $claimed = requireDatabaseEnvelope($transport->get());
    expect($claimed->contextPayload)->toBe('{"tenant":"main"}');

    $transport->ack($claimed);
    $transport->ack($claimed);
    $resent = $transport->send($envelope);

    expect($transport->get())->toBeNull()
        ->and($resent->receiptHandle)->toBe($first->receiptHandle)
        ->and($database->select()->from('command_transport')->count())->toBe(1)
        ->and($database->select('completed_at')->from('command_transport')->run()->fetchColumn())
        ->not->toBeNull();
});

it('uses the write database clock for delay, claim, completion, and failure timestamps', function (): void {
    TransportFixedClockSQLiteDriver::$now = '2040-01-02 03:04:05';
    $driver = TransportFixedClockSQLiteDriver::create(new SQLiteDriverConfig());
    $database = transportDatabase($driver);
    $transport = new DatabaseTransport($database, 'commands');

    $transport->send(databaseEnvelope('completed-operation'), delay: 60);
    $stored = $database->select(['created_at', 'available_at'])
        ->from('command_transport')
        ->where('operation_id', 'completed-operation')
        ->run()
        ->fetch();

    expect($stored)->toMatchArray([
        'created_at' => '2040-01-02 03:04:05',
        'available_at' => '2040-01-02 03:05:05',
    ])->and($transport->get())->toBeNull();

    TransportFixedClockSQLiteDriver::$now = '2040-01-02 03:05:05';
    $claimed = requireDatabaseEnvelope($transport->get());
    expect($database->select('delivered_at')
        ->from('command_transport')
        ->where('operation_id', 'completed-operation')
        ->run()
        ->fetchColumn())->toBe('2040-01-02 03:05:05');

    TransportFixedClockSQLiteDriver::$now = '2040-01-02 03:06:05';
    $transport->ack($claimed);
    expect($database->select('completed_at')
        ->from('command_transport')
        ->where('operation_id', 'completed-operation')
        ->run()
        ->fetchColumn())->toBe('2040-01-02 03:06:05');

    $transport->send(databaseEnvelope('failed-operation'));
    $failed = requireDatabaseEnvelope($transport->get());
    TransportFixedClockSQLiteDriver::$now = '2040-01-02 03:07:05';
    $transport->reject($failed);

    expect($database->select('failed_at')
        ->from('command_transport')
        ->where('operation_id', 'failed-operation')
        ->run()
        ->fetchColumn())->toBe('2040-01-02 03:07:05')
        ->and($database->select('failed_at')
            ->from('command_transport_failed')
            ->where('operation_id', 'failed-operation')
            ->run()
            ->fetchColumn())->toBe('2040-01-02 03:07:05');
});

it('rejects reuse of an operation ID for a different payload or context', function (): void {
    $transport = new DatabaseTransport(transportDatabase(), 'commands');
    $transport->send(databaseEnvelope(payload: '{"value":1}', contextPayload: '{"tenant":"a"}'));

    expect(fn() => $transport->send(
        databaseEnvelope(payload: '{"value":2}', contextPayload: '{"tenant":"a"}'),
    ))->toThrow(TransportException::class, 'different command payload or context')
        ->and(fn() => $transport->send(
            databaseEnvelope(payload: '{"value":1}', contextPayload: '{"tenant":"b"}'),
        ))->toThrow(TransportException::class, 'different command payload or context');
});

it('retries a bounded claim after losing a compare-and-swap race', function (): void {
    $database = transportDatabase();
    $transport = new DatabaseTransport($database, 'commands');
    $transport->send(databaseEnvelope());

    $database->execute('CREATE TABLE claim_gate (remaining INTEGER NOT NULL)');
    $database->execute('INSERT INTO claim_gate (remaining) VALUES (1)');
    $database->execute(<<<'SQL'
CREATE TRIGGER lose_first_transport_claim
BEFORE UPDATE OF delivered_at ON command_transport
WHEN (SELECT remaining FROM claim_gate LIMIT 1) = 1
BEGIN
    UPDATE claim_gate SET remaining = 0;
    SELECT RAISE(IGNORE);
END
SQL);

    $claimed = $transport->get();

    expect($claimed)->not->toBeNull()
        ->and($database->select('remaining')->from('claim_gate')->run()->fetchColumn())
        ->toBe(0);
});

it('prevents a stale worker from disposing a message claimed by another worker', function (): void {
    $database = transportDatabase();
    $transport = new DatabaseTransport($database, 'commands', redeliverTimeout: 1);
    $transport->send(databaseEnvelope());

    $first = requireDatabaseEnvelope($transport->get());
    $database->update('command_transport')
        ->values(['delivered_at' => '2000-01-01 00:00:00'])
        ->run();

    $second = requireDatabaseEnvelope($transport->get());
    expect($second->receiptHandle)->not->toBe($first->receiptHandle)
        ->and(fn() => $transport->ack($first))
        ->toThrow(TransportException::class, 'stale or invalid');

    $transport->ack($second);

    expect($transport->get())->toBeNull();
});

it('binds a receipt handle to the claimed command payload and context', function (): void {
    $database = transportDatabase();
    $transport = new DatabaseTransport($database, 'commands');
    $transport->send(databaseEnvelope(
        payload: '{"value":1}',
        contextPayload: '{"tenant":"a"}',
    ));

    $claimed = requireDatabaseEnvelope($transport->get());
    $forgedPayload = new Envelope(
        operationId: $claimed->operationId,
        commandClass: $claimed->commandClass,
        payload: '{"value":2}',
        receiptHandle: $claimed->receiptHandle,
        contextPayload: $claimed->contextPayload,
    );
    $forgedContext = new Envelope(
        operationId: $claimed->operationId,
        commandClass: $claimed->commandClass,
        payload: $claimed->payload,
        receiptHandle: $claimed->receiptHandle,
        contextPayload: '{"tenant":"b"}',
    );

    expect(fn() => $transport->ack($forgedPayload))
        ->toThrow(TransportException::class, 'stale or invalid')
        ->and(fn() => $transport->reject($forgedPayload))
        ->toThrow(TransportException::class, 'stale or invalid')
        ->and(fn() => $transport->ack($forgedContext))
        ->toThrow(TransportException::class, 'stale or invalid')
        ->and(fn() => $transport->reject($forgedContext))
        ->toThrow(TransportException::class, 'stale or invalid');

    $transport->ack($claimed);

    expect($transport->get())->toBeNull();
});

it('moves a caught failure once and keeps a failed operation tombstone with context', function (): void {
    $database = transportDatabase();
    $transport = new DatabaseTransport($database, 'commands');
    $envelope = databaseEnvelope(contextPayload: '{"tenant":"main"}');

    $transport->send($envelope);
    $claimed = requireDatabaseEnvelope($transport->get());
    $transport->reject($claimed);
    $transport->reject($claimed);
    $transport->send($envelope);

    expect($transport->get())->toBeNull()
        ->and($database->select()->from('command_transport_failed')->count())->toBe(1)
        ->and($database->select('context_payload')->from('command_transport_failed')->run()->fetchColumn())
        ->toBe('{"tenant":"main"}')
        ->and($database->select('failed_at')->from('command_transport')->run()->fetchColumn())
        ->not->toBeNull();
});

it('rolls back the rejection tombstone when the dead-letter insert fails and keeps the receipt usable', function (): void {
    $database = transportDatabase();
    $transport = new DatabaseTransport($database, 'commands');
    $transport->send(databaseEnvelope(contextPayload: '{"tenant":"original"}'));
    $claimed = requireDatabaseEnvelope($transport->get());
    $database->execute(<<<'SQL'
CREATE TRIGGER fail_dead_letter_insert
BEFORE INSERT ON command_transport_failed
BEGIN
    SELECT RAISE(ABORT, 'dead-letter insert denied');
END
SQL);
    $failure = null;
    try {
        $transport->reject($claimed);
    } catch (Throwable $caught) {
        $failure = $caught;
    }
    expect($failure)->toBeInstanceOf(Throwable::class)
        ->and($failure)->not->toBeInstanceOf(\Componenta\CQRS\Command\Transport\DatabaseTransportRollbackException::class)
        ->and($failure->getMessage())->toContain('dead-letter insert denied');
    $row = $database->select(['failed_at', 'completed_at', 'lease_token'])
        ->from('command_transport')->run()->fetch();
    expect($row['failed_at'])->toBeNull()
        ->and($row['completed_at'])->toBeNull()
        ->and($row['lease_token'])->toBeString()
        ->and($database->select()->from('command_transport_failed')->count())->toBe(0)
        ->and($transport->get())->toBeNull();

    $database->execute('DROP TRIGGER fail_dead_letter_insert');
    $transport->reject($claimed);
    expect($database->select()->from('command_transport_failed')->count())->toBe(1)
        ->and($database->select('context_payload')->from('command_transport_failed')->run()->fetchColumn())
        ->toBe('{"tenant":"original"}')
        ->and($transport->get())->toBeNull();
});

it('restores the queue after a deferred SQLite constraint fails at rejection commit', function (): void {
    $database = transportDatabase();
    $database->execute('PRAGMA foreign_keys = ON');
    $database->execute('CREATE TABLE admitted_failures (operation_id TEXT PRIMARY KEY)');
    $database->execute(<<<'SQL'
CREATE TABLE failure_references (
    operation_id TEXT NOT NULL REFERENCES admitted_failures(operation_id) DEFERRABLE INITIALLY DEFERRED
)
SQL);
    $database->execute(<<<'SQL'
CREATE TRIGGER require_admitted_failure AFTER INSERT ON command_transport_failed
BEGIN
    INSERT INTO failure_references (operation_id) VALUES (NEW.operation_id);
END
SQL);

    $transport = new DatabaseTransport($database, 'reports');
    $transport->send(databaseEnvelope('deferred-failure'));
    $delivery = requireDatabaseEnvelope($transport->get());

    expect(fn () => $transport->reject($delivery))->toThrow(ConstrainException::class)
        ->and($database->getDriver()->getTransactionLevel())->toBe(0);

    $failedCount = static function () use ($database): int {
        $statement = $database->query('SELECT COUNT(*) FROM command_transport_failed');
        try {
            return (int) $statement->fetchColumn();
        } finally {
            $statement->close();
        }
    };
    expect($failedCount())->toBe(0);

    $database->insert('admitted_failures')->values(['operation_id' => 'deferred-failure'])->run();
    $transport->reject($delivery);
    expect($failedCount())->toBe(1)
        ->and($transport->get())->toBeNull()
        ->and($database->getDriver()->getTransactionLevel())->toBe(0);
});

it('isolates identical operation identifiers and receipt handles across queues', function (): void {
    $database = transportDatabase();
    $first = new DatabaseTransport($database, 'first');
    $second = new DatabaseTransport($database, 'second');
    $first->send(databaseEnvelope(payload: '{"queue":1}'));
    $second->send(databaseEnvelope(payload: '{"queue":2}'));

    $a = requireDatabaseEnvelope($first->get());
    $b = requireDatabaseEnvelope($second->get());
    expect($a->payload)->toBe('{"queue":1}')
        ->and($b->payload)->toBe('{"queue":2}')
        ->and($a->receiptHandle)->not->toBe($b->receiptHandle)
        ->and(fn () => $first->ack($b))->toThrow(TransportException::class, 'stale or invalid')
        ->and(fn () => $second->reject($a))->toThrow(TransportException::class, 'stale or invalid');

    $first->ack($a);
    $second->reject($b);
    expect($first->get())->toBeNull()
        ->and($second->get())->toBeNull()
        ->and($database->select('queue')->from('command_transport_failed')->run()->fetchColumn())->toBe('second');
});


it('accepts exact reference schema byte limits and rejects invalid delays and timeouts', function (): void {
    $database = transportDatabase();
    $transport = new DatabaseTransport($database, str_repeat('q', 64), redeliverTimeout: 1);
    $envelope = new Envelope(str_repeat('i', 36), str_repeat('C', 255), '{}');
    expect(fn () => new DatabaseTransport($database, ' ', 1))->toThrow(InvalidArgumentException::class, 'name cannot be empty')
        ->and(fn () => new DatabaseTransport($database, 'commands', 0))->toThrow(InvalidArgumentException::class, 'timeout must be positive')
        ->and(fn () => $transport->send($envelope, -1))->toThrow(InvalidArgumentException::class, 'delay must be non-negative')
        ->and($database->select()->from('command_transport')->count())->toBe(0);

    $transport->send($envelope, 0);
    $claimed = requireDatabaseEnvelope($transport->get());
    expect($claimed->operationId)->toBe($envelope->operationId)
        ->and($claimed->commandClass)->toBe($envelope->commandClass);
    $transport->ack($claimed);
    expect($transport->get())->toBeNull();
});

it('stops after the documented bounded claim attempts and can poll the pending message again', function (): void {
    $database = transportDatabase();
    $transport = new DatabaseTransport($database, 'commands');
    $transport->send(databaseEnvelope());
    $database->execute('CREATE TABLE claim_attempts (attempts INTEGER NOT NULL)');
    $database->execute('INSERT INTO claim_attempts VALUES (0)');
    $database->execute(<<<'SQL'
CREATE TRIGGER lose_transport_claim
BEFORE UPDATE OF delivered_at ON command_transport
WHEN (SELECT attempts FROM claim_attempts LIMIT 1) < 4
BEGIN
    UPDATE claim_attempts SET attempts = attempts + 1;
    SELECT RAISE(IGNORE);
END
SQL);

    expect($transport->get())->toBeNull()
        ->and($database->select('attempts')->from('claim_attempts')->run()->fetchColumn())->toBe(3);
    $claimed = requireDatabaseEnvelope($transport->get());
    expect($database->select('attempts')->from('claim_attempts')->run()->fetchColumn())->toBe(4);
    $transport->ack($claimed);
    expect($transport->get())->toBeNull();
});
