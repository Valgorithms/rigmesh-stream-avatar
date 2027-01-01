<?php

declare(strict_types=1);

namespace Valgorithms\Rigmesh\StreamAvatar;

use InvalidArgumentException;
use React\EventLoop\Loop;
use React\EventLoop\LoopInterface;
use React\EventLoop\TimerInterface;
use React\Promise\Deferred;
use React\Promise\PromiseInterface;
use React\Socket\ConnectionInterface;
use React\Socket\Connector;
use RuntimeException;
use Throwable;
use Valgorithms\Rigmesh\Protocol\Framing\Frame;
use Valgorithms\Rigmesh\Protocol\Framing\FrameCodec;
use Valgorithms\Rigmesh\Protocol\Privacy\PrivacySanitizer;

/**
 * Persistent keep-alive loopback-only RM01 TCP client with serialized request queue
 * and one-shot reconnect. Never exposes auth tokens in errors, getters, or logs.
 */
final class LoopbackRm01Client implements LoopbackRm01ClientInterface
{
    /** @var list<string> */
    private const array LOOPBACK_HOSTS = ['127.0.0.1', 'localhost', '::1'];

    private readonly string $host;
    private readonly int $port;
    private readonly string $token;
    private readonly float $timeout;
    private readonly LoopInterface $loop;
    private readonly FrameCodec $codec;
    private readonly Connector $connector;

    private ?ConnectionInterface $connection = null;
    private bool $connecting = false;
    private int $connectionGeneration = 0;
    private string $buffer = '';

    /** @var list<object{workload_id: string, payload: string, deferred: Deferred<Frame>, timer: ?TimerInterface, settled: bool, reused: bool, retried: bool}> */
    private array $queue = [];

    /** @var object{workload_id: string, payload: string, deferred: Deferred<Frame>, timer: ?TimerInterface, settled: bool, reused: bool, retried: bool}|null */
    private ?object $inFlight = null;

    public function __construct(
        string $host,
        int $port,
        string $token,
        float $timeout = 2.0,
        ?LoopInterface $loop = null,
    ) {
        $normalizedHost = strtolower(trim($host, "[] \t\r\n"));
        if (!in_array($normalizedHost, self::LOOPBACK_HOSTS, true)) {
            throw new InvalidArgumentException('LoopbackRm01Client only allows loopback hosts.');
        }
        if ($port <= 0 || $port > 65535) {
            throw new InvalidArgumentException("Invalid local worker port: {$port}.");
        }
        if ($token === '') {
            throw new InvalidArgumentException('Local worker auth token must not be empty.');
        }

        $this->host = $normalizedHost;
        $this->port = $port;
        $this->token = $token;
        $this->timeout = max(0.1, $timeout);
        $this->loop = $loop ?? Loop::get();
        $this->codec = new FrameCodec();
        $this->connector = new Connector(['dns' => false, 'timeout' => $this->timeout], $this->loop);
    }

    public function host(): string
    {
        return $this->host;
    }

    public function port(): int
    {
        return $this->port;
    }

    public function timeout(): float
    {
        return $this->timeout;
    }

    public function close(): void
    {
        $this->closeConnection();
        $this->connecting = false;

        $inFlight = $this->inFlight;
        $this->inFlight = null;
        $queued = $this->queue;
        $this->queue = [];

        if ($inFlight !== null) {
            $this->rejectEntry($inFlight, 'local worker client closed');
        }
        foreach ($queued as $entry) {
            $this->rejectEntry($entry, 'local worker client closed');
        }
    }

    public function run(string $workloadId, string $payload): PromiseInterface
    {
        /** @var Deferred<Frame> $deferred */
        $deferred = new Deferred();

        $entry = (object) [
            'workload_id' => $workloadId,
            'payload' => $payload,
            'deferred' => $deferred,
            'timer' => null,
            'settled' => false,
            'reused' => false,
            'retried' => false,
        ];

        $entry->timer = $this->loop->addTimer($this->timeout, function () use ($entry, $workloadId): void {
            if ($entry->settled) {
                return;
            }
            if ($this->inFlight === $entry) {
                $this->inFlight = null;
                $this->closeConnection();
            }
            $this->rejectEntry($entry, "local worker timed out for workload {$workloadId}");
            $this->pump();
        });

        $this->queue[] = $entry;
        $this->pump();

        return $deferred->promise();
    }

    private function pump(): void
    {
        while ($this->inFlight === null && $this->queue !== []) {
            $next = array_shift($this->queue);
            if ($next->settled) {
                continue;
            }
            $this->inFlight = $next;
            if ($this->connection !== null) {
                $next->reused = true;
                $this->sendFrame($next);
            } else {
                $this->ensureConnected();
            }
            return;
        }
    }

    private function ensureConnected(): void
    {
        if ($this->connecting || $this->connection !== null) {
            return;
        }

        $this->connecting = true;
        $connectGen = ++$this->connectionGeneration;
        $dialHost = $this->host === 'localhost' ? '127.0.0.1' : $this->host;
        $connectHost = str_contains($dialHost, ':') ? "[{$dialHost}]" : $dialHost;

        $this->connector->connect("tcp://{$connectHost}:{$this->port}")->then(
            function (ConnectionInterface $conn) use ($connectGen): void {
                if ($connectGen !== $this->connectionGeneration) {
                    $conn->close();

                    return;
                }

                $this->connecting = false;
                $this->connection = $conn;
                $this->buffer = '';
                self::enableTcpNoDelay($conn);

                $conn->on('data', function (string $chunk) use ($connectGen): void {
                    if ($connectGen !== $this->connectionGeneration) {
                        return;
                    }
                    $this->handleData($chunk);
                });

                $conn->on('error', function (Throwable $e) use ($connectGen): void {
                    if ($connectGen !== $this->connectionGeneration) {
                        return;
                    }
                    $this->handleConnectionLoss($connectGen, 'local worker connection error: ' . $e->getMessage());
                });

                $conn->on('close', function () use ($connectGen): void {
                    if ($connectGen !== $this->connectionGeneration) {
                        return;
                    }
                    $this->handleConnectionLoss($connectGen, 'local worker closed connection');
                });

                if ($this->inFlight !== null && !$this->inFlight->settled) {
                    $this->inFlight->reused = false;
                    $this->sendFrame($this->inFlight);
                }
            },
            function (Throwable $e) use ($connectGen): void {
                if ($connectGen !== $this->connectionGeneration) {
                    return;
                }
                $this->connecting = false;
                $entry = $this->inFlight;
                $this->inFlight = null;
                if ($entry !== null) {
                    $this->rejectEntry($entry, 'failed to connect to local worker: ' . $e->getMessage());
                }
                $this->pump();
            },
        );
    }

    /**
     * @param object{workload_id: string, payload: string, deferred: Deferred<Frame>, timer: ?TimerInterface, settled: bool, reused: bool, retried: bool} $entry
     */
    private function sendFrame(object $entry): void
    {
        $conn = $this->connection;
        if ($conn === null) {
            return;
        }
        try {
            $wire = $this->codec->encode(new Frame(
                header: [
                    'op' => 'run',
                    'token' => $this->token,
                    'workload_id' => $entry->workload_id,
                    'keep_alive' => true,
                ],
                payload: $entry->payload,
            ));
            $conn->write($wire);
        } catch (Throwable $e) {
            $this->handleConnectionLoss($this->connectionGeneration, 'local worker encode/write error: ' . $e->getMessage());
        }
    }

    private static function enableTcpNoDelay(ConnectionInterface $conn): void
    {
        if (!function_exists('socket_import_stream') || !defined('TCP_NODELAY')) {
            return;
        }
        $stream = $conn->stream ?? null;
        if (!is_resource($stream)) {
            return;
        }
        $sock = @socket_import_stream($stream);
        if ($sock !== false) {
            @socket_set_option($sock, SOL_TCP, TCP_NODELAY, 1);
        }
    }

    private function handleData(string $chunk): void
    {
        $this->buffer .= $chunk;
        try {
            $frames = $this->codec->drain($this->buffer);
        } catch (Throwable $e) {
            $this->handleConnectionLoss($this->connectionGeneration, 'invalid RM01 reply: ' . $e->getMessage());

            return;
        }

        foreach ($frames as $frame) {
            $entry = $this->inFlight;
            if ($entry === null) {
                continue;
            }
            $this->inFlight = null;
            if (!$entry->settled) {
                $entry->settled = true;
                if ($entry->timer !== null) {
                    $this->loop->cancelTimer($entry->timer);
                    $entry->timer = null;
                }
                if (isset($frame->header['error'])) {
                    $entry->deferred->reject(new RuntimeException(PrivacySanitizer::sanitizeString((string) $frame->header['error'])));
                } else {
                    $entry->deferred->resolve($frame);
                }
            }
            $this->pump();
        }
    }

    private function handleConnectionLoss(int $gen, string $reason): void
    {
        if ($gen !== $this->connectionGeneration) {
            return;
        }
        $this->closeConnection();
        $entry = $this->inFlight;
        $this->inFlight = null;

        if ($entry !== null && !$entry->settled) {
            if ($entry->reused && !$entry->retried) {
                $entry->retried = true;
                $entry->reused = false;
                array_unshift($this->queue, $entry);
            } else {
                $this->rejectEntry($entry, $reason);
            }
        }
        $this->pump();
    }

    private function closeConnection(): void
    {
        $this->connectionGeneration++;
        $conn = $this->connection;
        $this->connection = null;
        $this->buffer = '';
        if ($conn !== null) {
            $conn->close();
        }
    }

    /**
     * @param object{workload_id: string, payload: string, deferred: Deferred<Frame>, timer: ?TimerInterface, settled: bool, reused: bool, retried: bool} $entry
     */
    private function rejectEntry(object $entry, string $message): void
    {
        if ($entry->settled) {
            return;
        }
        $entry->settled = true;
        if ($entry->timer !== null) {
            $this->loop->cancelTimer($entry->timer);
            $entry->timer = null;
        }
        $clean = str_replace($this->token, '[REDACTED]', PrivacySanitizer::sanitizeString($message));
        $entry->deferred->reject(new RuntimeException($clean));
    }
}
