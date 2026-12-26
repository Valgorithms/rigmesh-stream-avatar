<?php

declare(strict_types=1);

namespace Valgorithms\Rigmesh\StreamAvatar\Tests;

use InvalidArgumentException;
use PHPUnit\Framework\TestCase;
use React\EventLoop\StreamSelectLoop;
use React\Promise\PromiseInterface;
use React\Socket\ConnectionInterface;
use React\Socket\SocketServer;
use RuntimeException;
use Throwable;
use Valgorithms\Rigmesh\Protocol\Framing\Frame;
use Valgorithms\Rigmesh\Protocol\Framing\FrameCodec;
use Valgorithms\Rigmesh\StreamAvatar\LoopbackRm01Client;
use Valgorithms\Rigmesh\StreamAvatar\StreamAvatarBridge;

final class StreamAvatarBridgeTest extends TestCase
{
    public function testRejectsNonIpv4LoopbackHost(): void
    {
        $client = new LoopbackRm01Client('localhost', 50123, 'tok');
        $this->expectException(InvalidArgumentException::class);
        new StreamAvatarBridge($client);
    }

    public function testRoundTripReuseScrubbingAndAlwaysAllowStop(): void
    {
        $loop = new StreamSelectLoop();
        $codec = new FrameCodec();
        $server = new SocketServer('127.0.0.1:0', [], $loop);
        $port = (int) parse_url((string) $server->getAddress(), PHP_URL_PORT);

        $state = (object) ['connects' => 0, 'ops' => []];
        $server->on('connection', static function (ConnectionInterface $conn) use ($codec, $state): void {
            $state->connects++;
            $buf = '';
            $conn->on('data', static function (string $chunk) use ($conn, $codec, $state, &$buf): void {
                $buf .= $chunk;
                foreach ($codec->drain($buf) as $frame) {
                    self::assertSame('run', $frame->header['op'] ?? null);
                    $op = (string) ($frame->header['workload_id'] ?? '');
                    $state->ops[] = $op;
                    $replyPayload = (string) json_encode([
                        'ok' => true,
                        'op' => $op,
                        'image' => 'RAW',
                        'token' => 'SECRET',
                        'ip' => '203.0.113.44',
                        'local_path' => '/home/alice/x',
                        'stopped' => $op === 'avatar.stop',
                    ], JSON_THROW_ON_ERROR);
                    $conn->write($codec->encode(new Frame(['ok' => true], $replyPayload)));
                }
            });
        });

        $bridge = StreamAvatarBridge::fromLoopback($port, 'test-tok', 2.0, $loop, allowMoves: true);
        try {
            $status = $this->await($loop, $bridge->status());
            self::assertArrayNotHasKey('image', $status);
            self::assertArrayNotHasKey('token', $status);
            self::assertSame('[REDACTED]', $status['ip']);
            self::assertSame('[REDACTED]', $status['local_path']);

            $this->await($loop, $bridge->diagnose());
            $this->await($loop, $bridge->chip());
            $this->await($loop, $bridge->move('wave', 'once'));
            $this->await($loop, $bridge->preset('desk'));
            $stop = $this->await($loop, $bridge->stop());
            self::assertTrue($stop['stopped']);

            self::assertSame(1, $state->connects);
            self::assertSame(['avatar.status', 'avatar.diagnose', 'avatar.chip', 'avatar.move', 'avatar.preset', 'avatar.stop'], $state->ops);

            $locked = StreamAvatarBridge::fromLoopback($port, 'test-tok', 2.0, $loop, allowMoves: false);
            try {
                try {
                    $this->await($loop, $locked->move('wave'));
                    self::fail('Expected move to be blocked when allowMoves=false.');
                } catch (RuntimeException $e) {
                    self::assertStringContainsString('disabled', $e->getMessage());
                }
                self::assertTrue($this->await($loop, $locked->stop())['stopped']);
            } finally {
                $locked->close();
            }
        } finally {
            $bridge->close();
            $server->close();
        }
    }

    /**
     * @return mixed
     */
    private function await(StreamSelectLoop $loop, PromiseInterface $promise): mixed
    {
        $resolved = null;
        $rejected = null;
        $promise->then(
            static function ($v) use (&$resolved, $loop): void {
                $resolved = $v;
                $loop->stop();
            },
            static function (Throwable $e) use (&$rejected, $loop): void {
                $rejected = $e;
                $loop->stop();
            },
        );
        $timer = $loop->addTimer(5.0, static fn () => $loop->stop());
        $loop->run();
        $loop->cancelTimer($timer);
        if ($rejected !== null) {
            throw $rejected;
        }

        return $resolved;
    }
}
