<?php

declare(strict_types=1);

namespace Valgorithms\Rigmesh\StreamAvatar;

use React\Promise\PromiseInterface;
use Valgorithms\Rigmesh\Protocol\Framing\Frame;

/**
 * Contract for loopback-only persistent RM01 clients consumed by StreamAvatarBridge.
 */
interface LoopbackRm01ClientInterface
{
    public function host(): string;

    public function port(): int;

    public function timeout(): float;

    /**
     * @return PromiseInterface<Frame>
     */
    public function run(string $workloadId, string $payload): PromiseInterface;

    public function close(): void;
}
