<?php

declare(strict_types=1);

namespace Owner888\Server\Http\Http2;

use Generator;
use Owner888\Async\AbortController;
use Owner888\Async\AbortSignal;
use Owner888\Async\Deferred;
use Owner888\Async\Loop;
use Owner888\Async\Mutex;
use Owner888\Server\ServerError;
use SplQueue;

/** A request body and response flow-control state, owned by one HTTP/2 stream. */
final class Stream
{
    public readonly AbortSignal $signal;
    private ?Mutex $output = null;
    private readonly AbortController $abort;
    /** @var ?SplQueue<array{string, int}> */
    private ?SplQueue $body = null;
    private ?Deferred $bodyWait = null;
    private ?Deferred $windowWait = null;
    public int $receiveWindow = Frame::INITIAL_WINDOW;
    public bool $remoteEnded = false;
    public bool $localEnded = false;
    public int $receivedBytes = 0;

    public function __construct(
        public readonly int $id,
        public readonly Session $session,
        public int $sendWindow,
        public readonly ?int $contentLength,
        private readonly int $maxBodyBytes,
        private readonly float $bodyTimeout,
    ) {
        $this->abort = new AbortController();
        $this->signal = $this->abort->signal;

    }

    public function receive(string $data, int $wireBytes, bool $end): void
    {
        if ($this->remoteEnded) {
            throw new Http2Error(Http2Error::STREAM_CLOSED, 'Request stream already ended', $this->id);
        }
        if ($wireBytes > $this->receiveWindow) {
            throw new Http2Error(Http2Error::FLOW_CONTROL_ERROR, 'Stream receive window exceeded', $this->id);
        }
        $total = $this->receivedBytes + strlen($data);
        if ($total > $this->maxBodyBytes || ($this->contentLength !== null && $total > $this->contentLength)) {
            throw new Http2Error(Http2Error::PROTOCOL_ERROR, 'Request body exceeds declared limit', $this->id);
        }
        if ($end && $this->contentLength !== null && $total !== $this->contentLength) {
            throw new Http2Error(Http2Error::PROTOCOL_ERROR, 'Request body length mismatch', $this->id);
        }
        $this->receivedBytes = $total;
        $this->receiveWindow -= $wireBytes;
        if ($wireBytes > 0) {
            ($this->body ??= new SplQueue())->enqueue([$data, $wireBytes]);
        }
        $this->remoteEnded = $end;
        $this->wakeBody();
    }

    /** @return Generator<int, string> */
    public function chunks(): Generator
    {
        $deadline = $this->bodyTimeout > 0 ? microtime(true) + $this->bodyTimeout : 0.0;
        while (true) {
            $this->signal->throwIfAborted();
            if ($this->body !== null && !$this->body->isEmpty()) {
                [$chunk, $credit] = $this->body->dequeue();
                $this->session->credit($this, $credit);
                if ($chunk !== '') {
                    yield $chunk;
                }
                continue;
            }
            if ($this->remoteEnded) {
                return;
            }
            $this->wait($this->bodyWait, $deadline);
        }
    }

    /** Return queued connection-level credits when a stream is cancelled or not consumed. */
    public function discard(): int
    {
        $credit = 0;
        while ($this->body !== null && !$this->body->isEmpty()) {
            [, $n] = $this->body->dequeue();
            $credit += $n;
        }
        return $credit;
    }

    public function output(): Mutex
    {
        return $this->output ??= new Mutex();
    }

    public function waitForWindow(float $deadline): void
    {
        $this->wait($this->windowWait, $deadline);
    }

    public function wakeWindow(): void
    {
        $this->wake($this->windowWait);
    }

    public function cancel(string $reason): void
    {
        $this->abort->abort($reason);
        $this->wakeBody();
        $this->wakeWindow();
    }

    private function wakeBody(): void
    {
        $this->wake($this->bodyWait);
    }

    private function wake(?Deferred &$waiter): void
    {
        if ($waiter !== null && !$waiter->isComplete()) {
            $waiter->complete(null);
        }
    }

    private function wait(?Deferred &$slot, float $deadline): void
    {
        $this->signal->throwIfAborted();
        if ($deadline > 0.0 && $deadline <= microtime(true)) {
            throw new ServerError('HTTP/2 stream timed out');
        }
        $deferred = new Deferred();
        $slot = $deferred;
        $loop = Loop::scheduler();
        $timer = $deadline > 0.0 ? $loop->delay(max(0.001, $deadline - microtime(true)), static function () use ($deferred): void {
            if (!$deferred->isComplete()) {
                $deferred->error(new ServerError('HTTP/2 stream timed out'));
            }
        }) : null;
        try {
            $deferred->future->await();
            $this->signal->throwIfAborted();
        } finally {
            $slot = null;
            if ($timer !== null) {
                $loop->cancel($timer);
            }
        }
    }
}
