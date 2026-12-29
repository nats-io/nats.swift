// Copyright 2024 The NATS Authors
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

import Foundation
import NIO
import NIOConcurrencyHelpers

extension BatchBuffer {
    struct WaitingWrite: Sendable {
        let operation: ClientOp
        let continuation: UnsafeContinuation<Void, Error>
    }

    struct State: Sendable {
        var activeBuffer: ByteBuffer
        var spareBuffer: ByteBuffer
        var inFlightBuffer = ByteBuffer()
        var waitingWrites: CircularBuffer<WaitingWrite>
        var isFlushScheduled = false

        internal init(
            allocator: ByteBufferAllocator,
            batchSize: Int = BatchBuffer.defaultBatchSize
        ) {
            self.activeBuffer = allocator.buffer(capacity: batchSize)
            self.spareBuffer = allocator.buffer(capacity: batchSize)
            self.waitingWrites = CircularBuffer<WaitingWrite>(
                initialCapacity: BatchBuffer.initialWaiterCapacity
            )
        }

        @inline(__always)
        mutating func beginFlushFromActiveBuffer() -> ByteBuffer {
            var flushBuffer = self.spareBuffer
            self.spareBuffer = ByteBuffer()
            swap(&flushBuffer, &self.activeBuffer)
            self.inFlightBuffer = flushBuffer
            return flushBuffer
        }
    }
}

internal final class BatchBuffer: Sendable {
    internal static let defaultBatchSize = 64 * 1_024
    private static let initialWaiterCapacity = 16
    private static let shrinkWaiterThreshold = 256

    private struct PendingResumption {
        let continuation: UnsafeContinuation<Void, Error>
        let error: Error?
    }

    private enum FastWriteDecision {
        case written(shouldScheduleFlush: Bool)
        case needsBackpressureWait
    }

    private enum SlowWriteDecision {
        case completedImmediately(shouldScheduleFlush: Bool, error: Error?)
        case enqueued
    }

    private struct CompletionOutcome {
        let nextFlushBuffer: ByteBuffer?
        let resumptions: [PendingResumption]
    }

    private let batchSize: Int
    private let maxRetainedBufferCapacity: Int
    private let channel: Channel
    private let state: NIOLockedValueBox<State>

    init(channel: Channel, batchSize: Int = BatchBuffer.defaultBatchSize) {
        let sanitizedBatchSize = if 0 < batchSize { batchSize } else { 1 }
        self.batchSize = sanitizedBatchSize
        self.maxRetainedBufferCapacity = sanitizedBatchSize * 4
        self.channel = channel
        self.state = NIOLockedValueBox(
            State(allocator: channel.allocator, batchSize: sanitizedBatchSize)
        )
    }

    internal func bufferCapacitiesForTesting() -> (active: Int, spare: Int) {
        return self.state.withLockedValue { state in
            (active: state.activeBuffer.capacity, spare: state.spareBuffer.capacity)
        }
    }

    internal func waitingWriteCountForTesting() -> Int {
        return self.state.withLockedValue { state in
            state.waitingWrites.count
        }
    }

    @inline(__always)
    func writeMessage(_ message: ClientOp) async throws {
        #if SWIFT_NATS_BATCH_BUFFER_DISABLED
            var b = channel.allocator.buffer(capacity: 0)
            try b.writeClientOp(message)
            try await channel.writeAndFlush(b)
        #else
            let decision: FastWriteDecision = try self.state.withLockedValue { state in
                // Enforce FIFO order whenever prior callers are queued behind backpressure.
                guard
                    state.activeBuffer.readableBytes < self.batchSize
                        && state.waitingWrites.isEmpty
                else {
                    return .needsBackpressureWait
                }

                try state.activeBuffer.writeClientOp(message)
                // Keep activeBuffer open until the EventLoop executes the flush so subsequent
                // messages coalesce into the very first batch during wakeup latency.
                if state.isFlushScheduled != true {
                    state.isFlushScheduled = true
                    return .written(shouldScheduleFlush: true)
                }
                return .written(shouldScheduleFlush: false)
            }

            switch decision {
            case .written(let shouldScheduleFlush):
                if shouldScheduleFlush {
                    self.scheduleEventLoopFlush()
                }
            case .needsBackpressureWait:
                try await self.enqueueWithBackpressure(message)
            }
        #endif
    }

    /// Suspends the caller when the active batch buffer has reached `batchSize` while an
    /// outbound socket write is still in flight. Kept out-of-line so the uncontended fast path
    /// avoids continuation setup and async frame overhead.
    @inline(never)
    private func enqueueWithBackpressure(_ message: ClientOp) async throws {
        try await withUnsafeThrowingContinuation {
            (continuation: UnsafeContinuation<Void, Error>) in
            let decision: SlowWriteDecision = self.state.withLockedValue { state in
                if state.activeBuffer.readableBytes < self.batchSize
                    && state.waitingWrites.isEmpty
                {
                    do {
                        try state.activeBuffer.writeClientOp(message)
                        let shouldSchedule = state.isFlushScheduled != true
                        if shouldSchedule {
                            state.isFlushScheduled = true
                        }
                        return .completedImmediately(
                            shouldScheduleFlush: shouldSchedule,
                            error: nil
                        )
                    } catch {
                        return .completedImmediately(
                            shouldScheduleFlush: false,
                            error: error
                        )
                    }
                }

                state.waitingWrites.append(
                    WaitingWrite(operation: message, continuation: continuation)
                )
                return .enqueued
            }

            switch decision {
            case .completedImmediately(let shouldScheduleFlush, let error):
                if shouldScheduleFlush {
                    self.scheduleEventLoopFlush()
                }
                if let error {
                    continuation.resume(throwing: error)
                } else {
                    continuation.resume()
                }
            case .enqueued:
                break
            }
        }
    }

    private func scheduleEventLoopFlush() {
        self.channel.eventLoop.execute {
            self.flushOnEventLoop()
        }
    }

    private func flushOnEventLoop() {
        let outcome: CompletionOutcome = self.state.withLockedValue { state in
            var resumptions: [PendingResumption] = []
            if state.waitingWrites.isEmpty != true {
                resumptions.reserveCapacity(state.waitingWrites.count)
            }

            if 0 < state.activeBuffer.readableBytes {
                let flushBuffer = state.beginFlushFromActiveBuffer()
                self.drainWaitingWrites(state: &state, resumptions: &resumptions)
                return CompletionOutcome(
                    nextFlushBuffer: flushBuffer,
                    resumptions: resumptions
                )
            }

            self.drainWaitingWrites(state: &state, resumptions: &resumptions)
            if 0 < state.activeBuffer.readableBytes {
                let flushBuffer = state.beginFlushFromActiveBuffer()
                return CompletionOutcome(
                    nextFlushBuffer: flushBuffer,
                    resumptions: resumptions
                )
            }

            state.isFlushScheduled = false
            return CompletionOutcome(
                nextFlushBuffer: nil,
                resumptions: resumptions
            )
        }

        self.resumeWaiters(outcome.resumptions)
        if let flushBuffer = outcome.nextFlushBuffer {
            self.sendBufferOnEventLoop(flushBuffer)
        }
    }

    /// Invoked exclusively on `channel.eventLoop` so `writeAndFlush` executes in-place without
    /// allocating an off-loop pipeline task.
    private func sendBufferOnEventLoop(_ writeBuffer: ByteBuffer) {
        let writePromise = self.channel.eventLoop.makePromise(of: Void.self)
        writePromise.futureResult.whenComplete { result in
            self.handleFlushCompletion(result: result)
        }
        self.channel.writeAndFlush(writeBuffer, promise: writePromise)
    }

    private func handleFlushCompletion(result: Result<Void, Error>) {
        let outcome: CompletionOutcome = self.state.withLockedValue { state in
            // NIO drops its PendingWrite reference before invoking promise callbacks, so moving
            // inFlightBuffer out here leaves `recycled` uniquely referenced for O(1) clear().
            var recycled = ByteBuffer()
            swap(&recycled, &state.inFlightBuffer)
            self.resetBuffer(&recycled)

            var resumptions: [PendingResumption] = []
            if state.waitingWrites.isEmpty != true {
                resumptions.reserveCapacity(state.waitingWrites.count)
            }

            switch result {
            case .success:
                if 0 < state.activeBuffer.readableBytes {
                    var nextFlush = recycled
                    swap(&nextFlush, &state.activeBuffer)
                    state.inFlightBuffer = nextFlush

                    self.drainWaitingWrites(state: &state, resumptions: &resumptions)
                    return CompletionOutcome(
                        nextFlushBuffer: nextFlush,
                        resumptions: resumptions
                    )
                }

                self.drainWaitingWrites(state: &state, resumptions: &resumptions)
                if 0 < state.activeBuffer.readableBytes {
                    var nextFlush = recycled
                    swap(&nextFlush, &state.activeBuffer)
                    state.inFlightBuffer = nextFlush
                    return CompletionOutcome(
                        nextFlushBuffer: nextFlush,
                        resumptions: resumptions
                    )
                }

                state.spareBuffer = recycled
                state.isFlushScheduled = false
                return CompletionOutcome(
                    nextFlushBuffer: nil,
                    resumptions: resumptions
                )

            case .failure(let error):
                while let waiter = state.waitingWrites.popFirst() {
                    resumptions.append(
                        PendingResumption(continuation: waiter.continuation, error: error)
                    )
                }
                self.shrinkWaiterQueueIfNeeded(&state.waitingWrites)
                self.resetBuffer(&state.activeBuffer)
                state.spareBuffer = recycled
                state.isFlushScheduled = false
                return CompletionOutcome(
                    nextFlushBuffer: nil,
                    resumptions: resumptions
                )
            }
        }

        self.resumeWaiters(outcome.resumptions)
        if let nextFlushBuffer = outcome.nextFlushBuffer {
            self.sendBufferOnEventLoop(nextFlushBuffer)
        }
    }

    @inline(__always)
    private func resumeWaiters(_ resumptions: [PendingResumption]) {
        for item in resumptions {
            if let error = item.error {
                item.continuation.resume(throwing: error)
            } else {
                item.continuation.resume()
            }
        }
    }

    @inline(__always)
    private func drainWaitingWrites(
        state: inout State,
        resumptions: inout [PendingResumption]
    ) {
        while state.activeBuffer.readableBytes < self.batchSize,
            let waiter = state.waitingWrites.popFirst()
        {
            do {
                try state.activeBuffer.writeClientOp(waiter.operation)
                resumptions.append(
                    PendingResumption(continuation: waiter.continuation, error: nil)
                )
            } catch {
                resumptions.append(
                    PendingResumption(continuation: waiter.continuation, error: error)
                )
            }
        }
        self.shrinkWaiterQueueIfNeeded(&state.waitingWrites)
    }

    @inline(__always)
    private func resetBuffer(_ buffer: inout ByteBuffer) {
        if self.maxRetainedBufferCapacity < buffer.capacity {
            buffer.clear(minimumCapacity: self.batchSize)
        } else {
            buffer.clear()
        }
    }

    @inline(__always)
    private func shrinkWaiterQueueIfNeeded(_ queue: inout CircularBuffer<WaitingWrite>) {
        if queue.isEmpty && Self.shrinkWaiterThreshold < queue.capacity {
            queue = CircularBuffer<WaitingWrite>(initialCapacity: Self.initialWaiterCapacity)
        }
    }
}
