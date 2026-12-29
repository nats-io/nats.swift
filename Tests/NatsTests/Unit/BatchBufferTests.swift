// Copyright 2026 The NATS Authors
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

import Dispatch
import Foundation
import NIO
import NIOConcurrencyHelpers
import NIOEmbedded
import XCTest

@testable import Nats

private final class PendingWriteCaptureHandler: ChannelOutboundHandler, Sendable {
    typealias OutboundIn = ByteBuffer
    typealias OutboundOut = ByteBuffer

    struct CapturedWrite: Sendable {
        let buffer: ByteBuffer
        let promise: EventLoopPromise<Void>?
    }

    private struct HandlerState: Sendable {
        var holdWrites = false
        var capturedWrites: [CapturedWrite] = []
    }

    private let state = NIOLockedValueBox(HandlerState())

    func setHoldWrites(_ enabled: Bool) {
        self.state.withLockedValue { $0.holdWrites = enabled }
    }

    func capturedWriteCount() -> Int {
        return self.state.withLockedValue { $0.capturedWrites.count }
    }

    func popFirstCapturedWrite() -> CapturedWrite? {
        return self.state.withLockedValue { state in
            if state.capturedWrites.isEmpty {
                return nil
            }
            return state.capturedWrites.removeFirst()
        }
    }

    func write(
        context: ChannelHandlerContext,
        data: NIOAny,
        promise: EventLoopPromise<Void>?
    ) {
        let buffer = self.unwrapOutboundIn(data)
        let captured = self.state.withLockedValue { state -> Bool in
            if state.holdWrites {
                state.capturedWrites.append(CapturedWrite(buffer: buffer, promise: promise))
                return true
            }
            return false
        }
        if captured != true {
            context.write(data, promise: promise)
        }
    }
}

private struct SimulatedSocketError: Error, Equatable {
    let reason: String
}

final class BatchBufferTests: XCTestCase {

    static var allTests = [
        ("testWriteClientOpAllCommandsWireFormat", testWriteClientOpAllCommandsWireFormat),
        ("testFastPathImmediateFlushWhenIdle", testFastPathImmediateFlushWhenIdle),
        (
            "testCoalescingWhileWriteInProgressAndDoubleBufferSwap",
            testCoalescingWhileWriteInProgressAndDoubleBufferSwap
        ),
        (
            "testBackpressurePreservesStrictFifoOrder",
            testBackpressurePreservesStrictFifoOrder
        ),
        (
            "testOversizedMessageShrinksRecycledBufferCapacity",
            testOversizedMessageShrinksRecycledBufferCapacity
        ),
        (
            "testWriteFailurePropagatesToQueuedWaitersAndResetsState",
            testWriteFailurePropagatesToQueuedWaitersAndResetsState
        ),
    ]

    private func waitUntil(
        description: String,
        predicate: () async -> Bool
    ) async throws {
        let timeoutNanos: UInt64 = 3 * 1_000_000_000
        let deadlineNanos = DispatchTime.now().uptimeNanoseconds + timeoutNanos
        while DispatchTime.now().uptimeNanoseconds < deadlineNanos {
            if await predicate() {
                return
            }
            await Task.yield()
        }
        XCTFail("Timed out waiting for condition: \(description)")
    }

    func testWriteClientOpAllCommandsWireFormat() throws {
        let allocator = ByteBufferAllocator()

        // PUB: nil, empty, 1-digit, 2-digit, 3-digit, 4-digit, and embedded CRLF payloads.
        var nilBuf = allocator.buffer(capacity: 32)
        try nilBuf.writeClientOp(.publish(("subj.nil", nil, nil, nil)))
        XCTAssertEqual(String(buffer: nilBuf), "PUB subj.nil 0\r\n\r\n")

        var emptyBuf = allocator.buffer(capacity: 32)
        try emptyBuf.writeClientOp(.publish(("subj.empty", "reply.1", Data(), nil)))
        XCTAssertEqual(String(buffer: emptyBuf), "PUB subj.empty reply.1 0\r\n\r\n")

        let sizesToVerify = [7, 42, 128, 4_096]
        for size in sizesToVerify {
            let body = Data(repeating: 0x61, count: size)
            var buf = allocator.buffer(capacity: size + 64)
            try buf.writeClientOp(.publish(("bench.size", nil, body, nil)))
            let expectedPrefix = Data("PUB bench.size \(size)\r\n".utf8)
            let expectedSuffix = Data("\r\n".utf8)
            let actual = Data(buffer: buf)
            XCTAssertEqual(actual, (expectedPrefix + body) + expectedSuffix)
        }

        let crlfBody = Data("line1\r\nline2\r\n".utf8)
        var crlfBuf = allocator.buffer(capacity: 64)
        try crlfBuf.writeClientOp(.publish(("subj.bin", "inbox.9", crlfBody, nil)))
        XCTAssertEqual(
            String(buffer: crlfBuf),
            "PUB subj.bin inbox.9 14\r\nline1\r\nline2\r\n\r\n"
        )

        // HPUB: with and without reply, and headers-only empty payload.
        var headers = NatsHeaderMap()
        headers.append(try NatsHeaderName("X-Trace"), NatsHeaderValue("abc"))
        let hBody = Data("hello".utf8)
        var hpubBuf = allocator.buffer(capacity: 128)
        try hpubBuf.writeClientOp(.publish(("subj.hdr", "inbox.h", hBody, headers)))
        let expectedHdrBlock = "NATS/1.0\r\nX-Trace:abc\r\n\r\n"
        let hdrLen = expectedHdrBlock.utf8.count
        let totalLen = hdrLen + hBody.count
        XCTAssertEqual(
            String(buffer: hpubBuf),
            "HPUB subj.hdr inbox.h \(hdrLen) \(totalLen)\r\n\(expectedHdrBlock)hello\r\n"
        )

        var hdrOnlyBuf = allocator.buffer(capacity: 128)
        try hdrOnlyBuf.writeClientOp(.publish(("subj.hdronly", nil, Data(), headers)))
        XCTAssertEqual(
            String(buffer: hdrOnlyBuf),
            "HPUB subj.hdronly \(hdrLen) \(hdrLen)\r\n\(expectedHdrBlock)\r\n"
        )

        // SUB, UNSUB, PING, PONG, CONNECT.
        var subBuf = allocator.buffer(capacity: 64)
        try subBuf.writeClientOp(.subscribe((sid: 1, subject: "orders.*", queue: nil)))
        try subBuf.writeClientOp(
            .subscribe((sid: UInt64.max, subject: "orders.*", queue: "workers"))
        )
        XCTAssertEqual(
            String(buffer: subBuf),
            "SUB orders.* 1\r\nSUB orders.* workers \(UInt64.max)\r\n"
        )

        var unsubBuf = allocator.buffer(capacity: 64)
        try unsubBuf.writeClientOp(.unsubscribe((sid: 42, max: nil)))
        try unsubBuf.writeClientOp(.unsubscribe((sid: 42, max: 1_000_000)))
        XCTAssertEqual(
            String(buffer: unsubBuf),
            "UNSUB 42\r\nUNSUB 42 1000000\r\n"
        )

        var pingPongBuf = allocator.buffer(capacity: 16)
        try pingPongBuf.writeClientOp(.ping)
        try pingPongBuf.writeClientOp(.pong)
        XCTAssertEqual(String(buffer: pingPongBuf), "PING\r\nPONG\r\n")

        let connectInfo = ConnectInfo(
            verbose: false,
            pedantic: false,
            userJwt: nil,
            nkey: "",
            signature: nil,
            name: "test-client",
            echo: true,
            lang: "Swift",
            version: "0.0.1",
            natsProtocol: .dynamic,
            tlsRequired: false,
            user: "",
            pass: "",
            authToken: "",
            headers: true,
            noResponders: true
        )
        var connectBuf = allocator.buffer(capacity: 256)
        try connectBuf.writeClientOp(.connect(connectInfo))
        let connectStr = String(buffer: connectBuf)
        XCTAssertTrue(connectStr.hasPrefix("CONNECT {"))
        XCTAssertTrue(connectStr.hasSuffix("}\r\n"))
    }

    func testFastPathImmediateFlushWhenIdle() async throws {
        let channel = NIOAsyncTestingChannel()
        let batchBuffer = BatchBuffer(channel: channel, batchSize: 1_024)

        try await batchBuffer.writeMessage(
            .publish(("bench.fast", nil, Data("hello".utf8), nil))
        )
        await channel.testingEventLoop.run()

        let maybeOutbound = try await channel.readOutbound(as: ByteBuffer.self)
        let outbound = try XCTUnwrap(maybeOutbound)
        XCTAssertEqual(String(buffer: outbound), "PUB bench.fast 5\r\nhello\r\n")
        let trailing = try await channel.readOutbound(as: ByteBuffer.self)
        XCTAssertNil(trailing)

        let capacities = batchBuffer.bufferCapacitiesForTesting()
        XCTAssertTrue(1_024 <= capacities.active)
        XCTAssertTrue(1_024 <= capacities.spare)
        let remaining = try await channel.finish()
        XCTAssertTrue(remaining.isClean)
    }

    func testCoalescingWhileWriteInProgressAndDoubleBufferSwap() async throws {
        let captureHandler = PendingWriteCaptureHandler()
        captureHandler.setHoldWrites(true)
        let channel = await NIOAsyncTestingChannel(handler: captureHandler)
        let batchBuffer = BatchBuffer(channel: channel, batchSize: 4_096)

        // First write kicks an immediate flush while idle.
        try await batchBuffer.writeMessage(
            .publish(("bench.batch", nil, Data("m0".utf8), nil))
        )
        await channel.testingEventLoop.run()
        XCTAssertEqual(captureHandler.capturedWriteCount(), 1)

        // Subsequent writes below batchSize coalesce synchronously into the second buffer
        // without triggering a second channel write while the first remains in flight.
        for idx in 1...4 {
            try await batchBuffer.writeMessage(
                .publish(("bench.batch", nil, Data("m\(idx)".utf8), nil))
            )
        }
        await channel.testingEventLoop.run()
        XCTAssertEqual(captureHandler.capturedWriteCount(), 1)

        let firstFlush = try XCTUnwrap(captureHandler.popFirstCapturedWrite())
        XCTAssertEqual(String(buffer: firstFlush.buffer), "PUB bench.batch 2\r\nm0\r\n")

        // Completing the first write immediately swaps and dispatches the coalesced batch.
        firstFlush.promise?.succeed(())
        await channel.testingEventLoop.run()
        XCTAssertEqual(captureHandler.capturedWriteCount(), 1)

        let secondFlush = try XCTUnwrap(captureHandler.popFirstCapturedWrite())
        let expectedSecond =
            "PUB bench.batch 2\r\nm1\r\n"
            + "PUB bench.batch 2\r\nm2\r\n"
            + "PUB bench.batch 2\r\nm3\r\n"
            + "PUB bench.batch 2\r\nm4\r\n"
        XCTAssertEqual(String(buffer: secondFlush.buffer), expectedSecond)

        secondFlush.promise?.succeed(())
        await channel.testingEventLoop.run()
        XCTAssertEqual(captureHandler.capturedWriteCount(), 0)
        captureHandler.setHoldWrites(false)
        let remaining = try await channel.finish()
        XCTAssertTrue(remaining.isClean)
    }

    func testBackpressurePreservesStrictFifoOrder() async throws {
        let captureHandler = PendingWriteCaptureHandler()
        captureHandler.setHoldWrites(true)
        let channel = await NIOAsyncTestingChannel(handler: captureHandler)
        // Each frame is 23-24 bytes ("PUB fifo.test 5\r\nmsg-0\r\n"). With batchSize = 60:
        // msg-0 goes in flight; msg-1..msg-3 fill activeBuffer (69 bytes >= 60);
        // msg-4..msg-29 each park sequentially in waitingWrites.
        let batchBuffer = BatchBuffer(channel: channel, batchSize: 60)

        // Kick msg-0 into flight on the testing event loop first, then fill activeBuffer
        // (msg-1..msg-3 = 72 bytes >= 60) while msg-0's write promise remains held.
        try await batchBuffer.writeMessage(
            .publish(("fifo.test", nil, Data("msg-0".utf8), nil))
        )
        await channel.testingEventLoop.run()
        XCTAssertEqual(captureHandler.capturedWriteCount(), 1)

        for idx in 1...3 {
            try await batchBuffer.writeMessage(
                .publish(("fifo.test", nil, Data("msg-\(idx)".utf8), nil))
            )
        }

        let totalMessages = 30
        var writerTasks: [Task<Void, Error>] = []
        writerTasks.reserveCapacity(totalMessages)

        for idx in 4..<totalMessages {
            let expectedQueued = (idx - 4) + 1
            let payload = Data("msg-\(idx)".utf8)
            let task = Task {
                try await batchBuffer.writeMessage(
                    .publish(("fifo.test", nil, payload, nil))
                )
            }
            writerTasks.append(task)
            try await self.waitUntil(description: "waiter \(idx) queued") {
                batchBuffer.waitingWriteCountForTesting() == expectedQueued
            }
        }

        var wireOutput = ""
        while true {
            await channel.testingEventLoop.run()
            guard let pending = captureHandler.popFirstCapturedWrite() else {
                break
            }
            wireOutput += String(buffer: pending.buffer)
            pending.promise?.succeed(())
        }

        for task in writerTasks {
            try await task.value
        }
        await channel.testingEventLoop.run()
        while let pending = captureHandler.popFirstCapturedWrite() {
            wireOutput += String(buffer: pending.buffer)
            pending.promise?.succeed(())
            await channel.testingEventLoop.run()
        }

        var expectedWire = ""
        for idx in 0..<totalMessages {
            let body = "msg-\(idx)"
            expectedWire += "PUB fifo.test \(body.utf8.count)\r\n\(body)\r\n"
        }
        XCTAssertEqual(wireOutput, expectedWire)
        captureHandler.setHoldWrites(false)
        let remaining = try await channel.finish()
        XCTAssertTrue(remaining.isClean)
    }

    func testOversizedMessageShrinksRecycledBufferCapacity() async throws {
        let channel = NIOAsyncTestingChannel()
        let batchSize = 1_024
        let maxRetained = batchSize * 4
        let batchBuffer = BatchBuffer(channel: channel, batchSize: batchSize)

        let largePayload = Data(repeating: 0x5A, count: 32 * 1_024)
        try await batchBuffer.writeMessage(
            .publish(("bench.large", nil, largePayload, nil))
        )
        await channel.testingEventLoop.run()

        let maybeOutbound = try await channel.readOutbound(as: ByteBuffer.self)
        let outbound = try XCTUnwrap(maybeOutbound)
        XCTAssertTrue(32_768 < outbound.readableBytes)

        let capacities = batchBuffer.bufferCapacitiesForTesting()
        XCTAssertTrue(capacities.active <= maxRetained)
        XCTAssertTrue(capacities.spare <= maxRetained)
        let remaining = try await channel.finish()
        XCTAssertTrue(remaining.isClean)
    }

    func testWriteFailurePropagatesToQueuedWaitersAndResetsState() async throws {
        let captureHandler = PendingWriteCaptureHandler()
        captureHandler.setHoldWrites(true)
        let channel = await NIOAsyncTestingChannel(handler: captureHandler)
        let batchBuffer = BatchBuffer(channel: channel, batchSize: 32)

        // Kick message 0 into flight first, then fill activeBuffer (43 wire bytes >= 32)
        // while message 0's write promise remains held.
        try await batchBuffer.writeMessage(.publish(("err.test", nil, Data("first-0".utf8), nil)))
        await channel.testingEventLoop.run()
        try await batchBuffer.writeMessage(
            .publish(("err.test", nil, Data("buffered-1-padding-bytes".utf8), nil))
        )

        // Messages 2, 3, 4 suspend in waitingWrites because activeBuffer.readableBytes >= 48.
        var waiterTasks: [Task<Void, Error>] = []
        for idx in 2...4 {
            let expectedQueued = (idx - 2) + 1
            let task = Task {
                try await batchBuffer.writeMessage(
                    .publish(("err.test", nil, Data("waiter-\(idx)".utf8), nil))
                )
            }
            waiterTasks.append(task)
            try await self.waitUntil(description: "error waiter \(idx) queued") {
                batchBuffer.waitingWriteCountForTesting() == expectedQueued
            }
        }

        let expectedError = SimulatedSocketError(reason: "broken pipe")
        let firstInFlight = try XCTUnwrap(captureHandler.popFirstCapturedWrite())
        firstInFlight.promise?.fail(expectedError)
        await channel.testingEventLoop.run()

        for task in waiterTasks {
            do {
                try await task.value
                XCTFail("Expected queued waiter to fail when in-flight socket flush fails")
            } catch let caught as SimulatedSocketError {
                XCTAssertEqual(caught, expectedError)
            }
        }

        // Verify BatchBuffer recovered cleanly and accepts subsequent writes.
        captureHandler.setHoldWrites(false)
        try await batchBuffer.writeMessage(.publish(("err.test", nil, Data("ok".utf8), nil)))
        await channel.testingEventLoop.run()
        let maybeRecovered = try await channel.readOutbound(as: ByteBuffer.self)
        let recovered = try XCTUnwrap(maybeRecovered)
        XCTAssertEqual(String(buffer: recovered), "PUB err.test 2\r\nok\r\n")
        let remaining = try await channel.finish()
        XCTAssertTrue(remaining.isClean)
    }
}
