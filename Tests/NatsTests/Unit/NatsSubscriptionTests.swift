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

import Foundation
import NIOConcurrencyHelpers
import XCTest

@testable import Nats

class NatsSubscriptionTests: XCTestCase {

    static var allTests = [
        (
            "testRingBufferWrapAroundPreservesFifoOrderAndCounts",
            testRingBufferWrapAroundPreservesFifoOrderAndCounts
        ),
        (
            "testBufferShrinksAfterLargeBurstDrains",
            testBufferShrinksAfterLargeBurstDrains
        ),
        (
            "testMaxLimitCompletesOnBufferedFastPath",
            testMaxLimitCompletesOnBufferedFastPath
        ),
        (
            "testSettingMaxAtOrBelowDeliveredCompletesImmediately",
            testSettingMaxAtOrBelowDeliveredCompletesImmediately
        ),
        (
            "testSlowPathDeliversMessageErrorAndCompletion",
            testSlowPathDeliversMessageErrorAndCompletion
        ),
        (
            "testCancellingWaitingConsumerUnblocksCleanly",
            testCancellingWaitingConsumerUnblocksCleanly
        ),
        (
            "testSlowConsumerFiresOncePerOverflowAndRearmsAtHalfCapacity",
            testSlowConsumerFiresOncePerOverflowAndRearmsAtHalfCapacity
        ),
    ]

    private func makeMessage(index: Int) -> NatsMessage {
        let payload = Data("\(index)".utf8)
        return NatsMessage(
            payload: payload,
            subject: "bench.test",
            replySubject: nil,
            length: payload.count,
            headers: nil,
            status: nil,
            description: nil
        )
    }

    func testRingBufferWrapAroundPreservesFifoOrderAndCounts() async throws {
        let client = NatsClientOptions().build()
        let conn = try XCTUnwrap(client.connectionHandler)
        let sub = try NatsSubscription(
            sid: 1,
            subject: "bench.test",
            queue: nil,
            capacity: 20_000,
            conn: conn
        )
        let iter = sub.makeAsyncIterator()

        // Enqueue 500, consume 300, then enqueue 5_000 more so head and tail wrap across
        // multiple CircularBuffer expansions.
        for i in 0..<500 {
            sub.receiveMessage(makeMessage(index: i))
        }
        for expected in 0..<300 {
            let msg = try await iter.next()
            let payload = try XCTUnwrap(msg?.payload)
            XCTAssertEqual(String(decoding: payload, as: UTF8.self), "\(expected)")
        }

        for i in 500..<5_500 {
            sub.receiveMessage(makeMessage(index: i))
        }
        for expected in 300..<5_500 {
            let msg = try await iter.next()
            let payload = try XCTUnwrap(msg?.payload)
            XCTAssertEqual(String(decoding: payload, as: UTF8.self), "\(expected)")
        }

        XCTAssertEqual(sub.received, 5_500)
        XCTAssertEqual(sub.delivered, 5_500)
    }

    func testBufferShrinksAfterLargeBurstDrains() async throws {
        let client = NatsClientOptions().build()
        let conn = try XCTUnwrap(client.connectionHandler)
        let sub = try NatsSubscription(
            sid: 2,
            subject: "bench.test",
            queue: nil,
            capacity: 32_768,
            conn: conn
        )
        let iter = sub.makeAsyncIterator()

        // Exceed shrinkCapacityThreshold (4_096) so the backing ring grows to 8_192+.
        let burstCount = 6_000
        for i in 0..<burstCount {
            sub.receiveMessage(makeMessage(index: i))
        }
        XCTAssertLessThan(4_096, sub.bufferCapacityForTesting)

        for expected in 0..<burstCount {
            let msg = try await iter.next()
            let payload = try XCTUnwrap(msg?.payload)
            XCTAssertEqual(String(decoding: payload, as: UTF8.self), "\(expected)")
        }

        // Once completely drained, the oversized backing storage must release back to 64.
        XCTAssertLessThanOrEqual(sub.bufferCapacityForTesting, 64)
    }

    func testMaxLimitCompletesOnBufferedFastPath() async throws {
        let client = NatsClientOptions().build()
        let conn = try XCTUnwrap(client.connectionHandler)
        let sub = try NatsSubscription(
            sid: 3,
            subject: "bench.test",
            queue: nil,
            capacity: 128,
            conn: conn
        )
        sub.max = 3

        for i in 0..<5 {
            sub.receiveMessage(makeMessage(index: i))
        }

        var deliveredIndices: [String] = []
        for try await msg in sub {
            let payload = try XCTUnwrap(msg.payload)
            deliveredIndices.append(String(decoding: payload, as: UTF8.self))
        }

        XCTAssertEqual(deliveredIndices, ["0", "1", "2"])
        XCTAssertEqual(sub.delivered, 3)
    }

    func testSettingMaxAtOrBelowDeliveredCompletesImmediately() async throws {
        let client = NatsClientOptions().build()
        let conn = try XCTUnwrap(client.connectionHandler)
        let sub = try NatsSubscription(
            sid: 4,
            subject: "bench.test",
            queue: nil,
            capacity: 128,
            conn: conn
        )
        let iter = sub.makeAsyncIterator()

        sub.receiveMessage(makeMessage(index: 0))
        sub.receiveMessage(makeMessage(index: 1))

        let first = try await iter.next()
        XCTAssertNotNil(first)
        let second = try await iter.next()
        XCTAssertNotNil(second)

        // Setting max <= delivered after messages were already consumed must close immediately.
        sub.max = 2
        let afterClose = try await iter.next()
        XCTAssertNil(afterClose)
    }

    func testSlowPathDeliversMessageErrorAndCompletion() async throws {
        let client = NatsClientOptions().build()
        let conn = try XCTUnwrap(client.connectionHandler)
        let sub = try NatsSubscription(
            sid: 5,
            subject: "bench.test",
            queue: nil,
            capacity: 16,
            conn: conn
        )
        let iter = sub.makeAsyncIterator()

        let msgTask = Task { () -> String? in
            guard let msg = try await iter.next(), let data = msg.payload else {
                return nil
            }
            return String(decoding: data, as: UTF8.self)
        }
        try await Task.sleep(nanoseconds: 20 * 1_000_000)
        sub.receiveMessage(makeMessage(index: 42))
        let receivedText = try await msgTask.value
        XCTAssertEqual(receivedText, "42")
        XCTAssertEqual(sub.delivered, 1)

        let errTask = Task { () -> Bool in
            do {
                let unexpected = try await iter.next()
                return unexpected == nil
            } catch NatsError.SubscriptionError.permissionDenied {
                return true
            } catch {
                return false
            }
        }
        try await Task.sleep(nanoseconds: 20 * 1_000_000)
        sub.receiveError(.permissionDenied)
        let caughtPermissionDenied = await errTask.value
        XCTAssertTrue(caughtPermissionDenied)

        let closeTask = Task { () -> NatsMessage? in
            try await iter.next()
        }
        try await Task.sleep(nanoseconds: 20 * 1_000_000)
        sub.complete()
        let closedResult = try await closeTask.value
        XCTAssertNil(closedResult)
    }

    func testCancellingWaitingConsumerUnblocksCleanly() async throws {
        let client = NatsClientOptions().build()
        let conn = try XCTUnwrap(client.connectionHandler)
        let sub = try NatsSubscription(
            sid: 6,
            subject: "bench.test",
            queue: nil,
            capacity: 16,
            conn: conn
        )
        let iter = sub.makeAsyncIterator()

        let consumer = Task { () -> NatsMessage? in
            try await iter.next()
        }
        try await Task.sleep(nanoseconds: 20 * 1_000_000)
        consumer.cancel()

        let cancelledResult = try await consumer.value
        XCTAssertNil(cancelledResult)

        // Subsequent message delivery must buffer normally without double-resuming.
        sub.receiveMessage(makeMessage(index: 99))
        let nextMsg = try await iter.next()
        let payload = try XCTUnwrap(nextMsg?.payload)
        XCTAssertEqual(String(decoding: payload, as: UTF8.self), "99")
    }

    func testSlowConsumerFiresOncePerOverflowAndRearmsAtHalfCapacity() async throws {
        let client = NatsClientOptions().build()
        let slowConsumerEvents = NIOLockedValueBox(0)
        client.on(.error) { event in
            if case .error(let err) = event,
                let subErr = err as? NatsError.SubscriptionError,
                case .slowConsumer = subErr
            {
                slowConsumerEvents.withLockedValue { $0 += 1 }
            }
        }

        let conn = try XCTUnwrap(client.connectionHandler)
        let sub = try NatsSubscription(
            sid: 7,
            subject: "bench.test",
            queue: nil,
            capacity: 4,
            conn: conn
        )
        let iter = sub.makeAsyncIterator()

        for i in 0..<8 {
            sub.receiveMessage(makeMessage(index: i))
        }
        XCTAssertEqual(slowConsumerEvents.withLockedValue { $0 }, 1)
        XCTAssertEqual(sub.received, 4)

        // Drain 1 message (buffer count becomes 3, still above capacity / 2 == 2): must not re-arm.
        let m0 = try await iter.next()
        XCTAssertNotNil(m0)
        sub.receiveMessage(makeMessage(index: 100))
        sub.receiveMessage(makeMessage(index: 101))
        XCTAssertEqual(slowConsumerEvents.withLockedValue { $0 }, 1)

        // Drain 2 messages (buffer count becomes 2 <= capacity / 2): must re-arm.
        let m1 = try await iter.next()
        XCTAssertNotNil(m1)
        let m2 = try await iter.next()
        XCTAssertNotNil(m2)

        for i in 200..<205 {
            sub.receiveMessage(makeMessage(index: i))
        }
        XCTAssertEqual(slowConsumerEvents.withLockedValue { $0 }, 2)
    }
}
