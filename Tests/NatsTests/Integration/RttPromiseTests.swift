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

import NIOConcurrencyHelpers
import XCTest

@testable import Nats

/// A connection that stops answering PINGs must not leave RTT promises unfulfilled, nor leave
/// the outstanding-ping counter above its limit for the next connection.
class RttPromiseTests: XCTestCase {

    private var server: FakeNatsServer!

    override func setUpWithError() throws {
        // the first connection answers only the handshake PING, later ones answer every PING
        server = try FakeNatsServer(scripts: [
            .init(greeting: FakeNatsServer.info(), stopsReadingAfterFirstPong: true),
            .init(greeting: FakeNatsServer.info()),
        ])
    }

    override func tearDown() {
        server.shutdown()
    }

    private func makeClient(pingInterval: TimeInterval = 60) -> NatsClient {
        NatsClientOptions()
            .url(URL(string: "nats://127.0.0.1:\(server.port)")!)
            .pingInterval(pingInterval)
            .reconnectWait(0.1)
            .build()
    }

    /// Waits for `calls` `rtt()` calls to end; a call that never returns fails the test.
    private func assertRttFails(
        _ client: NatsClient, calls: Int, then end: () async throws -> Void = {}
    ) async throws {
        let failed = expectation(description: "every rtt() throws connectionClosed")
        failed.expectedFulfillmentCount = calls
        for _ in 0..<calls {
            Task {
                do {
                    let rtt = try await client.rtt()
                    XCTFail("rtt() returned \(rtt) from a server that does not answer")
                } catch NatsError.ClientError.connectionClosed {
                    failed.fulfill()
                }
            }
            try await Task.sleep(nanoseconds: 100_000_000)
        }
        try await end()
        await fulfillment(of: [failed], timeout: 5)
    }

    func testRttFailsOnClose() async throws {
        let client = makeClient()
        try await client.connect()
        try await assertRttFails(client, calls: 1) { try await client.close() }
    }

    func testRttFailsOnSuspend() async throws {
        let client = makeClient()
        try await client.connect()
        try await assertRttFails(client, calls: 1) { try await client.suspend() }
        try await client.close()
    }

    /// The third PING is past the limit and never written; its caller must still get an answer.
    func testRttPastTheOutstandingPingLimit() async throws {
        let client = makeClient()
        try await client.connect()
        try await assertRttFails(client, calls: 3)
        try? await client.close()
    }

    /// Without the fix this traps in `EventLoopFuture.deinit` and ends the test process.
    func testReleasingTheClientWithAPingInFlight() async throws {
        var client: NatsClient? = makeClient(pingInterval: 0.2)
        try await client!.connect()
        weak var handler = client!.connectionHandler
        try await Task.sleep(nanoseconds: 300_000_000)
        try await client!.close()
        client = nil
        for _ in 0..<100 where handler != nil {
            try await Task.sleep(nanoseconds: 20_000_000)
        }
        XCTAssertNil(handler, "the handler was not released, so the leak check never ran")
    }

    /// Three missed PINGs cost one reconnect, not one on every later ping tick.
    func testReconnectsOnceAfterMissedPings() async throws {
        let client = makeClient(pingInterval: 0.2)
        let drops = NIOLockedValueBox(0)
        client.on(.disconnected) { _ in drops.withLockedValue { $0 += 1 } }
        try await client.connect()
        try await Task.sleep(nanoseconds: 2_500_000_000)
        XCTAssertEqual(drops.withLockedValue { $0 }, 1)
        try await client.close()
    }
}
