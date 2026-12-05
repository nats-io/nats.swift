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

import Combine
import Foundation
import Nats
import Nuid

/// A context which can perform jetstream scoped requests.
public class JetStreamContext {
    internal var client: NatsClient
    private var prefix: String = "$JS.API"
    private var timeout: TimeInterval = 5.0

    /// Creates a JetStreamContext from ``NatsClient`` with optional custom prefix and timeout.
    ///
    /// - Parameters:
    ///  - client: NATS client connection.
    ///  - prefix: Used to comfigure a prefix for JetStream API requests.
    ///  - timeout: Used to configure a timeout for JetStream API operations.
    public init(client: NatsClient, prefix: String = "$JS.API", timeout: TimeInterval = 5.0) {
        self.client = client
        self.prefix = prefix
        self.timeout = timeout
    }

    /// Creates a JetStreamContext from ``NatsClient`` with custom domain and timeout.
    ///
    /// - Parameters:
    ///  - client: NATS client connection.
    ///  - domain: Used to comfigure a domain for JetStream API requests.
    ///  - timeout: Used to configure a timeout for JetStream API operations.
    public init(client: NatsClient, domain: String, timeout: TimeInterval = 5.0) {
        self.client = client
        self.prefix = "$JS.\(domain).API"
        self.timeout = timeout
    }

    /// Creates a JetStreamContext from ``NatsClient``
    ///
    /// - Parameters:
    ///  - client: NATS client connection.
    public init(client: NatsClient) {
        self.client = client
    }

    /// Sets a custom timeout for JetStream API requests.
    public func setTimeout(_ timeout: TimeInterval) {
        self.timeout = timeout
    }
}

extension JetStreamContext {

    /// Publishes a message on a stream subject without waiting for acknowledgment from the server that the message has been successfully delivered.
    ///
    /// - Parameters:
    ///   - subject: Subject on which the message will be published.
    ///   - message: NATS message payload.
    ///   - headers: Optional set of message headers.
    ///   - options: Message ID and expectations the stream checks before it stores the message.
    ///
    /// - Returns: ``AckFuture`` allowing to await for the ack from the server.
    public func publish(
        _ subject: String, message: Data, headers: NatsHeaderMap? = nil,
        options: PublishOptions = PublishOptions()
    ) async throws -> AckFuture {
        let inbox = client.newInbox()
        let sub = try await self.client.subscribe(subject: inbox)
        do {
            // the ack is the only message on the inbox: the server ends the subscription after
            // it, and the client removes it once the ack is read
            try await sub.unsubscribe(after: 1)
            try await self.client.publish(
                message, subject: subject, reply: inbox, headers: options.headers(merging: headers))
        } catch {
            try? await sub.unsubscribe()
            throw error
        }
        return AckFuture(sub: sub, timeout: self.timeout)
    }

    internal func request<T: Codable>(
        _ subject: String, message: Data? = nil
    ) async throws -> Response<T> {
        let data = message ?? Data()
        do {
            let response = try await self.client.request(
                data, subject: apiSubject(subject), timeout: self.timeout)
            let decoder = JSONDecoder()
            guard let payload = response.payload else {
                throw JetStreamError.RequestError.emptyResponsePayload
            }
            return try decoder.decode(Response<T>.self, from: payload)
        } catch let err as NatsError.RequestError {
            switch err {
            case .noResponders:
                throw JetStreamError.RequestError.noResponders
            case .timeout:
                throw JetStreamError.RequestError.timeout
            case .permissionDenied:
                throw JetStreamError.RequestError.permissionDenied(subject)
            }
        }
    }

    internal func request(_ subject: String, message: Data? = nil) async throws -> NatsMessage {
        let data = message ?? Data()
        do {
            return try await self.client.request(
                data, subject: apiSubject(subject), timeout: self.timeout)
        } catch let err as NatsError.RequestError {
            switch err {
            case .noResponders:
                throw JetStreamError.RequestError.noResponders
            case .timeout:
                throw JetStreamError.RequestError.timeout
            case .permissionDenied:
                throw JetStreamError.RequestError.permissionDenied(subject)
            }
        }
    }

    internal func apiSubject(_ subject: String) -> String {
        return "\(self.prefix).\(subject)"
    }
}

public struct JetStreamAPIResponse: Codable {
    public let type: String
    public let error: JetStreamError.APIError
}

/// Options for a message published with ``JetStreamContext/publish(_:message:headers:options:)``.
///
/// Each option that is set is sent as a header of the message, in place of a header of the same
/// name in `headers`. When an expectation is not met, the stream does not store the message and
/// ``AckFuture/wait()`` throws a ``JetStreamError/PublishError``.
public struct PublishOptions: Equatable, Sendable {
    /// Unique ID of the message, sent as `Nats-Msg-Id`.
    /// The stream stores a message with a given ID only once within its
    /// ``StreamConfig/duplicates`` window, 2 minutes by default: the ack of a duplicate has
    /// ``Ack/duplicate`` set and the sequence of the message stored first.
    public var messageId: String?

    /// Expected name of the stream that stores the message, sent as `Nats-Expected-Stream`.
    /// If it differs, ``AckFuture/wait()`` throws
    /// ``JetStreamError/PublishError/streamNotMatch(_:)``.
    public var expectedStream: String?

    /// Expected sequence of the last message in the stream, 0 for an empty stream, sent as
    /// `Nats-Expected-Last-Sequence`. If it differs, ``AckFuture/wait()`` throws
    /// ``JetStreamError/PublishError/streamWrongLastSequence(_:)``.
    public var expectedLastSequence: UInt64?

    /// Expected sequence of the last message in the stream on the subject of this message, 0 when
    /// there is none, sent as `Nats-Expected-Last-Subject-Sequence`. If it differs,
    /// ``AckFuture/wait()`` throws ``JetStreamError/PublishError/streamWrongLastSequence(_:)``.
    public var expectedLastSubjectSequence: UInt64?

    /// Expected ID (``messageId``) of the last message in the stream, sent as
    /// `Nats-Expected-Last-Msg-Id`. If it differs, ``AckFuture/wait()`` throws
    /// ``JetStreamError/PublishError/streamWrongLastMessageId(_:)``.
    public var expectedLastMessageId: String?

    public init(
        messageId: String? = nil,
        expectedStream: String? = nil,
        expectedLastSequence: UInt64? = nil,
        expectedLastSubjectSequence: UInt64? = nil,
        expectedLastMessageId: String? = nil
    ) {
        self.messageId = messageId
        self.expectedStream = expectedStream
        self.expectedLastSequence = expectedLastSequence
        self.expectedLastSubjectSequence = expectedLastSubjectSequence
        self.expectedLastMessageId = expectedLastMessageId
    }

    private enum Header {
        static let messageId = try! NatsHeaderName("Nats-Msg-Id")
        static let expectedStream = try! NatsHeaderName("Nats-Expected-Stream")
        static let expectedLastSequence = try! NatsHeaderName("Nats-Expected-Last-Sequence")
        static let expectedLastSubjectSequence = try! NatsHeaderName(
            "Nats-Expected-Last-Subject-Sequence")
        static let expectedLastMessageId = try! NatsHeaderName("Nats-Expected-Last-Msg-Id")
    }

    /// `headers` with the options set, or `headers` as they are when no option is set.
    internal func headers(merging headers: NatsHeaderMap?) -> NatsHeaderMap? {
        let options: [(NatsHeaderName, String?)] = [
            (Header.messageId, messageId),
            (Header.expectedStream, expectedStream),
            (Header.expectedLastSequence, expectedLastSequence.map { String($0) }),
            (Header.expectedLastSubjectSequence, expectedLastSubjectSequence.map { String($0) }),
            (Header.expectedLastMessageId, expectedLastMessageId),
        ]
        let set = options.compactMap { name, value in value.map { (name, $0) } }
        guard !set.isEmpty else {
            return headers
        }
        var headers = headers ?? NatsHeaderMap()
        for (name, value) in set {
            headers[name] = NatsHeaderValue(value)
        }
        return headers
    }
}

/// Used to await for response from ``JetStreamContext/publish(_:message:headers:options:)``
public struct AckFuture {
    let sub: NatsSubscription
    let timeout: TimeInterval

    /// Waits for an ACK from JetStream server.
    ///
    /// - Returns: Acknowledgement object returned by the server.
    ///
    /// > **Throws:**
    /// > - ``JetStreamError/RequestError/timeout`` if the client did not receive the ack in time.
    /// > - ``JetStreamError/PublishError/streamNotFound`` if there is no stream for the subject.
    /// > - ``JetStreamError/PublishError`` if the stream rejected the message because an
    /// >   expectation set in its headers was not met, e.g. the last sequence.
    /// > - ``JetStreamError/APIError`` if the stream rejected the message for another reason,
    /// >   e.g. a limit reached with ``DiscardPolicy/new``.
    public func wait() async throws -> Ack {
        let response = try await withThrowingTaskGroup(
            of: NatsMessage?.self,
            body: { group in
                group.addTask {
                    return try await sub.makeAsyncIterator().next()
                }

                // task for the timeout
                group.addTask {
                    try await Task.sleep(nanoseconds: UInt64(self.timeout * 1_000_000_000))
                    return nil
                }

                for try await result in group {
                    // if the result is not empty, return it (or throw status error)
                    if let msg = result {
                        group.cancelAll()
                        return msg
                    } else {
                        group.cancelAll()
                        try await sub.unsubscribe()
                        // if result is empty, time out
                        throw JetStreamError.RequestError.timeout
                    }
                }

                // this should not be reachable
                throw NatsError.ClientError.internalError("error waiting for response")
            })
        if response.status == StatusCode.noResponders {
            throw JetStreamError.PublishError.streamNotFound
        }

        let decoder = JSONDecoder()
        guard let payload = response.payload else {
            throw JetStreamError.RequestError.emptyResponsePayload
        }

        // the ack of a rejected message has the error next to the stream name and sequence 0,
        // which decode as an Ack too
        if let err = try decoder.decode(PubAckError.self, from: payload).error {
            if let publishErr = JetStreamError.PublishError(from: err) {
                throw publishErr
            }
            throw err
        }
        return try decoder.decode(Ack.self, from: payload)
    }
}

/// The error of an ack, set when the stream did not store the message.
private struct PubAckError: Decodable {
    let error: JetStreamError.APIError?
}

public struct Ack: Codable {
    public let stream: String
    public let seq: UInt64
    public let domain: String?
    public let duplicate: Bool

    // Custom CodingKeys to map JSON keys to Swift property names
    enum CodingKeys: String, CodingKey {
        case stream
        case seq
        case domain
        case duplicate
    }

    // Custom initializer from Decoder
    public init(from decoder: Decoder) throws {
        let container = try decoder.container(keyedBy: CodingKeys.self)
        // Decode `stream` and `seq` as they are required
        stream = try container.decode(String.self, forKey: .stream)
        seq = try container.decode(UInt64.self, forKey: .seq)

        // Decode `domain` as optional since it may not be present
        domain = try container.decodeIfPresent(String.self, forKey: .domain)

        // Decode `duplicate` and provide a default value of `false` if not present
        duplicate = try container.decodeIfPresent(Bool.self, forKey: .duplicate) ?? false
    }
}

/// contains info about the `JetStream` usage from the current account.
public struct AccountInfo: Codable {
    public let memory: Int64
    public let storage: Int64
    public let streams: Int64
    public let consumers: Int64
}
