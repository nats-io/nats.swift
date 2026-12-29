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

extension ByteBuffer {
    mutating func writeClientOp(_ op: ClientOp) throws {
        switch op {
        case .publish((let subject, let reply, let payload, let headers)):
            let payloadCount = payload?.count ?? 0
            let headersLen = if let headers { headers.serializedByteCount() } else { 0 }
            let replyLen = if let reply { reply.utf8.count + 1 } else { 0 }
            self.reserveCapacity(
                minimumWritableBytes: (((payloadCount + headersLen) + subject.utf8.count)
                    + replyLen) + 50
            )
            if headers != nil {
                self.writeStaticString("HPUB ")
            } else {
                self.writeStaticString("PUB ")
            }
            self.writeString(subject)
            self.writeInteger(UInt8(ascii: " "))
            if let reply = reply {
                self.writeString(reply)
                self.writeInteger(UInt8(ascii: " "))
            }
            if let headers = headers {
                let totalLen = headersLen + payloadCount
                self.writeAsciiDecimal(headersLen)
                self.writeInteger(UInt8(ascii: " "))
                self.writeAsciiDecimal(totalLen)
                self.writeStaticString("\r\n")
                headers.write(to: &self)
            } else {
                self.writeAsciiDecimal(payloadCount)
                self.writeStaticString("\r\n")
            }
            if let payload = payload, 0 < payloadCount {
                self.writeData(payload)
            }
            self.writeStaticString("\r\n")

        case .subscribe((let sid, let subject, let queue)):
            if let queue {
                self.writeString(
                    "\(NatsOperation.subscribe.rawValue) \(subject) \(queue) \(sid)\r\n")
            } else {
                self.writeString("\(NatsOperation.subscribe.rawValue) \(subject) \(sid)\r\n")
            }

        case .unsubscribe((let sid, let max)):
            if let max {
                self.writeString("\(NatsOperation.unsubscribe.rawValue) \(sid) \(max)\r\n")
            } else {
                self.writeString("\(NatsOperation.unsubscribe.rawValue) \(sid)\r\n")
            }
        case .connect(let info):
            let json = try JSONEncoder().encode(info)
            self.reserveCapacity(minimumWritableBytes: json.count + 5)
            self.writeString("\(NatsOperation.connect.rawValue) ")
            self.writeData(json)
            self.writeString("\r\n")
        case .ping:
            self.writeString("\(NatsOperation.ping.rawValue)\r\n")
        case .pong:
            self.writeString("\(NatsOperation.pong.rawValue)\r\n")
        }
    }

    @inline(__always)
    private mutating func writeAsciiDecimal(_ value: Int) {
        if value <= 0 {
            self.writeInteger(UInt8(ascii: "0"))
            return
        }
        var remaining = value
        withUnsafeTemporaryAllocation(of: UInt8.self, capacity: 20) { scratch in
            var cursor = 20
            while 0 < remaining {
                cursor -= 1
                let quotient = remaining / 10
                let digit = remaining - (quotient * 10)
                scratch[cursor] = UInt8(digit) + 0x30  // '0'
                remaining = quotient
            }
            let digits = UnsafeBufferPointer(rebasing: scratch[cursor..<20])
            self.writeBytes(UnsafeRawBufferPointer(digits))
        }
    }
}
