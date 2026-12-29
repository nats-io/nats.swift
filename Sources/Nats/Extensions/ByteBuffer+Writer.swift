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

@inline(__always)
internal func copyUTF8StringBytes(_ string: String, to dest: UnsafeMutablePointer<UInt8>) -> Int {
    if let copiedCount = string.utf8.withContiguousStorageIfAvailable({ src -> Int in
        let count = src.count
        if 0 < count, let srcBase = src.baseAddress {
            dest.update(from: srcBase, count: count)
        }
        return count
    }) {
        return copiedCount
    }
    var idx = 0
    for byte in string.utf8 {
        dest[idx] = byte
        idx += 1
    }
    return idx
}

@inline(__always)
private func copyDataBytes(_ data: Data, to dest: UnsafeMutablePointer<UInt8>) -> Int {
    let count = data.count
    if count <= 0 {
        return 0
    }
    data.withUnsafeBytes { rawSrc in
        if let srcBase = rawSrc.baseAddress {
            let typedSrc = srcBase.assumingMemoryBound(to: UInt8.self)
            dest.update(from: typedSrc, count: count)
        }
    }
    return count
}

@inline(__always)
private func decimalDigitCount(of value: UInt64) -> Int {
    var count = 1
    var current = value
    while 10 <= current {
        current /= 10
        count += 1
    }
    return count
}

@inline(__always)
private func writeNonNegativeIntAscii(
    _ value: Int,
    to dest: UnsafeMutablePointer<UInt8>
) -> Int {
    if value <= 0 {
        dest[0] = 0x30  // '0'
        return 1
    }
    if value < 10 {
        dest[0] = UInt8(value) + 0x30  // '0'
        return 1
    }
    if value < 100 {
        let tens = value / 10
        dest[0] = UInt8(tens) + 0x30  // '0'
        dest[1] = UInt8(value - (tens * 10)) + 0x30  // '0'
        return 2
    }
    if value < 1_000 {
        let q1 = value / 10
        let d2 = value - (q1 * 10)
        let d0 = q1 / 10
        let d1 = q1 - (d0 * 10)
        dest[0] = UInt8(d0) + 0x30  // '0'
        dest[1] = UInt8(d1) + 0x30  // '0'
        dest[2] = UInt8(d2) + 0x30  // '0'
        return 3
    }
    return writeUInt64Ascii(UInt64(value), to: dest)
}

@inline(__always)
private func writeUInt64Ascii(
    _ value: UInt64,
    to dest: UnsafeMutablePointer<UInt8>
) -> Int {
    if value < 10 {
        dest[0] = UInt8(value) + 0x30  // '0'
        return 1
    }
    let digitCount = decimalDigitCount(of: value)
    var remaining = value
    var pos = digitCount
    while 0 < pos {
        pos -= 1
        let quotient = remaining / 10
        let digit = remaining - (quotient * 10)
        dest[pos] = UInt8(digit) + 0x30  // '0'
        remaining = quotient
    }
    return digitCount
}

extension ByteBuffer {
    mutating func writeClientOp(_ op: ClientOp) throws {
        switch op {
        case .publish((let subject, let reply, let payload, let headers)):
            let payloadCount = payload?.count ?? 0
            let headersLen = if let headers { headers.serializedByteCount() } else { 0 }
            let replyLen = if let reply { reply.utf8.count + 1 } else { 0 }
            let maxFrameBytes =
                (((payloadCount + headersLen) + subject.utf8.count) + replyLen) + 64

            // Serialize the entire PUB / HPUB frame in one pass so NIOCore performs only a
            // single COW uniqueness and capacity check per message.
            self.writeWithUnsafeMutableBytes(minimumWritableBytes: maxFrameBytes) { rawDest in
                guard let destBase = rawDest.baseAddress else {
                    return 0
                }
                let dest = destBase.assumingMemoryBound(to: UInt8.self)
                var offset = 0

                if headers != nil {
                    dest[0] = 0x48  // H
                    dest[1] = 0x50  // P
                    dest[2] = 0x55  // U
                    dest[3] = 0x42  // B
                    dest[4] = 0x20  // space
                    offset = 5
                } else {
                    dest[0] = 0x50  // P
                    dest[1] = 0x55  // U
                    dest[2] = 0x42  // B
                    dest[3] = 0x20  // space
                    offset = 4
                }

                offset += copyUTF8StringBytes(subject, to: dest + offset)
                dest[offset] = 0x20  // space
                offset += 1

                if let reply {
                    offset += copyUTF8StringBytes(reply, to: dest + offset)
                    dest[offset] = 0x20  // space
                    offset += 1
                }

                if let headers {
                    let totalLen = headersLen + payloadCount
                    offset += writeNonNegativeIntAscii(headersLen, to: dest + offset)
                    dest[offset] = 0x20  // space
                    offset += 1
                    offset += writeNonNegativeIntAscii(totalLen, to: dest + offset)
                    dest[offset] = 0x0D  // \r
                    dest[offset + 1] = 0x0A  // \n
                    offset += 2
                    offset += headers.writeBytes(to: dest + offset)
                } else {
                    offset += writeNonNegativeIntAscii(payloadCount, to: dest + offset)
                    dest[offset] = 0x0D  // \r
                    dest[offset + 1] = 0x0A  // \n
                    offset += 2
                }

                if let payload, 0 < payloadCount {
                    offset += copyDataBytes(payload, to: dest + offset)
                }

                dest[offset] = 0x0D  // \r
                dest[offset + 1] = 0x0A  // \n
                return offset + 2
            }

        case .subscribe((let sid, let subject, let queue)):
            let queueLen = if let queue { queue.utf8.count + 1 } else { 0 }
            let maxBytes = ((subject.utf8.count + queueLen) + 32)
            self.writeWithUnsafeMutableBytes(minimumWritableBytes: maxBytes) { rawDest in
                guard let destBase = rawDest.baseAddress else {
                    return 0
                }
                let dest = destBase.assumingMemoryBound(to: UInt8.self)
                dest[0] = 0x53  // S
                dest[1] = 0x55  // U
                dest[2] = 0x42  // B
                dest[3] = 0x20  // space
                var offset = 4
                offset += copyUTF8StringBytes(subject, to: dest + offset)
                dest[offset] = 0x20  // space
                offset += 1
                if let queue {
                    offset += copyUTF8StringBytes(queue, to: dest + offset)
                    dest[offset] = 0x20  // space
                    offset += 1
                }
                offset += writeUInt64Ascii(sid, to: dest + offset)
                dest[offset] = 0x0D  // \r
                dest[offset + 1] = 0x0A  // \n
                return offset + 2
            }

        case .unsubscribe((let sid, let max)):
            self.writeWithUnsafeMutableBytes(minimumWritableBytes: 64) { rawDest in
                guard let destBase = rawDest.baseAddress else {
                    return 0
                }
                let dest = destBase.assumingMemoryBound(to: UInt8.self)
                dest[0] = 0x55  // U
                dest[1] = 0x4E  // N
                dest[2] = 0x53  // S
                dest[3] = 0x55  // U
                dest[4] = 0x42  // B
                dest[5] = 0x20  // space
                var offset = 6
                offset += writeUInt64Ascii(sid, to: dest + offset)
                if let max {
                    dest[offset] = 0x20  // space
                    offset += 1
                    offset += writeUInt64Ascii(max, to: dest + offset)
                }
                dest[offset] = 0x0D  // \r
                dest[offset + 1] = 0x0A  // \n
                return offset + 2
            }

        case .connect(let info):
            let json = try JSONEncoder().encode(info)
            self.writeWithUnsafeMutableBytes(minimumWritableBytes: json.count + 10) { rawDest in
                guard let destBase = rawDest.baseAddress else {
                    return 0
                }
                let dest = destBase.assumingMemoryBound(to: UInt8.self)
                dest[0] = 0x43  // C
                dest[1] = 0x4F  // O
                dest[2] = 0x4E  // N
                dest[3] = 0x4E  // N
                dest[4] = 0x45  // E
                dest[5] = 0x43  // C
                dest[6] = 0x54  // T
                dest[7] = 0x20  // space
                var offset = 8
                offset += copyDataBytes(json, to: dest + offset)
                dest[offset] = 0x0D  // \r
                dest[offset + 1] = 0x0A  // \n
                return offset + 2
            }

        case .ping:
            self.writeWithUnsafeMutableBytes(minimumWritableBytes: 6) { rawDest in
                guard let destBase = rawDest.baseAddress else {
                    return 0
                }
                let dest = destBase.assumingMemoryBound(to: UInt8.self)
                dest[0] = 0x50  // P
                dest[1] = 0x49  // I
                dest[2] = 0x4E  // N
                dest[3] = 0x47  // G
                dest[4] = 0x0D  // \r
                dest[5] = 0x0A  // \n
                return 6
            }

        case .pong:
            self.writeWithUnsafeMutableBytes(minimumWritableBytes: 6) { rawDest in
                guard let destBase = rawDest.baseAddress else {
                    return 0
                }
                let dest = destBase.assumingMemoryBound(to: UInt8.self)
                dest[0] = 0x50  // P
                dest[1] = 0x4F  // O
                dest[2] = 0x4E  // N
                dest[3] = 0x47  // G
                dest[4] = 0x0D  // \r
                dest[5] = 0x0A  // \n
                return 6
            }
        }
    }
}
