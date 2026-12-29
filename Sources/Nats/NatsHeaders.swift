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
import NIOCore

// Represents NATS header field value in Swift.
public struct NatsHeaderValue: Equatable, CustomStringConvertible, Sendable {
    private var inner: String

    public init(_ value: String) {
        self.inner = value
    }

    public var description: String {
        return inner
    }

    @inline(__always)
    internal func utf8ByteCount() -> Int {
        return inner.utf8.count
    }
}

// Custom header representation in Swift
public struct NatsHeaderName: Equatable, Hashable, CustomStringConvertible, Sendable {
    private var inner: String

    @inline(__always)
    internal static func isValidByte(_ byte: UInt8) -> Bool {
        // NATS header names follow HTTP token characters restricted to printable ASCII excluding ':'.
        return 33 <= byte && byte <= 126 && byte != 0x3A
    }

    public init(_ value: String) throws {
        let isValid: Bool =
            if let contiguousResult = value.utf8.withContiguousStorageIfAvailable({ buffer in
                for i in 0..<buffer.count {
                    if NatsHeaderName.isValidByte(buffer[i]) != true {
                        return false
                    }
                }
                return true
            }) {
                contiguousResult
            } else {
                value.utf8.allSatisfy { NatsHeaderName.isValidByte($0) }
            }

        if isValid != true {
            throw NatsError.ParseHeaderError.invalidCharacter
        }
        self.inner = value
    }

    @inline(__always)
    internal init(validatedBytes: UnsafeBufferPointer<UInt8>) {
        self.inner = String(decoding: validatedBytes, as: UTF8.self)
    }

    private init(validatedLiteral: String) {
        self.inner = validatedLiteral
    }

    public var description: String {
        return inner
    }

    @inline(__always)
    internal func utf8ByteCount() -> Int {
        return inner.utf8.count
    }

    // Example of standard headers
    public static let natsStream = Self(validatedLiteral: "Nats-Stream")
    public static let natsSequence = Self(validatedLiteral: "Nats-Sequence")
    public static let natsTimestamp = Self(validatedLiteral: "Nats-Time-Stamp")
    public static let natsSubject = Self(validatedLiteral: "Nats-Subject")
}

// Represents a NATS header map in Swift.
public struct NatsHeaderMap: Equatable, Sendable {
    private var inner: [NatsHeaderName: [NatsHeaderValue]]
    internal var status: StatusCode? = nil
    internal var description: String? = nil

    public init() {
        self.inner = [:]
    }

    public init(from headersString: String) throws {
        if let parsed = try headersString.utf8.withContiguousStorageIfAvailable({ buffer in
            try NatsHeaderMap(utf8Bytes: buffer)
        }) {
            self = parsed
            return
        }
        let fallbackBytes = Array(headersString.utf8)
        self = try fallbackBytes.withUnsafeBufferPointer { buffer in
            try NatsHeaderMap(utf8Bytes: buffer)
        }
    }

    internal init(fromBytes data: Data) throws {
        self = try data.withUnsafeBytes { rawBuffer in
            let byteBuffer = rawBuffer.bindMemory(to: UInt8.self)
            return try NatsHeaderMap(utf8Bytes: byteBuffer)
        }
    }

    internal init(utf8Bytes: UnsafeBufferPointer<UInt8>) throws {
        let allASCII = NatsHeaderMap.isAllASCII(utf8Bytes)
        if allASCII != true {
            if NatsHeaderMap.isValidUTF8(utf8Bytes) != true {
                throw NatsError.ProtocolError.parserFailure("header block is not valid UTF-8")
            }
        }

        guard let base = utf8Bytes.baseAddress else {
            throw NatsError.ProtocolError.parserFailure(
                "header version line does not begin with `NATS/1.0`"
            )
        }

        var cursor = 0
        guard let versionRange = NatsHeaderMap.nextNonEmptyLine(in: utf8Bytes, cursor: &cursor),
            NatsHeaderMap.hasVersionPrefix(base: base, range: versionRange)
        else {
            throw NatsError.ProtocolError.parserFailure(
                "header version line does not begin with `NATS/1.0`"
            )
        }

        var sStart = versionRange.lowerBound + 8
        var sEnd = versionRange.upperBound
        while sStart < sEnd && NatsHeaderMap.isASCIIWhitespaceOrNewline(base[sStart]) {
            sStart += 1
        }
        while sStart < sEnd && NatsHeaderMap.isASCIIWhitespaceOrNewline(base[sEnd - 1]) {
            sEnd -= 1
        }

        if sStart < sEnd {
            var statusEnd = sStart
            while statusEnd < sEnd
                && NatsHeaderMap.isASCIIHorizontalWhitespace(base[statusEnd]) != true
            {
                statusEnd += 1
            }
            let statusSlice = UnsafeBufferPointer(
                start: base + sStart,
                count: statusEnd - sStart
            )
            guard let parsedStatus = StatusCode(utf8Bytes: statusSlice) else {
                throw NatsError.ProtocolError.parserFailure("could not parse status parameter")
            }
            self.status = parsedStatus

            var descStart = statusEnd
            while descStart < sEnd && NatsHeaderMap.isASCIIHorizontalWhitespace(base[descStart]) {
                descStart += 1
            }
            if descStart < sEnd {
                let descSlice = UnsafeBufferPointer(
                    start: base + descStart,
                    count: sEnd - descStart
                )
                if allASCII {
                    self.description = String(decoding: descSlice, as: UTF8.self)
                } else {
                    let trimmed = String(decoding: descSlice, as: UTF8.self)
                        .trimmingCharacters(in: .whitespacesAndNewlines)
                    if trimmed.isEmpty != true {
                        self.description = trimmed
                    }
                }
            }
        }

        guard let firstHeaderRange = NatsHeaderMap.nextNonEmptyLine(in: utf8Bytes, cursor: &cursor)
        else {
            self.inner = [:]
            return
        }

        let estimatedHeaders = NatsHeaderMap.estimateHeaderCount(
            base: base,
            from: firstHeaderRange.lowerBound,
            end: utf8Bytes.count
        )
        self.inner = Dictionary(minimumCapacity: estimatedHeaders)

        try self.parseAndAppendLine(
            base: base,
            range: firstHeaderRange,
            blockIsAllASCII: allASCII
        )
        while let lineRange = NatsHeaderMap.nextNonEmptyLine(in: utf8Bytes, cursor: &cursor) {
            try self.parseAndAppendLine(
                base: base,
                range: lineRange,
                blockIsAllASCII: allASCII
            )
        }
    }

    @inline(__always)
    private mutating func parseAndAppendLine(
        base: UnsafePointer<UInt8>,
        range: Range<Int>,
        blockIsAllASCII: Bool
    ) throws {
        let lineStart = range.lowerBound
        let lineEnd = range.upperBound
        let firstByte = base[lineStart]

        // A line beginning with space or tab continues the prior header value in MIME,
        // which NATS does not join; log and skip to preserve existing protocol handling.
        if NatsHeaderMap.isASCIIHorizontalWhitespace(firstByte) {
            let foldedSlice = UnsafeBufferPointer(
                start: base + lineStart,
                count: lineEnd - lineStart
            )
            logger.error("Error parsing header: \(String(decoding: foldedSlice, as: UTF8.self))")
            return
        }

        var colonIndex = -1
        var idx = lineStart
        while idx < lineEnd {
            if base[idx] == 0x3A {  // :
                colonIndex = idx
                break
            }
            idx += 1
        }

        if colonIndex <= lineStart {
            throw NatsError.ProtocolError.parserFailure(
                "header line does not begin with a name and a colon"
            )
        }

        var nameIdx = lineStart
        while nameIdx < colonIndex {
            if NatsHeaderName.isValidByte(base[nameIdx]) != true {
                throw NatsError.ParseHeaderError.invalidCharacter
            }
            nameIdx += 1
        }

        let nameSlice = UnsafeBufferPointer(
            start: base + lineStart,
            count: colonIndex - lineStart
        )
        let headerName = NatsHeaderName(validatedBytes: nameSlice)

        var valStart = colonIndex + 1
        var valEnd = lineEnd
        while valStart < valEnd && NatsHeaderMap.isASCIIHorizontalWhitespace(base[valStart]) {
            valStart += 1
        }
        while valStart < valEnd && NatsHeaderMap.isASCIIHorizontalWhitespace(base[valEnd - 1]) {
            valEnd -= 1
        }

        let valSlice = UnsafeBufferPointer(
            start: base + valStart,
            count: valEnd - valStart
        )
        let valueString: String =
            if blockIsAllASCII || NatsHeaderMap.isAllASCII(valSlice) {
                String(decoding: valSlice, as: UTF8.self)
            } else {
                String(decoding: valSlice, as: UTF8.self)
                    .trimmingCharacters(in: .whitespaces)
            }

        self.append(headerName, NatsHeaderValue(valueString))
    }

    @inline(__always)
    private static func isAllASCII(_ bytes: UnsafeBufferPointer<UInt8>) -> Bool {
        guard let base = bytes.baseAddress else {
            return true
        }
        var combined: UInt8 = 0
        for i in 0..<bytes.count {
            combined |= base[i]
        }
        return (combined & 0x80) == 0
    }

    private static func isValidUTF8(_ bytes: UnsafeBufferPointer<UInt8>) -> Bool {
        var iterator = bytes.makeIterator()
        var decoder = UTF8()
        while true {
            switch decoder.decode(&iterator) {
            case .scalarValue:
                continue
            case .emptyInput:
                return true
            case .error:
                return false
            }
        }
    }

    @inline(__always)
    private static func hasVersionPrefix(
        base: UnsafePointer<UInt8>,
        range: Range<Int>
    ) -> Bool {
        let count = range.upperBound - range.lowerBound
        if count < 8 {
            return false
        }
        let p = base + range.lowerBound
        return p[0] == 0x4E  // N
            && p[1] == 0x41  // A
            && p[2] == 0x54  // T
            && p[3] == 0x53  // S
            && p[4] == 0x2F  // /
            && p[5] == 0x31  // 1
            && p[6] == 0x2E  // .
            && p[7] == 0x30  // 0
    }

    @inline(__always)
    private static func isASCIIHorizontalWhitespace(_ byte: UInt8) -> Bool {
        return byte == 0x20  // space
            || byte == 0x09  // \t
    }

    @inline(__always)
    private static func isASCIIWhitespaceOrNewline(_ byte: UInt8) -> Bool {
        return byte == 0x20  // space
            || (0x09 <= byte && byte <= 0x0D)  // \t, \n, \v, \f, \r
    }

    @inline(__always)
    private static func nextNonEmptyLine(
        in bytes: UnsafeBufferPointer<UInt8>,
        cursor: inout Int
    ) -> Range<Int>? {
        let end = bytes.count
        guard let base = bytes.baseAddress else {
            return nil
        }
        var lineStart = cursor
        while lineStart < end {
            var i = lineStart
            var foundCRLF = false
            while (i + 1) < end {
                if base[i] == 0x0D && base[i + 1] == 0x0A {  // \r\n
                    foundCRLF = true
                    break
                }
                i += 1
            }
            let lineEnd = if foundCRLF { i } else { end }
            cursor = if foundCRLF { i + 2 } else { end }
            if lineStart < lineEnd {
                return lineStart..<lineEnd
            }
            lineStart = cursor
        }
        return nil
    }

    @inline(__always)
    private static func estimateHeaderCount(
        base: UnsafePointer<UInt8>,
        from startOffset: Int,
        end: Int
    ) -> Int {
        var lineFeeds = 0
        var i = startOffset
        while i < end {
            if base[i] == 0x0A {  // \n
                lineFeeds += 1
            }
            i += 1
        }
        // Subtract trailing blank line LF if present, keeping at least 1 slot.
        if 1 < lineFeeds {
            return lineFeeds - 1
        }
        return 1
    }

    var isEmpty: Bool {
        return inner.isEmpty
    }

    public mutating func insert(_ name: NatsHeaderName, _ value: NatsHeaderValue) {
        self.inner[name] = [value]
    }

    public mutating func append(_ name: NatsHeaderName, _ value: NatsHeaderValue) {
        self.inner[name, default: []].append(value)
    }

    public func get(_ name: NatsHeaderName) -> NatsHeaderValue? {
        return inner[name]?.first
    }

    public func getAll(_ name: NatsHeaderName) -> [NatsHeaderValue] {
        return inner[name] ?? []
    }

    internal func serializedByteCount() -> Int {
        // "NATS/1.0\r\n" is 10 bytes and the terminating "\r\n" is 2 bytes.
        var total = 12
        for (name, values) in inner {
            let nameLen = name.utf8ByteCount()
            for value in values {
                total += ((nameLen + value.utf8ByteCount()) + 3)
            }
        }
        return total
    }

    @inline(__always)
    internal func writeBytes(to dest: UnsafeMutablePointer<UInt8>) -> Int {
        dest[0] = 0x4E  // N
        dest[1] = 0x41  // A
        dest[2] = 0x54  // T
        dest[3] = 0x53  // S
        dest[4] = 0x2F  // /
        dest[5] = 0x31  // 1
        dest[6] = 0x2E  // .
        dest[7] = 0x30  // 0
        dest[8] = 0x0D  // \r
        dest[9] = 0x0A  // \n
        var offset = 10
        for (name, values) in inner {
            for value in values {
                offset += copyUTF8StringBytes(name.description, to: dest + offset)
                dest[offset] = 0x3A  // :
                offset += 1
                offset += copyUTF8StringBytes(value.description, to: dest + offset)
                dest[offset] = 0x0D  // \r
                dest[offset + 1] = 0x0A  // \n
                offset += 2
            }
        }
        dest[offset] = 0x0D  // \r
        dest[offset + 1] = 0x0A  // \n
        return offset + 2
    }

    internal func write(to buffer: inout ByteBuffer) {
        let requiredBytes = serializedByteCount()
        buffer.writeWithUnsafeMutableBytes(minimumWritableBytes: requiredBytes) { rawDest in
            guard let destBase = rawDest.baseAddress else {
                return 0
            }
            let dest = destBase.assumingMemoryBound(to: UInt8.self)
            return self.writeBytes(to: dest)
        }
    }

    func toBytes() -> [UInt8] {
        var bytes: [UInt8] = []
        bytes.reserveCapacity(serializedByteCount())
        bytes.append(contentsOf: "NATS/1.0\r\n".utf8)
        for (name, values) in inner {
            for value in values {
                bytes.append(contentsOf: name.description.utf8)
                bytes.append(UInt8(ascii: ":"))
                bytes.append(contentsOf: value.description.utf8)
                bytes.append(UInt8(ascii: "\r"))
                bytes.append(UInt8(ascii: "\n"))
            }
        }
        bytes.append(UInt8(ascii: "\r"))
        bytes.append(UInt8(ascii: "\n"))
        return bytes
    }

    // Implementing the == operator to exclude status and desc internal properties
    public static func == (lhs: NatsHeaderMap, rhs: NatsHeaderMap) -> Bool {
        return lhs.inner == rhs.inner
    }
}

extension NatsHeaderMap {
    public subscript(name: NatsHeaderName) -> NatsHeaderValue? {
        get {
            return get(name)
        }
        set {
            if let value = newValue {
                insert(name, value)
            } else {
                inner[name] = nil
            }
        }
    }
}
