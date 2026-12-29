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

#if canImport(Darwin)
    import Darwin
#elseif canImport(Glibc)
    import Glibc
#elseif canImport(Musl)
    import Musl
#endif

internal enum NatsFrameParser {
    private struct ControlTokens {
        var t0Start = 0
        var t0Count = 0
        var t1Start = 0
        var t1Count = 0
        var t2Start = 0
        var t2Count = 0
        var t3Start = 0
        var t3Count = 0
        var t4Start = 0
        var t4Count = 0
        var count = 0
    }

    internal enum ParsedControlLine {
        case serverOp(ServerOp)
        case messageHeader(
            subjectStart: Int,
            subjectCount: Int,
            sid: UInt64,
            replyStart: Int,
            replyCount: Int,
            hasReply: Bool,
            length: Int
        )
        case hMessageHeader(
            subjectStart: Int,
            subjectCount: Int,
            sid: UInt64,
            replyStart: Int,
            replyCount: Int,
            hasReply: Bool,
            headersLength: Int,
            length: Int
        )
    }

    /// Parses all complete NATS frames from `rawBuffer`, invoking `onOp` for each parsed
    /// `ServerOp` until either no complete frame remains or `onOp` returns `false`.
    /// Returns the total byte offset consumed from the start of `rawBuffer`.
    internal static func parseFrames(
        in rawBuffer: UnsafeRawBufferPointer,
        onInfoThatDoesNotParse: ((Error) -> Void)?,
        onOp: (ServerOp) -> Bool
    ) throws -> Int {
        let end = rawBuffer.count
        if end == 0 {
            return 0
        }
        guard let rawBase = rawBuffer.baseAddress else {
            return 0
        }
        let base = rawBase.assumingMemoryBound(to: UInt8.self)

        var cursor = 0
        var cachedSubjectStart = 0
        var cachedSubjectCount = -1
        var cachedSubject = ""

        while cursor < end {
            guard let lineEnd = findCRLF(base: base, from: cursor, end: end) else {
                break
            }
            let lineStart = cursor
            let nextLineStart = lineEnd + 2
            let lineLen = lineEnd - lineStart

            if lineLen == 0 {
                cursor = nextLineStart
                continue
            }

            let parsedLine: ParsedControlLine
            do {
                parsedLine = try parseControlLine(
                    base: base,
                    lineStart: lineStart,
                    lineEnd: lineEnd
                )
            } catch {
                if let onInfoThatDoesNotParse,
                    isInfoPrefix(base: base, lineStart: lineStart, lineLen: lineLen)
                {
                    onInfoThatDoesNotParse(error)
                    cursor = nextLineStart
                    continue
                }
                throw error
            }

            switch parsedLine {
            case .serverOp(let op):
                cursor = nextLineStart
                if onOp(op) != true {
                    return cursor
                }

            case .messageHeader(
                let subjectStart,
                let subjectCount,
                let sid,
                let replyStart,
                let replyCount,
                let hasReply,
                let msgLength
            ):
                if msgLength == 0 {
                    let subject = decodeSubject(
                        base: base,
                        start: subjectStart,
                        count: subjectCount,
                        cachedStart: &cachedSubjectStart,
                        cachedCount: &cachedSubjectCount,
                        cachedString: &cachedSubject
                    )
                    let reply: String? =
                        if hasReply {
                            decodeUTF8Slice(base: base, start: replyStart, count: replyCount)
                        } else {
                            nil
                        }
                    // Advance past the payload's trailing CRLF when present immediately; if split
                    // right before the empty payload's CRLF, wait only when bytes remain required.
                    let hasTrailingCRLF =
                        (nextLineStart + 1) < end
                        && base[nextLineStart] == 0x0D  // \r
                        && base[nextLineStart + 1] == 0x0A  // \n
                    cursor = if hasTrailingCRLF { nextLineStart + 2 } else { nextLineStart }
                    let inbound = MessageInbound(
                        subject: subject,
                        sid: sid,
                        reply: reply,
                        payload: nil,
                        length: 0
                    )
                    if onOp(.message(inbound)) != true {
                        return cursor
                    }
                    continue
                }

                let remainingAfterLine = end - nextLineStart
                // Compare against remaining bytes minus CRLF so a length near Int.max cannot overflow.
                if remainingAfterLine < 2 || (remainingAfterLine - 2) < msgLength {
                    return lineStart
                }

                let subject = decodeSubject(
                    base: base,
                    start: subjectStart,
                    count: subjectCount,
                    cachedStart: &cachedSubjectStart,
                    cachedCount: &cachedSubjectCount,
                    cachedString: &cachedSubject
                )
                let reply: String? =
                    if hasReply {
                        decodeUTF8Slice(base: base, start: replyStart, count: replyCount)
                    } else {
                        nil
                    }
                let payload = Data(bytes: base + nextLineStart, count: msgLength)
                cursor = (nextLineStart + msgLength) + 2

                let inbound = MessageInbound(
                    subject: subject,
                    sid: sid,
                    reply: reply,
                    payload: payload,
                    length: msgLength
                )
                if onOp(.message(inbound)) != true {
                    return cursor
                }

            case .hMessageHeader(
                let subjectStart,
                let subjectCount,
                let sid,
                let replyStart,
                let replyCount,
                let hasReply,
                let headersLength,
                let totalLength
            ):
                if totalLength == 0 {
                    let subject = decodeUTF8Slice(
                        base: base,
                        start: subjectStart,
                        count: subjectCount
                    )
                    logger.error(
                        "dropping message on \(NatsError.escaped(subject)): no header block"
                    )
                    let hasTrailingCRLF =
                        (nextLineStart + 1) < end
                        && base[nextLineStart] == 0x0D  // \r
                        && base[nextLineStart + 1] == 0x0A  // \n
                    cursor = if hasTrailingCRLF { nextLineStart + 2 } else { nextLineStart }
                    continue
                }

                let remainingAfterLine = end - nextLineStart
                if remainingAfterLine < 2 || (remainingAfterLine - 2) < totalLength {
                    return lineStart
                }

                cursor = (nextLineStart + totalLength) + 2

                let headersSlice = UnsafeBufferPointer(
                    start: base + nextLineStart,
                    count: headersLength
                )
                let headers: NatsHeaderMap
                do {
                    headers = try NatsHeaderMap(utf8Bytes: headersSlice)
                } catch {
                    let subject = decodeUTF8Slice(
                        base: base,
                        start: subjectStart,
                        count: subjectCount
                    )
                    logger.error("dropping message on \(NatsError.escaped(subject)): \(error)")
                    continue
                }

                let subject = decodeSubject(
                    base: base,
                    start: subjectStart,
                    count: subjectCount,
                    cachedStart: &cachedSubjectStart,
                    cachedCount: &cachedSubjectCount,
                    cachedString: &cachedSubject
                )
                let reply: String? =
                    if hasReply {
                        decodeUTF8Slice(base: base, start: replyStart, count: replyCount)
                    } else {
                        nil
                    }
                let payloadLength = totalLength - headersLength
                let payload: Data? =
                    if 0 < payloadLength {
                        Data(bytes: base + (nextLineStart + headersLength), count: payloadLength)
                    } else {
                        nil
                    }

                let inbound = HMessageInbound(
                    subject: subject,
                    sid: sid,
                    reply: reply,
                    payload: payload,
                    headers: headers,
                    headersLength: headersLength,
                    length: totalLength,
                    status: headers.status,
                    description: headers.description
                )
                if onOp(.hMessage(inbound)) != true {
                    return cursor
                }
            }
        }

        return cursor
    }

    /// Parses the very first line of a connection attempt, which must be `INFO`.
    /// Returns `nil` when a complete `\r\n`-terminated line has not arrived yet.
    internal static func parseInitialInfoLine(
        in rawBuffer: UnsafeRawBufferPointer
    ) -> (result: Result<ServerInfo, NatsError.ProtocolError>, consumedBytes: Int)? {
        let end = rawBuffer.count
        guard 0 < end, let rawBase = rawBuffer.baseAddress else {
            return nil
        }
        let base = rawBase.assumingMemoryBound(to: UInt8.self)
        guard let lineEnd = findCRLF(base: base, from: 0, end: end) else {
            return nil
        }
        let consumedBytes = lineEnd + 2
        if isInfoPrefix(base: base, lineStart: 0, lineLen: lineEnd) != true {
            return (
                result: .failure(
                    NatsError.ProtocolError.parserFailure(
                        "expected INFO as the first line from the server"
                    )
                ),
                consumedBytes: consumedBytes
            )
        }
        do {
            let info = try decodeServerInfo(base: base, lineStart: 0, lineEnd: lineEnd)
            return (result: .success(info), consumedBytes: consumedBytes)
        } catch {
            return (
                result: .failure(
                    NatsError.ProtocolError.parserFailure("INFO does not parse: \(error)")
                ),
                consumedBytes: consumedBytes
            )
        }
    }

    internal static func parseControlLine(
        base: UnsafePointer<UInt8>,
        lineStart: Int,
        lineEnd: Int
    ) throws -> ParsedControlLine {
        let lineLen = lineEnd - lineStart
        if lineLen <= 2 {
            let rawLine = decodeUTF8Slice(base: base, start: lineStart, count: lineLen)
            throw NatsError.ProtocolError.parserFailure(
                "unable to parse inbound message: \(rawLine)"
            )
        }

        let p = base + lineStart
        switch p[0] {
        case 0x4D:  // M
            if p[1] == 0x53 && p[2] == 0x47 {  // S, G
                if lineLen == 3 {
                    throw NatsError.ProtocolError.parserFailure(
                        "unable to parse inbound message header"
                    )
                }
                if isHorizontalWhitespace(p[3]) {
                    return try parseMsgHeaderTokens(
                        base: base,
                        argsStart: lineStart + 4,
                        lineEnd: lineEnd
                    )
                }
            }

        case 0x48:  // H
            if 4 <= lineLen
                && p[1] == 0x4D  // M
                && p[2] == 0x53  // S
                && p[3] == 0x47  // G
            {
                if lineLen == 4 {
                    throw NatsError.ProtocolError.parserFailure(
                        "unable to parse inbound message header"
                    )
                }
                if isHorizontalWhitespace(p[4]) {
                    return try parseHMsgHeaderTokens(
                        base: base,
                        argsStart: lineStart + 5,
                        lineEnd: lineEnd
                    )
                }
            }

        case 0x50:  // P
            if 4 <= lineLen && p[2] == 0x4E && p[3] == 0x47 {  // N, G
                if p[1] == 0x49 && (lineLen == 4 || isHorizontalWhitespace(p[4])) {  // I (PING)
                    return .serverOp(.ping)
                }
                if p[1] == 0x4F && (lineLen == 4 || isHorizontalWhitespace(p[4])) {  // O (PONG)
                    return .serverOp(.pong)
                }
            }

        case 0x2B:  // +
            if p[1] == 0x4F  // O
                && p[2] == 0x4B  // K
                && (lineLen == 3 || isHorizontalWhitespace(p[3]))
            {
                return .serverOp(.ok)
            }

        case 0x49:  // I
            if isInfoPrefix(base: base, lineStart: lineStart, lineLen: lineLen) {
                do {
                    let info = try decodeServerInfo(
                        base: base,
                        lineStart: lineStart,
                        lineEnd: lineEnd
                    )
                    return .serverOp(.info(info))
                } catch {
                    throw NatsError.ProtocolError.parserFailure("INFO does not parse: \(error)")
                }
            }

        case 0x2D:  // -
            if 4 <= lineLen
                && p[1] == 0x45  // E
                && p[2] == 0x52  // R
                && p[3] == 0x52  // R
                && (lineLen == 4 || isHorizontalWhitespace(p[4]))
            {
                let errBytesCount = lineLen - 4
                let errSlice = UnsafeBufferPointer(
                    start: p + 4,
                    count: errBytesCount
                )
                if let errMsg = String(bytes: errSlice, encoding: .utf8) {
                    return .serverOp(.error(NatsError.ServerError(errMsg)))
                }
                return .serverOp(.error(NatsError.ServerError("unexpected error")))
            }

        default:
            break
        }

        try throwInvalidOperation(base: base, lineStart: lineStart, lineLen: lineLen)
    }

    @inline(__always)
    private static func parseMsgHeaderTokens(
        base: UnsafePointer<UInt8>,
        argsStart: Int,
        lineEnd: Int
    ) throws -> ParsedControlLine {
        let tokens = scanControlTokens(base: base, from: argsStart, end: lineEnd)
        switch tokens.count {
        case 3:
            guard let sid = parseUInt64(base: base, start: tokens.t1Start, count: tokens.t1Count)
            else {
                throw NatsError.ProtocolError.parserFailure(
                    "unable to parse subscription ID as number"
                )
            }
            guard
                let length = parseNonNegativeInt(
                    base: base,
                    start: tokens.t2Start,
                    count: tokens.t2Count
                )
            else {
                throw NatsError.ProtocolError.parserFailure("invalid message size")
            }
            return .messageHeader(
                subjectStart: tokens.t0Start,
                subjectCount: tokens.t0Count,
                sid: sid,
                replyStart: 0,
                replyCount: 0,
                hasReply: false,
                length: length
            )

        case 4:
            guard let sid = parseUInt64(base: base, start: tokens.t1Start, count: tokens.t1Count)
            else {
                throw NatsError.ProtocolError.parserFailure(
                    "unable to parse subscription ID as number"
                )
            }
            guard
                let length = parseNonNegativeInt(
                    base: base,
                    start: tokens.t3Start,
                    count: tokens.t3Count
                )
            else {
                throw NatsError.ProtocolError.parserFailure("invalid message size")
            }
            return .messageHeader(
                subjectStart: tokens.t0Start,
                subjectCount: tokens.t0Count,
                sid: sid,
                replyStart: tokens.t2Start,
                replyCount: tokens.t2Count,
                hasReply: true,
                length: length
            )

        default:
            throw NatsError.ProtocolError.parserFailure("unable to parse inbound message header")
        }
    }

    @inline(__always)
    private static func parseHMsgHeaderTokens(
        base: UnsafePointer<UInt8>,
        argsStart: Int,
        lineEnd: Int
    ) throws -> ParsedControlLine {
        let tokens = scanControlTokens(base: base, from: argsStart, end: lineEnd)
        switch tokens.count {
        case 4:
            guard let sid = parseUInt64(base: base, start: tokens.t1Start, count: tokens.t1Count)
            else {
                throw NatsError.ProtocolError.parserFailure(
                    "unable to parse subscription ID as number"
                )
            }
            guard
                let headersLength = parseNonNegativeInt(
                    base: base,
                    start: tokens.t2Start,
                    count: tokens.t2Count
                ),
                let length = parseNonNegativeInt(
                    base: base,
                    start: tokens.t3Start,
                    count: tokens.t3Count
                ),
                headersLength <= length
            else {
                throw NatsError.ProtocolError.parserFailure("invalid message size")
            }
            return .hMessageHeader(
                subjectStart: tokens.t0Start,
                subjectCount: tokens.t0Count,
                sid: sid,
                replyStart: 0,
                replyCount: 0,
                hasReply: false,
                headersLength: headersLength,
                length: length
            )

        case 5:
            guard let sid = parseUInt64(base: base, start: tokens.t1Start, count: tokens.t1Count)
            else {
                throw NatsError.ProtocolError.parserFailure(
                    "unable to parse subscription ID as number"
                )
            }
            guard
                let headersLength = parseNonNegativeInt(
                    base: base,
                    start: tokens.t3Start,
                    count: tokens.t3Count
                ),
                let length = parseNonNegativeInt(
                    base: base,
                    start: tokens.t4Start,
                    count: tokens.t4Count
                ),
                headersLength <= length
            else {
                throw NatsError.ProtocolError.parserFailure("invalid message size")
            }
            return .hMessageHeader(
                subjectStart: tokens.t0Start,
                subjectCount: tokens.t0Count,
                sid: sid,
                replyStart: tokens.t2Start,
                replyCount: tokens.t2Count,
                hasReply: true,
                headersLength: headersLength,
                length: length
            )

        default:
            throw NatsError.ProtocolError.parserFailure("unable to parse inbound message header")
        }
    }

    @inline(__always)
    private static func scanControlTokens(
        base: UnsafePointer<UInt8>,
        from start: Int,
        end: Int
    ) -> ControlTokens {
        var tokens = ControlTokens()
        var pos = start
        while pos < end {
            while pos < end && isHorizontalWhitespace(base[pos]) {
                pos += 1
            }
            if end <= pos {
                break
            }
            let tokStart = pos
            while pos < end && isHorizontalWhitespace(base[pos]) != true {
                pos += 1
            }
            let tokCount = pos - tokStart
            switch tokens.count {
            case 0:
                tokens.t0Start = tokStart
                tokens.t0Count = tokCount
                tokens.count = 1
            case 1:
                tokens.t1Start = tokStart
                tokens.t1Count = tokCount
                tokens.count = 2
            case 2:
                tokens.t2Start = tokStart
                tokens.t2Count = tokCount
                tokens.count = 3
            case 3:
                tokens.t3Start = tokStart
                tokens.t3Count = tokCount
                tokens.count = 4
            case 4:
                tokens.t4Start = tokStart
                tokens.t4Count = tokCount
                tokens.count = 5
            default:
                tokens.count = 6
                return tokens
            }
        }
        return tokens
    }

    @inline(__always)
    private static func findCRLF(
        base: UnsafePointer<UInt8>,
        from start: Int,
        end: Int
    ) -> Int? {
        var searchPos = start
        while searchPos < end {
            let remaining = end - searchPos
            guard let foundRaw = memchr(UnsafeRawPointer(base + searchPos), 0x0A, remaining)  // \n
            else {
                return nil
            }
            let foundPtr = foundRaw.assumingMemoryBound(to: UInt8.self)
            let lfIndex = base.distance(to: foundPtr)
            if start < lfIndex && base[lfIndex - 1] == 0x0D {  // \r
                return lfIndex - 1
            }
            searchPos = lfIndex + 1
        }
        return nil
    }

    @inline(__always)
    private static func isHorizontalWhitespace(_ byte: UInt8) -> Bool {
        return byte == 0x20  // space
            || byte == 0x09  // \t
    }

    @inline(__always)
    private static func isInfoPrefix(
        base: UnsafePointer<UInt8>,
        lineStart: Int,
        lineLen: Int
    ) -> Bool {
        if lineLen < 4 {
            return false
        }
        let p = base + lineStart
        guard
            p[0] == 0x49  // I
                && p[1] == 0x4E  // N
                && p[2] == 0x46  // F
                && p[3] == 0x4F  // O
        else {
            return false
        }
        if lineLen == 4 {
            return true
        }
        return isHorizontalWhitespace(p[4]) || p[4] == 0x7B  // {
    }

    private static func decodeServerInfo(
        base: UnsafePointer<UInt8>,
        lineStart: Int,
        lineEnd: Int
    ) throws -> ServerInfo {
        let jsonStart = lineStart + 4
        let jsonData = Data(bytes: base + jsonStart, count: lineEnd - jsonStart)
        return try JSONDecoder().decode(ServerInfo.self, from: jsonData)
    }

    @inline(__always)
    private static func parseUInt64(
        base: UnsafePointer<UInt8>,
        start: Int,
        count: Int
    ) -> UInt64? {
        guard 0 < count else {
            return nil
        }
        var acc: UInt64 = 0
        let end = start + count
        var i = start
        while i < end {
            let byte = base[i]
            guard 0x30 <= byte && byte <= 0x39 else {  // '0'...'9'
                return nil
            }
            let mul = acc.multipliedReportingOverflow(by: 10)
            if mul.overflow {
                return nil
            }
            let add = mul.partialValue.addingReportingOverflow(UInt64(byte - 0x30))  // '0'
            if add.overflow {
                return nil
            }
            acc = add.partialValue
            i += 1
        }
        return acc
    }

    @inline(__always)
    private static func parseNonNegativeInt(
        base: UnsafePointer<UInt8>,
        start: Int,
        count: Int
    ) -> Int? {
        guard 0 < count else {
            return nil
        }
        var acc = 0
        let end = start + count
        var i = start
        while i < end {
            let byte = base[i]
            guard 0x30 <= byte && byte <= 0x39 else {  // '0'...'9'
                return nil
            }
            let mul = acc.multipliedReportingOverflow(by: 10)
            if mul.overflow {
                return nil
            }
            let add = mul.partialValue.addingReportingOverflow(Int(byte - 0x30))  // '0'
            if add.overflow {
                return nil
            }
            acc = add.partialValue
            i += 1
        }
        return acc
    }

    @inline(__always)
    private static func decodeSubject(
        base: UnsafePointer<UInt8>,
        start: Int,
        count: Int,
        cachedStart: inout Int,
        cachedCount: inout Int,
        cachedString: inout String
    ) -> String {
        if count == cachedCount
            && memcmp(base + start, base + cachedStart, count) == 0
        {
            return cachedString
        }
        let decoded = decodeUTF8Slice(base: base, start: start, count: count)
        cachedStart = start
        cachedCount = count
        cachedString = decoded
        return decoded
    }

    @inline(__always)
    internal static func decodeUTF8Slice(
        base: UnsafePointer<UInt8>,
        start: Int,
        count: Int
    ) -> String {
        let slice = UnsafeBufferPointer(start: base + start, count: count)
        return String(decoding: slice, as: UTF8.self)
    }

    private static func throwInvalidOperation(
        base: UnsafePointer<UInt8>,
        lineStart: Int,
        lineLen: Int
    ) throws -> Never {
        let rawLine = decodeUTF8Slice(base: base, start: lineStart, count: lineLen)
        let slice = UnsafeBufferPointer(start: base + lineStart, count: lineLen)
        if startsWithBytes(slice, "CONNECT".utf8)
            || startsWithBytes(slice, "SUB".utf8)
            || startsWithBytes(slice, "UNSUB".utf8)
            || startsWithBytes(slice, "PUB".utf8)
            || startsWithBytes(slice, "HPUB".utf8)
        {
            throw NatsError.ProtocolError.invalidOperation("unknown server op: \(rawLine)")
        }
        throw NatsError.ProtocolError.invalidOperation(rawLine)
    }

    private static func startsWithBytes(
        _ slice: UnsafeBufferPointer<UInt8>,
        _ prefix: String.UTF8View
    ) -> Bool {
        if slice.count < prefix.count {
            return false
        }
        var idx = 0
        for byte in prefix {
            if slice[idx] != byte {
                return false
            }
            idx += 1
        }
        return true
    }
}

extension ByteBuffer {
    internal mutating func parseInboundFrames(
        onInfoThatDoesNotParse: ((Error) -> Void)? = nil,
        onOp: (ServerOp) -> Bool
    ) throws {
        if self.readableBytes == 0 {
            return
        }
        let consumed = try self.withUnsafeReadableBytes { rawBuffer in
            try NatsFrameParser.parseFrames(
                in: rawBuffer,
                onInfoThatDoesNotParse: onInfoThatDoesNotParse,
                onOp: onOp
            )
        }
        if 0 < consumed {
            self.moveReaderIndex(forwardBy: consumed)
        }
    }
}

extension Data {
    internal mutating func prepend(_ other: Data) {
        self = other + self
    }

    /// Parses the protocol operations in this data.
    ///
    /// - Parameter onInfoThatDoesNotParse: when set, an INFO that does not parse is passed to it
    ///   and skipped, and the rest of the data is parsed. Otherwise it fails the parse, as any
    ///   other line that does not parse does.
    internal func parseOutMessages(
        onInfoThatDoesNotParse: ((Error) -> Void)? = nil
    ) throws -> (ops: [ServerOp], remainder: Data?) {
        var serverOps: [ServerOp] = []
        let consumed: Int = try self.withUnsafeBytes { rawBuffer in
            try NatsFrameParser.parseFrames(
                in: rawBuffer,
                onInfoThatDoesNotParse: onInfoThatDoesNotParse
            ) { op in
                serverOps.append(op)
                return true
            }
        }
        let remainder: Data? =
            if consumed < self.count {
                self[(self.startIndex + consumed)..<self.endIndex]
            } else {
                nil
            }
        return (serverOps, remainder)
    }
}
