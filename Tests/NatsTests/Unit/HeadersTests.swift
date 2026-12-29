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
import XCTest

@testable import Nats

class HeadersTests: XCTestCase {

    static var allTests = [
        ("testAppend", testAppend),
        ("testSubscript", testSubscript),
        ("testInsert", testInsert),
        ("testSerialize", testSerialize),
        ("testValidNatsHeaderName", testValidNatsHeaderName),
        ("testDollarNatsHeaderName", testDollarNatsHeaderName),
        ("testInvalidNatsHeaderName", testInvalidNatsHeaderName),
        (
            "testInvalidNatsHeaderNameWithSpecialCharacters",
            testInvalidNatsHeaderNameWithSpecialCharacters
        ),
        ("testHeaderNameWithNonAsciiCharacterThrows", testHeaderNameWithNonAsciiCharacterThrows),
        ("testHeaderNameAsciiBoundaries", testHeaderNameAsciiBoundaries),
        ("testParseFromBytesAndStringEquivalence", testParseFromBytesAndStringEquivalence),
        (
            "testParseInlineStatusAndDescriptionVariants",
            testParseInlineStatusAndDescriptionVariants
        ),
        (
            "testParseMultiByteUtf8ValuesAndDescriptions",
            testParseMultiByteUtf8ValuesAndDescriptions
        ),
        (
            "testParseRejectsMalformedHeadersAndInvalidUtf8",
            testParseRejectsMalformedHeadersAndInvalidUtf8
        ),
        (
            "testSerializedByteCountAndDirectByteBufferWriteRoundTrip",
            testSerializedByteCountAndDirectByteBufferWriteRoundTrip
        ),
    ]

    func testAppend() throws {
        var hm = NatsHeaderMap()
        let foo = try NatsHeaderName("foo")
        hm.append(foo, NatsHeaderValue("bar"))
        hm.append(foo, NatsHeaderValue("baz"))
        XCTAssertEqual(hm.getAll(foo), [NatsHeaderValue("bar"), NatsHeaderValue("baz")])
    }

    func testInsert() throws {
        var hm = NatsHeaderMap()
        let foo = try NatsHeaderName("foo")
        hm.insert(foo, NatsHeaderValue("bar"))
        XCTAssertEqual(hm.getAll(foo), [NatsHeaderValue("bar")])
    }

    func testSerialize() throws {
        var hm = NatsHeaderMap()
        let foo = try NatsHeaderName("foo")
        let bar = try NatsHeaderName("bar")
        hm.append(foo, NatsHeaderValue("bar"))
        hm.append(foo, NatsHeaderValue("baz"))
        hm.insert(bar, NatsHeaderValue("foo"))

        let expected = [
            "NATS/1.0\r\nfoo:bar\r\nfoo:baz\r\nbar:foo\r\n\r\n",
            "NATS/1.0\r\nbar:foo\r\nfoo:bar\r\nfoo:baz\r\n\r\n",
        ]

        let serialized = try XCTUnwrap(String(bytes: hm.toBytes(), encoding: .utf8))
        XCTAssertTrue(expected.contains(serialized))
    }

    func testValidNatsHeaderName() {
        XCTAssertNoThrow(try NatsHeaderName("X-Custom-Header"))
    }

    func testDollarNatsHeaderName() {
        XCTAssertNoThrow(try NatsHeaderName("$Dollar"))
    }

    func testInvalidNatsHeaderName() {
        XCTAssertThrowsError(try NatsHeaderName("Invalid Header Name"))
    }

    func testInvalidNatsHeaderNameWithSpecialCharacters() {
        XCTAssertThrowsError(try NatsHeaderName("Invalid:Header:Name"))
    }

    func testHeaderNameWithNonAsciiCharacterThrows() {
        for name in ["caf\u{e9}", "\u{e9}l", "na\u{ef}ve-header"] {
            XCTAssertThrowsError(try NatsHeaderName(name), name) { error in
                XCTAssertEqual(error as? NatsError.ParseHeaderError, .invalidCharacter)
            }
        }
    }

    func testSubscript() throws {
        var hm = NatsHeaderMap()
        let foo = try NatsHeaderName("foo")
        let nonExisting = try NatsHeaderName("non-existing")

        hm[foo] = NatsHeaderValue("bar")
        XCTAssertEqual(hm[foo], NatsHeaderValue("bar"))

        hm[foo] = NatsHeaderValue("baz")
        XCTAssertEqual(hm[foo], NatsHeaderValue("baz"))

        XCTAssertNil(hm[nonExisting])

        hm[foo] = nil
        XCTAssertNil(hm[foo])
    }

    func testHeaderNameAsciiBoundaries() throws {
        // Printable ASCII limits 0x21 ('!') and 0x7E ('~') are valid token characters.
        let bang = try NatsHeaderName("!")
        let tilde = try NatsHeaderName("~")
        XCTAssertEqual(bang.description, "!")
        XCTAssertEqual(tilde.description, "~")

        // Control characters (< 33), space (32), colon (58), and DEL (127) must be rejected.
        let invalidInputs = ["\u{00}", "\u{1F}", " ", ":", "\u{7F}", "A\u{7F}B"]
        for invalid in invalidInputs {
            XCTAssertThrowsError(try NatsHeaderName(invalid), invalid) { error in
                XCTAssertEqual(error as? NatsError.ParseHeaderError, .invalidCharacter)
            }
        }
    }

    func testParseFromBytesAndStringEquivalence() throws {
        let raw =
            "NATS/1.0\r\n"
            + "X-Multi: first\r\n"
            + "X-Multi: \t second with spaces  \t\r\n"
            + "X-Empty:\r\n"
            + " folded continuation line\r\n"
            + "\ttab folded line\r\n"
            + "X-After-Fold: kept\r\n\r\n"

        let fromString = try NatsHeaderMap(from: raw)
        let fullData = Data(("PREFIX" + raw + "SUFFIX").utf8)
        let sliceStart = 6
        let sliceEnd = 6 + raw.utf8.count
        let fromDataSlice = try NatsHeaderMap(fromBytes: fullData[sliceStart..<sliceEnd])

        XCTAssertEqual(fromString, fromDataSlice)
        XCTAssertEqual(
            fromDataSlice.getAll(try NatsHeaderName("X-Multi")),
            [NatsHeaderValue("first"), NatsHeaderValue("second with spaces")]
        )
        XCTAssertEqual(
            fromDataSlice.get(try NatsHeaderName("X-Empty")),
            NatsHeaderValue("")
        )
        XCTAssertEqual(
            fromDataSlice.get(try NatsHeaderName("X-After-Fold")),
            NatsHeaderValue("kept")
        )
    }

    func testParseInlineStatusAndDescriptionVariants() throws {
        let plain = try NatsHeaderMap(fromBytes: Data("NATS/1.0\r\n\r\n".utf8))
        XCTAssertNil(plain.status)
        XCTAssertNil(plain.description)
        XCTAssertTrue(plain.isEmpty)

        let codeOnly = try NatsHeaderMap(fromBytes: Data("NATS/1.0 503\r\n\r\n".utf8))
        XCTAssertEqual(codeOnly.status, StatusCode.noResponders)
        XCTAssertNil(codeOnly.description)

        let codeAndDesc = try NatsHeaderMap(
            fromBytes: Data("NATS/1.0 503 No Responders\r\n\r\n".utf8)
        )
        XCTAssertEqual(codeAndDesc.status, StatusCode.noResponders)
        XCTAssertEqual(codeAndDesc.description, "No Responders")

        let extraSpaces = try NatsHeaderMap(
            fromBytes: Data("NATS/1.0   408   Request Timeout  \r\nX-Key: 1\r\n\r\n".utf8)
        )
        XCTAssertEqual(extraSpaces.status, StatusCode.timeout)
        XCTAssertEqual(extraSpaces.description, "Request Timeout")
        XCTAssertEqual(extraSpaces.get(try NatsHeaderName("X-Key")), NatsHeaderValue("1"))
    }

    func testParseMultiByteUtf8ValuesAndDescriptions() throws {
        let raw =
            "NATS/1.0 500 サーバーエラー\r\n"
            + "X-Greeting:  こんにちは世界 \r\n"
            + "X-Ideographic:\u{3000}全角空白トリム\u{3000}\r\n\r\n"

        let parsed = try NatsHeaderMap(fromBytes: Data(raw.utf8))
        XCTAssertEqual(parsed.status, StatusCode(500))
        XCTAssertEqual(parsed.description, "サーバーエラー")
        XCTAssertEqual(
            parsed.get(try NatsHeaderName("X-Greeting")),
            NatsHeaderValue("こんにちは世界")
        )
        XCTAssertEqual(
            parsed.get(try NatsHeaderName("X-Ideographic")),
            NatsHeaderValue("全角空白トリム")
        )
    }

    func testParseRejectsMalformedHeadersAndInvalidUtf8() {
        let protocolFailureInputs: [Data] = [
            Data(),
            Data("\r\n\r\n".utf8),
            Data("NATS/2.0\r\n\r\n".utf8),
            Data("NATS/1.0 99\r\n\r\n".utf8),
            Data("NATS/1.0 1000\r\n\r\n".utf8),
            Data("NATS/1.0 abc\r\n\r\n".utf8),
            Data("NATS/1.0\r\nmissing-colon\r\n\r\n".utf8),
            Data("NATS/1.0\r\n:empty-name\r\n\r\n".utf8),
            Data("NATS/1.0\r\nX: ".utf8) + Data([0xFF]) + Data("\r\n\r\n".utf8),
            Data("NATS/1.0\r\nX: ".utf8) + Data([0xE3, 0x81]) + Data("\r\n\r\n".utf8),
        ]

        for input in protocolFailureInputs {
            XCTAssertThrowsError(try NatsHeaderMap(fromBytes: input)) { error in
                XCTAssertNotNil(error as? NatsError.ProtocolError)
            }
        }

        let invalidNameInputs: [Data] = [
            Data("NATS/1.0\r\na b:c\r\n\r\n".utf8),
            Data("NATS/1.0\r\n\u{e9}l:c\r\n\r\n".utf8),
        ]
        for input in invalidNameInputs {
            XCTAssertThrowsError(try NatsHeaderMap(fromBytes: input)) { error in
                XCTAssertEqual(error as? NatsError.ParseHeaderError, .invalidCharacter)
            }
        }
    }

    func testSerializedByteCountAndDirectByteBufferWriteRoundTrip() throws {
        let empty = NatsHeaderMap()
        XCTAssertEqual(empty.serializedByteCount(), 12)
        XCTAssertEqual(empty.toBytes().count, 12)

        var map = NatsHeaderMap()
        map.append(NatsHeaderName.natsStream, NatsHeaderValue("ORDERS"))
        map.append(try NatsHeaderName("X-Tag"), NatsHeaderValue("alpha"))
        map.append(try NatsHeaderName("X-Tag"), NatsHeaderValue("beta"))
        map.insert(try NatsHeaderName("X-Utf8"), NatsHeaderValue("日本語"))

        let expectedCount = map.serializedByteCount()
        let bytesArray = map.toBytes()
        XCTAssertEqual(bytesArray.count, expectedCount)

        var buffer = ByteBufferAllocator().buffer(capacity: expectedCount)
        map.write(to: &buffer)
        XCTAssertEqual(buffer.readableBytes, expectedCount)

        let bufferBytes = try XCTUnwrap(buffer.readBytes(length: buffer.readableBytes))
        let reparsedFromBytes = try NatsHeaderMap(fromBytes: Data(bytesArray))
        let reparsedFromBuffer = try NatsHeaderMap(fromBytes: Data(bufferBytes))

        XCTAssertEqual(reparsedFromBytes, map)
        XCTAssertEqual(reparsedFromBuffer, map)
    }
}
