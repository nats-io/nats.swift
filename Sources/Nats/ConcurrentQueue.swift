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

import NIOConcurrencyHelpers

internal final class ConcurrentQueue<T: Sendable>: Sendable {
    private let elements = NIOLockedValueBox<[T]>([])

    func enqueue(_ element: T) {
        elements.withLockedValue { array in
            array.append(element)
        }
    }

    func dequeue() -> T? {
        elements.withLockedValue { array in
            guard !array.isEmpty else { return nil }
            return array.removeFirst()
        }
    }

    /// Take every element and leave the queue empty.
    ///
    /// One locked pass rather than a `while let _ = dequeue()` loop, so a concurrent
    /// `enqueue` cannot slip an element in between two dequeues and be dropped by a caller
    /// that believes it has drained everything.
    func drain() -> [T] {
        elements.withLockedValue { array in
            defer { array.removeAll() }
            return array
        }
    }

    /// Remove and return the first element matching `predicate`.
    func removeFirst(where predicate: (T) -> Bool) -> T? {
        elements.withLockedValue { array in
            array.firstIndex(where: predicate).map { array.remove(at: $0) }
        }
    }
}
