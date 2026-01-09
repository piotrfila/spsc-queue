// Copyright (c) 2026 Piotr Fila

// Permission is hereby granted, free of charge, to any person obtaining a copy of this
// software and associated documentation files (the "Software"), to deal in the Software
// without restriction, including without limitation the rights to use, copy, modify, merge,
// publish, distribute, sublicense, and/or sell copies of the Software, and to permit persons
// to whom the Software is furnished to do so, subject to the following conditions:

// The above copyright notice and this permission notice shall be included in all copies or
// substantial portions of the Software.

// THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR IMPLIED,
// INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY, FITNESS FOR A PARTICULAR
// PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE AUTHORS OR COPYRIGHT HOLDERS BE LIABLE
// FOR ANY CLAIM, DAMAGES OR OTHER LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR
// OTHERWISE, ARISING FROM, OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER
// DEALINGS IN THE SOFTWARE.

const std = @import("std");
const assert = std.debug.assert;
const Io = std.Io;

/// Single Producer Single Consumer lock-free queue.
/// Implemented as a circular buffer without using
/// atomic read-modify-write or compare and swap operations.
/// Only power of 2 lengths are supported.
/// The internal buffer has to be aligned to its length.
pub const SpscQueue = struct {
    /// Read and write position. Putting them in a packed struct
    /// makes it possible to read them both with a single 32-bit read.
    /// This capability is not currently used, because Thread Sanitizer
    /// requires `acquire` and `release` operations to have the same width.
    const Cursors = packed struct(u32) {
        read: u16,
        write: u16,

        /// Number of bytes that are buffered in the queue.
        pub fn len(self: @This()) u16 {
            return @bitCast(self.write -% self.read);
        }

        /// Read pointer using atomic operations.
        pub fn acquire(self: *@This()) @This() {
            // return @atomicLoad(@This(), self, .acquire);
            return .{
                .read = @atomicLoad(u16, &self.read, .acquire),
                .write = @atomicLoad(u16, &self.write, .acquire),
            };
        }
    };

    /// Reads from a queue. I tried implementing this as std.Io.Reader,
    /// but I did not like the implementation. I think it is possible to
    /// write a good one, based on `rebase` instead of `stream`.
    pub const Reader = struct {
        queue: *SpscQueue,
        cached_cursor: Cursors,

        pub fn from(queue: *SpscQueue) @This() {
            return .{ .queue = queue, .cached_cursor = undefined };
        }

        /// Returns valid data in the queue. If the length of the first slice
        /// is zero, the length of the second one is also zero.
        /// Returned data lives until `toss` is called.
        pub fn peek(self: *@This()) struct { []u8, []u8 } {
            const ptr, const mask = self.queue.buffer_and_mask();
            const buf_len = mask + 1;

            self.cached_cursor = self.queue.cursor.acquire();
            const start = self.cached_cursor.read & mask;
            const end = start + self.cached_cursor.len();

            return .{
                ptr[start..@min(end, buf_len)],
                ptr[0..end -| buf_len],
            };
        }

        /// Marks `n` bytes as read, making them writable for the producer.
        /// Called after `peek`.
        pub fn toss(self: *@This(), n: usize) void {
            if (n == 0) return;
            assert(self.cached_cursor.len() >= n);

            self.cached_cursor.read +%= @as(u16, @intCast(n));
            @atomicStore(
                u16,
                &self.queue.cursor.read,
                self.cached_cursor.read,
                .release,
            );
        }
    };

    pub const Writer = struct {
        queue: *SpscQueue,
        cached_cursor: Cursors,
        interface: Io.Writer,

        const vtable: Io.Writer.VTable = .{
            .drain = drain,
            .flush = flush,
            .rebase = Io.Writer.failingRebase,
        };

        pub fn from(queue: *SpscQueue) @This() {
            const cursor = queue.cursor.acquire();
            const buf_ptr, const mask = queue.buffer_and_mask();
            const buf_len = mask + 1;

            const start = cursor.write & mask;
            const end = start + buf_len - cursor.len();

            return .{
                .queue = queue,
                .cached_cursor = cursor,
                .interface = .{
                    .buffer = buf_ptr[start..@min(buf_len, end)],
                    .end = 0,
                    .vtable = &vtable,
                },
            };
        }

        fn drain(w: *Io.Writer, data: []const []const u8, splat: usize) Io.Writer.Error!usize {
            var data_len = data[data.len - 1].len * splat;
            for (data[0 .. data.len - 1]) |d| data_len += d.len;

            assert(data_len != 0); // flush is defined
            const ret = w.buffer.len - w.end;
            assert(Io.Writer.fixedDrain(w, data, splat) == error.WriteFailed);
            try flush(w);

            const self: *@This() = @fieldParentPtr("interface", w);
            self.* = .from(self.queue);
            return ret;
        }

        fn flush(w: *Io.Writer) Io.Writer.Error!void {
            const self: *@This() = @fieldParentPtr("interface", w);
            @atomicStore(
                u16,
                &self.queue.cursor.write,
                self.cached_cursor.write +% @as(u16, @intCast(w.end)),
                .release,
            );
            w.buffer = w.buffer[w.end..];
            w.end = 0;
        }
    };

    /// This is a pointer representing both the address and the length of the buffer.
    /// It points to the middle of the buffer. Thanks to alignment, the bit representation
    /// of this pointer is guaranteed to end with a one followed by `log2(len) - 1` zeroes,
    /// so for a 32-byte long buffer it would look like this:
    /// `abcdefghijk10000`
    /// after subtracting one:
    /// `abcdefghijk01111`
    /// Using logical and on those two numbers results in the pointer to the beginning of the buffer.
    /// Using logical xor and then adding one results in the length of the buffer.
    /// This trick saves memory, but requires the buffer to be aligned.
    buffer_half: [*]u8,
    /// Read and write cursors.
    cursor: Cursors,

    pub fn init(comptime length: u16, alloc: std.mem.Allocator) !@This() {
        const buf = try alloc.alignedAlloc(u8, .fromByteUnits(length), length);
        return .from_buffer(length, buf[0..length]);
    }

    pub fn deinit(self: *const @This(), comptime length: u16, alloc: std.mem.Allocator) void {
        const ptr, const mask = self.buffer_and_mask();
        assert(length == mask + 1);
        alloc.free(@as([*]align(length) u8, @alignCast(ptr))[0..length]);
    }

    /// Creates a queue of given length, guaranteeing correct buffer alignment.
    /// `length` must be a power of two, at least 2 and at most 2^15.
    pub fn from_buffer(comptime length: u16, buf: *align(length) [length]u8) @This() {
        comptime assert(std.math.isPowerOfTwo(length));
        const ptr: [*]u8 = buf;
        return .{
            .buffer_half = ptr + @divExact(length, 2),
            .cursor = .{ .write = 0, .read = 0 },
        };
    }

    pub fn reader(self: *@This()) Reader {
        return .from(self);
    }

    pub fn writer(self: *@This()) Writer {
        return .from(self);
    }

    /// See comment on `buffer_half` field for explanation.
    /// `mask` is one less than the length of the buffer.
    /// It is used to mask off MSBs from cursors.
    fn buffer_and_mask(self: *const @This()) struct { [*]u8, u16 } {
        const ptr = @intFromPtr(self.buffer_half);
        const other = ptr - 1;
        return .{ @ptrFromInt(ptr & other), @intCast(ptr ^ other) };
    }
};
