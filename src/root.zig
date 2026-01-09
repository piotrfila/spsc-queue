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

        pub fn acquire(self: *@This()) @This() {
            // return @atomicLoad(@This(), self, .acquire);
            return .{
                .read = @atomicLoad(u16, &self.read, .acquire),
                .write = @atomicLoad(u16, &self.write, .acquire),
            };
        }
    };

    pub const Reader = struct {
        queue: *SpscQueue,
        interface: Io.Reader,

        const vtable: Io.Reader.VTable = .{
            .stream = stream,
        };

        pub fn from(queue: *SpscQueue) @This() {
            return .{
                .queue = queue,
                .interface = .{
                    .buffer = "",
                    .seek = 0,
                    .end = 0,
                    .vtable = &vtable,
                },
            };
        }

        fn stream(r: *Io.Reader, w: *Io.Writer, limit: Io.Limit) Io.Reader.StreamError!usize {
            const self: *@This() = @fieldParentPtr("interface", r);
            const cursor = self.queue.cursor.acquire();

            const ptr, const mask = self.queue.buffer_and_mask();
            const buf_len = mask + 1;

            const start = cursor.read & mask;
            const end = start + @min(cursor.len(), @intFromEnum(limit));

            const len = try w.writeVec(&.{
                ptr[start..@min(end, buf_len)],
                ptr[0..end -| buf_len],
            });

            if (len == 0) return 0;

            @atomicStore(
                u16,
                &self.queue.cursor.read,
                cursor.read +% @as(u16, @intCast(len)),
                .release,
            );

            return len;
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
    pub fn from_buffer(comptime length: u16, buf: *align(length) [length]u8) @This() {
        comptime assert(std.math.isPowerOfTwo(length));
        const ptr: [*]u8 = buf;
        return .{
            .buffer_half = ptr + @divExact(length, 2),
            .cursor = .{ .write = 0, .read = 0 },
        };
    }

    pub fn reader(self_ptr: *@This()) Reader {
        return .from(self_ptr);
    }

    pub fn writer(self_ptr: *@This()) Writer {
        return .from(self_ptr);
    }

    /// See comment on `buffer_half` field for explanation.
    /// `mask` is one less than the length of the buffer.
    /// It is used to mask off MSBs from cursors.
    fn buffer_and_mask(self: *const @This()) struct { [*]u8, u16 } {
        const ptr = @intFromPtr(self.buffer_half);
        const other = ptr - 1;
        return .{ @ptrFromInt(ptr & other), @intCast(ptr ^ other) };
    }

    pub fn write_slice(self_ptr: *@This(), values: []const u8) usize {
        var w = self_ptr.writer();
        const len = w.interface.write(values) catch unreachable;
        w.interface.flush() catch unreachable;
        return len;
    }

    pub fn pop_slice(self_ptr: *@This(), values: []u8) usize {
        assert(values.len != 0);
        var r = self_ptr.reader();
        var data: [1][]u8 = .{values};
        return r.interface.readVec(&data) catch unreachable;
    }
};
