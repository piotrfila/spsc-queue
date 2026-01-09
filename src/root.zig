const std = @import("std");
const assert = std.debug.assert;
const Io = std.Io;

pub const SpscQueue = struct {
    const Cursors = packed struct(u32) {
        push: u16,
        pop: u16,

        pub fn len(self: @This()) u16 {
            return @bitCast(self.push -% self.pop);
        }
    };

    pub const Reader = struct {
        parent_ptr: *SpscQueue,
        interface: Io.Reader,

        const vtable: Io.Reader.VTable = .{
            .stream = stream,
        };

        pub fn from(parent_ptr: *SpscQueue) @This() {
            return .{
                .parent_ptr = parent_ptr,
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
            const parent = self.parent_ptr.acquire();

            const ptr, const mask = parent.buffer_and_mask();
            const buf_len = mask + 1;

            const start = parent.cursor.pop & mask;
            const end = start + @min(parent.cursor.len(), @intFromEnum(limit));

            const len = try w.writeVec(&.{
                ptr[start..@min(end, buf_len)],
                ptr[0..end -| buf_len],
            });

            if (len == 0) return 0;

            @atomicStore(
                u16,
                &self.parent_ptr.cursor.pop,
                parent.cursor.pop +% @as(u16, @intCast(len)),
                .release,
            );

            return len;
        }
    };

    pub const Writer = struct {
        parent_ptr: *SpscQueue,
        cached_cursor: Cursors,
        interface: Io.Writer,

        const vtable: Io.Writer.VTable = .{
            .drain = drain,
            .flush = flush,
            .rebase = Io.Writer.failingRebase,
        };

        pub fn from(parent_ptr: *SpscQueue) @This() {
            const parent = parent_ptr.acquire();
            const buf_ptr, const mask = parent.buffer_and_mask();
            const buf_len = mask + 1;

            const start = parent.cursor.push & mask;
            const end = start + buf_len - parent.cursor.len();

            return .{
                .parent_ptr = parent_ptr,
                .cached_cursor = parent.cursor,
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
            self.* = .from(self.parent_ptr);
            return ret;
        }

        fn flush(w: *Io.Writer) Io.Writer.Error!void {
            const self: *@This() = @fieldParentPtr("interface", w);
            @atomicStore(
                u16,
                &self.parent_ptr.cursor.push,
                self.cached_cursor.push +% @as(u16, @intCast(w.end)),
                .release,
            );
            w.buffer = w.buffer[w.end..];
            w.end = 0;
        }
    };

    buffer_half: [*]u8,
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

    pub fn from_buffer(comptime length: u16, buf: *align(length) [length]u8) @This() {
        comptime assert(std.math.isPowerOfTwo(length));
        const ptr: [*]u8 = buf;
        return .{
            .buffer_half = ptr + @divExact(length, 2),
            .cursor = .{ .push = 0, .pop = 0 },
        };
    }

    pub fn acquire(self_ptr: *@This()) @This() {
        return .{
            .buffer_half = self_ptr.buffer_half,
            .cursor = .{
                .pop = @atomicLoad(u16, &self_ptr.cursor.pop, .acquire),
                .push = @atomicLoad(u16, &self_ptr.cursor.push, .acquire),
            },
        };
    }

    pub fn reader(self_ptr: *@This()) Reader {
        return .from(self_ptr);
    }

    pub fn writer(self_ptr: *@This()) Writer {
        return .from(self_ptr);
    }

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
