const std = @import("std");
const spsc_queue = @import("spsc-queue");
const assert = std.debug.assert;
const expectEqual = std.testing.expectEqual;

fn pop(queue: *spsc_queue.SpscQueue) ?u8 {
    var r = queue.reader();
    var ret: [1]u8 = undefined;
    var data: [1][]u8 = .{&ret};
    const len = r.interface.readVec(&data) catch 0;
    return if (len == 0) null else ret[0];
}

fn pop_wait(queue: *spsc_queue.SpscQueue) u8 {
    while (true) {
        if (pop(queue)) |x| return x;
    }
}

fn push(queue: *spsc_queue.SpscQueue, value: u8) bool {
    var w = queue.writer();
    w.interface.writeByte(value) catch return false;
    w.interface.flush() catch unreachable;
    return true;

    // pub fn write_slice(self_ptr: *@This(), values: []const u8) usize {
    //     var w = self_ptr.writer();
    //     const len = w.interface.write(values) catch unreachable;
    //     w.interface.flush() catch unreachable;
    //     return len;
    // }
}

// tests adapted from https://codeberg.org/zig-multimedia/spsc-queue/src/branch/0.13.0
fn run_test1(Queue: type) !void {
    var gpa: std.heap.DebugAllocator(.{}) = .init;

    var q: Queue = try .init(4, gpa.allocator());
    defer q.deinit(4, gpa.allocator());

    try expectEqual(true, push(&q, 69));
    try expectEqual(true, push(&q, 42));
    try expectEqual(true, push(&q, 13));
    try expectEqual(true, push(&q, 37));
    try expectEqual(false, push(&q, 0));
    try expectEqual(false, push(&q, 0));

    try expectEqual(69, pop(&q));
    try expectEqual(42, pop(&q));
    try expectEqual(13, pop(&q));
    try expectEqual(37, pop(&q));
    try expectEqual(null, pop(&q));
    try expectEqual(null, pop(&q));
}

fn run_test2(Queue: type) !void {
    var gpa: std.heap.DebugAllocator(.{}) = .init;

    const F = struct {
        fn pusher(queue: *Queue, err: *anyerror!void) void {
            err.* = pusherInternal(queue);
        }

        fn popper(queue: *Queue, err: *anyerror!void) void {
            err.* = popperInternal(queue);
        }

        fn popperInternal(queue: *Queue) !void {
            // HACK-y
            while (queue.unused() != 0)
                std.Thread.yield() catch {};

            try expectEqual(69, pop(queue));
            try expectEqual(42, pop(queue));
            try expectEqual(13, pop(queue));
            try expectEqual(37, pop(queue));
            try expectEqual(null, pop(queue));
            try expectEqual(null, pop(queue));
        }

        fn pusherInternal(queue: *Queue) !void {
            try expectEqual(true, push(queue, 69));
            try expectEqual(true, push(queue, 42));
            try expectEqual(true, push(queue, 13));
            try expectEqual(true, push(queue, 37));
        }
    };

    const buf = try gpa.allocator().alloc(u8, 4);
    var q: Queue = .from_buffer(buf);

    var pusher_err: anyerror!void = {};
    var popper_err: anyerror!void = {};

    const popper_thr = try std.Thread.spawn(.{ .allocator = gpa.allocator() }, F.pop_sliceper, .{ &q, &popper_err });
    const pusher_thr = try std.Thread.spawn(.{ .allocator = gpa.allocator() }, F.write_sliceer, .{ &q, &pusher_err });

    pusher_thr.join();
    popper_thr.join();

    try pusher_err;
    try popper_err;
}

fn run_test3(Queue: type) !void {
    var gpa: std.heap.DebugAllocator(.{}) = .init;

    const funcs = struct {
        fn pusher(queue: *Queue, err: *u16) void {
            @atomicStore(u16, err, if (pusherInternal(queue)) |_| 0 else |e| @intFromError(e), .seq_cst);
        }

        fn popper(queue: *Queue, err: *u16) void {
            @atomicStore(u16, err, if (popperInternal(queue)) |_| 0 else |e| @intFromError(e), .seq_cst);
        }

        fn popperInternal(queue: *Queue) !void {
            try expectEqual(69, pop_wait(queue));
            try expectEqual(42, pop_wait(queue));
            try expectEqual(13, pop_wait(queue));
            try expectEqual(37, pop_wait(queue));
            try expectEqual(2, pop_wait(queue));
            try expectEqual(2, pop_wait(queue));
            try expectEqual(2, pop_wait(queue));
            try expectEqual(2, pop_wait(queue));
            try expectEqual(2, pop_wait(queue));

            for (0..(1 << 20)) |i| {
                try expectEqual(@as(u8, @truncate(i)), pop_wait(queue));
            }
        }

        fn pusherInternal(queue: *Queue) !void {
            while (!push(queue, 69)) {}
            while (!push(queue, 42)) {}
            while (!push(queue, 13)) {}
            while (!push(queue, 37)) {}
            while (!push(queue, 2)) {}
            while (!push(queue, 2)) {}
            while (!push(queue, 2)) {}
            while (!push(queue, 2)) {}
            while (!push(queue, 2)) {}

            for (0..(1 << 20)) |i| {
                while (!push(queue, @truncate(i))) {}
            }
        }
    };

    var q: Queue = try .init(64, gpa.allocator());
    defer q.deinit(64, gpa.allocator());

    var pusher_err: u16 = undefined;
    var popper_err: u16 = undefined;

    const popper_thr = try std.Thread.spawn(.{ .allocator = gpa.allocator() }, funcs.popper, .{ &q, &popper_err });
    const pusher_thr = try std.Thread.spawn(.{ .allocator = gpa.allocator() }, funcs.pusher, .{ &q, &pusher_err });

    popper_thr.join();
    const e1 = @atomicLoad(u16, &pusher_err, .seq_cst);
    if (e1 != 0) return @errorFromInt(e1);

    pusher_thr.join();
    const e2 = @atomicLoad(u16, &popper_err, .seq_cst);
    if (e2 != 0) return @errorFromInt(e1);
}

test "test" {
    try run_test1(spsc_queue.SpscQueue);
    // try run_test2(spsc_queue.TypeErased);
}

pub fn main() !void {
    try run_test3(spsc_queue.SpscQueue);
}
