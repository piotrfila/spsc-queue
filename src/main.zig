const std = @import("std");
const spsc_queue = @import("spsc-queue");
const expectEqual = std.testing.expectEqual;

// tests adapted from https://codeberg.org/zig-multimedia/spsc-queue/src/branch/0.13.0
fn run_test1(Queue: type) !void {
    var gpa: std.heap.DebugAllocator(.{}) = .init;

    var q: Queue = try .init(4, gpa.allocator());
    defer q.deinit(4, gpa.allocator());

    try expectEqual(1, q.write_slice(&.{69}));
    try expectEqual(1, q.write_slice(&.{42}));
    try expectEqual(1, q.write_slice(&.{13}));
    try expectEqual(1, q.write_slice(&.{37}));
    try expectEqual(0, q.write_slice(&.{0}));
    try expectEqual(0, q.write_slice(&.{0}));

    var pop_buf: [1]u8 = undefined;
    try expectEqual(1, q.pop_slice(&pop_buf));
    try expectEqual(69, pop_buf[0]);

    try expectEqual(1, q.pop_slice(&pop_buf));
    try expectEqual(42, pop_buf[0]);

    try expectEqual(1, q.pop_slice(&pop_buf));
    try expectEqual(13, pop_buf[0]);

    try expectEqual(1, q.pop_slice(&pop_buf));
    try expectEqual(37, pop_buf[0]);

    try expectEqual(0, q.pop_slice(&pop_buf));
    try expectEqual(0, q.pop_slice(&pop_buf));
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

            var pop_buf: [1]u8 = undefined;
            try expectEqual(1, queue.pop_slice(&pop_buf));
            try expectEqual(69, pop_buf[0]);

            try expectEqual(1, queue.pop_slice(&pop_buf));
            try expectEqual(42, pop_buf[0]);

            try expectEqual(1, queue.pop_slice(&pop_buf));
            try expectEqual(13, pop_buf[0]);

            try expectEqual(1, queue.pop_slice(&pop_buf));
            try expectEqual(37, pop_buf[0]);

            try expectEqual(0, queue.pop_slice(&pop_buf));
            try expectEqual(0, queue.pop_slice(&pop_buf));
        }

        fn pusherInternal(queue: *Queue) !void {
            try expectEqual(1, queue.write_slice(&.{69}));
            try expectEqual(1, queue.write_slice(&.{42}));
            try expectEqual(1, queue.write_slice(&.{13}));
            try expectEqual(1, queue.write_slice(&.{37}));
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
            var pop_buf: [1]u8 = undefined;
            while (queue.pop_slice(&pop_buf) == 0) {}
            try expectEqual(69, pop_buf[0]);
            while (queue.pop_slice(&pop_buf) == 0) {}
            try expectEqual(42, pop_buf[0]);
            while (queue.pop_slice(&pop_buf) == 0) {}
            try expectEqual(13, pop_buf[0]);
            while (queue.pop_slice(&pop_buf) == 0) {}
            try expectEqual(37, pop_buf[0]);
            while (queue.pop_slice(&pop_buf) == 0) {}
            try expectEqual(2, pop_buf[0]);
            while (queue.pop_slice(&pop_buf) == 0) {}
            try expectEqual(2, pop_buf[0]);
            while (queue.pop_slice(&pop_buf) == 0) {}
            try expectEqual(2, pop_buf[0]);
            while (queue.pop_slice(&pop_buf) == 0) {}
            try expectEqual(2, pop_buf[0]);
            while (queue.pop_slice(&pop_buf) == 0) {}
            try expectEqual(2, pop_buf[0]);

            for (0..(1 << 20)) |i| {
                while (queue.pop_slice(&pop_buf) == 0) {}
                try expectEqual(@as(u8, @truncate(i)), pop_buf[0]);
            }
        }

        fn pusherInternal(queue: *Queue) !void {
            while (queue.write_slice(&.{69}) == 0) {}
            while (queue.write_slice(&.{42}) == 0) {}
            while (queue.write_slice(&.{13}) == 0) {}
            while (queue.write_slice(&.{37}) == 0) {}
            while (queue.write_slice(&.{2}) == 0) {}
            while (queue.write_slice(&.{2}) == 0) {}
            while (queue.write_slice(&.{2}) == 0) {}
            while (queue.write_slice(&.{2}) == 0) {}
            while (queue.write_slice(&.{2}) == 0) {}

            for (0..(1 << 20)) |i| {
                while (queue.write_slice(&.{@truncate(i)}) == 0) {}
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
