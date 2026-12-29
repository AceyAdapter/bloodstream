// Build in a clean Stream src/ with ZAT as a module. No network or storage.
const std = @import("std");
const zat = @import("zat");
const convert = @import("internal/ingest/convert.zig");
const wire = @import("internal/serve/wire.zig");
const Io = std.Io;

fn replay(input: []const u8, both: bool, arena: *std.heap.ArenaAllocator, w: *Io.Writer) !u64 {
    var pos: usize = 0;
    var count: u64 = 0;
    var drops = convert.Drops.initFill(0);
    while (pos < input.len) {
        if (input.len - pos < 4) return error.BadFrame;
        const length = std.mem.readInt(u32, input[pos..][0..4], .big);
        pos += 4;
        if (length == 0 or length > 4194304 or length > input.len - pos) return error.BadFrame;
        _ = arena.reset(.retain_capacity);
        const a = arena.allocator();
        const event = try zat.firehose.decodeFrame(a, input[pos..][0..length]);
        pos += length;
        const time = switch (event) {
            .commit => |c| c.time,
            .identity => |i| i.time,
            .account => |acct| acct.time,
            .sync => |s| s.time,
            .info => continue,
        };
        const us = (zat.Datetime.parse(time) orelse return error.BadTime).micros;
        if (!both and event == .commit) {
            // Single-wire comparison: bypass Stream's archive CBOR re-encoding
            // and v1 construction, use its actual v2 writer directly.
            const c = event.commit;
            if (zat.Tid.parse(c.rev) == null) return error.BadRev;
            for (c.ops) |op| {
                if (zat.Nsid.parse(op.collection) == null or zat.Rkey.parse(op.rkey) == null or
                    !convert.representableFields(c.repo, op.collection, op.rkey, c.rev, 0)) return error.BadPath;
                if (op.action != .delete and (op.cid == null or op.record == null)) return error.NoRecord;
                count += 1;
                try wire.encodeCommitV2(a, w, .{
                    .did = c.repo, .time_us = us, .seq = count, .rev = c.rev, .operation = @tagName(op.action),
                    .collection = op.collection, .rkey = op.rkey, .cid = op.cid, .record = op.record,
                }, count);
                try w.writeByte('\n');
            }
        } else {
            var frames: std.ArrayList(convert.Frame) = .empty;
            try convert.convert(arena, event, us, count + 1, &frames, &drops);
            for (frames.items) |frame| {
                if (frame.json_v2.len == 0) return error.Dropped;
                if (both and frame.json.len != 0) {
                    try w.writeAll(frame.json);
                    try w.writeByte('\n');
                }
                try w.writeAll(frame.json_v2);
                try w.writeByte('\n');
                count += 1;
            }
        }
    }
    for (drops.values) |value| if (value != 0) return error.Dropped;
    return count;
}

pub fn main(init: std.process.Init) !void {
    const alloc = std.heap.c_allocator;
    const io = init.io;
    var args = std.process.Args.Iterator.init(init.minimal.args);
    _ = args.skip();
    const input = try Io.Dir.cwd().readFileAlloc(io, args.next() orelse return error.NoFile, alloc, .limited(256 << 20));
    defer alloc.free(input);
    const both = std.mem.eql(u8, args.next() orelse "v2", "both");
    const emit = args.next() != null;
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    var output: Io.Writer.Allocating = .init(alloc);
    defer output.deinit();
    for (0..9) |_| {
        output.clearRetainingCapacity();
        const start = Io.Timestamp.now(io, .awake);
        const n = try replay(input, both, &arena, &output.writer);
        const ns = start.durationTo(Io.Timestamp.now(io, .awake)).nanoseconds;
        std.debug.print("{d} {d} {d}\n", .{n, output.written().len, ns});
    }
    if (emit) {
        var buf: [8192]u8 = undefined;
        var out = Io.File.stdout().writer(io, &buf);
        try out.interface.writeAll(output.written());
        try out.interface.flush();
    }
}
