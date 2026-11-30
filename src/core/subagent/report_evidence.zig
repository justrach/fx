const std = @import("std");
const types = @import("../shared/types.zig");
const text_utils = @import("../shared/text_utils.zig");
const json_decode = @import("../shared/json_decode.zig");

const Allocator = std.mem.Allocator;
const max_files = 8;
const max_commands = 8;
const max_label_bytes = 256;

const Command = struct { call_id: []const u8, exit_code: i64 };

pub const Evidence = struct {
    changed_files: []const []const u8 = &.{},
    commands: []const Command = &.{},
    omitted_file_changes: usize = 0,
    omitted_commands: usize = 0,

    /// The hand-off outlives the saved turn and the slot thread's arena.
    pub fn clone(self: Evidence, arena: Allocator) Allocator.Error!Evidence {
        var copy = self;
        const paths = try arena.alloc([]const u8, self.changed_files.len);
        for (self.changed_files, paths) |path, *p| p.* = try arena.dupe(u8, path);
        copy.changed_files = paths;
        const commands = try arena.dupe(Command, self.commands);
        for (commands) |*command| command.call_id = try arena.dupe(u8, command.call_id);
        copy.commands = commands;
        return copy;
    }

    /// Only committed native edits and observed numeric shell exits. A running
    /// command, a signal, or an old turn with no observation is not exit zero.
    pub fn fromExecution(arena: Allocator, memory: types.ExecutionMemory) Allocator.Error!?Evidence {
        var evidence: Evidence = .{};
        var paths: std.ArrayList([]const u8) = .empty;
        var raw_paths: [max_files][]const u8 = undefined;
        var commands: std.ArrayList(Command) = .empty;
        for (memory.tool_steps) |step| for (step.tool_results) |result| {
            if (result.provider_native or result.review_feedback) continue;
            if (result.committed_file_presentation) |file| {
                if (result.status != .success) continue;
                for (raw_paths[0..paths.items.len]) |path| {
                    if (std.mem.eql(u8, path, file.path)) break;
                } else {
                    if (paths.items.len < max_files) {
                        if (try safeLabel(arena, file.path)) |path| {
                            raw_paths[paths.items.len] = file.path;
                            try paths.append(arena, path);
                            continue;
                        }
                    }
                    evidence.omitted_file_changes += 1;
                }
            } else if (std.mem.eql(u8, result.tool_name, "shell")) {
                const code = (try shellExit(arena, result)) orelse continue;
                // Keep a later failure visible even if passes filled the preview.
                const replace = if (commands.items.len == max_commands and code != 0) lastPassing(commands.items) else null;
                if (commands.items.len == max_commands or result.tool_call_id.len > max_label_bytes) {
                    evidence.omitted_commands += 1;
                    if (replace == null) continue;
                }
                const id = (try safeLabel(arena, result.tool_call_id)) orelse {
                    if (commands.items.len < max_commands) evidence.omitted_commands += 1;
                    continue;
                };
                if (replace) |index| _ = commands.orderedRemove(index);
                try commands.append(arena, .{ .call_id = id, .exit_code = code });
            }
        };
        if (paths.items.len == 0 and commands.items.len == 0 and evidence.omitted_file_changes == 0 and evidence.omitted_commands == 0) return null;
        evidence.changed_files = paths.items;
        evidence.commands = commands.items;
        return evidence;
    }
};

fn lastPassing(commands: []const Command) ?usize {
    var i = commands.len;
    while (i > 0) {
        i -= 1;
        if (commands[i].exit_code == 0) return i;
    }
    return null;
}

/// Omit an unrepresentable label rather than conflate two truncated paths.
fn safeLabel(arena: Allocator, raw: []const u8) Allocator.Error!?[]const u8 {
    if (raw.len == 0 or raw.len > max_label_bytes) return null;
    const masked = text_utils.maskSecrets(arena, raw) catch return error.OutOfMemory;
    const label = try text_utils.encodeTerminalSafe(arena, masked, max_label_bytes);
    return if (label.truncated) null else label.bytes;
}

fn shellExit(arena: Allocator, result: types.PersistedToolResult) Allocator.Error!?i64 {
    if (result.command_process_presentation) |process| return switch (process) {
        .exit_code => |code| code,
        else => null,
    };
    // The shell keeps zero in its result envelope, not in the presentation
    // used to draw failures. Never interpret output_delta, stderr, or the
    // assistant's prose as a process status.
    if (result.status != .success) return null;
    const Envelope = struct { state: enum { completed }, exit_code: i64 };
    const parsed = json_decode.parseFromSlice(Envelope, arena, result.output, .{ .ignore_unknown_fields = true }) catch |err| switch (err) {
        error.OutOfMemory => return error.OutOfMemory,
        else => return null,
    };
    defer parsed.deinit();
    return if (parsed.value.exit_code == 0) 0 else null;
}

fn testResult(output: []const u8) types.PersistedToolResult {
    return .{ .tool_name = @constCast("shell"), .tool_call_id = @constCast("check"), .status = .success, .output = @constCast(output), .output_bytes = output.len, .stored_output_bytes = output.len };
}

test "subagent report bounds both lists and keeps a late failure instead of a pass" {
    var storage = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer storage.deinit();
    const a = storage.allocator();
    var results: [max_files + max_commands + 5]types.PersistedToolResult = undefined;
    for (results[0 .. max_files + 1], 0..) |*r, i| {
        r.* = testResult("");
        r.tool_name = @constCast("edit_file");
        r.committed_file_presentation = .{ .path = try a.print("note-{d}", .{i}), .kind = .edited, .lines = &.{}, .additions = 1, .deletions = 1, .truncated = false };
    }
    results[max_files + 1] = results[0]; // a second edit to the first file
    for (results[max_files + 2 ..]) |*r| r.* = testResult("{\"state\":\"completed\",\"exit_code\":0}");
    results[results.len - 1].command_process_presentation = .{ .exit_code = 1 };
    var steps = [_]types.ToolExecutionStep{.{ .tool_results = &results }};
    const observed = (try Evidence.fromExecution(a, .{ .tool_steps = &steps })).?;
    try std.testing.expectEqual(max_files, observed.changed_files.len);
    try std.testing.expectEqual(@as(usize, 1), observed.omitted_file_changes);
    try std.testing.expectEqual(max_commands, observed.commands.len);
    try std.testing.expectEqual(@as(usize, 3), observed.omitted_commands);
    try std.testing.expectEqual(@as(i64, 1), observed.commands[max_commands - 1].exit_code);
}

test "a missing process status or an uncommitted edit is not subagent report evidence" {
    var storage = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer storage.deinit();
    var results = [_]types.PersistedToolResult{
        testResult("{\"state\":\"running\",\"exit_code\":0}"),   testResult("{\"state\":\"completed\"}"),
        testResult("{\"state\":\"completed\",\"exit_code\":0}"), testResult("{\"state\":\"completed\",\"exit_code\":0}"),
        testResult("{\"state\":\"completed\",\"exit_code\":0}"), testResult("edited file.txt"),
    };
    results[2].provider_native = true;
    results[3].command_process_presentation = .timed_out;
    results[4].status = .failure;
    results[5].tool_name = @constCast("edit_file");
    var steps = [_]types.ToolExecutionStep{.{ .tool_results = &results }};
    try std.testing.expect(try Evidence.fromExecution(storage.allocator(), .{ .tool_steps = &steps }) == null);
}

fn fuzzShellEnvelope(_: void, smith: *std.testing.Smith) !void {
    var buffer: [512]u8 = undefined;
    const bytes = buffer[0..smith.slice(&buffer)];
    const a = std.testing.allocator;
    const observed = try shellExit(a, testResult(bytes));
    try std.testing.expect(observed == null or observed == 0);
    if (!std.unicode.utf8ValidateSlice(bytes)) return;
    const nested = try std.json.Stringify.valueAlloc(a, .{ .state = "completed", .output_delta = bytes }, .{});
    defer a.free(nested);
    try std.testing.expect(try shellExit(a, testResult(nested)) == null);
}

test "subagent evidence never reads an exit from fuzzed command output" {
    try std.testing.fuzz({}, fuzzShellEnvelope, .{ .corpus = &(@import("fuzz_seed").slices(.{ "{\"state\":\"completed\",\"exit_code\":0}", "{\"state\":\"running\"}", "bad\x00json" }) ++ @import("fuzz_corpus").subagent_report_evidence.*) });
}
