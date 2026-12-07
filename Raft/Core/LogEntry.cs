namespace Raft.Core;

public record LogEntry(
    long Term,
    RaftCommand Command
);