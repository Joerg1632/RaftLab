using Raft.Core;

namespace Raft.Dto;

public sealed record AppendEntriesRequest(
    long Term,
    string LeaderId,
    long PrevLogIndex,
    long PrevLogTerm,
    IReadOnlyList<LogEntry> Entries,
    long LeaderCommit
)
{
    // Local correlation only. The HTTP response belongs to this exact request.
    [System.Text.Json.Serialization.JsonIgnore]
    public long ReadRound { get; init; }
}