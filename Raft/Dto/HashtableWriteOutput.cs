using System.Text.Json.Serialization;

namespace Raft.Dto;

public sealed record HashtableWriteOutput(
    [property: JsonPropertyName("leader_log_index")]
    long LeaderLogIndex
);