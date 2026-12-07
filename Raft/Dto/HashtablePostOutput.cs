using System.Text.Json;

namespace Raft.Dto;

public sealed record HashtablePostOutput(
    string Key,
    JsonElement? Value
);