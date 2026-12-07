using System.Text.Json;

namespace Raft.Dto;

public sealed record HashtablePostInput(
    string Key,
    JsonElement Value
);