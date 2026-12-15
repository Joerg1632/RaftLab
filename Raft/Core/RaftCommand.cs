using System.Text.Json;
using System.Text.Json.Serialization;

namespace Raft.Core;

public sealed record RaftCommand(
    CommandType Type,
    string? Key = null,

    [property: JsonIgnore(
        Condition = JsonIgnoreCondition.WhenWritingDefault)]
    JsonElement Value = default,

    [property: JsonIgnore(
        Condition = JsonIgnoreCondition.WhenWritingDefault)]
    JsonElement Expected = default
)
{
    public bool IsValid()
    {
        return Type switch
        {
            CommandType.Set =>
                Key is not null &&
                Value.ValueKind != JsonValueKind.Undefined &&
                Expected.ValueKind == JsonValueKind.Undefined,

            CommandType.Cas =>
                Key is not null &&
                Expected.ValueKind != JsonValueKind.Undefined &&
                Value.ValueKind != JsonValueKind.Undefined,

            CommandType.Get =>
                !string.IsNullOrEmpty(Key) &&
                Value.ValueKind == JsonValueKind.Undefined &&
                Expected.ValueKind == JsonValueKind.Undefined,

            CommandType.NoOp =>
                Key is null &&
                Value.ValueKind == JsonValueKind.Undefined &&
                Expected.ValueKind == JsonValueKind.Undefined,

            _ => false
        };
    }
}