using System.Text.Json;
using System.Text.Json.Serialization;

namespace Raft.Core;

public sealed record RaftCommand(
    CommandType Type,
    string? Key = null,

    [property: JsonIgnore(
        Condition = JsonIgnoreCondition.WhenWritingDefault)]
    JsonElement Value = default
)
{
    public bool IsValid()
    {
        return Type switch
        {
            CommandType.Set =>
                !string.IsNullOrEmpty(Key) &&
                Value.ValueKind is
                    JsonValueKind.String or
                    JsonValueKind.Number or
                    JsonValueKind.Array or
                    JsonValueKind.Object or
                    JsonValueKind.Null,

            CommandType.Get =>
                !string.IsNullOrEmpty(Key) &&
                Value.ValueKind == JsonValueKind.Undefined,

            CommandType.NoOp =>
                Key is null &&
                Value.ValueKind == JsonValueKind.Undefined,

            _ => false
        };
    }
}