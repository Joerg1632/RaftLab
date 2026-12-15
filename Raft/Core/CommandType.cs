using System.Text.Json.Serialization;

namespace Raft.Core;

[JsonConverter(typeof(JsonStringEnumConverter<CommandType>))]
public enum CommandType
{
    Unknown,
    Set,
    Get,
    NoOp,
    Cas,
    AcquireLease,
    ReleaseLease,
    ExpireLease
}