using System.Text.Json;
using System.Text.Json.Serialization;

namespace Raft.Core;

public sealed record RaftCommand(
    CommandType Type,
    string? Key = null,

    [property: JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingDefault)]
    JsonElement Value = default,

    [property: JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingDefault)]
    JsonElement Expected = default,

    [property: JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    string? OwnerId = null,

    [property: JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingDefault)]
    double TtlSeconds = 0,

    [property: JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingDefault)]
    long LeaseVersion = 0
)
{
    public const double MaxLeaseTtlSeconds = 86400;

    [JsonIgnore]
    public bool IsLeaseClientCommand =>
        Type is CommandType.AcquireLease or CommandType.ReleaseLease;

    public bool IsValid()
    {
        var noJson = Value.ValueKind == JsonValueKind.Undefined &&
                     Expected.ValueKind == JsonValueKind.Undefined;
        var noLease = OwnerId is null && TtlSeconds == 0 && LeaseVersion == 0;
        var leaseIdentity = !string.IsNullOrEmpty(Key) && !string.IsNullOrEmpty(OwnerId);

        return Type switch
        {
            CommandType.Set =>
                noLease && Key is not null &&
                Value.ValueKind != JsonValueKind.Undefined &&
                Expected.ValueKind == JsonValueKind.Undefined,

            CommandType.Cas =>
                noLease && Key is not null &&
                Expected.ValueKind != JsonValueKind.Undefined &&
                Value.ValueKind != JsonValueKind.Undefined,

            CommandType.Get =>
                noLease && !string.IsNullOrEmpty(Key) && noJson,

            CommandType.NoOp =>
                noLease && Key is null && noJson,

            CommandType.AcquireLease =>
                noJson && leaseIdentity && LeaseVersion == 0 &&
                double.IsFinite(TtlSeconds) &&
                TtlSeconds > 0 && TtlSeconds <= MaxLeaseTtlSeconds,

            // Version 0 means the leader observed no matching active lease.
            CommandType.ReleaseLease =>
                noJson && leaseIdentity && TtlSeconds == 0 && LeaseVersion >= 0,

            // Expiration is internal; the leader specifies exactly which lease to retire.
            CommandType.ExpireLease =>
                noJson && leaseIdentity && TtlSeconds == 0 && LeaseVersion > 0,

            _ => false
        };
    }
}
