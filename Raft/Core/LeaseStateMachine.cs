namespace Raft.Core;

// Version is the one-based index of the last successful acquisition/renewal.
// RecoveryTtlSeconds preserves an upper bound for earlier grants with longer TTLs.
public sealed record LeaseRecord(
    string OwnerId, double TtlSeconds, double RecoveryTtlSeconds, long Version);

// Deterministic replicated state. No clocks and no local expiration here.
// All calls are serialized by RaftNode's lock while applying committed entries.
internal sealed class LeaseStateMachine
{
    private readonly Dictionary<string, LeaseRecord> active = new(StringComparer.Ordinal);
    private readonly HashSet<(string Key, string OwnerId)> retired = new();

    public IEnumerable<KeyValuePair<string, LeaseRecord>> Active => active;
    public int RetiredCount => retired.Count;

    public LeaseRecord? Get(string key) => active.GetValueOrDefault(key);

    public CommandResult Acquire(RaftCommand command, long index)
    {
        if (index <= 0)
            throw new ArgumentOutOfRangeException(nameof(index));

        var key = command.Key!;
        var owner = command.OwnerId!;
        if (retired.Contains((key, owner)))
            return new CommandResult(false, null, "owner_retired");

        var previous = Get(key);
        if (previous is not null && previous.OwnerId != owner)
            return new CommandResult(false, null, "lease_held");

        var recoveryTtl = Math.Max(command.TtlSeconds, previous?.RecoveryTtlSeconds ?? 0);
        active[key] = new LeaseRecord(owner, command.TtlSeconds, recoveryTtl, index);
        return new CommandResult(true, null);
    }

    public CommandResult Release(RaftCommand command)
    {
        var key = command.Key!;
        var current = Get(key);
        if (current is null || current.OwnerId != command.OwnerId)
            return new CommandResult(false, null, "owner_retired");

        if (current.Version != command.LeaseVersion)
            return new CommandResult(false, null, "lease_changed");

        Retire(key, current);
        return new CommandResult(true, null);
    }

    public CommandResult Expire(RaftCommand command)
    {
        var key = command.Key!;
        var current = Get(key);

        // A renewal or a new owner may have changed the version since scheduling.
        // In that case the old expiration is a harmless no-op.
        if (current is not null && current.OwnerId == command.OwnerId &&
            current.Version == command.LeaseVersion)
            Retire(key, current);

        return new CommandResult(true, null);
    }

    private void Retire(string key, LeaseRecord lease)
    {
        active.Remove(key);
        retired.Add((key, lease.OwnerId));
    }
}
