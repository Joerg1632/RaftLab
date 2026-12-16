using System.Text.Json;

namespace Raft.Core;

public sealed record CommandResult(
    bool Success,
    JsonElement? Value,
    string? Error = null
);

public sealed class StateMachine
{
    private readonly Dictionary<string, JsonElement> state = new(
        StringComparer.Ordinal
    );

    private readonly LeaseStateMachine leases = new();

    internal LeaseStateMachine Leases => leases;

    public CommandResult Apply(RaftCommand command, long index = 0)
    {
        if (!command.IsValid())
        {
            return new CommandResult(
                false,
                null,
                "Invalid command"
            );
        }

        return command.Type switch
        {
            CommandType.Set => ApplySet(command),
            CommandType.Cas => ApplyCas(command),
            CommandType.Get => ApplyGet(command),
            CommandType.NoOp => new CommandResult(true, null),
            CommandType.AcquireLease => leases.Acquire(command, index),
            CommandType.ReleaseLease => leases.Release(command),
            CommandType.ExpireLease => leases.Expire(command),

            _ => new CommandResult(
                false,
                null,
                "Unknown command"
            )
        };
    }

    private CommandResult ApplySet(RaftCommand command)
    {
        var value = command.Value.Clone();
        state[command.Key!] = value;

        return new CommandResult(true, value);
    }
    
    // Called only during ordered application under RaftNode's lock.
    // Failed comparisons are applied log entries too; they do not mutate KV.
    private CommandResult ApplyCas(RaftCommand command)
    {
        if (!state.TryGetValue(command.Key!, out var current))
            return new CommandResult(false, null, "not_found");

        if (!JsonElement.DeepEquals(current, command.Expected))
            return new CommandResult(false, null, "mismatch");

        return ApplySet(command);
    }

    private CommandResult ApplyGet(RaftCommand command)
    {
        return Read(command.Key!);
    }
    
    public CommandResult Read(string key)
    {
        if (state.TryGetValue(key, out var value))
            return new CommandResult(true, value);

        return new CommandResult(
            false,
            null,
            "Key not found"
        );
    }
}