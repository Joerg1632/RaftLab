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

    public CommandResult Apply(RaftCommand command)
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
            CommandType.Get => ApplyGet(command),
            CommandType.NoOp => new CommandResult(true, null),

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