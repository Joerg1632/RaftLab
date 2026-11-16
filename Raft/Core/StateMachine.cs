namespace Raft.Core;

public sealed record CommandResult(
    bool Success,
    string? Value,
    string? Error = null
);

public sealed class StateMachine
{
    private readonly Dictionary<string, string> state = new();

    public CommandResult Apply(string command)
    {
        if (command.StartsWith("SET ", StringComparison.OrdinalIgnoreCase))
        {
            var parts = command[4..].Split('=', 2);

            if (parts.Length != 2 || string.IsNullOrWhiteSpace(parts[0]))
                return new CommandResult(false, null, "Invalid SET command");

            state[parts[0].Trim()] = parts[1];
            return new CommandResult(true, parts[1]);
        }

        if (command.StartsWith("GET ", StringComparison.OrdinalIgnoreCase))
        {
            var key = command[4..].Trim();

            return state.TryGetValue(key, out var value)
                ? new CommandResult(true, value)
                : new CommandResult(false, null, "Key not found");
        }

        return new CommandResult(false, null, "Unknown command");
    }
}