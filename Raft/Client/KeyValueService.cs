using System.Diagnostics;
using Raft.Core;

namespace Raft.Client;

public sealed class KeyValueService
{
    private readonly RaftNode node;

    public KeyValueService(RaftNode node)
    {
        this.node = node;
    }

    public async Task<CommandResult> ExecuteAsync(
        RaftCommand command,
        CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();

        var result = node.TryAppendClientEntry(command);
        if (result is null)
        {
            throw new NotLeaderException(
                node.GetStatus().LeaderId
            );
        }

        var (index, term) = result.Value;
        var startedAt = Stopwatch.GetTimestamp();
        var timeout = TimeSpan.FromSeconds(3);
        while (Stopwatch.GetElapsedTime(startedAt) < timeout)
        {
            var appliedResult =
                node.TryGetAppliedResult(index, term);

            if (appliedResult is not null)
                return appliedResult;

            await Task.Delay(50, cancellationToken);
        }

        throw new TimeoutException(
            "Command result is not available yet"
        );
    }
}