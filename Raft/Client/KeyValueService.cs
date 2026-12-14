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

    public async Task<(long Index, CommandResult Result)>
        ExecuteAsync(
            RaftCommand command,
            CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();

        var appended = node.TryAppendClientEntry(
            command,
            out var knownLeaderId
        );

        if (appended is null)
            throw new NotLeaderException(knownLeaderId);

        var (index, term) = appended.Value;

        var startedAt = Stopwatch.GetTimestamp();
        var timeout = TimeSpan.FromSeconds(3);

        while (true)
        {
            cancellationToken.ThrowIfCancellationRequested();

            var (exists, result) =
                node.GetEntryResult(index, term);

            if (!exists)
                throw new EntryLostException();

            if (result is not null)
                return (index, result);

            if (Stopwatch.GetElapsedTime(startedAt) >= timeout)
                throw new TimeoutException("apply_timeout");

            await Task.Delay(50, cancellationToken);
        }
    }
}