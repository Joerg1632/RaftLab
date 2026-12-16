using System.Diagnostics;
using Raft.Core;
using Raft.Configuration;

namespace Raft.Client;

public sealed class KeyValueService
{
    private readonly RaftNode node;

    private readonly RaftOptions options;

    public KeyValueService(RaftNode node, RaftOptions options)
    {
        this.node = node;
        this.options = options;
    }

    public async Task<(long Index, CommandResult Result)>
        ExecuteAsync(
            RaftCommand command,
            CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();

        var appended = node.TryAppendClientEntry(
            command,
            out var knownLeaderId,
            out var leaderNotReady
        );

        if (appended is null)
        {
            if (leaderNotReady)
                throw new LeaderNotReadyException();

            throw new NotLeaderException(knownLeaderId);
        }

        var (index, term) = appended.Value;

        var startedAt = Stopwatch.GetTimestamp();
        var timeout = TimeSpan.FromMilliseconds(options.ApplyTimeoutMs);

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

            await Task.Delay(options.ResultPollIntervalMs, cancellationToken);
        }
    }
}