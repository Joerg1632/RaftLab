using System.Diagnostics;
using System.Net.Http.Json;
using System.Text.Json;
using Raft.Configuration;
using Raft.Dto;

namespace Raft.Core;

public sealed class RaftHeartbeatWorker : BackgroundService
{
    private readonly RaftNode node;
    private readonly RaftOptions options;
    private readonly HttpClient httpClient;
    private readonly ILogger<RaftHeartbeatWorker> logger;

    public RaftHeartbeatWorker(
        RaftNode node,
        RaftOptions options,
        IHttpClientFactory httpClientFactory,
        ILogger<RaftHeartbeatWorker> logger)
    {
        this.node = node;
        this.options = options;
        this.logger = logger;
        httpClient = httpClientFactory.CreateClient("raft");
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        // One independent loop per peer. WhenAll joins their lifetimes,
        // not individual rounds of replication.
        var tasks = options.Nodes
            .Where(peer => peer.Key != options.NodeId)
            .Select(peer => RunPeerAsync(peer.Key, peer.Value, stoppingToken))
            .ToArray();

        try
        {
            await Task.WhenAll(tasks);
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
        }
    }

    private async Task RunPeerAsync(
        string peerId, string address, CancellationToken cancellationToken)
    {
        var tick = TimeSpan.FromMilliseconds(options.WorkerTickMs);
        var heartbeat = TimeSpan.FromMilliseconds(options.HeartbeatIntervalMs);
        long? lastSentTerm = null;
        long lastSentAt = 0;
        bool canSendPending = false;

        while (!cancellationToken.IsCancellationRequested)
        {
            var term = node.GetLeaderTerm();
            if (term is null)
            {
                lastSentTerm = null;
                canSendPending = false;
                await Task.Delay(tick, cancellationToken);
                continue;
            }

            // Send a heartbeat when idle. Healthy peers can receive queued
            // writes on the next tick without waiting a full heartbeat.
            if (lastSentTerm == term &&
                Stopwatch.GetElapsedTime(lastSentAt) < heartbeat &&
                !(canSendPending && node.HasPendingReplication(peerId, term.Value)))
            {
                await Task.Delay(tick, cancellationToken);
                continue;
            }

            var request = node.PrepareAppendEntries(peerId);
            if (request is null)
            {
                await Task.Delay(tick, cancellationToken);
                continue;
            }

            lastSentTerm = request.Term;
            lastSentAt = Stopwatch.GetTimestamp();

            // Exactly one outstanding RPC for this peer. A different peer
            // can make progress while this request is waiting for the network.
            canSendPending = await ReplicateToPeerAsync(
                peerId, address, request, cancellationToken);

            // If we made progress and there is a backlog, send the next batch
            // immediately. On transport errors/no progress, pace retries.
            if (!canSendPending ||
                !node.HasPendingReplication(peerId, request.Term))
            {
                await Task.Delay(tick, cancellationToken);
            }
        }
    }

    private async Task<bool> ReplicateToPeerAsync(
        string peerId, string address, AppendEntriesRequest request,
        CancellationToken cancellationToken)
    {
        if (request.Entries.Count > 0)
        {
            logger.LogDebug(
                "SEND AppendEntries to {PeerId}: Term={Term}, PrevLogIndex={Prev}, " +
                "Entries={Count}, FirstIndex={First}, LastIndex={Last}, LeaderCommit={Commit}",
                peerId, request.Term, request.PrevLogIndex, request.Entries.Count,
                request.PrevLogIndex + 1,
                request.PrevLogIndex + request.Entries.Count, request.LeaderCommit);
        }

        try
        {
            var url = $"{address.TrimEnd('/')}/raft/append-entries";
            using var response = await httpClient.PostAsJsonAsync(
                url, request, cancellationToken);

            response.EnsureSuccessStatusCode();

            var result = await response.Content.ReadFromJsonAsync<AppendEntriesResponse>(
                cancellationToken: cancellationToken);

            if (result is null)
            {
                logger.LogWarning("Empty AppendEntries response from {PeerId}", peerId);
                node.MarkPeerUnavailable(peerId, request);
                return false;
            }

            var progress = node.HandleAppendEntriesResult(peerId, request, result);
            if (!result.Success || request.Entries.Count > 0)
            {
                var state = node.GetPeerReplicationState(peerId);
                logger.LogDebug(
                    "RESPONSE from {PeerId}: Success={Success}, Term={Term}, " +
                    "ConflictTerm={ConflictTerm}, ConflictIndex={ConflictIndex}, " +
                    "NextIndex={Next}, MatchIndex={Match}, CommitIndex={Commit}",
                    peerId, result.Success, result.Term,
                    result.ConflictTerm, result.ConflictIndex,
                    state?.nextIndex, state?.matchIndex, node.GetCommitIndex());
            }

            return progress;
        }
        catch (HttpRequestException ex)
        {
            logger.LogDebug("Replication to {PeerId} failed: {Message}", peerId, ex.Message);
        }
        catch (JsonException ex)
        {
            logger.LogWarning("Invalid response from {PeerId}: {Message}", peerId, ex.Message);
        }
        catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
        {
            logger.LogDebug("Replication to {PeerId} timed out", peerId);
        }

        node.MarkPeerUnavailable(peerId, request);
        return false;
    }
}
