using Raft.Configuration;
using Raft.Dto;
using System.Diagnostics;

namespace Raft.Core;

public sealed class RaftNode
{
    private readonly Lock sync = new();
    private readonly List<LogEntry> log = new();
    private readonly string nodeId;
    private NodeRole role = NodeRole.Follower;
    private long currentTerm = 0;
    private long commitIndex = 0;
    private string? votedFor;
    private string? leaderId;
    private readonly HashSet<string> memberIds;
    private readonly RaftOptions options;
    private readonly Dictionary<string, long> nextIndex = new (StringComparer.Ordinal);
    private readonly Dictionary<string, long> matchIndex = new (StringComparer.Ordinal);
    private readonly StateMachine stateMachine = new();
    private readonly Dictionary<long, CommandResult> appliedResults = new();

    private readonly TimeProvider leaseClock;
    private readonly Dictionary<string, LeaseTimer> leaseTimers = new(StringComparer.Ordinal);
    private long leaderBarrierIndex;
    private long electedAt;
    private readonly Dictionary<string, long> lastContact = new(StringComparer.Ordinal);
    private readonly Dictionary<string, long> readAcks = new(StringComparer.Ordinal);
    private long readRound;
    private long confirmedRound;
    private TaskCompletionSource? readProgress;

    private void NotifyReaders()
    {
        readProgress?.TrySetResult();
        readProgress = null;
    }

    private void ConfirmReadRound(string peerId, long round)
    {
        if (round <= confirmedRound || round <= readAcks.GetValueOrDefault(peerId))
            return;

        readAcks[peerId] = round;
        // The leader counts itself. A later round confirms all earlier reads.
        var requiredPeers = memberIds.Count / 2;
        if (readAcks.Count < requiredPeers)
            return;

        var quorumRound = readAcks.Values.OrderDescending().ElementAt(requiredPeers - 1);
        if (quorumRound > confirmedRound)
        {
            confirmedRound = quorumRound;
            NotifyReaders();
        }
    }

    private bool HasRecentQuorum()
    {
        if (memberIds.Count == 1)
            return true;

        var now = leaseClock.GetTimestamp();
        var window = TimeSpan.FromMilliseconds(options.ElectionTimeoutMinMs);
        if (leaseClock.GetElapsedTime(electedAt, now) < window)
            return true;

        var active = 1;
        foreach (var timestamp in lastContact.Values)
            if (leaseClock.GetElapsedTime(timestamp, now) < window)
                active++;

        return active > memberIds.Count / 2;
    }

    private sealed class LeaseTimer(LeaseRecord lease, long startedAt, double durationSeconds)
    {
        public LeaseRecord Lease { get; } = lease;
        public long StartedAt { get; } = startedAt;
        public double DurationSeconds { get; } = durationSeconds;
        public bool ExpirationQueued { get; set; }
    }

    private bool LeaderReady =>
        role == NodeRole.Leader && leaderBarrierIndex > 0 && lastApplied >= leaderBarrierIndex;

    private static double SafeLeaseDuration(double seconds) => seconds * 1.001 + 0.001;

    private bool commitPending;
    private long lastApplied = 0;
    private long electionStartedAt;
    private int electionTimeoutMs;

    public RaftNode(RaftOptions options, TimeProvider? leaseClock = null)
    {
        this.options = options;
        this.leaseClock = leaseClock ?? TimeProvider.System;
        nodeId = options.NodeId;

        memberIds = options.Nodes.Keys.ToHashSet(
            StringComparer.Ordinal);

        ResetElectionTimer();
    }
    
    private void ApplyCommittedEntries()
    {
        while (lastApplied < commitIndex)
        {
            var index = lastApplied + 1;
            var entry = log[checked((int)(index - 1))];
            var result = stateMachine.Apply(entry.Command, index);

            appliedResults[index] = result;
            lastApplied = index;

            if (role == NodeRole.Leader && index == leaderBarrierIndex)
            {
                RebuildLeaseTimers();
                NotifyReaders();
            }
            else if (LeaderReady && entry.Command.Type is
                     (CommandType.AcquireLease or CommandType.ReleaseLease or CommandType.ExpireLease))
                RefreshLeaseTimer(entry.Command.Key!);
        }
    }
    
    private void AdvanceCommitIndex()
    {
        if (role != NodeRole.Leader)
            return;

        var majority = memberIds.Count / 2 + 1;

        var replicatedIndexes = matchIndex.Values
            .Append((long)log.Count)
            .OrderByDescending(index => index)
            .ToArray();

        var candidateIndex = replicatedIndexes[majority - 1];

        if (candidateIndex <= commitIndex)
            return;

        var entry = log[checked((int)(candidateIndex - 1))];

        if (entry.Term != currentTerm)
            return;

        commitIndex = candidateIndex;

        ApplyCommittedEntries();
    }
    
    public void ProcessPendingWork()
    {
        lock (sync)
        {
            if (role != NodeRole.Leader)
                return;

            if (!HasRecentQuorum())
            {
                // Step down in this term, preserving the vote already cast.
                role = NodeRole.Follower;
                leaderId = null;
                ClearReplicationState();
                ResetElectionTimer();
                return;
            }

            if (commitPending)
            {
                commitPending = false;
                AdvanceCommitIndex();
            }

            if (LeaderReady)
                QueueExpiredLeases();
        }
    }

    private void RebuildLeaseTimers()
    {
        leaseTimers.Clear();
        var now = leaseClock.GetTimestamp();
        foreach (var (key, lease) in stateMachine.Leases.Active)
            leaseTimers[key] = new LeaseTimer(lease, now, SafeLeaseDuration(lease.RecoveryTtlSeconds));
    }

    private void RefreshLeaseTimer(string key)
    {
        var lease = stateMachine.Leases.Get(key);
        if (lease is null)
        {
            leaseTimers.Remove(key);
            return;
        }

        var now = leaseClock.GetTimestamp();
        var duration = SafeLeaseDuration(lease.TtlSeconds);
        if (leaseTimers.TryGetValue(key, out var old))
        {
            if (old.Lease.Version == lease.Version)
                return;

            if (old.Lease.OwnerId == lease.OwnerId)
                duration = Math.Max(duration,
                    old.DurationSeconds - leaseClock.GetElapsedTime(old.StartedAt, now).TotalSeconds);
        }

        leaseTimers[key] = new LeaseTimer(lease, now, duration);
    }

    private void QueueExpiredLeases()
    {
        var now = leaseClock.GetTimestamp();
        foreach (var (key, timer) in leaseTimers)
            QueueExpirationIfDue(key, timer, now);
    }

    private void QueueExpirationIfDue(string key, LeaseTimer timer, long now)
    {
        if (timer.ExpirationQueued ||
            leaseClock.GetElapsedTime(timer.StartedAt, now).TotalSeconds < timer.DurationSeconds)
            return;

        AppendLeaderEntry(new RaftCommand(CommandType.ExpireLease, key,
            OwnerId: timer.Lease.OwnerId, LeaseVersion: timer.Lease.Version));
        timer.ExpirationQueued = true;
    }

    private (long Index, long Term) AppendLeaderEntry(RaftCommand command)
    {
        log.Add(new LogEntry(currentTerm, command));

        if (memberIds.Count == 1)
            commitPending = true;

        return (log.Count, currentTerm);
    }

    private void ResetElectionTimer()
    {
        electionStartedAt = Stopwatch.GetTimestamp();

        electionTimeoutMs = Random.Shared.Next(
            options.ElectionTimeoutMinMs,
            options.ElectionTimeoutMaxMs
        );
    }
    
    private void MoveToHigherTerm(long term)
    {
        currentTerm = term;
        votedFor = null;
        role = NodeRole.Follower;
        leaderId = null;

        ClearReplicationState();
        ResetElectionTimer();
    }
    
    private void ClearReplicationState()
    {
        lastContact.Clear();
        readAcks.Clear();
        readRound = confirmedRound = 0;
        NotifyReaders();
        nextIndex.Clear();
        matchIndex.Clear();
        commitPending = false;
        leaderBarrierIndex = 0;
        leaseTimers.Clear();
    }
    
    public CommandResult? TryGetAppliedResult(long index, long term)
    {
        lock (sync)
        {
            if (index <= 0 || index > lastApplied || index > log.Count)
                return null;

            if (log[checked((int)(index - 1))].Term != term)
                return null;

            return appliedResults.GetValueOrDefault(index);
        }
    }
    
    public (bool Exists, CommandResult? Result) GetEntryResult(long index, long term)
    {
        lock (sync)
        {
            if (index <= 0 || index > log.Count)
                return (false, null);

            var entry = log[checked((int)(index - 1))];
            if (entry.Term != term)
                return (false, null);

            if (index > lastApplied)
                return (true, null);

            return (
                true,
                appliedResults.GetValueOrDefault(index)
            );
        }
    }
    
    public long GetCommitIndex()
    {
        lock (sync)
        {
            return commitIndex;
        }
    }
    
    public (long lastLogIndex, long lastLogTerm) GetLastLogInfo()
    {
        lock (sync)
        {
            if (log.Count == 0)
                return (0, 0);

            return (log.Count, log[^1].Term);
        }
    }
    
    public (long nextIndex, long matchIndex)? GetPeerReplicationState(string peerId)
    {
        lock (sync)
        {
            if (role != NodeRole.Leader)
                return null;

            if (!nextIndex.TryGetValue(peerId, out var next))
                return null;

            if (!matchIndex.TryGetValue(peerId, out var matched))
                return null;

            return (next, matched);
        }
    }

    public long? TryStartElection()
    {
        lock (sync)
        {
            if (role == NodeRole.Leader)
                return null;
            
            var elapsed = Stopwatch.GetElapsedTime(electionStartedAt);
            if (elapsed.TotalMilliseconds < electionTimeoutMs)
                return null;
            
            var nextTerm = checked(currentTerm + 1);

            currentTerm = nextTerm;
            votedFor = nodeId;
            leaderId = null;
            role = NodeRole.Candidate;
            
            ClearReplicationState();
            ResetElectionTimer();

            return currentTerm;
        }
    }
    
    public long? GetLeaderTerm()
    {
        lock (sync)
        {
            return role == NodeRole.Leader
                ? currentTerm
                : null;
        }
    }
    
    public void ObserveHigherTerm(long term)
    {
        lock (sync)
        {
            if (term > currentTerm)
                MoveToHigherTerm(term);
        }
    }
    
    public bool TryBecomeLeader(long electionTerm, int votes)
    {
        lock (sync)
        {
            if (role != NodeRole.Candidate ||
                currentTerm != electionTerm)
                return false;

            var majority = memberIds.Count / 2 + 1;
            if (votes < majority)
                return false;

            role = NodeRole.Leader;
            electedAt = leaseClock.GetTimestamp();
            leaderId = nodeId;

            var firstUnsentIndex = (long)log.Count + 1;
            leaderBarrierIndex = firstUnsentIndex;
            foreach (var peerId in memberIds.Where(peerId => peerId != nodeId))
            {
                nextIndex[peerId] = firstUnsentIndex;
                matchIndex[peerId] = 0;
            }
            
            log.Add(new LogEntry(
                currentTerm,
                new RaftCommand(CommandType.NoOp)
            ));

            if (memberIds.Count == 1)
                commitPending = true;

            return true;
        }
    }

    public RaftStatus GetStatus()
    {
        lock (sync)
        {
            return new RaftStatus(
                nodeId,
                role.ToString(),
                currentTerm,
                votedFor,
                leaderId
            );
        }
    }

    public VoteResponse HandleRequestVote(VoteRequest request)
    {
        lock (sync)
        {
            if (string.IsNullOrWhiteSpace(request.CandidateId) ||
                !memberIds.Contains(request.CandidateId))
                return new VoteResponse(currentTerm, false);
            
            if (request.Term < currentTerm)
                return new VoteResponse(currentTerm, false);
            
            if (request.Term > currentTerm)
                MoveToHigherTerm(request.Term);

            if (request.LastLogIndex < 0 ||
                request.LastLogTerm < 0)
                return new VoteResponse(currentTerm, false);
            
            var localLastLogIndex = log.Count;
            var localLastLogTerm = log.Count == 0
                ? 0
                : log[^1].Term;

            var candidateUpToDate =
                request.LastLogTerm > localLastLogTerm ||
                (request.LastLogTerm == localLastLogTerm &&
                 request.LastLogIndex >= localLastLogIndex);

            if (!candidateUpToDate)
                return new VoteResponse(currentTerm, false);

            if (votedFor is not null && votedFor != request.CandidateId)
                return new VoteResponse(currentTerm, false);

            if (votedFor is null)
                votedFor = request.CandidateId;

            ResetElectionTimer();

            return new VoteResponse(currentTerm, true);
        }
    }
    
    public AppendEntriesRequest? PrepareAppendEntries(string peerId)
    {
        lock (sync)
        {
            if (role != NodeRole.Leader)
                return null;

            if (!nextIndex.TryGetValue(peerId, out var next))
                return null;

            var lastLogIndex = log.Count;
            if (next < 1 || next > lastLogIndex + 1)
                throw new InvalidOperationException(
                    $"Invalid nextIndex for peer {peerId}: {next}");

            var prevLogIndex = next - 1;
            var prevLogTerm = prevLogIndex == 0
                ? 0
                : log[checked((int)prevLogIndex - 1)].Term;
            
            var startPosition = checked((int)(next - 1));
            var entries = log
                .Skip(startPosition)
                .Take(options.MaxEntriesPerAppend)
                .ToArray();

            return new AppendEntriesRequest(
                currentTerm,
                nodeId,
                prevLogIndex,
                prevLogTerm,
                entries,
                commitIndex
            ) { ReadRound = readRound };
        }
    }
    
    public bool HasPendingReplication(string peerId, long term)
    {
        lock (sync)
        {
            return role == NodeRole.Leader && currentTerm == term &&
                   nextIndex.TryGetValue(peerId, out var next) &&
                   (next <= log.Count ||
                    (confirmedRound < readRound && readAcks.GetValueOrDefault(peerId) < readRound));
        }
    }

    public void MarkPeerUnavailable(string peerId, AppendEntriesRequest request)
    {
        lock (sync)
        {
            if (role == NodeRole.Leader && currentTerm == request.Term &&
                request.LeaderId == nodeId &&
                nextIndex.TryGetValue(peerId, out var next) &&
                next == request.PrevLogIndex + 1)
            {
                matchIndex[peerId] = 0;
            }
        }
    }

    public bool HandleAppendEntriesResult(
        string peerId,
        AppendEntriesRequest request,
        AppendEntriesResponse response)
    {
        lock (sync)
        {
            if (response.Term > currentTerm)
            {
                MoveToHigherTerm(response.Term);
                return false;
            }

            if (role != NodeRole.Leader ||
                request.Term != currentTerm ||
                response.Term != currentTerm ||
                request.LeaderId != nodeId ||
                !nextIndex.TryGetValue(peerId, out var next) ||
                next != request.PrevLogIndex + 1)
            {
                return false;
            }

            lastContact[peerId] = leaseClock.GetTimestamp();
            if (response.Success)
            {
                var replicatedThrough = checked(
                    request.PrevLogIndex + request.Entries.Count);
                if (replicatedThrough > log.Count)
                    return false;

                if (matchIndex[peerId] != replicatedThrough)
                {
                    matchIndex[peerId] = replicatedThrough;
                    commitPending = true;
                }

                nextIndex[peerId] = replicatedThrough + 1;
                ConfirmReadRound(peerId, request.ReadRound);
                return true;
            }

            matchIndex[peerId] = 0;

            var fallback = Math.Max(1L, next - 1);
            var proposed = response.ConflictIndex ?? fallback;

            if (response.ConflictTerm is long conflictTerm)
            {
                var lastPosition = log.FindLastIndex(
                    entry => entry.Term == conflictTerm);

                if (lastPosition >= 0)
                {
                    var afterTerm = (long)lastPosition + 2;
                    if (afterTerm < next)
                        proposed = afterTerm;
                }
            }

            var newNext = Math.Clamp(proposed, 1L, fallback);
            nextIndex[peerId] = newNext;
            return newNext < next;
        }
    }

    public AppendEntriesResponse HandleAppendEntries(AppendEntriesRequest request)
    {
        lock (sync)
        {
            if (string.IsNullOrWhiteSpace(request.LeaderId) ||
                !memberIds.Contains(request.LeaderId) ||
                request.LeaderId == nodeId)
            {
                return new AppendEntriesResponse(currentTerm, false);
            }

            if (request.Term < currentTerm)
                return new AppendEntriesResponse(currentTerm, false);

            if (request.Term > currentTerm)
                MoveToHigherTerm(request.Term);

            if (request.PrevLogIndex < 0 ||
                request.PrevLogTerm < 0 ||
                request.PrevLogTerm > request.Term ||
                request.Entries is null ||
                request.LeaderCommit < 0 ||
                (request.PrevLogIndex == 0 &&
                 request.PrevLogTerm != 0))
            {
                return new AppendEntriesResponse(currentTerm, false);
            }

            var previousTerm = request.PrevLogTerm;
            foreach (var entry in request.Entries)
            {
                if (entry is null ||
                    entry.Term <= 0 ||
                    entry.Term > request.Term ||
                    entry.Term < previousTerm ||
                    entry.Command is null ||
                    !entry.Command.IsValid())
                {
                    return new AppendEntriesResponse(currentTerm, false);
                }

                previousTerm = entry.Term;
            }

            ClearReplicationState();
            role = NodeRole.Follower;
            leaderId = request.LeaderId;
            ResetElectionTimer();

            if (request.PrevLogIndex > log.Count)
                return new AppendEntriesResponse(
                    currentTerm, false, ConflictIndex: (long)log.Count + 1);

            if (request.PrevLogIndex > 0)
            {
                var prevPosition = checked((int)request.PrevLogIndex - 1);
                if (log[prevPosition].Term != request.PrevLogTerm)
                {
                    var conflictTerm = log[prevPosition].Term;
                    while (prevPosition > 0 &&
                           log[prevPosition - 1].Term == conflictTerm)
                    {
                        prevPosition--;
                    }

                    return new AppendEntriesResponse(
                        currentTerm, false,
                        ConflictTerm: conflictTerm,
                        ConflictIndex: (long)prevPosition + 1);
                }
            }

            
            var logPosition = checked((int)request.PrevLogIndex);
            var incomingPosition = 0;
            while (incomingPosition < request.Entries.Count &&
                   logPosition < log.Count &&
                   log[logPosition].Term ==
                   request.Entries[incomingPosition].Term)
            {
                logPosition++;
                incomingPosition++;
            }
            
            if (incomingPosition < request.Entries.Count)
            {
                if (logPosition < log.Count)
                {
                    if (logPosition < commitIndex)
                        return new AppendEntriesResponse(currentTerm, false);

                    log.RemoveRange(logPosition, log.Count - logPosition);
                }

                for (var i = incomingPosition; i < request.Entries.Count; i++)
                    log.Add(request.Entries[i]);
            }

            var matchedThrough = checked(request.PrevLogIndex + request.Entries.Count);
            if (request.LeaderCommit > commitIndex)
            {
                var newCommitIndex = Math.Min(request.LeaderCommit, matchedThrough);
                if (newCommitIndex > commitIndex)
                    commitIndex = newCommitIndex;
            }
            
            ApplyCommittedEntries();

            return new AppendEntriesResponse(currentTerm, true);
        }
    }
    
    public (long Index, long Term)? TryAppendClientEntry(RaftCommand command)
    {
        return TryAppendClientEntry(command, out _);
    }

    public (long Index, long Term)? TryAppendClientEntry(RaftCommand command, out string? knownLeaderId)
    {
        return TryAppendClientEntry(command, out knownLeaderId, out _);
    }

    public (long Index, long Term)? TryAppendClientEntry(
        RaftCommand command, out string? knownLeaderId, out bool leaderNotReady)
    {
        lock (sync)
        {
            knownLeaderId = leaderId;
            leaderNotReady = false;
            if (role != NodeRole.Leader)
                return null;

            if (!command.IsValid() ||
                command.Type is CommandType.NoOp or CommandType.ExpireLease ||
                (command.Type == CommandType.ReleaseLease && command.LeaseVersion != 0))
                throw new ArgumentException("Invalid client command");

            if (command.IsLeaseClientCommand)
            {
                if (!LeaderReady)
                {
                    leaderNotReady = true;
                    return null;
                }

                if (leaseTimers.TryGetValue(command.Key!, out var timer))
                    QueueExpirationIfDue(command.Key!, timer, leaseClock.GetTimestamp());

                if (command.Type == CommandType.ReleaseLease)
                {
                    var current = stateMachine.Leases.Get(command.Key!);
                    command = command with
                    {
                        LeaseVersion = current?.OwnerId == command.OwnerId ? current!.Version : 0
                    };
                }
            }

            return AppendLeaderEntry(command);
        }
    }

    public object GetLeaseSnapshot()
    {
        lock (sync)
        {
            return new
            {
                NodeId = nodeId,
                Role = role.ToString(),
                CurrentTerm = currentTerm,
                LeaseReady = LeaderReady,
                LastApplied = lastApplied,
                ActiveLeases = stateMachine.Leases.Active
                    .OrderBy(pair => pair.Key, StringComparer.Ordinal)
                    .Select(pair => new { Key = pair.Key, Lease = pair.Value })
                    .ToArray(),
                RetiredCount = stateMachine.Leases.RetiredCount
            };
        }
    }
    
    public object GetLogSnapshot()
    {
        lock (sync)
        {
            return new
            {
                NodeId = nodeId,
                Role = role.ToString(),
                CurrentTerm = currentTerm,
                LeaderId = leaderId,
                CommitIndex = commitIndex,
                LastApplied = lastApplied,
                NextIndex = new Dictionary<string, long>(nextIndex),
                MatchIndex = new Dictionary<string, long>(matchIndex),

                Entries = log.Select((entry, i) => new
                {
                    Index = i + 1,
                    entry.Term,
                    entry.Command,
                    Committed = i + 1 <= commitIndex
                }).ToArray()
            };
        }
    }
    
    public bool IsEntryCommitted(long index, long term)
    {
        lock (sync)
        {
            return index > 0 &&
                   index <= commitIndex &&
                   index <= log.Count &&
                   log[checked((int)(index - 1))].Term == term;
        }
    }
    
    public HashtablePostOutput[] GetUserLog()
    {
        lock (sync)
        {
            return log
                .Where(entry =>
                    entry.Command.Type == CommandType.Set)
                .Select(entry =>
                    new HashtablePostOutput(
                        entry.Command.Key!,
                        entry.Command.Value
                    ))
                .ToArray();
        }
    }
    
    public async Task<(CommandResult? Result, string? LeaderId)> ReadOnLeaderAsync(
        string key, CancellationToken cancellationToken)
    {
        long? term = null;
        long round = 0;
        long readIndex = 0;
        while (true)
        {
            cancellationToken.ThrowIfCancellationRequested();
            Task progress;
            lock (sync)
            {
                if (role != NodeRole.Leader || (term.HasValue && currentTerm != term))
                    return (null, leaderId);

                term = currentTerm;
                // First commit this term's NoOp. Only probes prepared after admission
                // may confirm leadership at the captured commit index.
                if (round == 0 && LeaderReady)
                {
                    readIndex = commitIndex;
                    round = ++readRound;
                }

                if (round != 0 && lastApplied >= readIndex &&
                    (memberIds.Count == 1 || confirmedRound >= round))
                    return (stateMachine.Read(key), nodeId);

                readProgress ??= new(TaskCreationOptions.RunContinuationsAsynchronously);
                progress = readProgress.Task;
            }

            await progress.WaitAsync(cancellationToken);
        }
    }
}
