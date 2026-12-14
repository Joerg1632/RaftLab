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

    private long lastApplied = 0;
    private long electionStartedAt;
    private int electionTimeoutMs;

    public RaftNode(RaftOptions options)
    {
        this.options = options;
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
            var result = stateMachine.Apply(entry.Command);

            appliedResults[index] = result;
            lastApplied = index;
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
        nextIndex.Clear();
        matchIndex.Clear();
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
            leaderId = nodeId;

            var firstUnsentIndex = (long)log.Count + 1;
            foreach (var peerId in memberIds.Where(peerId => peerId != nodeId))
            {
                nextIndex[peerId] = firstUnsentIndex;
                matchIndex[peerId] = 0;
            }
            
            log.Add(new LogEntry(
                currentTerm,
                new RaftCommand(CommandType.NoOp)
            ));

            AdvanceCommitIndex();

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
            );
        }
    }
    
    public void HandleAppendEntriesResult(
        string peerId,
        AppendEntriesRequest request,
        AppendEntriesResponse response)
    {
        lock (sync)
        {
            if (response.Term > currentTerm)
            {
                MoveToHigherTerm(response.Term);
                return;
            }
            
            if (role != NodeRole.Leader ||
                request.Term != currentTerm ||
                response.Term != currentTerm ||
                request.LeaderId != nodeId)
            {
                return;
            }

            if (!nextIndex.TryGetValue(peerId, out var value))
                return;

            if (response.Success)
            {
                var replicatedThrough = checked(
                    request.PrevLogIndex + request.Entries.Count
                );
                matchIndex[peerId] = Math.Max(matchIndex[peerId], replicatedThrough);
                nextIndex[peerId] = Math.Max(value,matchIndex[peerId] + 1);
                
                AdvanceCommitIndex();
                
                return;
            }
            
            if (nextIndex[peerId] != request.PrevLogIndex + 1)
                return;

            var newNextIndex = Math.Max(
                1L,
                nextIndex[peerId] - 1
            );

            matchIndex[peerId] = Math.Min(
                matchIndex[peerId],
                newNextIndex - 1
            );

            nextIndex[peerId] = newNextIndex;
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
                request.Entries is null ||
                request.LeaderCommit < 0 ||
                (request.PrevLogIndex == 0 &&
                 request.PrevLogTerm != 0))
            {
                return new AppendEntriesResponse(currentTerm, false);
            }

            foreach (var entry in request.Entries)
            {
                if (entry is null ||
                    entry.Term <= 0 ||
                    entry.Term > request.Term||
                    entry.Command is null ||
                    !entry.Command.IsValid())
                {
                    return new AppendEntriesResponse(currentTerm, false);
                }
            }

            ClearReplicationState();
            role = NodeRole.Follower;
            leaderId = request.LeaderId;
            ResetElectionTimer();

            if (request.PrevLogIndex > log.Count)
                return new AppendEntriesResponse(currentTerm, false);

            if (request.PrevLogIndex > 0)
            {
                var prevPosition = checked((int)request.PrevLogIndex - 1);
                if (log[prevPosition].Term != request.PrevLogTerm)
                    return new AppendEntriesResponse(currentTerm, false);
            }

            var updatedLog = new List<LogEntry>(log);
            
            var logPosition = checked((int)request.PrevLogIndex);
            var incomingPosition = 0;
            while (incomingPosition < request.Entries.Count &&
                   logPosition < updatedLog.Count &&
                   updatedLog[logPosition].Term ==
                   request.Entries[incomingPosition].Term)
            {
                logPosition++;
                incomingPosition++;
            }
            
            if (incomingPosition < request.Entries.Count)
            {
                if (logPosition < updatedLog.Count)
                {
                    if (logPosition < commitIndex)
                        return new AppendEntriesResponse(currentTerm, false);

                    updatedLog.RemoveRange(logPosition,updatedLog.Count - logPosition);
                }

                for (var i = incomingPosition; i < request.Entries.Count; i++)
                    updatedLog.Add(request.Entries[i]);

                log.Clear();
                log.AddRange(updatedLog);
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
        lock (sync)
        {
            knownLeaderId = leaderId;
            if (role != NodeRole.Leader)
                return null;

            if (!command.IsValid() ||
                command.Type == CommandType.NoOp)
            {
                throw new ArgumentException(
                    "Invalid client command"
                );
            }

            var entry = new LogEntry(currentTerm, command);
            log.Add(entry);

            AdvanceCommitIndex();

            return (log.Count, currentTerm);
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
    
    public CommandResult? TryReadOnLeader(
        string key,
        out string? knownLeaderId)
    {
        lock (sync)
        {
            knownLeaderId = leaderId;

            if (role != NodeRole.Leader)
                return null;

            return stateMachine.Read(key);
        }
    }
}