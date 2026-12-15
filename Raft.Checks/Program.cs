using System.Text.Json;
using Raft.Configuration;
using Raft.Core;
using Raft.Dto;

// Dependency-free deterministic core checks; no HTTP server or NuGet test runner.
static void Check(bool condition, string message)
{
    if (!condition)
        throw new InvalidOperationException(message);
}

static RaftNode Node(string id, int batch = 2, bool single = false)
{
    var nodes = new Dictionary<string, string>
    {
        ["node1"] = "http://localhost:5001",
        ["node2"] = "http://localhost:5002",
        ["node3"] = "http://localhost:5003"
    };
    if (single)
        nodes = new() { [id] = nodes[id] };

    return new RaftNode(new RaftOptions
    {
        NodeId = id,
        Nodes = nodes,
        ElectionTimeoutMinMs = 1,
        ElectionTimeoutMaxMs = 2,
        MaxEntriesPerAppend = batch
    });
}

static long Elect(RaftNode node, int votes = 2)
{
    long? term = null;
    Check(SpinWait.SpinUntil(() =>
    {
        term = node.TryStartElection();
        return term.HasValue;
    }, TimeSpan.FromSeconds(2)), "Election did not start");
    Check(node.TryBecomeLeader(term!.Value, votes), "Election did not win");
    return term.Value;
}

static (long Index, long Term) Write(RaftNode node, string key, int value)
{
    var entry = node.TryAppendClientEntry(new RaftCommand(
        CommandType.Set, key, JsonSerializer.SerializeToElement(value)));
    return entry ?? throw new InvalidOperationException("Not a leader");
}

static LogEntry NoOp(long term) => new(term, new RaftCommand(CommandType.NoOp));

static AppendEntriesResponse Deliver(RaftNode leader, RaftNode follower, string peerId)
{
    var request = leader.PrepareAppendEntries(peerId)
        ?? throw new InvalidOperationException("No AppendEntries");
    var response = follower.HandleAppendEntries(request);
    leader.HandleAppendEntriesResult(peerId, request, response);
    return response;
}

static void CatchUp(RaftNode leader, RaftNode follower, string peerId, long term)
{
    for (var i = 0; i < 100; i++)
    {
        if (!leader.HasPendingReplication(peerId, term))
            break;
        Check(Deliver(leader, follower, peerId).Success, "Unexpected rejection");
        leader.ProcessPendingWork();
    }
    Check(!leader.HasPendingReplication(peerId, term), "Peer did not catch up");
    Check(Deliver(leader, follower, peerId).Success, "Commit heartbeat failed");
}

static void ColdRecovery()
{
    var leader = Node("node1");
    var follower = Node("node2");
    var term = Elect(leader);
    for (var i = 0; i < 5; i++)
        Write(leader, $"old{i}", i);

    CatchUp(leader, follower, "node2", term);
    Check(leader.GetCommitIndex() == 6, "Initial prefix not committed");

    // Same leader, one other node unavailable, previously matched peer restarts.
    follower = Node("node2");
    var pending = Write(leader, "new", 999);
    leader.ProcessPendingWork();
    Check(leader.GetEntryResult(pending.Index, pending.Term).Result is null,
        "New write applied before replication");

    var rejected = Deliver(leader, follower, "node2");
    Check(!rejected.Success && rejected.ConflictIndex == 1 &&
          rejected.ConflictTerm is null, "Cold peer should hint index 1");
    var state = leader.GetPeerReplicationState("node2");
    Check(state.HasValue && state.Value.nextIndex == 1 && state.Value.matchIndex == 0,
        "Stale progress must be reset");
    Check(follower.TryReadOnLeader("new", out var knownLeader) is null &&
          knownLeader == "node1", "Follower must not serve local reads");

    while (leader.HasPendingReplication("node2", term))
    {
        Check(Deliver(leader, follower, "node2").Success, "Cold batch failed");
        Check(leader.GetEntryResult(pending.Index, pending.Term).Result is null,
            "Result appeared before pending commit was processed");

        leader.ProcessPendingWork();
        if (leader.HasPendingReplication("node2", term))
        {
            Check(leader.GetCommitIndex() == 6, "New write committed too early");
            Check(leader.GetEntryResult(pending.Index, pending.Term).Result is null,
                "Result appeared without replication of the exact entry");
        }
    }

    var result = leader.GetEntryResult(pending.Index, pending.Term).Result;
    Check(result is { Success: true } && result.Value!.Value.GetInt32() == 999,
        "New write was not applied");
    Check(Deliver(leader, follower, "node2").Success &&
          follower.GetCommitIndex() == pending.Index, "Follower commit did not catch up");
}

static void ConflictHint(bool sharedTerm)
{
    var leader = Node("node1");
    var follower = Node("node2");
    var local = sharedTerm
        ? new[] { NoOp(1), NoOp(1), NoOp(2), NoOp(2), NoOp(3), NoOp(3) }
        : new[] { NoOp(1), NoOp(1), NoOp(3), NoOp(3), NoOp(3), NoOp(3) };
    var remote = new[] { NoOp(1), NoOp(1), NoOp(2), NoOp(2), NoOp(2), NoOp(2) };
    Check(leader.HandleAppendEntries(new AppendEntriesRequest(
        3, "node3", 0, 0, local, 2)).Success, "Leader seed failed");
    Check(follower.HandleAppendEntries(new AppendEntriesRequest(
        3, "node3", 0, 0, remote, 2)).Success, "Follower seed failed");

    var term = Elect(leader);
    var rejected = Deliver(leader, follower, "node2");
    Check(!rejected.Success && rejected.ConflictTerm == 2 &&
          rejected.ConflictIndex == 3, "Conflict hint must point to term start");

    var state = leader.GetPeerReplicationState("node2");
    Check(state.HasValue && state.Value.nextIndex == (sharedTerm ? 5 : 3),
        "Leader did not jump past its matching term or to conflict start");
    CatchUp(leader, follower, "node2", term);
    Check(leader.GetCommitIndex() == 7 && follower.GetCommitIndex() == 7,
        "Current-term NoOp must commit the preceding prefix");
    Check(leader.GetLastLogInfo() == follower.GetLastLogInfo(), "Logs still differ");
}

static void MajorityWithoutColdPeer()
{
    var leader = Node("node1");
    var healthy = Node("node2");
    var term = Elect(leader);
    var pending = Write(leader, "x", 123);
    CatchUp(leader, healthy, "node2", term);
    Check(leader.GetEntryResult(pending.Index, pending.Term).Result is { Success: true },
        "A missing third peer must not prevent a majority commit");

    var probe = leader.PrepareAppendEntries("node2")!;
    leader.MarkPeerUnavailable("node2", probe);
    Check(leader.GetPeerReplicationState("node2")?.matchIndex == 0,
        "Unavailable peer retained stale progress");
    Check(leader.GetCommitIndex() == pending.Index, "Commit index regressed");
    leader.ObserveHigherTerm(term + 1);
    Check(!leader.HandleAppendEntriesResult("node2", probe,
        new AppendEntriesResponse(term, true)), "Old reply accepted after step-down");
}

static void LostEntry()
{
    var leader = Node("node1");
    var term = Elect(leader);
    var pending = Write(leader, "lost", 10);
    Check(leader.GetEntryResult(pending.Index, term).Exists, "Entry not appended");
    var response = leader.HandleAppendEntries(new AppendEntriesRequest(
        term + 1, "node2", 0, 0, new[] { NoOp(term + 1), NoOp(term + 1) }, 0));
    Check(response.Success && !leader.GetEntryResult(pending.Index, term).Exists,
        "Replaced entry must be reported lost");
}

static void SingleNode()
{
    var leader = Node("node1", single: true);
    Elect(leader, votes: 1);
    var pending = Write(leader, "single", 1);
    leader.ProcessPendingWork();
    Check(leader.GetEntryResult(pending.Index, pending.Term).Result is { Success: true },
        "Single-node cluster cannot commit");
}

static void CommittedPrefix()
{
    var follower = Node("node2");
    Check(follower.HandleAppendEntries(new AppendEntriesRequest(
        1, "node1", 0, 0, new[] { NoOp(1) }, 1)).Success, "Seed failed");
    Check(!follower.HandleAppendEntries(new AppendEntriesRequest(
        2, "node3", 0, 0, new[] { NoOp(2) }, 0)).Success,
        "Committed prefix was overwritten");
    Check(follower.GetCommitIndex() == 1 && follower.GetLastLogInfo() == (1L, 1L),
        "Committed prefix changed");
}

ColdRecovery();
Console.WriteLine("PASS: cold recovery / apply gating / follower read");
ConflictHint(sharedTerm: true);
ConflictHint(sharedTerm: false);
Console.WriteLine("PASS: conflict term present and absent");
MajorityWithoutColdPeer();
Console.WriteLine("PASS: majority / stale ACK / unavailable peer");
LostEntry();
SingleNode();
CommittedPrefix();
Console.WriteLine("PASS: lost entry / single node / committed prefix");
