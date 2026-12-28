using System.Text.Json;
using Raft.Configuration;
using Raft.Core;
using Raft.Dto;

static void Check(bool condition, string message)
{
    if (!condition)
        throw new InvalidOperationException(message);
}

static RaftNode Node(string id, int batch = 2, bool single = false, TimeProvider? leaseClock = null, int size = 3)
{
    var nodes = new Dictionary<string, string>
    {
        ["node1"] = "http://localhost:5001",
        ["node2"] = "http://localhost:5002",
        ["node3"] = "http://localhost:5003"
    };
    for (var i = 4; i <= size; i++)
        nodes[$"node{i}"] = $"http://localhost:{5000 + i}";
    if (single)
        nodes = new() { [id] = nodes[id] };

    return new RaftNode(new RaftOptions
    {
        NodeId = id,
        Nodes = nodes,
        ElectionTimeoutMinMs = 1,
        ElectionTimeoutMaxMs = 2,
        MaxEntriesPerAppend = batch
    }, leaseClock ?? new ManualLeaseClock());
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
    Check(follower.ReadOnLeaderAsync("new", default).Result is (null, "node1"), "Follower must not serve local reads");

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


static JsonElement Json(string raw)
{
    using var document = JsonDocument.Parse(raw);
    return document.RootElement.Clone();
}

static RaftCommand Cas(string key, string expected, string replacement) =>
    new(CommandType.Cas, key, Json(replacement), Json(expected));

static void CasValues()
{
    var sm = new StateMachine();

    void Set(string key, string raw) =>
        Check(sm.Apply(new RaftCommand(CommandType.Set, key, Json(raw))).Success,
            "Seed set failed");

    void Equal(string key, string raw) =>
        Check(sm.Read(key) is { Success: true, Value: { } value } &&
              JsonElement.DeepEquals(value, Json(raw)), "Unexpected value: " + key);

    Check(sm.Apply(Cas("missing", "null", "1")).Error == "not_found",
        "CAS must not create missing key");
    Check(!sm.Read("missing").Success, "Missing key was created");

    Set("null", "null");
    Check(sm.Apply(Cas("null", "null", "1")).Success, "Stored null must match null");
    Equal("null", "1");
    Check(sm.Apply(Cas("null", "null", "2")).Error == "mismatch", "Null matched number");
    Equal("null", "1");

    Set("object", """{"a":[1,true,null],"b":{"x":"text"}}""");
    Check(sm.Apply(Cas("object", """{"b":{"x":"text"},"a":[1.0,true,null]}""", "null")).Success,
        "Object property order or numeric representation affected equality");
    Equal("object", "null");

    Set("array", "[1,2]");
    Check(sm.Apply(Cas("array", "[2,1]", "0")).Error == "mismatch", "Array order ignored");
    Equal("array", "[1,2]");

    Set("bool", "true");
    Check(sm.Apply(Cas("bool", "1", "false")).Error == "mismatch", "Boolean matched number");
    Equal("bool", "true");

    Set("number", "9007199254740993");
    Check(sm.Apply(Cas("number", "9007199254740992", "0")).Error == "mismatch",
        "Large integer rounded during equality");
    Check(sm.Apply(Cas("number", "9007199254740993.0", "0")).Success,
        "Equivalent numeric representation failed");

    Set("string", "\"a\"");
    Check(sm.Apply(Cas("string", "\"\\u0061\"", "\"b\"")).Success,
        "Escaped JSON string did not match");
    Equal("string", "\"b\"");

    Set("", "0");
    Check(sm.Apply(Cas("", "0", "1")).Success, "CAS contract allows an empty key");
    Check(!new RaftCommand(CommandType.Cas, "x", Json("1")).IsValid(),
        "Missing expected accepted");
    Check(!new RaftCommand(CommandType.Cas, "x", Expected: Json("null")).IsValid(),
        "Missing new accepted");
    Check(!new RaftCommand(CommandType.Set, "x", Json("1"), Json("0")).IsValid(),
        "Set accepted CAS-only field");
}

static async Task CasReplication()
{
    var leader = Node("node1", batch: 10);
    var follower = Node("node2", batch: 10);
    var term = Elect(leader);
    Write(leader, "counter", 10);
    CatchUp(leader, follower, "node2", term);

    var first = leader.TryAppendClientEntry(Cas("counter", "10", "11"))!.Value;
    var second = leader.TryAppendClientEntry(Cas("counter", "10", "20"))!.Value;
    leader.ProcessPendingWork();
    Check(leader.GetEntryResult(first.Index, term).Result is null &&
          leader.GetEntryResult(second.Index, term).Result is null,
        "CAS returned before majority replication");
    var beforeCommit = leader.ReadOnLeaderAsync("counter", default);

    var request = leader.PrepareAppendEntries("node2")!;
    var wire = JsonSerializer.Serialize(request, JsonSerializerOptions.Web);
    var decoded = JsonSerializer.Deserialize<AppendEntriesRequest>(wire, JsonSerializerOptions.Web)!;
    Check(decoded.Entries.Count == 2 &&
          decoded.Entries[0].Command.Expected.GetInt32() == 10,
        "Expected was lost in RPC serialization");
    var response = follower.HandleAppendEntries(decoded);
    Check(response.Success, "Follower rejected CAS batch");
    leader.HandleAppendEntriesResult("node2", request, response);
    Check((await beforeCommit.WaitAsync(TimeSpan.FromSeconds(1))).Result!.Value!.Value.GetInt32() == 10,
        "CAS mutated state before commit");
    Check(leader.GetEntryResult(first.Index, term).Result is null,
        "CAS result appeared before apply");
    leader.ProcessPendingWork();

    Check(leader.GetEntryResult(first.Index, term).Result is { Success: true },
        "First CAS should win");
    Check(leader.GetEntryResult(second.Index, term).Result is { Success: false, Error: "mismatch" },
        "Second CAS should lose");
    Check(leader.GetCommitIndex() == second.Index,
        "Failed CAS must still advance commit index");
    var afterCommit = leader.ReadOnLeaderAsync("counter", default);
    Check(Deliver(leader, follower, "node2").Success, "CAS commit heartbeat failed");
    Check(follower.GetEntryResult(first.Index, term).Result is { Success: true } &&
          follower.GetEntryResult(second.Index, term).Result is { Success: false, Error: "mismatch" },
        "Follower CAS results differ");
    Check((await afterCommit.WaitAsync(TimeSpan.FromSeconds(1))).Result!.Value!.Value.GetInt32() == 11,
        "Losing CAS changed the value");

    var nullCommand = Cas("counter", "null", "null");
    var roundTrip = JsonSerializer.Deserialize<RaftCommand>(
        JsonSerializer.Serialize(nullCommand, JsonSerializerOptions.Web),
        JsonSerializerOptions.Web)!;
    Check(roundTrip.IsValid() && roundTrip.Expected.ValueKind == JsonValueKind.Null &&
          roundTrip.Value.ValueKind == JsonValueKind.Null, "JSON null lost in RPC");
}


static RaftCommand Acquire(string key, string owner, double ttl) =>
    new(CommandType.AcquireLease, key, OwnerId: owner, TtlSeconds: ttl);

static RaftCommand Release(string key, string owner) =>
    new(CommandType.ReleaseLease, key, OwnerId: owner);

static CommandResult ApplySingle(RaftNode node, RaftCommand command)
{
    var entry = node.TryAppendClientEntry(command)
        ?? throw new InvalidOperationException("Lease command not accepted");
    Check(node.GetEntryResult(entry.Index, entry.Term).Result is null,
        "Lease command applied before worker commit");
    node.ProcessPendingWork();
    return node.GetEntryResult(entry.Index, entry.Term).Result
        ?? throw new InvalidOperationException("Lease command not applied");
}

static void LeaseLifecycle()
{
    var clock = new ManualLeaseClock();
    var leader = Node("node1", single: true, leaseClock: clock);
    Elect(leader, votes: 1);
    Check(leader.TryAppendClientEntry(Acquire("x", "a", 10), out _, out var notReady) is null &&
          notReady, "Lease admitted before current-term barrier");
    leader.ProcessPendingWork();

    Check(ApplySingle(leader, new RaftCommand(CommandType.Set, "x", Json("123"))).Success,
        "KV seed failed");
    Check(ApplySingle(leader, Acquire("x", "a", 10)).Success, "Acquisition failed");
    Check(ApplySingle(leader, Acquire("x", "b", 10)).Error == "lease_held", "Second owner granted");
    Check(ApplySingle(leader, Release("x", "b")).Error == "owner_retired", "Foreign release succeeded");
    Check(leader.ReadOnLeaderAsync("x", default).Result.Result!.Value!.Value.GetInt32() == 123,
        "Lease modified KV namespace");

    clock.Advance(5);
    Check(ApplySingle(leader, Acquire("x", "a", 10)).Success, "Renewal failed");
    clock.Advance(6);
    Check(ApplySingle(leader, Acquire("x", "b", 10)).Error == "lease_held",
        "Renewed lease expired at original deadline");
    clock.Advance(5);
    leader.ProcessPendingWork();
    leader.ProcessPendingWork();
    Check(ApplySingle(leader, Acquire("x", "a", 10)).Error == "owner_retired",
        "Expired token reused");
    Check(ApplySingle(leader, Acquire("x", "b", 10)).Success, "Free key not acquired");
    Check(ApplySingle(leader, Release("x", "a")).Error == "owner_retired", "Old owner released new lease");
    Check(ApplySingle(leader, Release("x", "b")).Success, "Release failed");
    Check(ApplySingle(leader, Release("x", "b")).Error == "owner_retired", "Repeated release succeeded");
    Check(ApplySingle(leader, Acquire("x", "b", 10)).Error == "owner_retired", "Released token reused");
    Check(ApplySingle(leader, Acquire("x", "c", 10)).Success, "Release did not free key");
}

static void LeaseVersionChecks()
{
    var sm = new StateMachine();
    Check(sm.Apply(Acquire("x", "a", 10), 1).Success, "Seed lease failed");
    Check(sm.Apply(Acquire("x", "a", 5), 2).Success, "Renew failed");
    Check(sm.Apply(Release("x", "a") with { LeaseVersion = 1 }, 3).Error == "lease_changed",
        "Stale release removed a renewed lease");
    Check(sm.Apply(new RaftCommand(CommandType.ExpireLease, "x", OwnerId: "a", LeaseVersion: 1), 4).Success,
        "Stale expire should be a no-op");
    Check(sm.Apply(Acquire("x", "b", 10), 5).Error == "lease_held", "Stale expiry removed renewed lease");
    Check(sm.Apply(Release("x", "a") with { LeaseVersion = 2 }, 6).Success, "Versioned release failed");
    Check(sm.Apply(Acquire("x", "b", 10), 7).Success, "New owner failed");
    Check(sm.Apply(new RaftCommand(CommandType.ExpireLease, "x", OwnerId: "a", LeaseVersion: 2), 8).Success,
        "Old expiry failed");
    Check(sm.Apply(Acquire("x", "c", 10), 9).Error == "lease_held", "Old expiry removed new owner");

    foreach (var command in new[] { Acquire("x", "owner", 0.125),
        Release("x", "owner") with { LeaseVersion = 7 },
        new RaftCommand(CommandType.ExpireLease, "x", OwnerId: "owner", LeaseVersion: 7) })
    {
        var decoded = JsonSerializer.Deserialize<RaftCommand>(
            JsonSerializer.Serialize(command, JsonSerializerOptions.Web), JsonSerializerOptions.Web)!;
        Check(decoded.IsValid() && decoded == command, "Lease RPC round trip failed");
    }

    Check(!Acquire("", "a", 1).IsValid() && !Acquire("x", "", 1).IsValid() &&
          !Acquire("x", "a", 0).IsValid() && !Acquire("x", "a", -1).IsValid() &&
          !Acquire("x", "a", 86401).IsValid() && !Acquire("x", "a", double.NaN).IsValid() &&
          !Acquire("x", "a", double.PositiveInfinity).IsValid() &&
          Acquire("x", "a", 86400).IsValid(), "Lease validation failed");
}

static void LeaseShortRenewalAndAdmission()
{
    var clock = new ManualLeaseClock();
    var leader = Node("node1", single: true, leaseClock: clock);
    Elect(leader, votes: 1);
    leader.ProcessPendingWork();
    Check(ApplySingle(leader, Acquire("x", "a", 10)).Success, "Seed failed");
    clock.Advance(1);
    Check(ApplySingle(leader, Acquire("x", "a", 1)).Success, "Short renewal failed");
    clock.Advance(2);
    Check(ApplySingle(leader, Acquire("x", "b", 1)).Error == "lease_held",
        "Short renewal revoked the prior grant too early");
    clock.Advance(8);
    Check(ApplySingle(leader, Acquire("x", "b", 1)).Success,
        "Admission did not schedule due expiration before acquisition");
    Check(ApplySingle(leader, Acquire("x", "a", 1)).Error == "owner_retired",
        "Expired previous owner reused");
}

static void LeaseFailover()
{
    var oldClock = new ManualLeaseClock();
    var newClock = new ManualLeaseClock();
    var oldLeader = Node("node1", batch: 10, leaseClock: oldClock);
    var newLeader = Node("node2", batch: 10, leaseClock: newClock);
    var oldTerm = Elect(oldLeader);
    CatchUp(oldLeader, newLeader, "node2", oldTerm);
    var grant = oldLeader.TryAppendClientEntry(Acquire("resource", "a", 10))!.Value;
    var competing = oldLeader.TryAppendClientEntry(Acquire("resource", "b", 10))!.Value;
    oldLeader.ProcessPendingWork();
    Check(oldLeader.GetEntryResult(grant.Index, oldTerm).Result is null, "Grant before quorum");
    CatchUp(oldLeader, newLeader, "node2", oldTerm);
    Check(oldLeader.GetEntryResult(grant.Index, oldTerm).Result is { Success: true } &&
          oldLeader.GetEntryResult(competing.Index, oldTerm).Result is { Error: "lease_held" },
        "Concurrent acquisition order incorrect");
    Check(newLeader.GetEntryResult(grant.Index, oldTerm).Result is { Success: true },
        "Grant not applied on follower");

    newClock.Advance(10000);
    var newTerm = Elect(newLeader);
    Check(newLeader.TryAppendClientEntry(Acquire("resource", "b", 10), out _, out var notReady) is null &&
          notReady, "New leader admitted lease before committing NoOp");
    CatchUp(newLeader, oldLeader, "node1", newTerm);

    var blocked = newLeader.TryAppendClientEntry(Acquire("resource", "b", 10))!.Value;
    CatchUp(newLeader, oldLeader, "node1", newTerm);
    Check(newLeader.GetEntryResult(blocked.Index, newTerm).Result is { Error: "lease_held" },
        "Failover granted inherited active lease early");

    newClock.Advance(9);
    var stillBlocked = newLeader.TryAppendClientEntry(Acquire("resource", "b", 10))!.Value;
    CatchUp(newLeader, oldLeader, "node1", newTerm);
    Check(newLeader.GetEntryResult(stillBlocked.Index, newTerm).Result is { Error: "lease_held" },
        "Inherited lease expired prematurely");
    newClock.Advance(2);
    var acquired = newLeader.TryAppendClientEntry(Acquire("resource", "b", 10))!.Value;
    CatchUp(newLeader, oldLeader, "node1", newTerm);
    Check(newLeader.GetEntryResult(acquired.Index, newTerm).Result is { Success: true } &&
          oldLeader.GetEntryResult(acquired.Index, newTerm).Result is { Success: true },
        "Inherited lease not retired and reacquired after recovery TTL");

    var cold = Node("node3", batch: 10);
    var rejected = Deliver(newLeader, cold, "node3");
    Check(!rejected.Success && rejected.ConflictIndex == 1, "Cold node did not reject prefix");
    CatchUp(newLeader, cold, "node3", newTerm);
    Check(cold.GetEntryResult(acquired.Index, newTerm).Result is { Success: true },
        "Cold node did not replay lease log");
    var retired = newLeader.TryAppendClientEntry(Acquire("resource", "a", 10))!.Value;
    CatchUp(newLeader, cold, "node3", newTerm);
    Check(newLeader.GetEntryResult(retired.Index, newTerm).Result is { Error: "owner_retired" } &&
          cold.GetEntryResult(retired.Index, newTerm).Result is { Error: "owner_retired" },
        "Retired owner not preserved in replay");
}

static async Task ReadQuorum()
{
    var clock = new ManualLeaseClock();
    var leader = Node("node1", leaseClock: clock);
    var follower = Node("node2");
    var term = Elect(leader);
    using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(3));
    var token = timeout.Token;
    var initial = leader.ReadOnLeaderAsync("missing", token);
    Check(!initial.IsCompleted, "Read before current term barrier");
    Deliver(leader, follower, "node2");
    leader.ProcessPendingWork();
    Check(SpinWait.SpinUntil(() => leader.HasPendingReplication("node2", term),
        TimeSpan.FromSeconds(1)), "Read did not trigger a fresh heartbeat");
    Deliver(leader, follower, "node2");
    Check((await initial).Result is { Success: false }, "Missing key read failed");

    var stale = leader.PrepareAppendEntries("node2")!;
    var first = leader.ReadOnLeaderAsync("missing", token);
    var probe = leader.PrepareAppendEntries("node2")!;
    var second = leader.ReadOnLeaderAsync("missing", token);
    leader.HandleAppendEntriesResult("node2", stale, follower.HandleAppendEntries(stale));
    Check(!first.IsCompleted && !second.IsCompleted, "Old heartbeat authorized a read");
    leader.HandleAppendEntriesResult("node2", probe, follower.HandleAppendEntries(probe));
    await first;
    Check(!second.IsCompleted, "In-flight probe authorized a later read");
    clock.Advance(.0008);
    Deliver(leader, follower, "node2");
    await second;
    clock.Advance(.0008);
    leader.ProcessPendingWork();
    Check(leader.GetLeaderTerm() == term && leader.GetCommitIndex() == 1,
        "Healthy quorum lost or GET appended to log");

    using var cancelled = new CancellationTokenSource();
    var abandoned = leader.ReadOnLeaderAsync("missing", cancelled.Token);
    cancelled.Cancel();
    try { await abandoned; throw new Exception("Read ignored cancellation"); }
    catch (OperationCanceledException) { }

    var isolated = leader.ReadOnLeaderAsync("missing", token);
    clock.Advance(.002);
    leader.ProcessPendingWork();
    Check((await isolated) is (null, null) &&
          leader.GetStatus() is { Role: "Follower", VotedFor: "node1", LeaderId: null } &&
          leader.GetLeaderTerm() is null, "Isolated node served read or retained leadership");
    Check(!leader.HandleRequestVote(new VoteRequest(term, "node2", 1, term)).VoteGranted,
        "Step-down allowed a second vote in the same term");
}

static async Task FiveNodeRead()
{
    var leader = Node("node1", size: 5);
    var a = Node("node2", size: 5);
    var b = Node("node3", size: 5);
    Elect(leader, votes: 3);
    Deliver(leader, a, "node2");
    Deliver(leader, b, "node3");
    leader.ProcessPendingWork();

    using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(2));
    var first = leader.ReadOnLeaderAsync("x", timeout.Token);
    var second = leader.ReadOnLeaderAsync("y", timeout.Token);
    Deliver(leader, a, "node2");
    Deliver(leader, a, "node2");
    Check(!first.IsCompleted && !second.IsCompleted, "One peer counted twice");
    Deliver(leader, b, "node3");
    await Task.WhenAll(first, second);

    var pending = leader.ReadOnLeaderAsync("z", timeout.Token);
    leader.ObserveHigherTerm(leader.GetStatus().CurrentTerm + 1);
    Check((await pending).Result is null, "Read crossed a term change");
}

await FiveNodeRead();
await ReadQuorum();
Console.WriteLine("PASS: ReadIndex / stale heartbeat / cancellation / CheckQuorum");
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

CasValues();
Console.WriteLine("PASS: CAS JSON equality / null / missing key / validation");
await CasReplication();
Console.WriteLine("PASS: CAS ordering / replication / apply gating / RPC serialization");

LeaseLifecycle();
Console.WriteLine("PASS: lease acquire / renew / release / expiry / namespace");
LeaseVersionChecks();
Console.WriteLine("PASS: lease version / retired token / validation / serialization");
LeaseShortRenewalAndAdmission();
Console.WriteLine("PASS: short renewal safety / expiration at admission");
LeaseFailover();
Console.WriteLine("PASS: lease quorum / leader barrier / failover / cold replay");

sealed class ManualLeaseClock : TimeProvider
{
    private long timestamp;
    public override long TimestampFrequency => TimeSpan.TicksPerSecond;
    public override long GetTimestamp() => timestamp;
    public void Advance(double seconds) => timestamp += TimeSpan.FromSeconds(seconds).Ticks;
}
