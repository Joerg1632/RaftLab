# Raft replication changes (Lab 3)

Based on Ongaro & Ousterhout, *In Search of an Understandable Consensus Algorithm*, §§5.3, 5.4, 5.6, 8 and 9.3.

## What changed

- Short followers return the first missing index. A term mismatch returns the conflicting term and its first index. Leaders jump to the end of that term in their own log when possible, otherwise to the hinted index; rejected probes never increase nextIndex.
- Followers mutate the log in place under the existing lock, after validation and the committed-prefix guard.
- One asynchronous replication loop per peer, one RPC in flight per peer. A successful response or decreasing conflict probe permits the next batch immediately. Idle heartbeats remain periodic; unsuccessful/no-progress probes are paced. A slow peer cannot block another peer's next round.
- Client append no longer sorts match indexes for a multi-node cluster. Changed ACKs set a dirty flag; the Raft worker computes the majority and applies committed entries on its next tick. A single-node cluster also sets the flag on append. Follower apply remains synchronous when it learns leaderCommit.
- RPC errors and conflicts conservatively invalidate remembered matchIndex for the affected peer, but never lower commitIndex. This is a workaround for the educational in-memory restart scenario, not full crash-recovery safety. The standard Raft persistent state is still absent.
- All existing public client API routes and error semantics are preserved. /debug/log additionally exposes lastApplied, nextIndex and matchIndex. Per-RPC tracing is Debug to avoid log flooding during catch-up.

## Local verification

From repository root, with .NET 10 SDK:

```bash
dotnet build Raft
dotnet run --project Raft.Checks
```

The check executable covers cold recovery, majority gating, conflict-term jumps, stale replies after step-down, unavailable peer progress, lost entries, single-node commit, and committed-prefix protection. It exercises RaftNode directly; it does not exercise HTTP concurrency or scheduling. Run the existing Postman/curl scenarios and three-process recovery/load tests separately.

For trace logs, set `Logging__LogLevel__Raft.Core.RaftHeartbeatWorker=Debug` on a node process; optionally `Logging__LogLevel__Program=Debug` for received RPCs.

## Timings

Defaults deliberately remain the previous values until measurements: heartbeat 300 ms, election 1500–3000 ms, batch 100, tick 50 ms, RPC 700 ms, apply 3000 ms, result polling 50 ms. Configure via appsettings.json or environment variables such as Raft__WorkerTickMs and Raft__ApplyTimeoutMs. Do not mix aggressive timing profiles with unmeasured network delays. The paper requires broadcast time to be much smaller than the election timeout.

## Remaining

- Real three-process cold recovery with one peer down, new writes during catch-up, and a slow peer alongside a healthy majority.
- 10,000-write load test with persistent HTTP connections and verification of every successful write.
- No persistence, CAS, lease or fencing changes in this PR. No claim of safety across arbitrary loss of volatile state.
