# Lab 4 — distributed leases

## Contract and theory

The course's openapi_lock.json takes precedence over the book's examples.
Burns, chapter 9 (pp. 159–170): mutex, TTL, version-checked unlock, periodic
renewal (e.g. TTL/2), and the limitations of stale clients. The Raft log orders
all decisions. This implementation does not implement external fencing.

POST /lock { "key": "resource", "owner_id": "unique-token", "ttl": 10 }
acquires or renews; POST /release { "key": "resource", "owner_id": "unique-token" }
releases. Key/owner must be nonempty strings; TTL is a finite positive number of
seconds <=86400 (represented as double). 200 returns the applied log index.
412 lease_held / owner_retired / lease_changed follow the contract. 307, 409,
422 and 503 use the existing response handling; 503 leader_not_ready rejects
lease commands before the leader's current-term NoOp is applied.
Never automatically retry an uncertain POST.

## Replicated state and timers

- LeaseStateMachine has a separate active dictionary and retired (key, owner)
  set. KV values are independent. A successful acquisition or renewal sets
  the version to its log index. A released or expired token cannot reacquire
  that key. A different owner's acquisition is rejected while active.
- All nodes apply identical AcquireLease, ReleaseLease and ExpireLease commands
  under the existing RaftNode lock. ExpireLease is internal. The legacy /entries
  endpoint cannot inject lease commands. Failed operations still advance apply.
- The leader captures a release's observed version while appending it.
  A delayed release cannot remove a changed version; an old expiration is a no-op.
- Only the leader uses monotonic TimeProvider timestamps. Its timer starts at
  application, not client receipt or append. Expiration is proposed once per
  version, and state changes only after quorum commit. A due expiration is
  ordered before a new request for the same key even between worker ticks.
- After a leader change, the new leader first commits/applies its NoOp barrier.
  It reconstructs timers from the committed state, waiting a full recovery TTL
  for every inherited lease. Earlier expirations are never guessed from wall
  clocks. Pending old-term commands are resolved by normal log ordering.
- Renewal with shorter TTL cannot shorten a still-outstanding previous grant,
  including a delayed response. During a leadership term the deadline is the
  maximum of the old remaining deadline and new duration. On failover the
  replicated recovery TTL is the maximum requested during that acquisition.
  This can conservatively delay availability. The timer adds 0.1% + 1 ms as
  a small clock-rate margin, plus normal tick/replication delay. Safety assumes
  monotonic clocks with bounded relative rates (within that margin), a Raft
  majority that preserves committed state, and compliant clients.

Clients use a fresh random owner_id per acquisition; do not share tokens or
parallelize requests with the same token. Start after 200, stop before the
first-send monotonic timestamp + TTL, renew before the preceding deadline and
stop before release. Never reuse a token after release, expiry or uncertainty.
A lease is not a guarantee against delayed work on external systems.

## Limitations

The lab remains in-memory. If a majority loses its log or a cold peer loses
state without the leader noticing, standard Raft durability assumptions are
violated; arbitrary simultaneous restarts are not safe. No persistence,
snapshotting, authentication, or fencing is added. Retired tokens and the log
grow in memory. The periodic leader check scans active leases; no separate
timer thread or per-lease tasks are needed. /debug/leases exposes diagnostic
state (including owner ids); use only in the trusted lab environment.

## Checks to run locally (not run by the authoring assistant)

    dotnet run --project Raft.Checks

Core checks cover acquire/renew/release, expiration, retired tokens, stale
versions, namespace independence, validation, serialization, shorter renewal,
admission-time expiry, quorum, failover barrier and cold replay, using a
manual clock for lease time.

Then start three nodes on the new version and manually verify:
1. Acquire A with TTL 10; B gets 412 lease_held. Release by B gets 412
   owner_retired. Renew A before expiry. Release A; B can acquire immediately
   and A cannot acquire again. GET /query with the same key is independent.
2. Acquire with TTL 2; after TTL plus tick/commit margin a new token can
   acquire. The old token cannot renew or release the new lease.
3. Start a fresh key and send concurrent acquisitions with unique tokens
   and a sufficiently long TTL. Exactly one 200, remaining 412 lease_held.
4. With an active long lease, stop the leader, wait for a new one and check
   that B cannot acquire until the recovered TTL elapses. Verify renewal,
   release, and cold replay using /debug/leases and /debug/log.
5. Stop two followers, attempt a lease on the remaining leader: no successful
   response without quorum. A timeout has unknown outcome; don't retry it.
6. Validate missing fields, empty strings, invalid TTL types/range, follower
   redirect, and previously tested query/CAS behavior.

Run all nodes on the same version; the new commands extend the RPC contract.
