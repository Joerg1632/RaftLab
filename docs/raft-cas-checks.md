# Lab 4 — CAS

The client API follows openapi_lock.json: POST /cas with key, expected, new.
A CAS command is logged with both operands (Expected and Value). Every node
evaluates it while applying committed entries in log order, under RaftNode's
existing synchronization. A failed comparison is still an applied log entry.
It does not change KV. Missing keys return 404 not_found, mismatches return 412
mismatch; only successful CAS returns 200 with leader_log_index.
307, 409, 503 and 422 follow the same handling as POST /query.
Do not retry POST automatically after an uncertain result.

JsonElement.DeepEquals (.NET 10) handles structural equality, including numeric
representations without double rounding, object order, array order and JSON null.
Explicit null is allowed for expected/new; missing properties are invalid.
Duplicate property names follow .NET DeepEquals semantics (relative order of
repeated properties matters).

## Checks

From the repository root:

    dotnet run --project Raft.Checks

The deterministic core checks cover validation, JSON equality, commit/apply
gating, CAS command serialization, and ordered application on leader and follower.

Manual HTTP checks on three fresh nodes: seed counter=10 with POST /query,
POST /cas with expected=10 and new=11 (200), then expected=10 and new=12
(412), GET /query?key=counter (11). Try a missing key (404), missing expected
or new (422), and stored null (200 for expected=null). A follower should return
307 with Location pointing to /cas on the leader.

Concurrent HTTP testing remains a separate manual step: seed a fresh key with 0,
send competing CAS requests with expected=0 and distinct nonzero new values;
expect exactly one 200, all remaining 412 in a healthy cluster, final value equal
to the winning replacement. No automatic retries after timeout or 5xx.

All nodes must run the same new version. The legacy /log view remains Set-only;
use /debug/log to inspect CAS commands (including unsuccessful comparisons).
Distributed leases are not implemented in this change.
