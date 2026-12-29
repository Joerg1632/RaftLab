using Raft.Configuration;
using Raft.Core;
using Raft.Dto;
using Raft.Client;

var builder = WebApplication.CreateBuilder(args);
builder.WebHost.ConfigureKestrel(options =>
{
    options.Limits.MaxRequestBodySize = null;
    options.Limits.MaxRequestLineSize = 1024 * 1024;
});

var options = builder.Configuration
    .GetSection(RaftOptions.SectionName)
    .Get<RaftOptions>()
    ?? throw new InvalidOperationException("Raft configuration is missing");

if (string.IsNullOrWhiteSpace(options.NodeId) ||
    !options.Nodes.ContainsKey(options.NodeId))
{
    throw new InvalidOperationException(
        $"Unknown Raft node: {options.NodeId}");
}

if (options.MaxEntriesPerAppend <= 0)
{
    throw new InvalidOperationException(
        "MaxEntriesPerAppend must be greater than zero."
    );
}

if (options.ElectionTimeoutMinMs <= 0 ||
    options.ElectionTimeoutMaxMs <= options.ElectionTimeoutMinMs)
{
    throw new InvalidOperationException(
        "Invalid election timeout range.");
}

if (options.HeartbeatIntervalMs <= 0 ||
    options.HeartbeatIntervalMs >= options.ElectionTimeoutMinMs)
{
    throw new InvalidOperationException(
        "Invalid heartbeat interval.");
}

if (options.WorkerTickMs <= 0 ||
    options.WorkerTickMs > options.HeartbeatIntervalMs ||
    options.RpcTimeoutMs <= 0 ||
    options.AppendEntriesTimeoutMs <= 0 ||
    options.ApplyTimeoutMs <= 0 ||
    options.ResultPollIntervalMs <= 0 ||
    options.ResultPollIntervalMs > options.ApplyTimeoutMs)
{
    throw new InvalidOperationException("Invalid Raft timing configuration.");
}

foreach (var (id, address) in options.RpcNodes)
{
    if (!options.Nodes.ContainsKey(id) || !Uri.TryCreate(address, UriKind.Absolute, out var uri) ||
        uri.Scheme is not ("http" or "https"))
        throw new InvalidOperationException($"Invalid Raft RPC address for {id}");
}

builder.WebHost.UseUrls(options.ListenUrl ?? options.Nodes[options.NodeId]);
builder.Services.AddSingleton(options);
builder.Services.AddSingleton<RaftNode>();
builder.Services.AddSingleton<KeyValueService>();
builder.Services.AddHostedService<RaftWorker>();
builder.Services.AddHttpClient("raft", client =>
    {
        client.Timeout = TimeSpan.FromMilliseconds(options.RpcTimeoutMs);
    })
    .ConfigurePrimaryHttpMessageHandler(() => new SocketsHttpHandler
    {
        PooledConnectionLifetime = TimeSpan.FromSeconds(2),
        PooledConnectionIdleTimeout = TimeSpan.FromSeconds(1)
    });

builder.Services.AddHttpClient("raft-replication", client =>
    {
        client.Timeout = TimeSpan.FromMilliseconds(
            Math.Max(options.RpcTimeoutMs, options.AppendEntriesTimeoutMs));
    })
    .ConfigurePrimaryHttpMessageHandler(() => new SocketsHttpHandler
    {
        PooledConnectionLifetime = TimeSpan.FromSeconds(2),
        PooledConnectionIdleTimeout = TimeSpan.FromSeconds(1)
    });
builder.Services.AddHostedService<RaftHeartbeatWorker>();
var app = builder.Build();

app.MapGet("/status", (RaftNode node) =>
{
    return Results.Ok(node.GetStatus());
});

app.MapPost("/raft/request-vote",
    (VoteRequest request, RaftNode node) =>
    {
        var response = node.HandleRequestVote(request);

        return Results.Ok(response);
    });

app.MapPost("/raft/append-entries",
    (
        AppendEntriesRequest request,
        RaftNode node,
        ILogger<Program> logger
    ) =>
    {
        var response = node.HandleAppendEntries(request);
        if (request.Entries is { Count: > 0 } || !response.Success)
        {
            logger.LogDebug(
                "RECEIVE AppendEntries from {LeaderId}: " +
                "PrevLogIndex={Prev}, Entries={Count}, " +
                "Success={Success}, ConflictTerm={ConflictTerm}, " +
                "ConflictIndex={ConflictIndex}, CommitIndex={Commit}",
                request.LeaderId,
                request.PrevLogIndex,
                request.Entries?.Count ?? 0,
                response.Success,
                response.ConflictTerm,
                response.ConflictIndex,
                node.GetCommitIndex()
            );
        }

        return Results.Ok(response);
    });

app.MapGet("/debug/node", (RaftOptions raft) =>
{
    return Results.Ok(new
    {
        raft.NodeId,
        Address = raft.Nodes[raft.NodeId],

        Peers = raft.Nodes
            .Where(node => node.Key != raft.NodeId)
            .ToDictionary(node => node.Key, node => raft.RpcAddress(node.Key))
    });
});

app.MapGet("/debug/log",
    (RaftNode node) =>
        Results.Ok(node.GetLogSnapshot()));

app.MapGet("/debug/leases",
    (RaftNode node) => Results.Ok(node.GetLeaseSnapshot()));

app.MapPost("/entries", async (
    ClientEntryRequest request,
    RaftNode node,
    CancellationToken cancellationToken) =>
{
    if (request.Command is null ||
        !request.Command.IsValid() ||
        request.Command.Type is not (CommandType.Set or CommandType.Get or CommandType.Cas))
    {
        return Results.BadRequest(new
        {
            Error = "Invalid client command"
        });
    }

    var result = node.TryAppendClientEntry(request.Command);
    if (result is null)
    {
        return Results.Conflict(new
        {
            Error = "This node is not the leader",
            LeaderId = node.GetStatus().LeaderId
        });
    }

    var (index, term) = result.Value;
    var startedAt = System.Diagnostics.Stopwatch.GetTimestamp();
    var timeout = TimeSpan.FromMilliseconds(options.ApplyTimeoutMs);
    while (System.Diagnostics.Stopwatch.GetElapsedTime(startedAt) < timeout)
    {
        var appliedResult = node.TryGetAppliedResult(index, term);
        if (appliedResult is not null)
            return Results.Ok(appliedResult);

        await Task.Delay(options.ResultPollIntervalMs, cancellationToken);
    }

    return Results.Json(
        new { Error = "Command result is not available yet" }, 
        statusCode: StatusCodes.Status504GatewayTimeout
    );
});

app.MapKeyValueEndpoints();

app.Run();
