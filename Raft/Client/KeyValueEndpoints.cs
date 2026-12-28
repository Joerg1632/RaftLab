using System.Text.Json;
using Raft.Configuration;
using Raft.Core;
using Raft.Dto;

namespace Raft.Client;

public static class KeyValueEndpoints
{
    public static void MapKeyValueEndpoints(
        this WebApplication app)
    {
        app.MapPost("/query", PostQueryAsync);
        app.MapPost("/cas", PostCasAsync);
        app.MapPost("/lock", PostLockAsync);
        app.MapPost("/release", PostReleaseAsync);
        app.MapGet("/query", GetQuery);

        app.MapGet("/log", (RaftNode node) =>
            Results.Ok(node.GetUserLog()));
    }

    private static Task<IResult> PostQueryAsync(
        HttpRequest request,
        KeyValueService service,
        RaftOptions options,
        CancellationToken cancellationToken) =>
        PostWriteAsync(request, service, options, CommandType.Set, cancellationToken);

    private static Task<IResult> PostCasAsync(
        HttpRequest request,
        KeyValueService service,
        RaftOptions options,
        CancellationToken cancellationToken) =>
        PostWriteAsync(request, service, options, CommandType.Cas, cancellationToken);

    private static Task<IResult> PostLockAsync(
        HttpRequest request,
        KeyValueService service,
        RaftOptions options,
        CancellationToken cancellationToken) =>
        PostWriteAsync(request, service, options, CommandType.AcquireLease, cancellationToken);

    private static Task<IResult> PostReleaseAsync(
        HttpRequest request,
        KeyValueService service,
        RaftOptions options,
        CancellationToken cancellationToken) =>
        PostWriteAsync(request, service, options, CommandType.ReleaseLease, cancellationToken);

    private static async Task<IResult> PostWriteAsync(
        HttpRequest request,
        KeyValueService service,
        RaftOptions options,
        CommandType type,
        CancellationToken cancellationToken)
    {
        RaftCommand command;

        try
        {
            using var document = await JsonDocument.ParseAsync(
                request.Body,
                cancellationToken: cancellationToken
            );

            var root = document.RootElement;
            if (root.ValueKind != JsonValueKind.Object)
            {
                return ValidationError(
                    "body",
                    "Expected JSON object"
                );
            }

            if (!root.TryGetProperty("key", out var key) ||
                key.ValueKind != JsonValueKind.String)
            {
                return ValidationError(
                    "body",
                    "Key must be a string",
                    "key"
                );
            }

            if (type is CommandType.AcquireLease or CommandType.ReleaseLease)
            {
                if (string.IsNullOrEmpty(key.GetString()))
                    return ValidationError("body", "Key cannot be empty", "key");

                if (!root.TryGetProperty("owner_id", out var owner) ||
                    owner.ValueKind != JsonValueKind.String ||
                    string.IsNullOrEmpty(owner.GetString()))
                    return ValidationError("body", "Owner id must be a nonempty string", "owner_id");

                double ttl = 0;
                if (type == CommandType.AcquireLease &&
                    (!root.TryGetProperty("ttl", out var ttlValue) ||
                     ttlValue.ValueKind != JsonValueKind.Number ||
                     !ttlValue.TryGetDouble(out ttl) ||
                     !double.IsFinite(ttl) || ttl <= 0 || ttl > RaftCommand.MaxLeaseTtlSeconds))
                    return ValidationError("body", "TTL must be a number greater than 0 and at most 86400", "ttl");

                command = new RaftCommand(type, key.GetString(),
                    OwnerId: owner.GetString(), TtlSeconds: ttl);
            }
            else
            {
                JsonElement expected = default;
                if (type == CommandType.Cas &&
                    !root.TryGetProperty("expected", out expected))
                {
                    return ValidationError("body", "Expected is required", "expected");
                }

                var valueField = type == CommandType.Cas ? "new" : "value";
                if (!root.TryGetProperty(valueField, out var value))
                {
                    return ValidationError(
                        "body",
                        "Value is required",
                        valueField
                    );
                }

                command = new RaftCommand(
                    type,
                    key.GetString(),
                    value.Clone(),
                    type == CommandType.Cas ? expected.Clone() : default
                );
            }
        }
        catch (JsonException)
        {
            return ValidationError(
                "body",
                "Invalid JSON"
            );
        }

        try
        {
            var (index, result) =
                await service.ExecuteAsync(
                    command,
                    cancellationToken
                );

            if (!result.Success)
            {
                if (type == CommandType.Cas)
                {
                    if (result.Error == "not_found")
                        return Results.NotFound(new { error = "not_found" });

                    if (result.Error == "mismatch")
                        return Results.Json(
                            new { error = "mismatch" },
                            statusCode: StatusCodes.Status412PreconditionFailed);
                }

                if ((type == CommandType.AcquireLease &&
                     result.Error is ("lease_held" or "owner_retired")) ||
                    (type == CommandType.ReleaseLease &&
                     result.Error is ("owner_retired" or "lease_changed")))
                    return Results.Json(
                        new { error = result.Error },
                        statusCode: StatusCodes.Status412PreconditionFailed);

                return Results.Problem("Command execution failed");
            }

            return Results.Ok(
                new HashtableWriteOutput(index)
            );
        }
        catch (NotLeaderException ex)
        {
            return RedirectToLeader(
                ex.LeaderId,
                request,
                options
            );
        }
        catch (LeaderNotReadyException)
        {
            return Results.Json(
                new { error = "leader_not_ready" },
                statusCode: StatusCodes.Status503ServiceUnavailable);
        }
        catch (EntryLostException)
        {
            return Results.Conflict(new
            {
                error = "entry_lost"
            });
        }
        catch (TimeoutException)
        {
            return Results.Json(
                new { error = "apply_timeout" },
                statusCode:
                    StatusCodes.Status503ServiceUnavailable
            );
        }
    }

    private static async Task<IResult> GetQuery(
        string? key,
        HttpRequest request,
        RaftNode node,
        RaftOptions options,
        CancellationToken cancellationToken)
    {
        if (string.IsNullOrEmpty(key))
        {
            return ValidationError(
                "query",
                "Key cannot be empty",
                "key"
            );
        }

        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        timeout.CancelAfter(options.ApplyTimeoutMs);
        CommandResult? result;
        string? knownLeaderId;
        try
        {
            (result, knownLeaderId) = await node.ReadOnLeaderAsync(key, timeout.Token);
        }
        catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
        {
            return Results.Json(new { error = "read_timeout" },
                statusCode: StatusCodes.Status503ServiceUnavailable);
        }

        if (result is null)
        {
            return RedirectToLeader(
                knownLeaderId,
                request,
                options
            );
        }

        if (!result.Success)
        {
            return Results.NotFound(new
            {
                error = "not_found"
            });
        }

        return Results.Ok(
            new HashtablePostOutput(
                key,
                result.Value
            )
        );
    }

    private static IResult RedirectToLeader(
        string? leaderId,
        HttpRequest request,
        RaftOptions options)
    {
        if (leaderId is null ||
            leaderId == options.NodeId ||
            !options.Nodes.TryGetValue(
                leaderId,
                out var address))
        {
            return Results.Json(
                new { error = "leader_unknown" },
                statusCode:
                    StatusCodes.Status503ServiceUnavailable
            );
        }

        var location =
            address.TrimEnd('/') +
            request.PathBase.ToUriComponent() +
            request.Path.ToUriComponent() +
            request.QueryString.ToUriComponent();

        return Results.Redirect(
            location,
            permanent: false,
            preserveMethod: true
        );
    }

    private static IResult ValidationError(
        string location,
        string message,
        string? field = null)
    {
        var loc = field is null
            ? new[] { location }
            : new[] { location, field };

        return Results.Json(
            new
            {
                detail = new[]
                {
                    new
                    {
                        loc,
                        msg = message,
                        type = "value_error"
                    }
                }
            },
            statusCode:
                StatusCodes.Status422UnprocessableEntity
        );
    }
}