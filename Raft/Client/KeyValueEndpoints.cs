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

            // Undefined (missing) and explicit JSON null are different.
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

    private static IResult GetQuery(
        string? key,
        HttpRequest request,
        RaftNode node,
        RaftOptions options)
    {
        if (string.IsNullOrEmpty(key))
        {
            return ValidationError(
                "query",
                "Key cannot be empty",
                "key"
            );
        }

        var result = node.TryReadOnLeader(
            key,
            out var knownLeaderId
        );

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