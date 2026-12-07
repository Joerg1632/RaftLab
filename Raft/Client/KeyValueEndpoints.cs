using Raft.Core;
using Raft.Dto;

namespace Raft.Client;

public static class KeyValueEndpoints
{
    public static void MapKeyValueEndpoints(
        this WebApplication app)
    {
        app.MapPost("/query", PostQueryAsync);
        app.MapGet("/query", GetQueryAsync);

        app.MapGet("/log", (RaftNode node) =>
            Results.Ok(node.GetUserLog()));
    }

    private static async Task<IResult> PostQueryAsync(
        HashtablePostInput request,
        KeyValueService service,
        CancellationToken cancellationToken)
    {
        var command = new RaftCommand(
            CommandType.Set,
            request.Key,
            request.Value
        );

        if (!command.IsValid())
        {
            return ValidationError(
                "body",
                "Invalid key or value"
            );
        }

        return await ExecuteAsync(
            command,
            service,
            cancellationToken
        );
    }

    private static async Task<IResult> GetQueryAsync(
        string? key,
        KeyValueService service,
        CancellationToken cancellationToken)
    {
        if (string.IsNullOrEmpty(key))
        {
            return ValidationError(
                "query",
                "Key cannot be empty"
            );
        }

        var command = new RaftCommand(
            CommandType.Get,
            key
        );

        return await ExecuteAsync(
            command,
            service,
            cancellationToken
        );
    }

    private static async Task<IResult> ExecuteAsync(
        RaftCommand command,
        KeyValueService service,
        CancellationToken cancellationToken)
    {
        try
        {
            var result = await service.ExecuteAsync(
                command,
                cancellationToken
            );

            if (!result.Success)
            {
                return Results.NotFound(new
                {
                    Error = result.Error
                });
            }

            return Results.Ok(
                new HashtablePostOutput(
                    command.Key!,
                    result.Value
                )
            );
        }
        catch (NotLeaderException ex)
        {
            return Results.Conflict(new
            {
                Error = ex.Message,
                LeaderId = ex.LeaderId
            });
        }
        catch (TimeoutException ex)
        {
            return Results.Json(
                new { Error = ex.Message },
                statusCode:
                    StatusCodes.Status504GatewayTimeout
            );
        }
    }

    private static IResult ValidationError(
        string location,
        string message)
    {
        return Results.Json(
            new
            {
                detail = new[]
                {
                    new
                    {
                        loc = new[] { location },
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