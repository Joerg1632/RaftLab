namespace Raft.Client;

public sealed class NotLeaderException : Exception
{
    public string? LeaderId { get; }

    public NotLeaderException(string? leaderId)
        : base("This node is not the leader")
    {
        LeaderId = leaderId;
    }
}