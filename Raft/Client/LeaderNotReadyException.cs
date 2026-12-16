namespace Raft.Client;

public sealed class LeaderNotReadyException : Exception
{
    public LeaderNotReadyException() : base("leader_not_ready") { }
}
