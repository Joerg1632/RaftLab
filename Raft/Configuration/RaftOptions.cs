namespace Raft.Configuration;

public sealed class RaftOptions
{
    public const string SectionName = "Raft";
    public string NodeId { get; set; } = string.Empty;
    public Dictionary<string, string> Nodes { get; set; } = new();
    public string? ListenUrl { get; set; }
    public Dictionary<string, string> RpcNodes { get; set; } = new();

    public string RpcAddress(string peerId) => RpcNodes.GetValueOrDefault(peerId) ?? Nodes[peerId];

    public int ElectionTimeoutMinMs { get; set; } = 1500;
    public int ElectionTimeoutMaxMs { get; set; } = 3000;
    public int HeartbeatIntervalMs { get; set; } = 300;
    public int WorkerTickMs { get; set; } = 50;
    public int RpcTimeoutMs { get; set; } = 700;
    public int AppendEntriesTimeoutMs { get; set; } = 1200;
    public int ApplyTimeoutMs { get; set; } = 3000;
    public int ResultPollIntervalMs { get; set; } = 50;
    public int MaxEntriesPerAppend { get; set; } = 100;
}
