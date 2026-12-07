using Raft.Core;

namespace Raft.Dto;

public sealed record ClientEntryRequest(RaftCommand Command);