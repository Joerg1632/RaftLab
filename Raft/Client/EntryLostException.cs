namespace Raft.Client;

public sealed class EntryLostException : Exception
{
    public EntryLostException()
        : base("entry_lost")
    {
    }
}