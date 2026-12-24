namespace Fiumara.Core;

public enum TorrentState
{
    NotStarted,
    Checking,   // reading what an earlier run left on disk
    Running,
    Stopped,
    Failed
}
