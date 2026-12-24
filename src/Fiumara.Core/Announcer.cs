namespace Fiumara.Core;

// When to announce, to which tracker and with which event. It does no I/O and keeps no timer: the event loop asks it at
// every tick whether an announce is due, sends it, and tells it how it went. Used only from the event loop.
internal sealed class Announcer(IEnumerable<Uri> trackers, TimeSpan retryInterval, TimeProvider timeProvider)
{
    // A tracker answering with a tiny interval would otherwise get an announce at every tick
    public static readonly TimeSpan MinimumInterval = TimeSpan.FromMinutes(1);

    private sealed class Tracker(Uri address)
    {
        public Uri Address { get; } = address;
        public bool KnowsUs { get; set; }
        public bool KnowsWeCompleted { get; set; }
    }

    private readonly Tracker[] _trackers = [.. trackers.Select(address => new Tracker(address))];
    private int _current;
    private long _waitingSince = timeProvider.GetTimestamp();
    private TimeSpan _wait = TimeSpan.Zero;
    private AnnounceEvent? _inFlight;
    private bool _completed;

    // The last time we asked them all, no tracker answered
    public bool AllFailed { get; private set; }

    // Only an answered started makes a tracker hand out our address, and only then is there a stopped to send
    public IEnumerable<Uri> TrackersThatKnowUs => _trackers.Where(t => t.KnowsUs).Select(t => t.Address);

    // The announce to send now, or null when nothing is due or one is still waiting for its answer.
    // Every announce returned must be followed by OnAnswered or OnFailed.
    public (Uri Tracker, AnnounceEvent Event)? TryBegin()
    {
        if (_trackers.Length == 0 || _inFlight is not null || timeProvider.GetElapsedTime(_waitingSince) < _wait)
            return null;

        var tracker = _trackers[_current];
        var announceEvent = !tracker.KnowsUs ? AnnounceEvent.Started
            : _completed && !tracker.KnowsWeCompleted ? AnnounceEvent.Completed
            : AnnounceEvent.None;
        _inFlight = announceEvent;
        return (tracker.Address, announceEvent);
    }

    public void OnAnswered(TimeSpan interval)
    {
        var tracker = _trackers[_current];
        tracker.KnowsUs = true;
        if (_inFlight == AnnounceEvent.Completed)
            tracker.KnowsWeCompleted = true;
        _inFlight = null;
        AllFailed = false;
        // BEP 12: every announce starts from the first tracker again
        _current = 0;

        // Completed goes out at once, even when the download ended while another announce was waiting for its answer
        WaitFor(_completed && !tracker.KnowsWeCompleted ? TimeSpan.Zero
            : interval > MinimumInterval ? interval : MinimumInterval);
    }

    // The next tracker is due at once, and once there is none left, the first one again after a while
    public void OnFailed()
    {
        _inFlight = null;
        _current = (_current + 1) % _trackers.Length;
        AllFailed = _current == 0;
        WaitFor(AllFailed ? retryInterval : TimeSpan.Zero);
    }

    // The download ended during this run. A torrent complete from the start never calls this, and never sends completed.
    public void OnDownloadCompleted()
    {
        _completed = true;
        if (!AllFailed)
            WaitFor(TimeSpan.Zero);
    }

    private void WaitFor(TimeSpan wait)
    {
        _waitingSince = timeProvider.GetTimestamp();
        _wait = wait;
    }
}
