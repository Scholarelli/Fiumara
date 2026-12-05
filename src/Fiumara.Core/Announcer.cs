namespace Fiumara.Core;

// When to announce to the tracker, and with which event. It does no I/O and keeps no timer: the event loop asks it at
// every tick whether an announce is due, sends it, and tells it how it went. Used only from the event loop.
internal sealed class Announcer(TimeSpan retryInterval, TimeProvider timeProvider)
{
    // A tracker answering with a tiny interval would otherwise get an announce at every tick
    public static readonly TimeSpan MinimumInterval = TimeSpan.FromMinutes(1);

    private long _waitingSince = timeProvider.GetTimestamp();
    private TimeSpan _wait = TimeSpan.Zero;
    private AnnounceEvent? _inFlight;
    private bool _failing;
    private bool _completedPending;

    // Only an answered started makes the tracker hand out our address, and only then is there a stopped to send
    public bool TrackerKnowsUs { get; private set; }

    // The event to announce now, or null when nothing is due or an announce is still waiting for its answer.
    // Every event returned must be followed by OnAnswered or OnFailed.
    public AnnounceEvent? TryBegin()
    {
        if (_inFlight is not null || timeProvider.GetElapsedTime(_waitingSince) < _wait)
            return null;

        _inFlight = !TrackerKnowsUs ? AnnounceEvent.Started
            : _completedPending ? AnnounceEvent.Completed
            : AnnounceEvent.None;
        return _inFlight;
    }

    public void OnAnswered(TimeSpan interval)
    {
        if (_inFlight == AnnounceEvent.Started)
            TrackerKnowsUs = true;
        if (_inFlight == AnnounceEvent.Completed)
            _completedPending = false;
        _inFlight = null;
        _failing = false;

        // Completed goes out at once, even when the download ended while another announce was waiting for its answer
        WaitFor(_completedPending ? TimeSpan.Zero : interval > MinimumInterval ? interval : MinimumInterval);
    }

    // The event is not lost: the next attempt carries it again
    public void OnFailed()
    {
        _inFlight = null;
        _failing = true;
        WaitFor(retryInterval);
    }

    // The download ended during this run. A torrent complete from the start never calls this, and never sends completed.
    public void OnDownloadCompleted()
    {
        _completedPending = true;
        if (!_failing)
            WaitFor(TimeSpan.Zero);
    }

    private void WaitFor(TimeSpan wait)
    {
        _waitingSince = timeProvider.GetTimestamp();
        _wait = wait;
    }
}
