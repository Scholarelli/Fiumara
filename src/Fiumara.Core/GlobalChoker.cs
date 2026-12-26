using System.Threading.Channels;
using Fiumara.Core.Events;
using Microsoft.Extensions.Logging;

namespace Fiumara.Core;

// Shares the upload slots among the peers of every torrent. It owns no peer: at each round it asks the torrents for
// theirs, decides, and tells them all. Between two rounds it gives out the slots that are free.
internal sealed partial class GlobalChoker(
    Func<IReadOnlyList<ChannelWriter<EngineEvent>>> runningTorrents,
    IChokerOptions options,
    ILogger<GlobalChoker> logger,
    TimeProvider timeProvider)
{
    // A loop answers at once: one that takes this long is in trouble, and must not hold up the others
    public static readonly TimeSpan AnswerTimeout = TimeSpan.FromSeconds(1);

    private enum Reason { Round, FreeSlots }

    private readonly Channel<Reason> _wakeUps = Channel.CreateUnbounded<Reason>();
    private readonly CancellationTokenSource _stopping = new();
    private ITimer? _timer;
    private Task _work = Task.CompletedTask;
    private PeerConnection? _optimistic;
    private long? _lastRotation;

    public void Start()
    {
        _timer = timeProvider.CreateTimer(_ => _wakeUps.Writer.TryWrite(Reason.Round), null, options.RechokeInterval,
            options.RechokeInterval);
        _work = Task.Run(RunAsync);
    }

    // Called by the loop of its torrent
    public void OnPeerInterested() => _wakeUps.Writer.TryWrite(Reason.FreeSlots);

    public async Task StopAsync()
    {
        _timer?.Dispose();
        await _stopping.CancelAsync();
        await _work;
    }

    private async Task RunAsync()
    {
        while (!_stopping.IsCancellationRequested)
            try
            {
                await _wakeUps.Reader.WaitToReadAsync(_stopping.Token);
                // However many they are, asking the torrents once is enough
                var isRound = false;
                while (_wakeUps.Reader.TryRead(out var reason))
                    isRound |= reason == Reason.Round;
                await ShareSlotsAsync(isRound);
            }
            catch (Exception) when (_stopping.IsCancellationRequested)
            {
            }
            catch (Exception e)
            {
                // The next round may go better. Without rounds, nobody would ever be choked or unchoked again.
                Log.RoundFailed(logger, e);
            }
    }

    private async Task ShareSlotsAsync(bool isRound)
    {
        var torrents = runningTorrents();
        var answers = await Task.WhenAll(torrents.Select(torrent => AskAsync(torrent, isRound)));
        List<ChokeCandidate> peers = [.. answers.SelectMany(answer => answer ?? [])];
        var decision = isRound ? Rechoke(peers) : Choker.FillFreeSlots(peers, options.UnchokeSlots, _optimistic);

        // The peers of a torrent that did not answer are not in the decision: they stay as they are
        foreach (var (torrent, answer) in torrents.Zip(answers))
            if (answer is not null)
                torrent.TryWrite(new SlotsGiven(decision));
    }

    private ChokeDecision Rechoke(List<ChokeCandidate> peers)
    {
        var now = timeProvider.GetTimestamp();
        var rotate = _lastRotation is null
                     || timeProvider.GetElapsedTime(_lastRotation.Value, now) >= options.OptimisticUnchokeInterval;
        var decision = Choker.Decide(peers, options.UnchokeSlots, _optimistic, rotate, Random.Shared, options.SeedingTurn);
        if (rotate || !ReferenceEquals(decision.Optimistic, _optimistic))
            _lastRotation = now;
        _optimistic = decision.Optimistic;
        return decision;
    }

    // Null when the torrent has stopped, or does not answer in time
    private async Task<IReadOnlyList<ChokeCandidate>?> AskAsync(ChannelWriter<EngineEvent> torrent, bool isRound)
    {
        // Without this option the rest of the round would run inside the loop of the torrent that answers last
        var answer = new TaskCompletionSource<IReadOnlyList<ChokeCandidate>>(
            TaskCreationOptions.RunContinuationsAsynchronously);
        if (!torrent.TryWrite(new PeersWanted(answer, isRound)))
            return null;

        try
        {
            return await answer.Task.WaitAsync(AnswerTimeout, timeProvider, _stopping.Token);
        }
        catch (TimeoutException)
        {
            Log.NoAnswer(logger, AnswerTimeout);
            return null;
        }
    }

    private static partial class Log
    {
        [LoggerMessage(7001, LogLevel.Error, "A round of the choker failed.")]
        public static partial void RoundFailed(ILogger logger, Exception exception);

        [LoggerMessage(7002, LogLevel.Warning, "A torrent did not name its peers within {Timeout}: the choker goes on without it.")]
        public static partial void NoAnswer(ILogger logger, TimeSpan timeout);
    }
}
