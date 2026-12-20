namespace FlowForge.Core;

public sealed class EngineOptions
{
    /// <summary>Fixed-window assigner; null means session windows.</summary>
    public IWindowAssigner? Assigner { get; init; }
    public long SessionGapMs { get; init; }
    public AggregateKind Aggregate { get; init; } = AggregateKind.Sum;
    /// <summary>Watermark = max event time seen − this bound. Events may
    /// arrive out of order by up to this much without being late.</summary>
    public long OutOfOrdernessMs { get; init; }
    /// <summary>After a window fires, late events are still accepted (and
    /// re-emitted as updates) until watermark passes end + lateness.</summary>
    public long AllowedLatenessMs { get; init; }
    /// <summary>Drop events whose Id was already seen (at-least-once input).</summary>
    public bool DedupeById { get; init; }

    public void Validate()
    {
        if (Assigner is null && SessionGapMs <= 0)
            throw new ArgumentException("set an assigner or a positive session gap");
        if (Assigner is not null && SessionGapMs > 0)
            throw new ArgumentException("choose fixed windows or session windows, not both");
        if (OutOfOrdernessMs < 0 || AllowedLatenessMs < 0)
            throw new ArgumentException("out-of-orderness and lateness must be >= 0");
    }

    public string Describe() => Assigner?.Describe() ?? $"session(gap={SessionGapMs}ms)";
}

public sealed class EngineStats
{
    public long Processed { get; internal set; }
    public long DuplicatesDropped { get; internal set; }
    public long LateAccepted { get; internal set; }
    public long LateDropped { get; internal set; }
    public long Emitted { get; internal set; }
    public long LateUpdatesEmitted { get; internal set; }
}

/// <summary>
/// Single-threaded event-time stream processor. Determinism is a feature:
/// the same event sequence always produces the same emissions, which is
/// what makes checkpoint/restore and replay testable.
///
/// Semantics (Flink-style):
///  - watermark advances to maxSeen − outOfOrderness, never backwards;
///  - a window fires when the watermark reaches its end;
///  - a late event inside allowed lateness updates the window and
///    re-emits immediately with IsLateUpdate set;
///  - a late event past allowed lateness is dropped and counted;
///  - window state is purged once watermark ≥ end + allowedLateness.
/// </summary>
public sealed class StreamEngine
{
    internal sealed class WindowState
    {
        public required string Key;
        public required TimeWindow Window;
        public Accumulator Acc = new();
        public bool Emitted;
    }

    private readonly EngineOptions _options;
    internal readonly List<WindowState> States = [];
    internal readonly HashSet<string> SeenIds = [];
    internal long MaxSeenMs = long.MinValue;
    internal long WatermarkMs = long.MinValue;

    public StreamEngine(EngineOptions options)
    {
        options.Validate();
        _options = options;
    }

    public EngineOptions Options => _options;
    public EngineStats Stats { get; } = new();
    public long? Watermark => WatermarkMs == long.MinValue ? null : WatermarkMs;
    public int OpenWindows => States.Count;

    public IReadOnlyList<WindowResult> Process(StreamEvent ev)
    {
        ArgumentNullException.ThrowIfNull(ev);
        if (string.IsNullOrEmpty(ev.Key))
            throw new FlowForgeException("event key must not be empty");
        if (double.IsNaN(ev.Value) || double.IsInfinity(ev.Value))
            throw new FlowForgeException($"event value must be finite, got {ev.Value}");

        if (_options.DedupeById && ev.Id is not null && !SeenIds.Add(ev.Id))
        {
            Stats.DuplicatesDropped++;
            return [];
        }

        Stats.Processed++;
        if (ev.TimestampMs > MaxSeenMs) MaxSeenMs = ev.TimestampMs;
        long candidate = MaxSeenMs - _options.OutOfOrdernessMs;
        if (candidate > WatermarkMs) WatermarkMs = candidate;

        var results = new List<WindowResult>();
        if (_options.Assigner is not null) AssignFixed(ev, results);
        else AssignSession(ev, results);

        Sweep(results);
        return results;
    }

    /// <summary>Advance the watermark explicitly (idle source / heartbeat).
    /// Never moves backwards.</summary>
    public IReadOnlyList<WindowResult> AdvanceWatermarkTo(long timestampMs)
    {
        if (timestampMs > WatermarkMs) WatermarkMs = timestampMs;
        var results = new List<WindowResult>();
        Sweep(results);
        return results;
    }

    /// <summary>End of bounded input: fire every window that has not fired,
    /// in (end, start, key) order. State is kept so a later checkpoint
    /// still knows what was emitted.</summary>
    public IReadOnlyList<WindowResult> Flush()
    {
        var results = new List<WindowResult>();
        foreach (var s in Ordered(States.Where(s => !s.Emitted)))
            Emit(s, results, lateUpdate: false);
        return results;
    }

    private void AssignFixed(StreamEvent ev, List<WindowResult> results)
    {
        bool anyAccepted = false, anyLate = false;
        foreach (var window in _options.Assigner!.Assign(ev.TimestampMs))
        {
            if (WatermarkMs >= window.EndMs + _options.AllowedLatenessMs)
                continue; // too late for this window
            anyAccepted = true;
            var state = Find(ev.Key, window);
            if (state is null)
            {
                state = new WindowState { Key = ev.Key, Window = window };
                States.Add(state);
            }
            state.Acc.Add(ev.Value);
            if (state.Emitted)
            {
                anyLate = true;
                Emit(state, results, lateUpdate: true);
            }
        }
        if (!anyAccepted) Stats.LateDropped++;
        else if (anyLate) Stats.LateAccepted++;
    }

    private void AssignSession(StreamEvent ev, List<WindowResult> results)
    {
        var mine = new TimeWindow(ev.TimestampMs, ev.TimestampMs + _options.SessionGapMs);

        // Work out the merged interval first: absorbing sessions and then
        // discovering the result is too late would destroy live state.
        var bounds = mine;
        bool grew = true;
        while (grew)
        {
            grew = false;
            foreach (var s in States)
            {
                if (s.Key != ev.Key || !Overlaps(s.Window, bounds)) continue;
                var wider = new TimeWindow(
                    Math.Min(bounds.StartMs, s.Window.StartMs),
                    Math.Max(bounds.EndMs, s.Window.EndMs));
                if (wider != bounds) { bounds = wider; grew = true; }
            }
        }
        if (WatermarkMs >= bounds.EndMs + _options.AllowedLatenessMs)
        {
            Stats.LateDropped++;
            return;
        }

        var merged = new WindowState { Key = ev.Key, Window = bounds };
        merged.Acc.Add(ev.Value);
        bool wasEmitted = false;
        for (int i = States.Count - 1; i >= 0; i--)
        {
            var s = States[i];
            if (s.Key != ev.Key || !Overlaps(s.Window, bounds)) continue;
            merged.Acc.Merge(s.Acc);
            wasEmitted |= s.Emitted;
            States.RemoveAt(i);
        }
        merged.Emitted = wasEmitted;
        States.Add(merged);
        if (wasEmitted)
        {
            Stats.LateAccepted++;
            Emit(merged, results, lateUpdate: true);
        }
    }

    private static bool Overlaps(TimeWindow a, TimeWindow b) =>
        a.StartMs < b.EndMs && b.StartMs < a.EndMs;

    private WindowState? Find(string key, TimeWindow window) =>
        States.FirstOrDefault(s => s.Key == key && s.Window == window);

    private void Sweep(List<WindowResult> results)
    {
        foreach (var s in Ordered(States.Where(s => !s.Emitted && WatermarkMs >= s.Window.EndMs)))
            Emit(s, results, lateUpdate: false);
        States.RemoveAll(s => WatermarkMs >= s.Window.EndMs + _options.AllowedLatenessMs);
    }

    private static IEnumerable<WindowState> Ordered(IEnumerable<WindowState> states) =>
        states.OrderBy(s => s.Window.EndMs)
              .ThenBy(s => s.Window.StartMs)
              .ThenBy(s => s.Key, StringComparer.Ordinal)
              .ToList();

    private void Emit(WindowState s, List<WindowResult> results, bool lateUpdate)
    {
        s.Emitted = true;
        Stats.Emitted++;
        if (lateUpdate) Stats.LateUpdatesEmitted++;
        // Clone: callers must not see later mutations of live state.
        results.Add(new WindowResult(s.Key, s.Window, s.Acc.Clone(), _options.Aggregate, lateUpdate));
    }
}
