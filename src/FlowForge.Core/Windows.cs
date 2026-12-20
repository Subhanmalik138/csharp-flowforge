namespace FlowForge.Core;

/// <summary>Assigns an event timestamp to the fixed windows it belongs to.
/// Session windows are stateful (they merge), so they are handled inside
/// the engine rather than through this interface.</summary>
public interface IWindowAssigner
{
    string Describe();
    IEnumerable<TimeWindow> Assign(long timestampMs);
}

/// <summary>Non-overlapping windows of a fixed size, aligned to the epoch:
/// [0,60s), [60s,120s), ... Negative timestamps floor correctly.</summary>
public sealed class TumblingWindows(long sizeMs) : IWindowAssigner
{
    public long SizeMs { get; } = sizeMs > 0 ? sizeMs
        : throw new ArgumentException("window size must be positive");

    public string Describe() => $"tumbling({SizeMs}ms)";

    public IEnumerable<TimeWindow> Assign(long timestampMs)
    {
        long start = FloorDiv(timestampMs, SizeMs) * SizeMs;
        yield return new TimeWindow(start, start + SizeMs);
    }

    internal static long FloorDiv(long a, long b)
    {
        long q = a / b;
        if ((a % b != 0) && ((a < 0) != (b < 0))) q--;
        return q;
    }
}

/// <summary>Overlapping windows: a window of <c>size</c> starts every
/// <c>slide</c>. Each event lands in size/slide windows. Slide must divide
/// size so windows stay epoch-aligned and assignment is exact.</summary>
public sealed class SlidingWindows(long sizeMs, long slideMs) : IWindowAssigner
{
    public long SizeMs { get; } = sizeMs > 0 ? sizeMs
        : throw new ArgumentException("window size must be positive");
    public long SlideMs { get; } = slideMs > 0 && sizeMs % slideMs == 0 ? slideMs
        : throw new ArgumentException("slide must be positive and divide the window size");

    public string Describe() => $"sliding(size={SizeMs}ms, slide={SlideMs}ms)";

    public IEnumerable<TimeWindow> Assign(long timestampMs)
    {
        long lastStart = TumblingWindows.FloorDiv(timestampMs, SlideMs) * SlideMs;
        for (long start = lastStart; start > timestampMs - SizeMs; start -= SlideMs)
            yield return new TimeWindow(start, start + SizeMs);
    }
}

/// <summary>Parses duration specs like "500ms", "60s", "5m", "1h", or a bare
/// number of milliseconds.</summary>
public static class Durations
{
    public static long ParseMs(string spec)
    {
        spec = spec.Trim().ToLowerInvariant();
        (string suffix, long factor)[] units = [("ms", 1), ("s", 1_000), ("m", 60_000), ("h", 3_600_000)];
        foreach (var (suffix, factor) in units)
        {
            if (spec.EndsWith(suffix) && long.TryParse(spec[..^suffix.Length], out var n))
                return checked(n * factor);
        }
        if (long.TryParse(spec, out var bare)) return bare;
        throw new ArgumentException($"bad duration '{spec}' (try 500ms, 60s, 5m, 1h)");
    }

    /// <summary>Parses "tumbling:60s", "sliding:60s/10s", "session:30s".
    /// Returns the assigner, or null assigner + gap for session windows.</summary>
    public static (IWindowAssigner? Assigner, long SessionGapMs) ParseWindowSpec(string spec)
    {
        var parts = spec.Split(':', 2);
        if (parts.Length != 2) throw new ArgumentException(
            $"bad window spec '{spec}' (tumbling:60s | sliding:60s/10s | session:30s)");
        return parts[0].Trim().ToLowerInvariant() switch
        {
            "tumbling" => (new TumblingWindows(ParseMs(parts[1])), 0),
            "session" => (null, PositiveGap(parts[1])),
            "sliding" => Sliding(parts[1]),
            _ => throw new ArgumentException($"unknown window kind '{parts[0]}'"),
        };

        static long PositiveGap(string s)
        {
            long gap = ParseMs(s);
            return gap > 0 ? gap : throw new ArgumentException("session gap must be positive");
        }

        static (IWindowAssigner?, long) Sliding(string s)
        {
            var bits = s.Split('/', 2);
            if (bits.Length != 2) throw new ArgumentException("sliding spec is sliding:<size>/<slide>");
            return (new SlidingWindows(ParseMs(bits[0]), ParseMs(bits[1])), 0);
        }
    }
}
