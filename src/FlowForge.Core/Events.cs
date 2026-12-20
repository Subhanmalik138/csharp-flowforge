namespace FlowForge.Core;

/// <summary>One event on the stream. Timestamps are event time (when it
/// happened), not arrival time — that distinction is the whole point of
/// the engine: results must not depend on network jitter.</summary>
public sealed record StreamEvent(
    long TimestampMs,
    string Key,
    double Value,
    string? Id = null,
    IReadOnlyDictionary<string, string>? Fields = null)
{
    public string Field(string name) =>
        Fields is not null && Fields.TryGetValue(name, out var v) ? v : "";
}

/// <summary>A half-open event-time window [StartMs, EndMs).</summary>
public readonly record struct TimeWindow(long StartMs, long EndMs)
{
    public long SizeMs => EndMs - StartMs;
    public bool Contains(long ts) => ts >= StartMs && ts < EndMs;
    public override string ToString() => $"[{StartMs}, {EndMs})";
}

/// <summary>Mergeable aggregate state for one (key, window) pair.
/// Mergeability is what makes session-window merging and checkpoint
/// restore exact instead of approximate.</summary>
public sealed class Accumulator
{
    public long Count { get; set; }
    public double Sum { get; set; }
    public double Min { get; set; } = double.PositiveInfinity;
    public double Max { get; set; } = double.NegativeInfinity;

    public double Avg => Count == 0 ? 0 : Sum / Count;

    public void Add(double value)
    {
        Count++;
        Sum += value;
        if (value < Min) Min = value;
        if (value > Max) Max = value;
    }

    public void Merge(Accumulator other)
    {
        Count += other.Count;
        Sum += other.Sum;
        if (other.Min < Min) Min = other.Min;
        if (other.Max > Max) Max = other.Max;
    }

    public Accumulator Clone() => new() { Count = Count, Sum = Sum, Min = Min, Max = Max };
}

public enum AggregateKind { Count, Sum, Avg, Min, Max }

public static class AggregateKinds
{
    public static double Project(this AggregateKind kind, Accumulator a) => kind switch
    {
        AggregateKind.Count => a.Count,
        AggregateKind.Sum => a.Sum,
        AggregateKind.Avg => a.Avg,
        AggregateKind.Min => a.Count == 0 ? 0 : a.Min,
        AggregateKind.Max => a.Count == 0 ? 0 : a.Max,
        _ => throw new ArgumentOutOfRangeException(nameof(kind)),
    };

    public static AggregateKind Parse(string s) => s.Trim().ToLowerInvariant() switch
    {
        "count" => AggregateKind.Count,
        "sum" => AggregateKind.Sum,
        "avg" or "mean" => AggregateKind.Avg,
        "min" => AggregateKind.Min,
        "max" => AggregateKind.Max,
        _ => throw new ArgumentException($"unknown aggregate '{s}' (count|sum|avg|min|max)"),
    };
}

/// <summary>One emitted window result. <see cref="IsLateUpdate"/> marks a
/// re-emission caused by a late event arriving inside allowed lateness:
/// downstream consumers upsert on (Key, Window).</summary>
public sealed record WindowResult(
    string Key,
    TimeWindow Window,
    Accumulator Stats,
    AggregateKind Aggregate,
    bool IsLateUpdate)
{
    public double Value => Aggregate.Project(Stats);
}

public sealed class FlowForgeException(string message) : Exception(message);
