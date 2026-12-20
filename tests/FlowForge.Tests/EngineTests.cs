using FlowForge.Core;

namespace FlowForge.Tests;

public class WindowAssignerTests
{
    [Fact]
    public void Tumbling_AlignsToEpoch()
    {
        var w = new TumblingWindows(60_000);
        Assert.Equal(new TimeWindow(60_000, 120_000), w.Assign(95_000).Single());
        Assert.Equal(new TimeWindow(0, 60_000), w.Assign(0).Single());
        Assert.Equal(new TimeWindow(60_000, 120_000), w.Assign(60_000).Single());
    }

    [Fact]
    public void Tumbling_NegativeTimestampsFloor()
    {
        var w = new TumblingWindows(60_000);
        Assert.Equal(new TimeWindow(-60_000, 0), w.Assign(-1).Single());
    }

    [Fact]
    public void Sliding_EventLandsInSizeOverSlideWindows()
    {
        var w = new SlidingWindows(60_000, 20_000);
        var windows = w.Assign(50_000).OrderBy(x => x.StartMs).ToList();
        Assert.Equal(
            [new TimeWindow(0, 60_000), new TimeWindow(20_000, 80_000), new TimeWindow(40_000, 100_000)],
            windows);
    }

    [Fact]
    public void Sliding_RejectsNonDividingSlide() =>
        Assert.Throws<ArgumentException>(() => new SlidingWindows(60_000, 25_000));

    [Theory]
    [InlineData("500ms", 500)]
    [InlineData("60s", 60_000)]
    [InlineData("5m", 300_000)]
    [InlineData("1h", 3_600_000)]
    [InlineData("42", 42)]
    public void Durations_Parse(string spec, long expected) =>
        Assert.Equal(expected, Durations.ParseMs(spec));

    [Fact]
    public void WindowSpec_ParsesAllKinds()
    {
        Assert.IsType<TumblingWindows>(Durations.ParseWindowSpec("tumbling:60s").Assigner);
        Assert.IsType<SlidingWindows>(Durations.ParseWindowSpec("sliding:60s/10s").Assigner);
        var (assigner, gap) = Durations.ParseWindowSpec("session:30s");
        Assert.Null(assigner);
        Assert.Equal(30_000, gap);
        Assert.Throws<ArgumentException>(() => Durations.ParseWindowSpec("hopping:60s"));
    }
}

public class EngineTests
{
    private static StreamEngine Tumbling(
        long sizeMs = 60_000, long outOfOrder = 0, long lateness = 0,
        AggregateKind agg = AggregateKind.Sum, bool dedupe = false) =>
        new(new EngineOptions
        {
            Assigner = new TumblingWindows(sizeMs),
            OutOfOrdernessMs = outOfOrder,
            AllowedLatenessMs = lateness,
            Aggregate = agg,
            DedupeById = dedupe,
        });

    private static StreamEvent Ev(long ts, string key, double value, string? id = null) =>
        new(ts, key, value, id);

    [Fact]
    public void WindowFiresWhenWatermarkReachesEnd()
    {
        var e = Tumbling();
        Assert.Empty(e.Process(Ev(10_000, "a", 1)));
        Assert.Empty(e.Process(Ev(50_000, "a", 2)));
        var fired = e.Process(Ev(60_000, "a", 4));
        var r = Assert.Single(fired);
        Assert.Equal(new TimeWindow(0, 60_000), r.Window);
        Assert.Equal(3, r.Value);
        Assert.Equal(2, r.Stats.Count);
        Assert.False(r.IsLateUpdate);
    }

    [Fact]
    public void OutOfOrderWithinBoundIsNotLate()
    {
        var e = Tumbling(outOfOrder: 10_000);
        e.Process(Ev(65_000, "a", 100));       // watermark = 55s
        Assert.Empty(e.Process(Ev(58_000, "a", 1))); // still on time
        var fired = e.Process(Ev(75_000, "a", 100)); // watermark = 65s
        Assert.Contains(fired, r => r.Window.StartMs == 0 && r.Value == 1);
    }

    [Fact]
    public void LateWithinLatenessReemitsAsUpdate()
    {
        var e = Tumbling(lateness: 30_000);
        e.Process(Ev(10_000, "a", 1));
        e.Process(Ev(61_000, "a", 10));        // fires [0,60s) = 1
        var late = e.Process(Ev(20_000, "a", 2));
        var r = Assert.Single(late);
        Assert.True(r.IsLateUpdate);
        Assert.Equal(3, r.Value);
        Assert.Equal(1, e.Stats.LateAccepted);
        Assert.Equal(1, e.Stats.LateUpdatesEmitted);
    }

    [Fact]
    public void LatePastLatenessIsDroppedAndCounted()
    {
        var e = Tumbling(lateness: 10_000);
        e.Process(Ev(10_000, "a", 1));
        e.Process(Ev(80_000, "a", 10));        // watermark 80s > 60+10
        Assert.Empty(e.Process(Ev(20_000, "a", 2)));
        Assert.Equal(1, e.Stats.LateDropped);
        Assert.Equal(0, e.OpenWindows == 1 ? 0 : 1); // only [60,120) remains
    }

    [Fact]
    public void KeysAreAggregatedSeparately()
    {
        var e = Tumbling(agg: AggregateKind.Avg);
        e.Process(Ev(1_000, "a", 10));
        e.Process(Ev(2_000, "b", 100));
        e.Process(Ev(3_000, "a", 20));
        var fired = e.Flush();
        Assert.Equal(15, fired.Single(r => r.Key == "a").Value);
        Assert.Equal(100, fired.Single(r => r.Key == "b").Value);
    }

    [Theory]
    [InlineData(AggregateKind.Count, 3)]
    [InlineData(AggregateKind.Sum, 12)]
    [InlineData(AggregateKind.Avg, 4)]
    [InlineData(AggregateKind.Min, 1)]
    [InlineData(AggregateKind.Max, 6)]
    public void AggregatesProject(AggregateKind kind, double expected)
    {
        var e = Tumbling(agg: kind);
        e.Process(Ev(1_000, "a", 5));
        e.Process(Ev(2_000, "a", 1));
        e.Process(Ev(3_000, "a", 6));
        Assert.Equal(expected, e.Flush().Single().Value);
    }

    [Fact]
    public void SlidingWindowsCountEventInEachWindow()
    {
        var e = new StreamEngine(new EngineOptions
        {
            Assigner = new SlidingWindows(60_000, 30_000),
            Aggregate = AggregateKind.Count,
        });
        e.Process(Ev(45_000, "a", 1));
        var fired = e.Flush().OrderBy(r => r.Window.StartMs).ToList();
        Assert.Equal(2, fired.Count);
        Assert.All(fired, r => Assert.Equal(1, r.Value));
    }

    [Fact]
    public void DedupeDropsRepeatedIdsOnly()
    {
        var e = Tumbling(dedupe: true);
        e.Process(Ev(1_000, "a", 5, "x"));
        e.Process(Ev(1_000, "a", 5, "x"));
        e.Process(Ev(2_000, "a", 5));          // no id: never deduped
        Assert.Equal(10, e.Flush().Single().Value);
        Assert.Equal(1, e.Stats.DuplicatesDropped);
    }

    [Fact]
    public void WatermarkNeverMovesBackwards()
    {
        var e = Tumbling();
        e.Process(Ev(100_000, "a", 1));
        Assert.Equal(100_000, e.Watermark);
        e.Process(Ev(5_000, "b", 1));          // very late, dropped (lateness 0)
        Assert.Equal(100_000, e.Watermark);
        Assert.Equal(1, e.Stats.LateDropped);
    }

    [Fact]
    public void AdvanceWatermarkFiresIdleWindows()
    {
        var e = Tumbling();
        e.Process(Ev(10_000, "a", 7));
        var fired = e.AdvanceWatermarkTo(60_000);
        Assert.Equal(7, Assert.Single(fired).Value);
        Assert.Empty(e.AdvanceWatermarkTo(30_000)); // backwards: no-op
    }

    [Fact]
    public void FlushFiresInEndThenKeyOrder()
    {
        var e = Tumbling(outOfOrder: 120_000); // nothing fires early
        e.Process(Ev(70_000, "b", 1));
        e.Process(Ev(10_000, "z", 1));
        e.Process(Ev(10_000, "a", 1));
        var fired = e.Flush();
        Assert.Equal(["a", "z", "b"], fired.Select(r => r.Key).ToArray());
    }

    [Fact]
    public void EmittedStatsAreSnapshotsNotLiveState()
    {
        var e = Tumbling(lateness: 60_000);
        e.Process(Ev(10_000, "a", 1));
        var first = e.Process(Ev(61_000, "a", 1)).Single();
        e.Process(Ev(20_000, "a", 100));       // late update mutates state
        Assert.Equal(1, first.Value);          // earlier emission unchanged
    }

    [Fact]
    public void InvalidEventsAreRejected()
    {
        var e = Tumbling();
        Assert.Throws<FlowForgeException>(() => e.Process(Ev(0, "", 1)));
        Assert.Throws<FlowForgeException>(() => e.Process(Ev(0, "a", double.NaN)));
    }

    [Fact]
    public void OptionsAreValidated()
    {
        Assert.Throws<ArgumentException>(() => new StreamEngine(new EngineOptions()));
        Assert.Throws<ArgumentException>(() => new StreamEngine(new EngineOptions
        {
            Assigner = new TumblingWindows(1000),
            SessionGapMs = 1000,
        }));
    }
}

public class SessionWindowTests
{
    private static StreamEngine Sessions(long gapMs = 30_000, long lateness = 0) =>
        new(new EngineOptions { SessionGapMs = gapMs, AllowedLatenessMs = lateness });

    private static StreamEvent Ev(long ts, string key, double value) => new(ts, key, value);

    [Fact]
    public void NearbyEventsFormOneSession()
    {
        var e = Sessions();
        e.Process(Ev(0, "u", 1));
        e.Process(Ev(20_000, "u", 2));
        e.Process(Ev(45_000, "u", 4));
        var r = e.Flush().Single();
        Assert.Equal(new TimeWindow(0, 75_000), r.Window);
        Assert.Equal(7, r.Value);
        Assert.Equal(3, r.Stats.Count);
    }

    [Fact]
    public void GapSplitsSessions()
    {
        var e = Sessions();
        var fired = new List<WindowResult>();
        fired.AddRange(e.Process(Ev(0, "u", 1)));
        fired.AddRange(e.Process(Ev(60_000, "u", 2))); // 60s later, gap is 30s
        fired.AddRange(e.Flush());
        fired = fired.OrderBy(r => r.Window.StartMs).ToList();
        Assert.Equal(2, fired.Count);
        Assert.Equal(new TimeWindow(0, 30_000), fired[0].Window);
        Assert.Equal(new TimeWindow(60_000, 90_000), fired[1].Window);
    }

    [Fact]
    public void BridgingEventMergesTwoSessions()
    {
        var e = Sessions(lateness: 60_000);    // first session fires, state kept
        e.Process(Ev(0, "u", 1));              // [0,30)
        e.Process(Ev(50_000, "u", 2));         // [50,80), fires [0,30)
        var bridged = e.Process(Ev(25_000, "u", 4)); // [25,55) bridges both
        var r = bridged.Single();
        Assert.True(r.IsLateUpdate);
        Assert.Equal(new TimeWindow(0, 80_000), r.Window);
        Assert.Equal(7, r.Value);
    }

    [Fact]
    public void SessionsArePerKey()
    {
        var e = Sessions();
        e.Process(Ev(0, "a", 1));
        e.Process(Ev(5_000, "b", 2));
        Assert.Equal(2, e.Flush().Count);
    }

    [Fact]
    public void SessionFiresWhenWatermarkPassesGap()
    {
        var e = Sessions();
        e.Process(Ev(0, "u", 1));
        var fired = e.Process(Ev(100_000, "other", 9)); // watermark 100s
        Assert.Contains(fired, r => r.Key == "u" && r.Window == new TimeWindow(0, 30_000));
    }
}
