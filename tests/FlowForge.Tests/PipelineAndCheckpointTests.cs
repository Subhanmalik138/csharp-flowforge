using FlowForge.Core;

namespace FlowForge.Tests;

public class PipelineTests
{
    private static Pipeline Make() => Pipeline.Create(new EngineOptions
    {
        Assigner = new TumblingWindows(60_000),
        Aggregate = AggregateKind.Sum,
    });

    private static StreamEvent Ev(long ts, string key, double value,
        params (string, string)[] fields) =>
        new(ts, key, value, null, fields.ToDictionary(f => f.Item1, f => f.Item2));

    [Fact]
    public void FilterAndWhereFieldDropEvents()
    {
        var p = Make().WhereField("region", "eu").Filter(ev => ev.Value > 0);
        p.Process(Ev(1_000, "a", 5, ("region", "eu")));
        p.Process(Ev(2_000, "a", 5, ("region", "us")));
        p.Process(Ev(3_000, "a", -1, ("region", "eu")));
        Assert.Equal(5, p.Flush().Single().Value);
        Assert.Equal(2, p.FilteredOut);
    }

    [Fact]
    public void KeyByFieldRegroupsAndDropsMissing()
    {
        var p = Make().KeyByField("user");
        p.Process(Ev(1_000, "sensor", 5, ("user", "u1")));
        p.Process(Ev(2_000, "sensor", 7, ("user", "u2")));
        p.Process(Ev(3_000, "sensor", 9));
        var fired = p.Flush();
        Assert.Equal(2, fired.Count);
        Assert.Equal(1, p.FilteredOut);
    }

    [Fact]
    public void MapValueTransformsBeforeAggregation()
    {
        var p = Make().MapValue(v => v * 2);
        p.Process(Ev(1_000, "a", 3));
        Assert.Equal(6, p.Flush().Single().Value);
    }
}

public class JsonlTests
{
    [Fact]
    public void ParsesEpochMsAndFields()
    {
        var ev = JsonlEvents.ParseLine(
            """{"ts": 1000, "key": "a", "value": 2.5, "id": "x", "region": "eu"}""");
        Assert.Equal(1000, ev.TimestampMs);
        Assert.Equal("a", ev.Key);
        Assert.Equal(2.5, ev.Value);
        Assert.Equal("x", ev.Id);
        Assert.Equal("eu", ev.Field("region"));
    }

    [Fact]
    public void ParsesIso8601Timestamp()
    {
        var ev = JsonlEvents.ParseLine(
            """{"ts": "2026-12-20T10:00:00Z", "key": "a", "value": 1}""");
        Assert.Equal(
            DateTimeOffset.Parse("2026-12-20T10:00:00Z").ToUnixTimeMilliseconds(),
            ev.TimestampMs);
    }

    [Fact]
    public void ErrorsCarryLineNumbers()
    {
        using var reader = new StringReader(
            "{\"ts\": 1, \"key\": \"a\", \"value\": 1}\nnot json\n");
        var ex = Assert.Throws<FlowForgeException>(
            () => JsonlEvents.Read(reader).ToList());
        Assert.Contains("line 2", ex.Message);
    }

    [Fact]
    public void MissingFieldsAreRejected()
    {
        Assert.Throws<FlowForgeException>(
            () => JsonlEvents.ParseLine("""{"key": "a", "value": 1}"""));
        Assert.Throws<FlowForgeException>(
            () => JsonlEvents.ParseLine("""{"ts": 1, "value": 1}"""));
        Assert.Throws<FlowForgeException>(
            () => JsonlEvents.ParseLine("""{"ts": 1, "key": "a"}"""));
    }

    [Fact]
    public void SkipsBlankAndCommentLines()
    {
        using var reader = new StringReader(
            "# comment\n\n{\"ts\": 1, \"key\": \"a\", \"value\": 1}\n");
        Assert.Single(JsonlEvents.Read(reader).ToList());
    }

    [Fact]
    public void FormatResultIsValidJson()
    {
        var r = new WindowResult("a", new TimeWindow(0, 60_000),
            new Accumulator { Count = 2, Sum = 3, Min = 1, Max = 2 },
            AggregateKind.Avg, IsLateUpdate: true);
        using var doc = System.Text.Json.JsonDocument.Parse(JsonlEvents.FormatResult(r));
        Assert.Equal(1.5, doc.RootElement.GetProperty("value").GetDouble());
        Assert.True(doc.RootElement.GetProperty("late_update").GetBoolean());
    }
}

public class CheckpointTests
{
    private static EngineOptions Options() => new()
    {
        Assigner = new TumblingWindows(60_000),
        Aggregate = AggregateKind.Sum,
        AllowedLatenessMs = 30_000,
        DedupeById = true,
    };

    private static StreamEvent Ev(long ts, string key, double value, string? id = null) =>
        new(ts, key, value, id);

    [Fact]
    public void RestoreResumesExactlyWhereItLeftOff()
    {
        var first = new StreamEngine(Options());
        first.Process(Ev(10_000, "a", 1, "e1"));
        first.Process(Ev(61_000, "a", 10, "e2"));   // fires [0,60s)
        var data = Checkpoint.Capture(first);

        var resumed = new StreamEngine(Options());
        Checkpoint.Restore(resumed, data);

        // Late update still recognised as late after restore.
        var late = resumed.Process(Ev(20_000, "a", 2, "e3"));
        Assert.True(Assert.Single(late).IsLateUpdate);
        Assert.Equal(3, late[0].Value);
        // Dedupe ids survive the checkpoint.
        Assert.Empty(resumed.Process(Ev(61_000, "a", 10, "e2")));
        Assert.Equal(1, resumed.Stats.DuplicatesDropped);
        // Stats carry over.
        Assert.Equal(3, resumed.Stats.Processed);
    }

    [Fact]
    public void SplitRunMatchesSingleRun()
    {
        var events = new[]
        {
            Ev(5_000, "a", 1), Ev(15_000, "b", 2), Ev(65_000, "a", 4),
            Ev(25_000, "a", 8), Ev(125_000, "b", 16), Ev(70_000, "a", 32),
        };
        var whole = new StreamEngine(Options());
        var expectedRaw = new List<WindowResult>();
        foreach (var ev in events) expectedRaw.AddRange(whole.Process(ev));
        expectedRaw.AddRange(whole.Flush());
        var expected = expectedRaw
            .Select(r => (r.Key, r.Window, r.Value, r.IsLateUpdate)).ToList();

        var part = new StreamEngine(Options());
        var actual = events.Take(3).SelectMany(part.Process).ToList();
        var resumed = new StreamEngine(Options());
        Checkpoint.Restore(resumed, Checkpoint.Capture(part));
        actual.AddRange(events.Skip(3).SelectMany(resumed.Process));
        actual.AddRange(resumed.Flush());

        Assert.Equal(expected,
            actual.Select(r => (r.Key, r.Window, r.Value, r.IsLateUpdate)).ToList());
    }

    [Fact]
    public void ConfigMismatchIsRejected()
    {
        var e = new StreamEngine(Options());
        e.Process(Ev(1_000, "a", 1));
        var data = Checkpoint.Capture(e);
        var other = new StreamEngine(new EngineOptions
        {
            Assigner = new TumblingWindows(30_000),
        });
        Assert.Throws<FlowForgeException>(() => Checkpoint.Restore(other, data));
    }

    [Fact]
    public void SaveAndLoadRoundTripThroughDisk()
    {
        string path = Path.Combine(Path.GetTempPath(), $"flowforge-{Guid.NewGuid():N}.json");
        try
        {
            var e = new StreamEngine(Options());
            e.Process(Ev(10_000, "a", 3, "e1"));
            Checkpoint.Save(e, path);
            Assert.False(File.Exists(path + ".tmp")); // atomic rename cleaned up

            var resumed = new StreamEngine(Options());
            Checkpoint.Restore(resumed, Checkpoint.Load(path));
            Assert.Equal(3, resumed.Flush().Single().Value);
        }
        finally { File.Delete(path); }
    }

    [Fact]
    public void MissingCheckpointIsACleanError() =>
        Assert.Throws<FlowForgeException>(
            () => Checkpoint.Load("/nonexistent/flowforge-checkpoint.json"));
}
