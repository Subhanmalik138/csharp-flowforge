using System.Text.Json;
using System.Text.Json.Serialization;

namespace FlowForge.Core;

/// <summary>
/// Checkpoint = everything needed to resume exactly where the engine left
/// off: open window state (including which windows already fired, so late
/// updates stay late updates), watermark, max-seen, dedupe ids and stats.
/// Written atomically (temp file + rename) so a crash mid-write cannot
/// corrupt the previous checkpoint. The window configuration is stored
/// too and checked on restore — resuming with different windows would
/// silently produce garbage.
/// </summary>
public static class Checkpoint
{
    public sealed class Data
    {
        public int Version { get; set; } = 1;
        public string WindowSpec { get; set; } = "";
        public string Aggregate { get; set; } = "";
        public long OutOfOrdernessMs { get; set; }
        public long AllowedLatenessMs { get; set; }
        public bool DedupeById { get; set; }
        public long? MaxSeenMs { get; set; }
        public long? WatermarkMs { get; set; }
        public List<WindowData> Windows { get; set; } = [];
        public List<string> SeenIds { get; set; } = [];
        public StatsData Stats { get; set; } = new();
    }

    public sealed class WindowData
    {
        public string Key { get; set; } = "";
        public long StartMs { get; set; }
        public long EndMs { get; set; }
        public long Count { get; set; }
        public double Sum { get; set; }
        public double Min { get; set; }
        public double Max { get; set; }
        public bool Emitted { get; set; }
    }

    public sealed class StatsData
    {
        public long Processed { get; set; }
        public long DuplicatesDropped { get; set; }
        public long LateAccepted { get; set; }
        public long LateDropped { get; set; }
        public long Emitted { get; set; }
        public long LateUpdatesEmitted { get; set; }
    }

    private static readonly JsonSerializerOptions JsonOpts = new()
    {
        WriteIndented = true,
        PropertyNamingPolicy = JsonNamingPolicy.SnakeCaseLower,
        DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull,
    };

    public static Data Capture(StreamEngine engine)
    {
        var o = engine.Options;
        return new Data
        {
            WindowSpec = o.Describe(),
            Aggregate = o.Aggregate.ToString().ToLowerInvariant(),
            OutOfOrdernessMs = o.OutOfOrdernessMs,
            AllowedLatenessMs = o.AllowedLatenessMs,
            DedupeById = o.DedupeById,
            MaxSeenMs = engine.MaxSeenMs == long.MinValue ? null : engine.MaxSeenMs,
            WatermarkMs = engine.WatermarkMs == long.MinValue ? null : engine.WatermarkMs,
            Windows = engine.States.Select(s => new WindowData
            {
                Key = s.Key,
                StartMs = s.Window.StartMs,
                EndMs = s.Window.EndMs,
                Count = s.Acc.Count,
                Sum = s.Acc.Sum,
                Min = s.Acc.Count == 0 ? 0 : s.Acc.Min,
                Max = s.Acc.Count == 0 ? 0 : s.Acc.Max,
                Emitted = s.Emitted,
            }).ToList(),
            SeenIds = engine.SeenIds.OrderBy(x => x, StringComparer.Ordinal).ToList(),
            Stats = new StatsData
            {
                Processed = engine.Stats.Processed,
                DuplicatesDropped = engine.Stats.DuplicatesDropped,
                LateAccepted = engine.Stats.LateAccepted,
                LateDropped = engine.Stats.LateDropped,
                Emitted = engine.Stats.Emitted,
                LateUpdatesEmitted = engine.Stats.LateUpdatesEmitted,
            },
        };
    }

    public static void Restore(StreamEngine engine, Data data)
    {
        if (data.Version != 1)
            throw new FlowForgeException($"unsupported checkpoint version {data.Version}");
        var o = engine.Options;
        if (data.WindowSpec != o.Describe()
            || data.Aggregate != o.Aggregate.ToString().ToLowerInvariant()
            || data.OutOfOrdernessMs != o.OutOfOrdernessMs
            || data.AllowedLatenessMs != o.AllowedLatenessMs
            || data.DedupeById != o.DedupeById)
            throw new FlowForgeException(
                $"checkpoint config ({data.WindowSpec}, {data.Aggregate}) does not match " +
                $"engine config ({o.Describe()}, {o.Aggregate.ToString().ToLowerInvariant()})");
        if (engine.Stats.Processed > 0 || engine.States.Count > 0)
            throw new FlowForgeException("restore into a fresh engine, not one with state");

        engine.MaxSeenMs = data.MaxSeenMs ?? long.MinValue;
        engine.WatermarkMs = data.WatermarkMs ?? long.MinValue;
        foreach (var w in data.Windows)
        {
            engine.States.Add(new StreamEngine.WindowState
            {
                Key = w.Key,
                Window = new TimeWindow(w.StartMs, w.EndMs),
                Emitted = w.Emitted,
                Acc = new Accumulator
                {
                    Count = w.Count,
                    Sum = w.Sum,
                    Min = w.Count == 0 ? double.PositiveInfinity : w.Min,
                    Max = w.Count == 0 ? double.NegativeInfinity : w.Max,
                },
            });
        }
        foreach (var id in data.SeenIds) engine.SeenIds.Add(id);
        engine.Stats.Processed = data.Stats.Processed;
        engine.Stats.DuplicatesDropped = data.Stats.DuplicatesDropped;
        engine.Stats.LateAccepted = data.Stats.LateAccepted;
        engine.Stats.LateDropped = data.Stats.LateDropped;
        engine.Stats.Emitted = data.Stats.Emitted;
        engine.Stats.LateUpdatesEmitted = data.Stats.LateUpdatesEmitted;
    }

    public static void Save(StreamEngine engine, string path)
    {
        string json = JsonSerializer.Serialize(Capture(engine), JsonOpts);
        string tmp = path + ".tmp";
        File.WriteAllText(tmp, json);
        File.Move(tmp, path, overwrite: true);
    }

    public static Data Load(string path)
    {
        if (!File.Exists(path))
            throw new FlowForgeException($"checkpoint not found: {path}");
        try
        {
            return JsonSerializer.Deserialize<Data>(File.ReadAllText(path), JsonOpts)
                ?? throw new FlowForgeException($"checkpoint is empty: {path}");
        }
        catch (JsonException ex)
        {
            throw new FlowForgeException($"checkpoint is corrupt: {ex.Message}");
        }
    }
}
