using FlowForge.Core;

// flowforge — event-time stream processing CLI
// Exit codes: 0 ok, 1 usage error, 2 bad input data.

if (args.Length == 0 || args[0] is "-h" or "--help" or "help")
{
    Console.WriteLine("""
        flowforge — event-time windowed aggregation over JSONL event streams

        Usage:
          flowforge demo [--json]
          flowforge run --input <events.jsonl|-> --window <spec> [options]
          flowforge validate --input <events.jsonl|->

        Window specs:  tumbling:60s   sliding:60s/10s   session:30s
        Options:
          --agg count|sum|avg|min|max   aggregate to emit (default sum)
          --out-of-order 5s             watermark lag behind max event time
          --lateness 10s                allowed lateness after a window fires
          --dedupe                      drop repeated event ids
          --key-by <field>              group by a field instead of "key"
          --where <field=value>         keep only matching events
          --checkpoint <file>           save state at end of run
          --restore <file>              resume from a checkpoint
          --json                        emit results as JSON lines
          --no-flush                    do not fire open windows at end of input

        Input lines: {"ts": <epoch-ms|ISO-8601>, "key": "...", "value": n, ...}
        """);
    return args.Length == 0 ? 1 : 0;
}

try
{
    return args[0] switch
    {
        "demo" => Demo(args[1..]),
        "run" => Run(args[1..]),
        "validate" => Validate(args[1..]),
        var other => Usage($"unknown command '{other}'"),
    };
}
catch (FlowForgeException ex) { Console.Error.WriteLine($"error: {ex.Message}"); return 2; }
catch (ArgumentException ex) { Console.Error.WriteLine($"error: {ex.Message}"); return 1; }
catch (IOException ex) { Console.Error.WriteLine($"error: {ex.Message}"); return 2; }

static int Usage(string message)
{
    Console.Error.WriteLine($"error: {message} (try: flowforge --help)");
    return 1;
}

static Dictionary<string, string> ParseOpts(string[] args, params string[] flags)
{
    var opts = new Dictionary<string, string>();
    for (int i = 0; i < args.Length; i++)
    {
        if (!args[i].StartsWith("--")) throw new ArgumentException($"unexpected argument '{args[i]}'");
        string name = args[i][2..];
        if (flags.Contains(name)) { opts[name] = "true"; continue; }
        if (i + 1 >= args.Length) throw new ArgumentException($"--{name} needs a value");
        opts[name] = args[++i];
    }
    return opts;
}

static TextReader OpenInput(string path) => path == "-" ? Console.In : new StreamReader(path);

static void PrintResults(IEnumerable<WindowResult> results, bool json)
{
    foreach (var r in results)
    {
        if (json) Console.WriteLine(JsonlEvents.FormatResult(r));
        else Console.WriteLine(
            $"{r.Key,-16} [{DateTimeOffset.FromUnixTimeMilliseconds(r.Window.StartMs):HH:mm:ss}" +
            $"..{DateTimeOffset.FromUnixTimeMilliseconds(r.Window.EndMs):HH:mm:ss}) " +
            $"{r.Aggregate.ToString().ToLowerInvariant()}={r.Value:0.###} " +
            $"count={r.Stats.Count}{(r.IsLateUpdate ? "  (late update)" : "")}");
    }
}

static void PrintStats(Pipeline pipeline)
{
    var s = pipeline.Stats;
    Console.Error.WriteLine(
        $"processed={s.Processed} emitted={s.Emitted} late_updates={s.LateUpdatesEmitted} " +
        $"late_dropped={s.LateDropped} duplicates={s.DuplicatesDropped} filtered={pipeline.FilteredOut}");
}

static int Run(string[] args)
{
    var opts = ParseOpts(args, "json", "dedupe", "no-flush");
    if (!opts.TryGetValue("input", out var input)) return Usage("run needs --input");
    if (!opts.TryGetValue("window", out var windowSpec)) return Usage("run needs --window");

    var (assigner, gap) = Durations.ParseWindowSpec(windowSpec);
    var pipeline = Pipeline.Create(new EngineOptions
    {
        Assigner = assigner,
        SessionGapMs = gap,
        Aggregate = AggregateKinds.Parse(opts.GetValueOrDefault("agg", "sum")),
        OutOfOrdernessMs = Durations.ParseMs(opts.GetValueOrDefault("out-of-order", "0")),
        AllowedLatenessMs = Durations.ParseMs(opts.GetValueOrDefault("lateness", "0")),
        DedupeById = opts.ContainsKey("dedupe"),
    });
    if (opts.TryGetValue("key-by", out var keyBy)) pipeline.KeyByField(keyBy);
    if (opts.TryGetValue("where", out var where))
    {
        var bits = where.Split('=', 2);
        if (bits.Length != 2) return Usage("--where expects field=value");
        pipeline.WhereField(bits[0], bits[1]);
    }
    if (opts.TryGetValue("restore", out var restore))
        Checkpoint.Restore(pipeline.Engine, Checkpoint.Load(restore));

    bool json = opts.ContainsKey("json");
    using var reader = OpenInput(input);
    foreach (var ev in JsonlEvents.Read(reader))
        PrintResults(pipeline.Process(ev), json);
    if (!opts.ContainsKey("no-flush"))
        PrintResults(pipeline.Flush(), json);
    if (opts.TryGetValue("checkpoint", out var checkpoint))
        Checkpoint.Save(pipeline.Engine, checkpoint);
    PrintStats(pipeline);
    return 0;
}

static int Validate(string[] args)
{
    var opts = ParseOpts(args);
    if (!opts.TryGetValue("input", out var input)) return Usage("validate needs --input");
    long count = 0, min = long.MaxValue, max = long.MinValue;
    var keys = new HashSet<string>();
    using var reader = OpenInput(input);
    foreach (var ev in JsonlEvents.Read(reader))
    {
        count++;
        keys.Add(ev.Key);
        min = Math.Min(min, ev.TimestampMs);
        max = Math.Max(max, ev.TimestampMs);
    }
    if (count == 0) { Console.WriteLine("0 events"); return 0; }
    Console.WriteLine($"{count} events, {keys.Count} keys, " +
        $"{DateTimeOffset.FromUnixTimeMilliseconds(min):u} .. " +
        $"{DateTimeOffset.FromUnixTimeMilliseconds(max):u}");
    return 0;
}

static int Demo(string[] args)
{
    var opts = ParseOpts(args, "json");
    bool json = opts.ContainsKey("json");
    // Two sensors into 1-minute tumbling windows. One reading arrives late
    // but inside allowed lateness (update), one far too late (dropped),
    // one is a duplicate id (dropped).
    var pipeline = Pipeline.Create(new EngineOptions
    {
        Assigner = new TumblingWindows(60_000),
        Aggregate = AggregateKind.Avg,
        OutOfOrdernessMs = 5_000,
        AllowedLatenessMs = 30_000,
        DedupeById = true,
    });
    long t0 = DateTimeOffset.Parse("2026-12-20T10:00:00Z").ToUnixTimeMilliseconds();
    (long offsetSec, string key, double value, string id)[] script =
    [
        (5, "sensor-a", 20.0, "e1"), (10, "sensor-b", 30.0, "e2"),
        (25, "sensor-a", 22.0, "e3"), (40, "sensor-b", 32.0, "e4"),
        (45, "sensor-a", 24.0, "e5"),
        (70, "sensor-a", 26.0, "e6"), (75, "sensor-b", 34.0, "e7"),
        (35, "sensor-a", 99.0, "e8"),
        (70, "sensor-a", 26.0, "e6"),
        (130, "sensor-a", 28.0, "e9"), (135, "sensor-b", 36.0, "e10"),
        (15, "sensor-b", 1.0, "e11"),
    ];
    if (!json) Console.WriteLine("demo: avg per sensor per minute (tumbling:60s, lateness 30s)");
    foreach (var (offset, key, value, id) in script)
        PrintResults(pipeline.Process(new StreamEvent(t0 + offset * 1000, key, value, id)), json);
    PrintResults(pipeline.Flush(), json);
    PrintStats(pipeline);
    return 0;
}
