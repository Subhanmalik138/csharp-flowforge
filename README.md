# FlowForge — Event-Time Stream Processor

A zero-dependency stream processing engine in C# (.NET 8) with the
semantics that make systems like Flink and Kafka Streams correct:
**event-time windows, watermarks, allowed lateness, and checkpoint/restore**.

Most "streaming" demos aggregate by arrival time, so their results change
with network jitter. FlowForge aggregates by *event time* — when things
actually happened — and uses a watermark to decide when a window is
complete, what to do with late data, and when state can be thrown away.

## Quick start

```bash
dotnet run --project src/FlowForge.Cli -- demo
dotnet run --project src/FlowForge.Cli -- run \
  --input samples/sensors.jsonl --window tumbling:60s \
  --agg avg --out-of-order 5s --lateness 30s --dedupe
```

```
sensor-a         [10:00:00..10:01:00) avg=22 count=3
sensor-b         [10:00:00..10:01:00) avg=31 count=2
sensor-a         [10:00:00..10:01:00) avg=41.25 count=4  (late update)
...
processed=10 emitted=7 late_updates=1 late_dropped=0 duplicates=0 filtered=0
```

## Concepts

| Concept | Meaning |
|---|---|
| **Window** | Half-open event-time interval `[start, end)` an event belongs to |
| **Watermark** | "Event time has progressed to T" — `maxSeen − outOfOrderness`, never moves backwards |
| **Allowed lateness** | After a window fires, late events still update it (re-emitted as an update) until watermark ≥ `end + lateness` |
| **Session window** | Per-key window that grows with activity and closes after a gap of inactivity; bridging events merge sessions |
| **Checkpoint** | Full engine state (windows, watermark, dedupe ids, stats) saved atomically; restore resumes exactly |

## Windows

- `tumbling:60s` — fixed, non-overlapping, epoch-aligned
- `sliding:60s/10s` — 60-second windows starting every 10 seconds
- `session:30s` — activity sessions with a 30-second inactivity gap

Aggregates: `count`, `sum`, `avg`, `min`, `max` — all backed by a
mergeable accumulator, which is what makes session merging and
checkpoint restore exact rather than approximate.

## Input format

One JSON object per line (`ts` = epoch milliseconds or ISO-8601):

```json
{"ts": 1766224805000, "key": "sensor-a", "value": 20.0, "id": "e1", "region": "eu"}
```

Extra string fields can drive `--key-by <field>` and `--where field=value`.
Output is human-readable by default, `--json` for JSON lines.
Exit codes: `0` ok, `1` usage error, `2` bad input (with line numbers).

## Checkpoint / restore

```bash
flowforge run --input part1.jsonl --window tumbling:60s --no-flush --checkpoint state.json
flowforge run --input part2.jsonl --window tumbling:60s --restore state.json
```

A split run produces byte-identical emissions to a single run — this is
covered by a test. Restoring with a different window/aggregate config is
rejected instead of silently producing garbage. Checkpoints are written
via temp-file + rename so a crash mid-write cannot corrupt the previous one.

## Design decisions

1. **Single-threaded and deterministic.** Same event sequence ⇒ same
   emissions, in `(window end, start, key)` order. That is what makes
   replay and checkpoint/restore testable; parallelism would be a
   partitioning layer on top, keyed the same way.
2. **Late data is explicit, never silent.** Inside allowed lateness it
   re-emits with `late_update: true` (downstream upserts on key+window);
   past lateness it is dropped *and counted* in the run stats.
3. **Mergeable accumulators only.** Count/sum/min/max merge exactly, so
   session windows can merge and checkpoints can restore without
   approximation. (A median would need a sketch — deliberately out.)
4. **State is purged by the watermark**, not by a timer: once
   watermark ≥ `end + lateness`, no legal event can touch the window.

## Library use

```csharp
var pipeline = Pipeline.Create(new EngineOptions
{
    Assigner = new TumblingWindows(60_000),
    Aggregate = AggregateKind.Avg,
    OutOfOrdernessMs = 5_000,
    AllowedLatenessMs = 30_000,
    DedupeById = true,
}).WhereField("region", "eu");

foreach (var result in pipeline.Process(new StreamEvent(ts, "sensor-a", 21.5, id: "e1")))
    Console.WriteLine($"{result.Key} {result.Window} avg={result.Value}");
```

## Project layout

```
src/FlowForge.Core/   engine, windows, pipeline, JSONL I/O, checkpointing
src/FlowForge.Cli/    demo / run / validate commands
tests/FlowForge.Tests/ xUnit tests (47 cases)
samples/              sample sensor stream
```

## Tests

```bash
dotnet test
```

Covers window assignment (incl. negative timestamps), watermark and
lateness semantics, session merging, dedupe, pipeline operators, JSONL
parsing errors, and checkpoint split-run equivalence.

## Tech stack

C# / .NET 8, zero runtime dependencies (System.Text.Json only), xUnit.

## License

MIT
