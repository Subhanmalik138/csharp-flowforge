namespace FlowForge.Core;

/// <summary>
/// Fluent front-end over <see cref="StreamEngine"/>: stateless operators
/// (filter / map / keyBy) run before the stateful window aggregation.
/// Operators apply in the order they were added.
/// </summary>
public sealed class Pipeline
{
    private readonly List<Func<StreamEvent, StreamEvent?>> _ops = [];
    private readonly StreamEngine _engine;

    private Pipeline(EngineOptions options) => _engine = new StreamEngine(options);

    public static Pipeline Create(EngineOptions options) => new(options);

    public StreamEngine Engine => _engine;
    public EngineStats Stats => _engine.Stats;
    public long FilteredOut { get; private set; }

    public Pipeline Filter(Func<StreamEvent, bool> predicate)
    {
        _ops.Add(ev => predicate(ev) ? ev : null);
        return this;
    }

    /// <summary>Keep events whose field equals a value (e.g. region=eu).</summary>
    public Pipeline WhereField(string field, string value) =>
        Filter(ev => ev.Field(field) == value);

    public Pipeline MapValue(Func<double, double> map)
    {
        _ops.Add(ev => ev with { Value = map(ev.Value) });
        return this;
    }

    /// <summary>Re-key events by a field, e.g. keyBy("user_id"). Events
    /// missing the field are filtered out rather than grouped under "".</summary>
    public Pipeline KeyByField(string field)
    {
        _ops.Add(ev =>
        {
            var k = ev.Field(field);
            return k.Length == 0 ? null : ev with { Key = k };
        });
        return this;
    }

    public IReadOnlyList<WindowResult> Process(StreamEvent ev)
    {
        StreamEvent? current = ev;
        foreach (var op in _ops)
        {
            current = op(current);
            if (current is null) { FilteredOut++; return []; }
        }
        return _engine.Process(current);
    }

    public IReadOnlyList<WindowResult> ProcessAll(IEnumerable<StreamEvent> events)
    {
        var all = new List<WindowResult>();
        foreach (var ev in events) all.AddRange(Process(ev));
        return all;
    }

    public IReadOnlyList<WindowResult> Flush() => _engine.Flush();
}
