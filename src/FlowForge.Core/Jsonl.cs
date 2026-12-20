using System.Globalization;
using System.Text.Json;

namespace FlowForge.Core;

/// <summary>
/// JSON-lines event format, one event per line:
/// {"ts": 1718000000000, "key": "sensor-1", "value": 21.5, "id": "e42",
///  "region": "eu"}
/// "ts" is epoch milliseconds (number) or an ISO-8601 string. Every other
/// string property becomes a field usable by keyBy/where. Blank lines and
/// lines starting with # are skipped. Errors carry the line number.
/// </summary>
public static class JsonlEvents
{
    public static IEnumerable<StreamEvent> Read(TextReader reader)
    {
        string? line;
        int lineNo = 0;
        while ((line = reader.ReadLine()) is not null)
        {
            lineNo++;
            if (string.IsNullOrWhiteSpace(line) || line.TrimStart().StartsWith('#'))
                continue;
            yield return ParseLine(line, lineNo);
        }
    }

    public static StreamEvent ParseLine(string line, int lineNo = 1)
    {
        JsonDocument doc;
        try { doc = JsonDocument.Parse(line); }
        catch (JsonException ex)
        {
            throw new FlowForgeException($"line {lineNo}: invalid JSON: {ex.Message}");
        }
        using (doc)
        {
            var root = doc.RootElement;
            if (root.ValueKind != JsonValueKind.Object)
                throw new FlowForgeException($"line {lineNo}: expected a JSON object");

            long ts = ReadTimestamp(root, lineNo);
            string key = ReadString(root, "key")
                ?? throw new FlowForgeException($"line {lineNo}: missing \"key\"");
            if (!root.TryGetProperty("value", out var valueEl)
                || valueEl.ValueKind != JsonValueKind.Number
                || !valueEl.TryGetDouble(out double value))
                throw new FlowForgeException($"line {lineNo}: missing numeric \"value\"");

            var fields = new Dictionary<string, string>();
            foreach (var prop in root.EnumerateObject())
            {
                if (prop.Name is "ts" or "key" or "value" or "id") continue;
                fields[prop.Name] = prop.Value.ValueKind == JsonValueKind.String
                    ? prop.Value.GetString()!
                    : prop.Value.GetRawText();
            }
            return new StreamEvent(ts, key, value, ReadString(root, "id"), fields);
        }
    }

    private static long ReadTimestamp(JsonElement root, int lineNo)
    {
        if (!root.TryGetProperty("ts", out var el))
            throw new FlowForgeException($"line {lineNo}: missing \"ts\"");
        if (el.ValueKind == JsonValueKind.Number && el.TryGetInt64(out long ms))
            return ms;
        if (el.ValueKind == JsonValueKind.String
            && DateTimeOffset.TryParse(el.GetString(), CultureInfo.InvariantCulture,
                DateTimeStyles.AssumeUniversal, out var dto))
            return dto.ToUnixTimeMilliseconds();
        throw new FlowForgeException(
            $"line {lineNo}: \"ts\" must be epoch milliseconds or ISO-8601");
    }

    private static string? ReadString(JsonElement root, string name) =>
        root.TryGetProperty(name, out var el) && el.ValueKind == JsonValueKind.String
            ? el.GetString() : null;

    public static string FormatResult(WindowResult r)
    {
        using var stream = new MemoryStream();
        using (var w = new Utf8JsonWriter(stream))
        {
            w.WriteStartObject();
            w.WriteString("key", r.Key);
            w.WriteNumber("window_start", r.Window.StartMs);
            w.WriteNumber("window_end", r.Window.EndMs);
            w.WriteString("aggregate", r.Aggregate.ToString().ToLowerInvariant());
            w.WriteNumber("value", r.Value);
            w.WriteNumber("count", r.Stats.Count);
            w.WriteNumber("sum", r.Stats.Sum);
            w.WriteNumber("min", r.Stats.Count == 0 ? 0 : r.Stats.Min);
            w.WriteNumber("max", r.Stats.Count == 0 ? 0 : r.Stats.Max);
            w.WriteBoolean("late_update", r.IsLateUpdate);
            w.WriteEndObject();
        }
        return System.Text.Encoding.UTF8.GetString(stream.ToArray());
    }
}
