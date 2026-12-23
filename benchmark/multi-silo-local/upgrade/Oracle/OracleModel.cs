using System.Collections.Concurrent;
using System.Globalization;
using System.Text;

namespace Orleans.Lattice.Benchmark.UpgradeOracle;

/// <summary>
/// What one tree must hold. Every key has a single writer, so an acknowledged operation leaves it
/// exactly one possible value. An operation with an unknown outcome leaves it two, and retires it:
/// the call may still land later, so no later operation may rely on it.
/// </summary>
internal sealed class OracleModel
{
    /// <summary>The version that stands for a key that is absent.</summary>
    public const int Absent = 0;

    private readonly ConcurrentDictionary<string, Cell> _cells = new(StringComparer.Ordinal);

    /// <summary>Everything the model knows, in a form that survives serialization.</summary>
    public Dictionary<string, KeyRecord> Export() =>
        _cells.ToDictionary(static p => p.Key, static p => new KeyRecord([.. p.Value.Allowed], p.Value.Retired, [.. p.Value.History]), StringComparer.Ordinal);

    /// <summary>Replaces what the model knows with <paramref name="records"/>.</summary>
    public void Import(IReadOnlyDictionary<string, KeyRecord> records)
    {
        ArgumentNullException.ThrowIfNull(records);
        _cells.Clear();
        foreach (var (key, record) in records)
        {
            _cells[key] = new Cell(record.Allowed) { Retired = record.Retired };
            _cells[key].History.AddRange(record.History);
        }
    }

    /// <summary>What the model knows about one key.</summary>
    internal sealed record KeyRecord(int[] Allowed, bool Retired, string[] History);

    /// <summary>Every key any operation ever touched.</summary>
    public IReadOnlyCollection<string> Keys => (IReadOnlyCollection<string>)_cells.Keys;

    /// <summary>Whether an operation of unknown outcome touched <paramref name="key"/>.</summary>
    public bool IsRetired(string key) => _cells.TryGetValue(key, out var cell) && cell.Retired;

    /// <summary>The versions <paramref name="key"/> may have; a key never touched must be absent.</summary>
    public IReadOnlyCollection<int> Allowed(string key) => _cells.TryGetValue(key, out var cell) ? cell.Allowed : [Absent];

    /// <summary>
    /// Records that <paramref name="call"/> moved <paramref name="key"/> to <paramref name="version"/>,
    /// or, when it was not acknowledged, that it may have.
    /// </summary>
    public void Record(string key, int version, OracleCall call)
    {
        ArgumentNullException.ThrowIfNull(call);
        var cell = _cells.GetOrAdd(key, static _ => new Cell([Absent]));
        cell.Retired |= !call.IsAcknowledged;
        if (!cell.Retired)
        {
            cell.Allowed.Clear();
        }

        cell.Allowed.Add(version);
        cell.History.Add($"{Describe(version)} by {call}");
    }

    /// <summary>
    /// Records that <paramref name="write"/>, which leaves <paramref name="key"/> at <paramref name="version"/>,
    /// and a delete of it ran at the same time. When both were acknowledged either may have come last, but
    /// what the key holds is decided: the first read says which, and <see cref="Settle"/> takes its word.
    /// </summary>
    public void RecordOverlap(string key, int version, OracleCall write, OracleCall delete)
    {
        ArgumentNullException.ThrowIfNull(write);
        ArgumentNullException.ThrowIfNull(delete);
        var cell = _cells.GetOrAdd(key, static _ => new Cell([Absent]));
        cell.Retired |= !write.IsAcknowledged || !delete.IsAcknowledged;
        if (!cell.Retired)
        {
            cell.Allowed.Clear();
        }

        cell.Allowed.Add(Absent);
        cell.Allowed.Add(version);
        cell.History.Add($"at the same time {Describe(version)} by {write} and absent by {delete}");
    }

    /// <summary>
    /// Takes <paramref name="version"/>, which was read after everything on <paramref name="key"/> had ended, as
    /// what it holds from now on. Returns whether it is one the key may have.
    /// </summary>
    public bool Settle(string key, int version)
    {
        if (!_cells.TryGetValue(key, out var cell))
        {
            return version == Absent;
        }

        if (!cell.Allowed.Contains(version))
        {
            return false;
        }

        if (!cell.Retired && cell.Allowed.Count > 1)
        {
            cell.Allowed.Clear();
            cell.Allowed.Add(version);
            cell.History.Add($"then read as {Describe(version)}");
        }

        return true;
    }

    /// <summary>Whether <paramref name="key"/> is a counter, whose version is its amount: one that is absent holds none.</summary>
    public static bool IsCounter(string key)
    {
        ArgumentException.ThrowIfNullOrEmpty(key);
        return key[0] == 'c';
    }

    /// <summary>The value written for <paramref name="key"/> at <paramref name="version"/>, <paramref name="bytes"/> long.</summary>
    public static byte[] Value(string key, int version, int bytes)
    {
        var value = new byte[bytes];
        var text = Encoding.UTF8.GetBytes(string.Create(CultureInfo.InvariantCulture, $"{key}|{version}|"));
        text.CopyTo(value, 0);
        value.AsSpan(text.Length).Fill((byte)('a' + (version % 26)));
        return value;
    }

    /// <summary>The version of <paramref name="value"/>: <see cref="Absent"/> for null, -1 when it is not a whole value of <paramref name="key"/>.</summary>
    public static int VersionOf(string key, byte[]? value)
    {
        if (value is null)
        {
            return Absent;
        }

        if (IsCounter(key))
        {
            try
            {
                return checked((int)JsonLatticeSerializer<GCounter>.Default.Deserialize(value).Value);
            }
            catch (Exception)
            {
                return -1;
            }
        }

        var text = Encoding.UTF8.GetString(value);
        var parts = text.Split('|', 3);
        return parts.Length == 3
            && parts[0] == key
            && int.TryParse(parts[1], NumberStyles.None, CultureInfo.InvariantCulture, out var version)
            && parts[2].AsSpan().IndexOfAnyExcept((char)('a' + (version % 26))) < 0
            ? version
            : -1;
    }

    /// <summary>One line for each of <see cref="WrongKeys"/>, with the key's history.</summary>
    public IEnumerable<string> Violations(IReadOnlyDictionary<string, int> content) => WrongKeys(content).Select(key =>
        $"{key}: found {Describe(content.GetValueOrDefault(key, Absent))}, may be {string.Join(" or ", Allowed(key).Order().Select(Describe))}; {History(key)}");

    /// <summary>Every key whose version in <paramref name="content"/> is not one it may have.</summary>
    public IEnumerable<string> WrongKeys(IReadOnlyDictionary<string, int> content)
    {
        ArgumentNullException.ThrowIfNull(content);
        return _cells.Keys.Union(content.Keys, StringComparer.Ordinal).Where(key => !Allowed(key).Contains(content.GetValueOrDefault(key, Absent)));
    }

    /// <summary>Every operation that touched <paramref name="key"/>, oldest first.</summary>
    public string History(string key) => $"history: {(_cells.TryGetValue(key, out var cell) ? string.Join("; ", cell.History) : "none")}";

    private static string Describe(int version) => version switch
    {
        Absent => "absent",
        < 0 => "corrupt",
        _ => string.Create(CultureInfo.InvariantCulture, $"version {version}"),
    };

    private sealed class Cell(IEnumerable<int> allowed)
    {
        public readonly SortedSet<int> Allowed = [.. allowed];
        public readonly List<string> History = [];
        public bool Retired;
    }
}
