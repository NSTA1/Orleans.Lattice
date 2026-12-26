namespace Orleans.Lattice;

/// <summary>
/// A client-side staging token describing a single typed CRDT mutation prepared
/// by a CRDT accessor's <c>Stage*</c> method (for example
/// <see cref="OrFlagAccessor.StageEnableAsync(string, CancellationToken)"/> or
/// <see cref="PnCounterAccessor.StageIncrementAsync(string, long, CancellationToken)"/>)
/// so the mutation can ride a cross-tree atomic write instead of being applied on
/// its own. Add the token to a builder slice via
/// <see cref="LatticeAtomicWriteBuilder.Set(LatticeStagedCrdtWrite)"/> on the tree
/// it was staged from; the whole cross-tree batch then
/// commits all-or-nothing.
/// <para>
/// The token carries two byte payloads minted once at stage time from a single
/// read of the current state: <see cref="Value"/> is the <em>merged</em> CRDT
/// state (so local last-writer-wins reads decode the post-mutation value without
/// replaying the delta), and <see cref="Delta"/> is the opaque typed CRDT delta
/// that ships alongside the value, and that the commit adds through the
/// primitive's <c>MergeDelta</c> to what the key holds then, on every cluster. The token is purely client-side and
/// consumed synchronously by the builder; it never crosses the wire, so it carries
/// no Orleans serialization metadata.
/// </para>
/// <para>
/// <b>Caller contract.</b> If the <see cref="LatticeAtomicWriteBuilder.ForTree(string)"/>
/// tree a token is added under is configured with a CRDT merge mode, it must be the one
/// that matches the accessor the token came from (a PN-counter increment under a
/// PN-counter-mode tree, and so on). A tree without one takes the change by
/// <see cref="Mode"/>. The accessor was obtained from that same tree's <see cref="ILattice"/>,
/// so the caller is responsible for keeping the tree ids matching, mirroring the
/// single-key accessor contract.
/// </para>
/// <para>
/// <b>Concurrent writers.</b> <see cref="Value"/> is computed from a snapshot taken at
/// stage time, and other writes of the key can come before the commit. The commit adds
/// the change to what the key holds by then, so none of them is lost. If the key holds
/// a plain value or one of another kind by then, <see cref="Value"/> counts as a plain
/// value too, and the newer of the two stays.
/// </para>
/// <para>
/// <b>Compensation.</b> An aborting saga drops the staged value write and its delta
/// on every cluster (the prepare-phase write never became visible), so no
/// byte-inverse compensation is authored per CRDT family: an abort means the
/// mutation never happened, never an inverse decrement or remove-dot.
/// </para>
/// </summary>
public readonly record struct LatticeStagedCrdtWrite
{
    internal LatticeStagedCrdtWrite(string key, byte[] value, byte[] delta, LatticeMergeMode mode)
    {
        Key = key;
        Value = value;
        Delta = delta;
        Mode = mode;
    }

    /// <summary>The key the staged CRDT mutation targets within its tree.</summary>
    public string Key { get; }

    /// <summary>
    /// The merged CRDT state as it was at stage time, serialized. A silo that does not
    /// know <see cref="Mode"/> stores it as the key's value.
    /// </summary>
    public byte[] Value { get; }

    /// <summary>
    /// The opaque, already-serialized typed CRDT delta that rides the atomic write
    /// alongside <see cref="Value"/> and is added to the key on every cluster.
    /// </summary>
    public byte[] Delta { get; }

    /// <summary>
    /// The kind of value the mutation changes, as the accessor it came from knows it. The commit adds
    /// <see cref="Delta"/> by it to what the key holds then, also in a tree that declares no merge mode.
    /// </summary>
    public LatticeMergeMode Mode { get; }

    /// <summary>
    /// Compares two staged writes by value, with <see cref="Value"/> and
    /// <see cref="Delta"/> compared by content. The compiler-generated
    /// record-struct equality compares each byte array with
    /// <see cref="EqualityComparer{T}.Default"/> - reference equality for a
    /// <see cref="byte"/> array - so two tokens built from independently
    /// allocated but byte-identical payloads would otherwise never compare
    /// equal.
    /// </summary>
    /// <param name="other">The staged write to compare against.</param>
    public bool Equals(LatticeStagedCrdtWrite other) =>
        string.Equals(Key, other.Key, StringComparison.Ordinal)
        && Mode == other.Mode
        && ByteArrayEquality.ContentEquals(Value, other.Value)
        && ByteArrayEquality.ContentEquals(Delta, other.Delta);

    /// <inheritdoc />
    public override int GetHashCode()
    {
        var hash = new HashCode();
        hash.Add(Key, StringComparer.Ordinal);
        hash.Add(Mode);
        if (Value is { } value)
        {
            hash.AddBytes(value);
        }

        if (Delta is { } delta)
        {
            hash.AddBytes(delta);
        }

        return hash.ToHashCode();
    }
}
