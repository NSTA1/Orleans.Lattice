using Orleans.Lattice.BPlusTree.Grains;

namespace Orleans.Lattice.BPlusTree;

/// <summary>
/// How far a shard root, or a leaf that passes it on, has got with a write of one key, over all its tries. A refusal says
/// "nothing was applied" for the step that was refused. For the caller that is wrong once an earlier step or try has done
/// something (issue #7015).
/// </summary>
internal struct WriteProgress
{
    private bool _mayBeApplied;

    /// <summary>Whether anything beyond the door of the leaf has been reached. The write must then not be repeated silently.</summary>
    public bool HasBegun { get; private set; }

    /// <summary>The leaf has applied the write. What follows sends it on.</summary>
    public void Applied() => HasBegun = _mayBeApplied = true;

    /// <summary>A try has failed with <paramref name="fault"/>, and another follows.</summary>
    public void Failed(Exception fault)
    {
        HasBegun |= fault is not LatticeSaturatedException { NothingApplied: true };
        _mayBeApplied |= fault is not (LatticeSaturatedException { WriteOutcomeUnknown: false }
            or LeafRetiredException { ActivationSuperseded: false } or WalRoutingGenerationStaleException);
    }

    /// <summary>
    /// What the caller is told instead of <paramref name="refused"/>. A saga's prepare keeps its refusal, because the saga
    /// decides by its own record what to undo.
    /// </summary>
    public readonly LatticeSaturatedException Tell(LatticeSaturatedException refused)
    {
        refused.NothingApplied = false;
        return _mayBeApplied && !LatticePreparedContext.Current ? refused.AfterPartOfTheWrite() : refused;
    }
}