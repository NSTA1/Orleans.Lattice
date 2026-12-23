namespace Orleans.Lattice.BPlusTree;

/// <summary>What the pages of a shard's keys scan and entries scan have in common.</summary>
internal interface IScanPage
{
    /// <summary>See <see cref="KeysPage.KeptSlotsVersion"/>.</summary>
    long? KeptSlotsVersion { get; set; }
}
