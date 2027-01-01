using Orleans.Lattice.Benchmark.UpgradeOnTables;

// See README.md. The driver starts the silos itself, each as "silo <slot>" of the build it is to run.
if (args is ["log", var run, var file, .. var places])
{
    // What the log of a run that was kept says of some keys: log <run> <file> <tree>/<key> ...
    Environment.SetEnvironmentVariable("UPGRADE_RUN", run);
    await UpgradeEvidence.SaveAsync(file, places.Select(static place => (place[..place.IndexOf('/')], place[(place.IndexOf('/') + 1)..])));
    return 0;
}

if (args is ["resets", var kept])
{
    // The single increases of a run that was kept that counted from less than was there: resets <run>
    Environment.SetEnvironmentVariable("UPGRADE_RUN", kept);
    foreach (var reset in await UpgradeEvidence.ResetsAsync())
    {
        Console.WriteLine(reset);
    }

    return 0;
}

if (args is ["near", var whose, var tree, var shard, var from, var until])
{
    // What was written to a shard of a run that was kept between two times of day: near <run> <tree> <shard> <from> <until>
    Environment.SetEnvironmentVariable("UPGRADE_RUN", whose);
    foreach (var record in await UpgradeEvidence.NearAsync(tree, int.Parse(shard), TimeSpan.Parse(from), TimeSpan.Parse(until)))
    {
        Console.WriteLine(record);
    }

    return 0;
}

return args is ["silo", var slot] ? await UpgradeSilo.RunAsync(int.Parse(slot)) : await UpgradeDriver.RunAsync(args);
