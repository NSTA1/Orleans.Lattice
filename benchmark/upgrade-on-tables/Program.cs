using Orleans.Lattice.Benchmark.UpgradeOnTables;

// See README.md. The driver starts the silos itself, each as "silo <slot>" of the build it is to run.
return args is ["silo", var slot] ? await UpgradeSilo.RunAsync(int.Parse(slot)) : await UpgradeDriver.RunAsync(args);
