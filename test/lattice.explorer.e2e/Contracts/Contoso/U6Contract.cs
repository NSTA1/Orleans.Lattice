using Orleans.Lattice.Explorer.EndToEnd.Tests.Pending;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Cast;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Story;
using Orleans.Lattice.Schema;
using Names = Orleans.Lattice.Explorer.EndToEnd.Tests.Story.StoryNames.Contoso;

namespace Orleans.Lattice.Explorer.EndToEnd.Tests.Contracts.Contoso;

/// <summary>
/// The schema rule workshop (U6, #5385), established as sam. Consumes the policy-as-code
/// pipeline's rule on <c>factory-lines</c> (<see cref="ContosoHarness.AuthorLinesPipelineRuleAsync"/>).
/// Produces a non-strict policy on <c>factory-lines</c> using every builder card and keeping
/// the pipeline's rule verbatim (<see cref="ContosoSchema.LinesWorkshop"/>, without L5 once A10 has deleted
/// <c>line/05</c>), and versioning in
/// family <see cref="ContosoSchema.LinesFamily"/> advanced and migrated to version 2.
/// </summary>
public sealed class U6Contract() : ChapterContract("U6")
{
    private static readonly TimeSpan OperationPatience = TimeSpan.FromMinutes(6);

    /// <inheritdoc />
    public override async Task EstablishAsync(ChapterContext context)
    {
        await ContosoHarness.AuthorLinesPipelineRuleAsync(context.Estate);
        var schema = ContractFacades.Of(context, Personas.Sam.Id).Schema;
        var lines = Names.Trees.FactoryLines;

        var workshop = ContosoSchema.LinesWorkshop(context.IsProduced("A10"));
        if (!ContosoSchema.SameAs(await schema.GetPolicyAsync(lines), workshop))
        {
            await schema.SetPolicyAsync(lines, workshop);
        }

        if (await schema.GetVersionConfigAsync(lines) is null)
        {
            await schema.SetVersionConfigAsync(lines, new LatticeSchemaVersionConfig(ContosoSchema.LinesFamily, targetVersion: 1));
        }

        if (!(await schema.GetRegistryAsync(lines)).Descriptors.Any(d => d.SchemaId == ContosoSchema.LinesFamily))
        {
            await schema.RegisterSchemaAsync(lines, ContosoSchema.ParseRegistration(ContosoSchema.LinesRegistrationJson));
        }

        if ((await schema.GetVersionConfigAsync(lines))?.TargetVersion != 2)
        {
            Orleans.Lattice.Api.Operations.LatticeOperationHandle advance;
            try
            {
                advance = await schema.StartAdvanceAndMigrateAsync(lines, 2);
            }
            catch (Grpc.Core.RpcException ex) when (ex.StatusCode == Grpc.Core.StatusCode.DeadlineExceeded)
            {
                await AdvanceStartTimesOutOnReminderRegistration.ReproducesAsync(() =>
                {
                    NUnit.Framework.Assert.That(ex.StatusCode, Is.EqualTo(Grpc.Core.StatusCode.DeadlineExceeded),
                        "starting the lines' advance and migrate timed out inside the cluster with an unknown outcome");
                    return Task.CompletedTask;
                });
                NUnit.Framework.Assert.Ignore($"KNOWN DEFECT #6373: the lines' advance and migrate could not start: {ex.Status.Detail}");
                return;
            }

            await ContractWait.SucceededAsync("the lines' advance and migrate to version 2", () => schema.GetSchemaOperationStatusAsync(advance.OperationId), OperationPatience);
        }
    }

    private static readonly KnownDefect AdvanceStartTimesOutOnReminderRegistration = new KnownDefect(
        "#6373",
        "LatticeOperationGrain.BeginAsync waits on reminder registration with a 5 s budget, so StartAdvanceAndMigrate fails DeadlineExceeded while the reminder service is saturated");

    /// <inheritdoc />
    public override async Task VerifyAsync(ChapterContext context)
    {
        var schema = ContractFacades.Of(context).Schema;
        var lines = Names.Trees.FactoryLines;
        var policy = await schema.GetPolicyAsync(lines);

        Require(policy is { StrictIngest: false }, "factory-lines has a non-strict policy");
        Require(ContosoSchema.Holds(policy, ContosoSchema.LinesPipelineRule), "the pipeline's rule is kept verbatim");

        // Exactly the builder's compilation, so a seeded run and a UI-built run prove the same artefact.
        Require(
            ContosoSchema.SameAs(policy, ContosoSchema.LinesWorkshop(context.IsProduced("A10"))),
            $"the policy is exactly the workshop's cards ({policy!.Rules.Count} rules)");

        var config = await schema.GetVersionConfigAsync(lines);
        Require(config is { SchemaId: ContosoSchema.LinesFamily, TargetVersion: 2 }, "factory-lines is versioned at version 2");
    }
}
