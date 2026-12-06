using System.Text;
using Grpc.Core;
using Orleans.Lattice.Api.Data.Grpc;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Estate;
using Names = Orleans.Lattice.Explorer.EndToEnd.Tests.Story.StoryNames.Contoso;

namespace Orleans.Lattice.Explorer.EndToEnd.Tests.Contracts.Contoso;

/// <summary>
/// Settles that the policy on <c>factory-orders</c> is enforced by every silo before the line
/// feed's invalid orders are armed (#6351). Each silo enforces a policy from its own cache,
/// which converges shortly after the save, and the line feed writes through the gateway, so
/// an invalid order sent in that window can land on a silo that still accepts it and be
/// stored. Arming only after every silo refuses makes every invalid order a refusal, and the
/// tree's non-compliant values exactly the ones the story seeded.
/// </summary>
public static class OrdersPolicyEnforcement
{
    /// <summary>The key each silo is probed at; outside the <c>order/</c> range the story reads.</summary>
    public const string ProbeKey = "probe/orders-policy";

    private static readonly byte[] InvalidOrder =
        Encoding.UTF8.GetBytes("{\"order\":0,\"total\":-1,\"status\":\"open\",\"line\":\"line-1\"}");

    /// <summary>
    /// Waits until every running silo of the west region refuses an invalid order on
    /// <c>factory-orders</c>, then arms the line feed's invalid orders.
    /// </summary>
    /// <param name="estate">The estate.</param>
    public static async Task ArmLineFeedWhenEnforcedAsync(JourneyEstate estate)
    {
        ArgumentNullException.ThrowIfNull(estate);
        await ContractWait.UntilEverySiloAsync(
            $"the policy on {Names.Trees.FactoryOrders} to refuse an invalid order",
            estate,
            JourneyEstateOptions.Administrator,
            RefusesAsync);
        await estate.LineFeed.ArmInvalidOrdersAsync();
    }

    private static async Task<bool> RefusesAsync(CallInvoker invoker)
    {
        var data = LatticeDataApiGrpcClient.Create(invoker, JourneyEstate.Serialization);
        try
        {
            await data.SetAsync(new DataSetRequest { TreeId = Names.Trees.FactoryOrders, Key = ProbeKey, Value = InvalidOrder });
        }
        catch (RpcException ex) when (ex.StatusCode == StatusCode.InvalidArgument)
        {
            return true;
        }

        // This silo has not enforced the policy yet: take the accepted probe back out.
        await data.DeleteAsync(new DataDeleteRequest { TreeId = Names.Trees.FactoryOrders, Key = ProbeKey });
        return false;
    }
}
