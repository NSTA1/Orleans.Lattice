using Grpc.Core;
using Microsoft.Extensions.DependencyInjection;
using Orleans.Lattice.Api.Auth;
using Orleans.Lattice.Api.TenantAdmin;
using Orleans.Serialization;

namespace Orleans.Lattice.Api.TenantAdmin.Grpc;

/// <summary>
/// Holds the gRPC <see cref="Method{TRequest, TResponse}"/> definitions for the
/// tenant-administration control API. Each method is a unary RPC over an
/// Orleans-serialized, code-first contract. Constructed from DI-resolved
/// serializers so both the public client invoker and the server-side binder wire
/// up identical marshallers.
/// </summary>
/// <remarks>
/// The contract is the transport-agnostic <see cref="ILatticeTenantAdmin"/> facade
/// surface: the four tenant lifecycle RPCs (<c>CreateTenant</c>,
/// <c>SuspendTenant</c>, <c>ResumeTenant</c>, <c>DeleteTenant</c>) plus the
/// unauthenticated auth-scheme discovery RPC (<c>GetAuthScheme</c>), the read-only
/// self-service RPCs, the three <see cref="ILatticeTenantRegionAdmin"/>
/// region-residency RPCs (<c>AuthorizeAllowedRegions</c>,
/// <c>SetTenantResidency</c>, <c>GetTenantRegionStatus</c>), the read-only
/// <see cref="ILatticeTenantQuotaUsage"/> usage-against-quota RPC
/// (<c>GetTenantQuotaUsage</c>), and the three
/// <see cref="ILatticeTenantAccessAdmin"/> admin-subject RPCs
/// (<c>ListTenantAdminSubjects</c>, <c>AddTenantAdminSubject</c>,
/// <c>RemoveTenantAdminSubject</c>), and the five
/// <see cref="ILatticeTenantGrantAdmin"/> cross-tenant grant RPCs
/// (<c>ListCrossTenantGrants</c>, <c>OfferCrossTenantGrant</c>,
/// <c>ApproveCrossTenantGrant</c>, <c>RejectCrossTenantGrant</c>,
/// <c>RevokeCrossTenantGrant</c>), and the eighteen delegated tenant access
/// administration RPCs - eleven over <see cref="ILatticeTenantDirectoryAdmin"/>
/// (tenant groups, group members, the tenant member set, subject resolution) and
/// seven over <see cref="ILatticeTenantPolicyAdmin"/> (tenant-tier rules, explain,
/// effective permissions, posture).
/// Contract-versioning policy: fields on the wire messages are additive-only (new
/// <c>[Id(n)]</c>); aliases and field numbers are never renumbered, so a newer
/// response decodes cleanly under an older client, and new RPCs are added without
/// renaming or renumbering the existing ones.
/// </remarks>
internal sealed class LatticeTenantAdminGrpcMethods
{
    /// <summary>The fully-qualified gRPC service name.</summary>
    public const string ServiceName = "orleans.lattice.api.tenantadmin";

    /// <summary>The unary tenant-creation RPC method name.</summary>
    public const string CreateTenantMethodName = "CreateTenant";

    /// <summary>The unary tenant-suspend RPC method name.</summary>
    public const string SuspendTenantMethodName = "SuspendTenant";

    /// <summary>The unary tenant-resume RPC method name.</summary>
    public const string ResumeTenantMethodName = "ResumeTenant";

    /// <summary>The unary tenant-delete (with tree cascade) RPC method name.</summary>
    public const string DeleteTenantMethodName = "DeleteTenant";

    /// <summary>The unary tenant-quota-authoring RPC method name.</summary>
    public const string SetTenantQuotasMethodName = "SetTenantQuotas";

    /// <summary>The unary, unauthenticated auth-scheme advertisement RPC method name.</summary>
    public const string GetAuthSchemeMethodName = "GetAuthScheme";

    /// <summary>The unary, read-only "current tenant" self-service RPC method name.</summary>
    public const string GetCurrentTenantMethodName = "GetCurrentTenant";

    /// <summary>The unary, read-only "list accessible tenants" self-service RPC method name.</summary>
    public const string ListAccessibleTenantsMethodName = "ListAccessibleTenants";

    /// <summary>The unary, read-only "get tenant status" self-service RPC method name.</summary>
    public const string GetTenantMethodName = "GetTenant";

    /// <summary>The unary operator-only allowed-region-set authorization RPC method name.</summary>
    public const string AuthorizeAllowedRegionsMethodName = "AuthorizeAllowedRegions";

    /// <summary>The unary tenant-admin residency-set RPC method name.</summary>
    public const string SetTenantResidencyMethodName = "SetTenantResidency";

    /// <summary>The unary, read-only tenant-admin per-region status RPC method name.</summary>
    public const string GetTenantRegionStatusMethodName = "GetTenantRegionStatus";

    /// <summary>The unary operator-only tenant-region lifecycle override RPC method name.</summary>
    public const string AdvanceTenantRegionMethodName = "AdvanceTenantRegion";

    /// <summary>The unary, read-only tenant-admin usage-against-quota RPC method name.</summary>
    public const string GetTenantQuotaUsageMethodName = "GetTenantQuotaUsage";

    /// <summary>The unary, read-only tenant-admin admin-subject listing RPC method name.</summary>
    public const string ListTenantAdminSubjectsMethodName = "ListTenantAdminSubjects";

    /// <summary>The unary tenant-admin admin-subject grant RPC method name.</summary>
    public const string AddTenantAdminSubjectMethodName = "AddTenantAdminSubject";

    /// <summary>The unary tenant-admin admin-subject revoke RPC method name.</summary>
    public const string RemoveTenantAdminSubjectMethodName = "RemoveTenantAdminSubject";

    /// <summary>The unary, read-only tenant-admin cross-tenant grant listing RPC method name.</summary>
    public const string ListCrossTenantGrantsMethodName = "ListCrossTenantGrants";

    /// <summary>The unary cross-tenant grant offer RPC method name (granting-tenant admin).</summary>
    public const string OfferCrossTenantGrantMethodName = "OfferCrossTenantGrant";

    /// <summary>The unary cross-tenant grant approval RPC method name (grantee-tenant admin).</summary>
    public const string ApproveCrossTenantGrantMethodName = "ApproveCrossTenantGrant";

    /// <summary>The unary cross-tenant grant rejection RPC method name (grantee-tenant admin).</summary>
    public const string RejectCrossTenantGrantMethodName = "RejectCrossTenantGrant";

    /// <summary>The unary cross-tenant grant revocation RPC method name (either party's admin).</summary>
    public const string RevokeCrossTenantGrantMethodName = "RevokeCrossTenantGrant";

    /// <summary>The unary, read-only tenant-directory group listing RPC method name.</summary>
    public const string ListTenantGroupsMethodName = "ListTenantGroups";

    /// <summary>The unary, read-only tenant-directory group lookup RPC method name.</summary>
    public const string GetTenantGroupMethodName = "GetTenantGroup";

    /// <summary>The unary, read-only tenant-directory group change-history RPC method name.</summary>
    public const string GetTenantGroupHistoryMethodName = "GetTenantGroupHistory";

    /// <summary>The unary tenant-directory group create-or-replace RPC method name.</summary>
    public const string UpsertTenantGroupMethodName = "UpsertTenantGroup";

    /// <summary>The unary tenant-directory group removal (with cascade) RPC method name.</summary>
    public const string RemoveTenantGroupMethodName = "RemoveTenantGroup";

    /// <summary>The unary, read-only tenant-directory group direct-member listing RPC method name.</summary>
    public const string ListTenantGroupMembersMethodName = "ListTenantGroupMembers";

    /// <summary>The unary tenant-directory group-member add RPC method name.</summary>
    public const string AddTenantGroupMemberMethodName = "AddTenantGroupMember";

    /// <summary>The unary tenant-directory group-member remove RPC method name.</summary>
    public const string RemoveTenantGroupMemberMethodName = "RemoveTenantGroupMember";

    /// <summary>The unary, read-only tenant member-set listing RPC method name.</summary>
    public const string ListTenantMembersMethodName = "ListTenantMembers";

    /// <summary>The unary tenant member-set add RPC method name.</summary>
    public const string AddTenantMemberMethodName = "AddTenantMember";

    /// <summary>The unary tenant member-set remove RPC method name.</summary>
    public const string RemoveTenantMemberMethodName = "RemoveTenantMember";

    /// <summary>The unary, read-only tenant subject resolution RPC method name.</summary>
    public const string ResolveTenantSubjectMethodName = "ResolveTenantSubject";

    /// <summary>The unary tenant-tier rule create-or-replace RPC method name.</summary>
    public const string PutTenantRuleMethodName = "PutTenantRule";

    /// <summary>The unary, read-only tenant-tier rule lookup RPC method name.</summary>
    public const string GetTenantRuleMethodName = "GetTenantRule";

    /// <summary>The unary, read-only tenant-tier rule change-history RPC method name.</summary>
    public const string GetTenantRuleHistoryMethodName = "GetTenantRuleHistory";

    /// <summary>The unary tenant-tier rule removal RPC method name.</summary>
    public const string RemoveTenantRuleMethodName = "RemoveTenantRule";

    /// <summary>The unary, read-only tenant rule listing RPC method name.</summary>
    public const string ListTenantRulesMethodName = "ListTenantRules";

    /// <summary>The unary, read-only layer-aware tenant access explanation RPC method name.</summary>
    public const string ExplainTenantAccessMethodName = "ExplainTenantAccess";

    /// <summary>The unary, read-only tenant effective-permissions RPC method name.</summary>
    public const string GetTenantEffectivePermissionsMethodName = "GetTenantEffectivePermissions";

    /// <summary>The unary, read-only tenant access posture RPC method name.</summary>
    public const string GetTenantAccessPostureMethodName = "GetTenantAccessPosture";

    /// <summary>The unary, read-only tenant admin audit trail listing RPC method name.</summary>
    public const string ListTenantAuditMethodName = "ListTenantAudit";

    /// <summary>Initialises the method definitions from DI-resolved serializers.</summary>
    public LatticeTenantAdminGrpcMethods(
        Serializer<TenantAdminTenantRequest> tenantRequestSerializer,
        Serializer<TenantAdminCreateRequest> createRequestSerializer,
        Serializer<TenantCreationResult> creationResultSerializer,
        Serializer<TenantStatusChangeResult> statusChangeResultSerializer,
        Serializer<TenantDeletionResult> deletionResultSerializer,
        Serializer<TenantAdminSetQuotasRequest> setQuotasRequestSerializer,
        Serializer<TenantQuotasUpdateResult> quotasUpdateResultSerializer,
        Serializer<AuthSchemeAdvertisementRequest> authSchemeRequestSerializer,
        Serializer<AuthSchemeAdvertisement> authSchemeAdvertisementSerializer,
        Serializer<TenantSelfCurrentRequest> selfCurrentRequestSerializer,
        Serializer<TenantSelfListRequest> selfListRequestSerializer,
        Serializer<TenantDescriptor> tenantDescriptorSerializer,
        Serializer<TenantSelfDescriptorList> selfDescriptorListSerializer,
        Serializer<TenantStatusReport> tenantStatusReportSerializer,
        Serializer<TenantAdminRegionSetRequest> regionSetRequestSerializer,
        Serializer<TenantRegionAuthorizationResult> regionAuthorizationResultSerializer,
        Serializer<TenantResidencyChangeResult> residencyChangeResultSerializer,
        Serializer<TenantRegionStatusReport> regionStatusReportSerializer,
        Serializer<TenantQuotaUsageReport> quotaUsageReportSerializer,
        Serializer<TenantAdminSubjectRequest> subjectRequestSerializer,
        Serializer<TenantAdminSubjectReport> subjectReportSerializer,
        Serializer<TenantAdminSubjectChangeResult> subjectChangeResultSerializer,
        Serializer<TenantAdminGrantRequest> grantRequestSerializer,
        Serializer<TenantAdminGrantOfferRequest> grantOfferRequestSerializer,
        Serializer<TenantGrantReport> grantReportSerializer,
        Serializer<TenantGrantChangeResult> grantChangeResultSerializer,
        Serializer<TenantAdminAccessListRequest> accessListRequestSerializer,
        Serializer<TenantAdminGroupRequest> groupRequestSerializer,
        Serializer<TenantAdminGroupUpsertRequest> groupUpsertRequestSerializer,
        Serializer<TenantAdminGroupMemberRequest> groupMemberRequestSerializer,
        Serializer<TenantAdminMemberRequest> memberRequestSerializer,
        Serializer<TenantAdminRulePutRequest> rulePutRequestSerializer,
        Serializer<TenantAdminRuleRequest> ruleRequestSerializer,
        Serializer<TenantAdminExplainRequest> explainRequestSerializer,
        Serializer<TenantAdminEffectivePermissionsRequest> effectivePermissionsRequestSerializer,
        Serializer<TenantGroupPage> groupPageSerializer,
        Serializer<TenantAdminGroupLookup> groupLookupSerializer,
        Serializer<TenantGroupDescriptor> groupDescriptorSerializer,
        Serializer<TenantGroupRemovalResult> groupRemovalResultSerializer,
        Serializer<TenantAdminGroupMemberList> groupMemberListSerializer,
        Serializer<TenantMembershipChangeResult> membershipChangeResultSerializer,
        Serializer<TenantMemberPage> memberPageSerializer,
        Serializer<TenantSubjectResolution> subjectResolutionSerializer,
        Serializer<TenantRuleView> ruleViewSerializer,
        Serializer<TenantAdminRuleLookup> ruleLookupSerializer,
        Serializer<TenantAdminRuleRemoval> ruleRemovalSerializer,
        Serializer<TenantRulePage> rulePageSerializer,
        Serializer<TenantExplanation> explanationSerializer,
        Serializer<TenantEffectivePermissions> effectivePermissionsSerializer,
        Serializer<TenantAccessPosture> accessPostureSerializer,
        Serializer<TenantAdminAuditListRequest> auditListRequestSerializer,
        Serializer<AdminAuditPage> auditPageSerializer,
        Serializer<TenantAdminGroupHistoryRequest> groupHistoryRequestSerializer,
        Serializer<TenantAdminRuleHistoryRequest> ruleHistoryRequestSerializer,
        Serializer<TenantAccessHistoryPage> historyPageSerializer)
    {
        ArgumentNullException.ThrowIfNull(groupHistoryRequestSerializer);
        ArgumentNullException.ThrowIfNull(ruleHistoryRequestSerializer);
        ArgumentNullException.ThrowIfNull(historyPageSerializer);
        ArgumentNullException.ThrowIfNull(tenantRequestSerializer);
        ArgumentNullException.ThrowIfNull(createRequestSerializer);
        ArgumentNullException.ThrowIfNull(creationResultSerializer);
        ArgumentNullException.ThrowIfNull(statusChangeResultSerializer);
        ArgumentNullException.ThrowIfNull(deletionResultSerializer);
        ArgumentNullException.ThrowIfNull(setQuotasRequestSerializer);
        ArgumentNullException.ThrowIfNull(quotasUpdateResultSerializer);
        ArgumentNullException.ThrowIfNull(authSchemeRequestSerializer);
        ArgumentNullException.ThrowIfNull(authSchemeAdvertisementSerializer);
        ArgumentNullException.ThrowIfNull(selfCurrentRequestSerializer);
        ArgumentNullException.ThrowIfNull(selfListRequestSerializer);
        ArgumentNullException.ThrowIfNull(tenantDescriptorSerializer);
        ArgumentNullException.ThrowIfNull(selfDescriptorListSerializer);
        ArgumentNullException.ThrowIfNull(tenantStatusReportSerializer);
        ArgumentNullException.ThrowIfNull(regionSetRequestSerializer);
        ArgumentNullException.ThrowIfNull(regionAuthorizationResultSerializer);
        ArgumentNullException.ThrowIfNull(residencyChangeResultSerializer);
        ArgumentNullException.ThrowIfNull(regionStatusReportSerializer);
        ArgumentNullException.ThrowIfNull(quotaUsageReportSerializer);
        ArgumentNullException.ThrowIfNull(subjectRequestSerializer);
        ArgumentNullException.ThrowIfNull(subjectReportSerializer);
        ArgumentNullException.ThrowIfNull(subjectChangeResultSerializer);
        ArgumentNullException.ThrowIfNull(grantRequestSerializer);
        ArgumentNullException.ThrowIfNull(grantOfferRequestSerializer);
        ArgumentNullException.ThrowIfNull(grantReportSerializer);
        ArgumentNullException.ThrowIfNull(grantChangeResultSerializer);
        ArgumentNullException.ThrowIfNull(accessListRequestSerializer);
        ArgumentNullException.ThrowIfNull(groupRequestSerializer);
        ArgumentNullException.ThrowIfNull(groupUpsertRequestSerializer);
        ArgumentNullException.ThrowIfNull(groupMemberRequestSerializer);
        ArgumentNullException.ThrowIfNull(memberRequestSerializer);
        ArgumentNullException.ThrowIfNull(rulePutRequestSerializer);
        ArgumentNullException.ThrowIfNull(ruleRequestSerializer);
        ArgumentNullException.ThrowIfNull(explainRequestSerializer);
        ArgumentNullException.ThrowIfNull(effectivePermissionsRequestSerializer);
        ArgumentNullException.ThrowIfNull(groupPageSerializer);
        ArgumentNullException.ThrowIfNull(groupLookupSerializer);
        ArgumentNullException.ThrowIfNull(groupDescriptorSerializer);
        ArgumentNullException.ThrowIfNull(groupRemovalResultSerializer);
        ArgumentNullException.ThrowIfNull(groupMemberListSerializer);
        ArgumentNullException.ThrowIfNull(membershipChangeResultSerializer);
        ArgumentNullException.ThrowIfNull(memberPageSerializer);
        ArgumentNullException.ThrowIfNull(subjectResolutionSerializer);
        ArgumentNullException.ThrowIfNull(ruleViewSerializer);
        ArgumentNullException.ThrowIfNull(ruleLookupSerializer);
        ArgumentNullException.ThrowIfNull(ruleRemovalSerializer);
        ArgumentNullException.ThrowIfNull(rulePageSerializer);
        ArgumentNullException.ThrowIfNull(explanationSerializer);
        ArgumentNullException.ThrowIfNull(effectivePermissionsSerializer);
        ArgumentNullException.ThrowIfNull(accessPostureSerializer);
        ArgumentNullException.ThrowIfNull(auditListRequestSerializer);
        ArgumentNullException.ThrowIfNull(auditPageSerializer);

        CreateTenant = new Method<TenantAdminCreateRequest, TenantCreationResult>(
            type: MethodType.Unary,
            serviceName: ServiceName,
            name: CreateTenantMethodName,
            requestMarshaller: LatticeTenantAdminGrpcMarshallers.Create(createRequestSerializer),
            responseMarshaller: LatticeTenantAdminGrpcMarshallers.Create(creationResultSerializer));

        SuspendTenant = new Method<TenantAdminTenantRequest, TenantStatusChangeResult>(
            type: MethodType.Unary,
            serviceName: ServiceName,
            name: SuspendTenantMethodName,
            requestMarshaller: LatticeTenantAdminGrpcMarshallers.Create(tenantRequestSerializer),
            responseMarshaller: LatticeTenantAdminGrpcMarshallers.Create(statusChangeResultSerializer));

        ResumeTenant = new Method<TenantAdminTenantRequest, TenantStatusChangeResult>(
            type: MethodType.Unary,
            serviceName: ServiceName,
            name: ResumeTenantMethodName,
            requestMarshaller: LatticeTenantAdminGrpcMarshallers.Create(tenantRequestSerializer),
            responseMarshaller: LatticeTenantAdminGrpcMarshallers.Create(statusChangeResultSerializer));

        DeleteTenant = new Method<TenantAdminTenantRequest, TenantDeletionResult>(
            type: MethodType.Unary,
            serviceName: ServiceName,
            name: DeleteTenantMethodName,
            requestMarshaller: LatticeTenantAdminGrpcMarshallers.Create(tenantRequestSerializer),
            responseMarshaller: LatticeTenantAdminGrpcMarshallers.Create(deletionResultSerializer));

        SetTenantQuotas = new Method<TenantAdminSetQuotasRequest, TenantQuotasUpdateResult>(
            type: MethodType.Unary,
            serviceName: ServiceName,
            name: SetTenantQuotasMethodName,
            requestMarshaller: LatticeTenantAdminGrpcMarshallers.Create(setQuotasRequestSerializer),
            responseMarshaller: LatticeTenantAdminGrpcMarshallers.Create(quotasUpdateResultSerializer));

        GetAuthScheme = new Method<AuthSchemeAdvertisementRequest, AuthSchemeAdvertisement>(
            type: MethodType.Unary,
            serviceName: ServiceName,
            name: GetAuthSchemeMethodName,
            requestMarshaller: LatticeTenantAdminGrpcMarshallers.Create(authSchemeRequestSerializer),
            responseMarshaller: LatticeTenantAdminGrpcMarshallers.Create(authSchemeAdvertisementSerializer));

        GetCurrentTenant = new Method<TenantSelfCurrentRequest, TenantDescriptor>(
            type: MethodType.Unary,
            serviceName: ServiceName,
            name: GetCurrentTenantMethodName,
            requestMarshaller: LatticeTenantAdminGrpcMarshallers.Create(selfCurrentRequestSerializer),
            responseMarshaller: LatticeTenantAdminGrpcMarshallers.Create(tenantDescriptorSerializer));

        ListAccessibleTenants = new Method<TenantSelfListRequest, TenantSelfDescriptorList>(
            type: MethodType.Unary,
            serviceName: ServiceName,
            name: ListAccessibleTenantsMethodName,
            requestMarshaller: LatticeTenantAdminGrpcMarshallers.Create(selfListRequestSerializer),
            responseMarshaller: LatticeTenantAdminGrpcMarshallers.Create(selfDescriptorListSerializer));

        GetTenant = new Method<TenantAdminTenantRequest, TenantStatusReport>(
            type: MethodType.Unary,
            serviceName: ServiceName,
            name: GetTenantMethodName,
            requestMarshaller: LatticeTenantAdminGrpcMarshallers.Create(tenantRequestSerializer),
            responseMarshaller: LatticeTenantAdminGrpcMarshallers.Create(tenantStatusReportSerializer));

        AuthorizeAllowedRegions = new Method<TenantAdminRegionSetRequest, TenantRegionAuthorizationResult>(
            type: MethodType.Unary,
            serviceName: ServiceName,
            name: AuthorizeAllowedRegionsMethodName,
            requestMarshaller: LatticeTenantAdminGrpcMarshallers.Create(regionSetRequestSerializer),
            responseMarshaller: LatticeTenantAdminGrpcMarshallers.Create(regionAuthorizationResultSerializer));

        SetTenantResidency = new Method<TenantAdminRegionSetRequest, TenantResidencyChangeResult>(
            type: MethodType.Unary,
            serviceName: ServiceName,
            name: SetTenantResidencyMethodName,
            requestMarshaller: LatticeTenantAdminGrpcMarshallers.Create(regionSetRequestSerializer),
            responseMarshaller: LatticeTenantAdminGrpcMarshallers.Create(residencyChangeResultSerializer));

        GetTenantRegionStatus = new Method<TenantAdminTenantRequest, TenantRegionStatusReport>(
            type: MethodType.Unary,
            serviceName: ServiceName,
            name: GetTenantRegionStatusMethodName,
            requestMarshaller: LatticeTenantAdminGrpcMarshallers.Create(tenantRequestSerializer),
            responseMarshaller: LatticeTenantAdminGrpcMarshallers.Create(regionStatusReportSerializer));

        AdvanceTenantRegion = Unary(AdvanceTenantRegionMethodName, regionSetRequestSerializer, regionStatusReportSerializer);

        GetTenantQuotaUsage = new Method<TenantAdminTenantRequest, TenantQuotaUsageReport>(
            type: MethodType.Unary,
            serviceName: ServiceName,
            name: GetTenantQuotaUsageMethodName,
            requestMarshaller: LatticeTenantAdminGrpcMarshallers.Create(tenantRequestSerializer),
            responseMarshaller: LatticeTenantAdminGrpcMarshallers.Create(quotaUsageReportSerializer));

        ListTenantAdminSubjects = new Method<TenantAdminTenantRequest, TenantAdminSubjectReport>(
            type: MethodType.Unary,
            serviceName: ServiceName,
            name: ListTenantAdminSubjectsMethodName,
            requestMarshaller: LatticeTenantAdminGrpcMarshallers.Create(tenantRequestSerializer),
            responseMarshaller: LatticeTenantAdminGrpcMarshallers.Create(subjectReportSerializer));

        AddTenantAdminSubject = new Method<TenantAdminSubjectRequest, TenantAdminSubjectChangeResult>(
            type: MethodType.Unary,
            serviceName: ServiceName,
            name: AddTenantAdminSubjectMethodName,
            requestMarshaller: LatticeTenantAdminGrpcMarshallers.Create(subjectRequestSerializer),
            responseMarshaller: LatticeTenantAdminGrpcMarshallers.Create(subjectChangeResultSerializer));

        RemoveTenantAdminSubject = new Method<TenantAdminSubjectRequest, TenantAdminSubjectChangeResult>(
            type: MethodType.Unary,
            serviceName: ServiceName,
            name: RemoveTenantAdminSubjectMethodName,
            requestMarshaller: LatticeTenantAdminGrpcMarshallers.Create(subjectRequestSerializer),
            responseMarshaller: LatticeTenantAdminGrpcMarshallers.Create(subjectChangeResultSerializer));

        ListCrossTenantGrants = new Method<TenantAdminTenantRequest, TenantGrantReport>(
            type: MethodType.Unary,
            serviceName: ServiceName,
            name: ListCrossTenantGrantsMethodName,
            requestMarshaller: LatticeTenantAdminGrpcMarshallers.Create(tenantRequestSerializer),
            responseMarshaller: LatticeTenantAdminGrpcMarshallers.Create(grantReportSerializer));

        OfferCrossTenantGrant = new Method<TenantAdminGrantOfferRequest, TenantGrantChangeResult>(
            type: MethodType.Unary,
            serviceName: ServiceName,
            name: OfferCrossTenantGrantMethodName,
            requestMarshaller: LatticeTenantAdminGrpcMarshallers.Create(grantOfferRequestSerializer),
            responseMarshaller: LatticeTenantAdminGrpcMarshallers.Create(grantChangeResultSerializer));

        ApproveCrossTenantGrant = new Method<TenantAdminGrantRequest, TenantGrantChangeResult>(
            type: MethodType.Unary,
            serviceName: ServiceName,
            name: ApproveCrossTenantGrantMethodName,
            requestMarshaller: LatticeTenantAdminGrpcMarshallers.Create(grantRequestSerializer),
            responseMarshaller: LatticeTenantAdminGrpcMarshallers.Create(grantChangeResultSerializer));

        RejectCrossTenantGrant = new Method<TenantAdminGrantRequest, TenantGrantChangeResult>(
            type: MethodType.Unary,
            serviceName: ServiceName,
            name: RejectCrossTenantGrantMethodName,
            requestMarshaller: LatticeTenantAdminGrpcMarshallers.Create(grantRequestSerializer),
            responseMarshaller: LatticeTenantAdminGrpcMarshallers.Create(grantChangeResultSerializer));

        RevokeCrossTenantGrant = new Method<TenantAdminGrantRequest, TenantGrantChangeResult>(
            type: MethodType.Unary,
            serviceName: ServiceName,
            name: RevokeCrossTenantGrantMethodName,
            requestMarshaller: LatticeTenantAdminGrpcMarshallers.Create(grantRequestSerializer),
            responseMarshaller: LatticeTenantAdminGrpcMarshallers.Create(grantChangeResultSerializer));

        ListTenantGroups = Unary(ListTenantGroupsMethodName, accessListRequestSerializer, groupPageSerializer);
        GetTenantGroup = Unary(GetTenantGroupMethodName, groupRequestSerializer, groupLookupSerializer);
        GetTenantGroupHistory = Unary(GetTenantGroupHistoryMethodName, groupHistoryRequestSerializer, historyPageSerializer);
        UpsertTenantGroup = Unary(UpsertTenantGroupMethodName, groupUpsertRequestSerializer, groupDescriptorSerializer);
        RemoveTenantGroup = Unary(RemoveTenantGroupMethodName, groupRequestSerializer, groupRemovalResultSerializer);
        ListTenantGroupMembers = Unary(ListTenantGroupMembersMethodName, groupRequestSerializer, groupMemberListSerializer);
        AddTenantGroupMember = Unary(AddTenantGroupMemberMethodName, groupMemberRequestSerializer, membershipChangeResultSerializer);
        RemoveTenantGroupMember = Unary(RemoveTenantGroupMemberMethodName, groupMemberRequestSerializer, membershipChangeResultSerializer);
        ListTenantMembers = Unary(ListTenantMembersMethodName, accessListRequestSerializer, memberPageSerializer);
        AddTenantMember = Unary(AddTenantMemberMethodName, memberRequestSerializer, membershipChangeResultSerializer);
        RemoveTenantMember = Unary(RemoveTenantMemberMethodName, memberRequestSerializer, membershipChangeResultSerializer);
        ResolveTenantSubject = Unary(ResolveTenantSubjectMethodName, memberRequestSerializer, subjectResolutionSerializer);
        PutTenantRule = Unary(PutTenantRuleMethodName, rulePutRequestSerializer, ruleViewSerializer);
        GetTenantRule = Unary(GetTenantRuleMethodName, ruleRequestSerializer, ruleLookupSerializer);
        GetTenantRuleHistory = Unary(GetTenantRuleHistoryMethodName, ruleHistoryRequestSerializer, historyPageSerializer);
        RemoveTenantRule = Unary(RemoveTenantRuleMethodName, ruleRequestSerializer, ruleRemovalSerializer);
        ListTenantRules = Unary(ListTenantRulesMethodName, accessListRequestSerializer, rulePageSerializer);
        ExplainTenantAccess = Unary(ExplainTenantAccessMethodName, explainRequestSerializer, explanationSerializer);
        GetTenantEffectivePermissions = Unary(
            GetTenantEffectivePermissionsMethodName, effectivePermissionsRequestSerializer, effectivePermissionsSerializer);
        GetTenantAccessPosture = Unary(GetTenantAccessPostureMethodName, tenantRequestSerializer, accessPostureSerializer);
        ListTenantAudit = Unary(ListTenantAuditMethodName, auditListRequestSerializer, auditPageSerializer);
    }

    /// <summary>Builds one unary method definition on this service from its request and response serializers.</summary>
    private static Method<TRequest, TResponse> Unary<TRequest, TResponse>(
        string name, Serializer<TRequest> requestSerializer, Serializer<TResponse> responseSerializer)
        where TRequest : class
        where TResponse : class
        => new(
            type: MethodType.Unary,
            serviceName: ServiceName,
            name: name,
            requestMarshaller: LatticeTenantAdminGrpcMarshallers.Create(requestSerializer),
            responseMarshaller: LatticeTenantAdminGrpcMarshallers.Create(responseSerializer));

    /// <summary>The unary tenant-creation RPC.</summary>
    public Method<TenantAdminCreateRequest, TenantCreationResult> CreateTenant { get; }

    /// <summary>The unary tenant-suspend RPC.</summary>
    public Method<TenantAdminTenantRequest, TenantStatusChangeResult> SuspendTenant { get; }

    /// <summary>The unary tenant-resume RPC.</summary>
    public Method<TenantAdminTenantRequest, TenantStatusChangeResult> ResumeTenant { get; }

    /// <summary>The unary tenant-delete (with tree cascade) RPC.</summary>
    public Method<TenantAdminTenantRequest, TenantDeletionResult> DeleteTenant { get; }

    /// <summary>The unary tenant-quota-authoring RPC.</summary>
    public Method<TenantAdminSetQuotasRequest, TenantQuotasUpdateResult> SetTenantQuotas { get; }

    /// <summary>The unary, unauthenticated auth-scheme advertisement RPC.</summary>
    public Method<AuthSchemeAdvertisementRequest, AuthSchemeAdvertisement> GetAuthScheme { get; }

    /// <summary>The unary, read-only "current tenant" self-service RPC.</summary>
    public Method<TenantSelfCurrentRequest, TenantDescriptor> GetCurrentTenant { get; }

    /// <summary>The unary, read-only "list accessible tenants" self-service RPC.</summary>
    public Method<TenantSelfListRequest, TenantSelfDescriptorList> ListAccessibleTenants { get; }

    /// <summary>The unary, read-only "get tenant status" self-service RPC.</summary>
    public Method<TenantAdminTenantRequest, TenantStatusReport> GetTenant { get; }

    /// <summary>The unary operator-only allowed-region-set authorization RPC.</summary>
    public Method<TenantAdminRegionSetRequest, TenantRegionAuthorizationResult> AuthorizeAllowedRegions { get; }

    /// <summary>The unary tenant-admin residency-set RPC.</summary>
    public Method<TenantAdminRegionSetRequest, TenantResidencyChangeResult> SetTenantResidency { get; }

    /// <summary>The unary, read-only tenant-admin per-region status RPC.</summary>
    public Method<TenantAdminTenantRequest, TenantRegionStatusReport> GetTenantRegionStatus { get; }

    /// <summary>The unary operator-only acknowledged tenant-region lifecycle override RPC.</summary>
    public Method<TenantAdminRegionSetRequest, TenantRegionStatusReport> AdvanceTenantRegion { get; }

    /// <summary>The unary, read-only tenant-admin usage-against-quota RPC.</summary>
    public Method<TenantAdminTenantRequest, TenantQuotaUsageReport> GetTenantQuotaUsage { get; }

    /// <summary>The unary, read-only tenant-admin admin-subject listing RPC.</summary>
    public Method<TenantAdminTenantRequest, TenantAdminSubjectReport> ListTenantAdminSubjects { get; }

    /// <summary>The unary tenant-admin admin-subject grant RPC.</summary>
    public Method<TenantAdminSubjectRequest, TenantAdminSubjectChangeResult> AddTenantAdminSubject { get; }

    /// <summary>The unary tenant-admin admin-subject revoke RPC.</summary>
    public Method<TenantAdminSubjectRequest, TenantAdminSubjectChangeResult> RemoveTenantAdminSubject { get; }

    /// <summary>The unary, read-only tenant-admin cross-tenant grant listing RPC.</summary>
    public Method<TenantAdminTenantRequest, TenantGrantReport> ListCrossTenantGrants { get; }

    /// <summary>The unary cross-tenant grant offer RPC (granting-tenant admin).</summary>
    public Method<TenantAdminGrantOfferRequest, TenantGrantChangeResult> OfferCrossTenantGrant { get; }

    /// <summary>The unary cross-tenant grant approval RPC (grantee-tenant admin).</summary>
    public Method<TenantAdminGrantRequest, TenantGrantChangeResult> ApproveCrossTenantGrant { get; }

    /// <summary>The unary cross-tenant grant rejection RPC (grantee-tenant admin).</summary>
    public Method<TenantAdminGrantRequest, TenantGrantChangeResult> RejectCrossTenantGrant { get; }

    /// <summary>The unary cross-tenant grant revocation RPC (either party's admin).</summary>
    public Method<TenantAdminGrantRequest, TenantGrantChangeResult> RevokeCrossTenantGrant { get; }

    /// <summary>The unary, read-only tenant-directory group listing RPC.</summary>
    public Method<TenantAdminAccessListRequest, TenantGroupPage> ListTenantGroups { get; }

    /// <summary>The unary, read-only tenant-directory group lookup RPC.</summary>
    public Method<TenantAdminGroupRequest, TenantAdminGroupLookup> GetTenantGroup { get; }

    /// <summary>The unary, read-only tenant-directory group change-history RPC.</summary>
    public Method<TenantAdminGroupHistoryRequest, TenantAccessHistoryPage> GetTenantGroupHistory { get; }

    /// <summary>The unary tenant-directory group create-or-replace RPC.</summary>
    public Method<TenantAdminGroupUpsertRequest, TenantGroupDescriptor> UpsertTenantGroup { get; }

    /// <summary>The unary tenant-directory group removal (with cascade) RPC.</summary>
    public Method<TenantAdminGroupRequest, TenantGroupRemovalResult> RemoveTenantGroup { get; }

    /// <summary>The unary, read-only tenant-directory group direct-member listing RPC.</summary>
    public Method<TenantAdminGroupRequest, TenantAdminGroupMemberList> ListTenantGroupMembers { get; }

    /// <summary>The unary tenant-directory group-member add RPC.</summary>
    public Method<TenantAdminGroupMemberRequest, TenantMembershipChangeResult> AddTenantGroupMember { get; }

    /// <summary>The unary tenant-directory group-member remove RPC.</summary>
    public Method<TenantAdminGroupMemberRequest, TenantMembershipChangeResult> RemoveTenantGroupMember { get; }

    /// <summary>The unary, read-only tenant member-set listing RPC.</summary>
    public Method<TenantAdminAccessListRequest, TenantMemberPage> ListTenantMembers { get; }

    /// <summary>The unary tenant member-set add RPC.</summary>
    public Method<TenantAdminMemberRequest, TenantMembershipChangeResult> AddTenantMember { get; }

    /// <summary>The unary tenant member-set remove RPC.</summary>
    public Method<TenantAdminMemberRequest, TenantMembershipChangeResult> RemoveTenantMember { get; }

    /// <summary>The unary, read-only tenant subject resolution RPC.</summary>
    public Method<TenantAdminMemberRequest, TenantSubjectResolution> ResolveTenantSubject { get; }

    /// <summary>The unary tenant-tier rule create-or-replace RPC.</summary>
    public Method<TenantAdminRulePutRequest, TenantRuleView> PutTenantRule { get; }

    /// <summary>The unary, read-only tenant-tier rule lookup RPC.</summary>
    public Method<TenantAdminRuleRequest, TenantAdminRuleLookup> GetTenantRule { get; }

    /// <summary>The unary, read-only tenant-tier rule change-history RPC.</summary>
    public Method<TenantAdminRuleHistoryRequest, TenantAccessHistoryPage> GetTenantRuleHistory { get; }

    /// <summary>The unary tenant-tier rule removal RPC.</summary>
    public Method<TenantAdminRuleRequest, TenantAdminRuleRemoval> RemoveTenantRule { get; }

    /// <summary>The unary, read-only tenant rule listing RPC.</summary>
    public Method<TenantAdminAccessListRequest, TenantRulePage> ListTenantRules { get; }

    /// <summary>The unary, read-only layer-aware tenant access explanation RPC.</summary>
    public Method<TenantAdminExplainRequest, TenantExplanation> ExplainTenantAccess { get; }

    /// <summary>The unary, read-only tenant effective-permissions RPC.</summary>
    public Method<TenantAdminEffectivePermissionsRequest, TenantEffectivePermissions> GetTenantEffectivePermissions { get; }

    /// <summary>The unary, read-only tenant access posture RPC.</summary>
    public Method<TenantAdminTenantRequest, TenantAccessPosture> GetTenantAccessPosture { get; }

    /// <summary>The unary, read-only tenant admin audit trail listing RPC.</summary>
    public Method<TenantAdminAuditListRequest, AdminAuditPage> ListTenantAudit { get; }

    /// <summary>
    /// Builds the method definitions from the Orleans serializers resolved out of
    /// <paramref name="serializerProvider"/>. Shared by the server-side DI factory
    /// and the public client so both ends wire identical marshallers.
    /// </summary>
    public static LatticeTenantAdminGrpcMethods FromServiceProvider(IServiceProvider serializerProvider)
    {
        ArgumentNullException.ThrowIfNull(serializerProvider);

        return new LatticeTenantAdminGrpcMethods(
            serializerProvider.GetRequiredService<Serializer<TenantAdminTenantRequest>>(),
            serializerProvider.GetRequiredService<Serializer<TenantAdminCreateRequest>>(),
            serializerProvider.GetRequiredService<Serializer<TenantCreationResult>>(),
            serializerProvider.GetRequiredService<Serializer<TenantStatusChangeResult>>(),
            serializerProvider.GetRequiredService<Serializer<TenantDeletionResult>>(),
            serializerProvider.GetRequiredService<Serializer<TenantAdminSetQuotasRequest>>(),
            serializerProvider.GetRequiredService<Serializer<TenantQuotasUpdateResult>>(),
            serializerProvider.GetRequiredService<Serializer<AuthSchemeAdvertisementRequest>>(),
            serializerProvider.GetRequiredService<Serializer<AuthSchemeAdvertisement>>(),
            serializerProvider.GetRequiredService<Serializer<TenantSelfCurrentRequest>>(),
            serializerProvider.GetRequiredService<Serializer<TenantSelfListRequest>>(),
            serializerProvider.GetRequiredService<Serializer<TenantDescriptor>>(),
            serializerProvider.GetRequiredService<Serializer<TenantSelfDescriptorList>>(),
            serializerProvider.GetRequiredService<Serializer<TenantStatusReport>>(),
            serializerProvider.GetRequiredService<Serializer<TenantAdminRegionSetRequest>>(),
            serializerProvider.GetRequiredService<Serializer<TenantRegionAuthorizationResult>>(),
            serializerProvider.GetRequiredService<Serializer<TenantResidencyChangeResult>>(),
            serializerProvider.GetRequiredService<Serializer<TenantRegionStatusReport>>(),
            serializerProvider.GetRequiredService<Serializer<TenantQuotaUsageReport>>(),
            serializerProvider.GetRequiredService<Serializer<TenantAdminSubjectRequest>>(),
            serializerProvider.GetRequiredService<Serializer<TenantAdminSubjectReport>>(),
            serializerProvider.GetRequiredService<Serializer<TenantAdminSubjectChangeResult>>(),
            serializerProvider.GetRequiredService<Serializer<TenantAdminGrantRequest>>(),
            serializerProvider.GetRequiredService<Serializer<TenantAdminGrantOfferRequest>>(),
            serializerProvider.GetRequiredService<Serializer<TenantGrantReport>>(),
            serializerProvider.GetRequiredService<Serializer<TenantGrantChangeResult>>(),
            serializerProvider.GetRequiredService<Serializer<TenantAdminAccessListRequest>>(),
            serializerProvider.GetRequiredService<Serializer<TenantAdminGroupRequest>>(),
            serializerProvider.GetRequiredService<Serializer<TenantAdminGroupUpsertRequest>>(),
            serializerProvider.GetRequiredService<Serializer<TenantAdminGroupMemberRequest>>(),
            serializerProvider.GetRequiredService<Serializer<TenantAdminMemberRequest>>(),
            serializerProvider.GetRequiredService<Serializer<TenantAdminRulePutRequest>>(),
            serializerProvider.GetRequiredService<Serializer<TenantAdminRuleRequest>>(),
            serializerProvider.GetRequiredService<Serializer<TenantAdminExplainRequest>>(),
            serializerProvider.GetRequiredService<Serializer<TenantAdminEffectivePermissionsRequest>>(),
            serializerProvider.GetRequiredService<Serializer<TenantGroupPage>>(),
            serializerProvider.GetRequiredService<Serializer<TenantAdminGroupLookup>>(),
            serializerProvider.GetRequiredService<Serializer<TenantGroupDescriptor>>(),
            serializerProvider.GetRequiredService<Serializer<TenantGroupRemovalResult>>(),
            serializerProvider.GetRequiredService<Serializer<TenantAdminGroupMemberList>>(),
            serializerProvider.GetRequiredService<Serializer<TenantMembershipChangeResult>>(),
            serializerProvider.GetRequiredService<Serializer<TenantMemberPage>>(),
            serializerProvider.GetRequiredService<Serializer<TenantSubjectResolution>>(),
            serializerProvider.GetRequiredService<Serializer<TenantRuleView>>(),
            serializerProvider.GetRequiredService<Serializer<TenantAdminRuleLookup>>(),
            serializerProvider.GetRequiredService<Serializer<TenantAdminRuleRemoval>>(),
            serializerProvider.GetRequiredService<Serializer<TenantRulePage>>(),
            serializerProvider.GetRequiredService<Serializer<TenantExplanation>>(),
            serializerProvider.GetRequiredService<Serializer<TenantEffectivePermissions>>(),
            serializerProvider.GetRequiredService<Serializer<TenantAccessPosture>>(),
            serializerProvider.GetRequiredService<Serializer<TenantAdminAuditListRequest>>(),
            serializerProvider.GetRequiredService<Serializer<AdminAuditPage>>(),
            serializerProvider.GetRequiredService<Serializer<TenantAdminGroupHistoryRequest>>(),
            serializerProvider.GetRequiredService<Serializer<TenantAdminRuleHistoryRequest>>(),
            serializerProvider.GetRequiredService<Serializer<TenantAccessHistoryPage>>());
    }
}

/// <summary>
/// Process-wide holder for the resolved <see cref="LatticeTenantAdminGrpcMethods"/>.
/// Bridges the DI graph to the static <c>BindService</c> callback that
/// <c>Grpc.AspNetCore</c> invokes at startup (which cannot accept DI dependencies
/// directly). Setting it more than once is allowed: subsequent registrations
/// replace the prior instance, matching the "last-host-wins" semantics
/// integration-test fixtures rely on.
/// </summary>
internal static class LatticeTenantAdminGrpcMethodsHolder
{
    /// <summary>The current resolved methods, or <see langword="null"/> before registration.</summary>
    public static LatticeTenantAdminGrpcMethods? Current { get; set; }
}
