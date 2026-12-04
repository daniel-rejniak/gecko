# Customer GAR Reader access

`gar-access` watches Gecko Clusters and maintains one repository-scoped
`roles/artifactregistry.reader` IAMPolicyMember per customer project. Config
Connector (KCC) applies the declaration to Google Cloud.

Grant reconciliation is asynchronous. Cluster creation and NodePool API
acceptance do not wait on it. New NodePools wait before their first downstream
dispatch. No service accounts, credential helpers, or image mirrors are created.

## Cluster identity

`controllers/garaccess/identity.go` uses accepted Cluster setup data:

- `spec.platform.gcp.projectID` must match the customer-project namespace.
- `spec.platform.gcp.workloadIdentity.projectNumber` must be a positive decimal
  without leading zeros and agree across all Clusters in that project.

```text
principalSet://cloudresourcemanager.googleapis.com/projects/PROJECT_NUMBER/type/ServiceAccount
```

This covers current/future project-owned service accounts, not accounts owned by
another project. It assumes WIF and workers share the customer project, as in
`gcphcpctl cluster create --setup-infra`; it does not verify that association with
Google. Malformed identities are logged and excluded from grant identity selection,
but their Clusters still count for retention. If the initial inventory contains
Clusters but no eligible identity, Gecko leaves grants unchanged. Conflicting
eligible identities return an error. These conditions do not trigger grant
cleanup. A new NodePool without a valid matching grant waits.

## Configuration and permissions

`garAccess.repository` is required and must be the full Terraform-selected GAR
repository name. Replace the placeholders below; there is no development fallback:

```yaml
garAccess:
  repository: projects/PROJECT/locations/LOCATION/repositories/gcp-hcp-quay
  iamNamespace: gecko-system
```

Regional Terraform publishes this name as the Argo root Helm value
`gar_quay_repository`. Pass it as `garAccess.repository` to both regional
`gecko-gar-access` and `gecko-nodepool` charts, with the same `garAccess.iamNamespace`.
Install the grant controller and permissions before rolling out the updated
NodePool controller. There is no additional gate enable flag.
Gecko does not read the `argocd-cluster` Secret directly. Missing or malformed
repository values fail Helm rendering or controller startup.

`garAccess.iamNamespace` defaults to `gecko-system`. The namespace must already
exist, support KCC, and outlive Clusters. Customer bootstrap remains separate work.

Infrastructure Terraform must delegate these permissions on the selected
repository to the regional KCC Google service account:

- `artifactregistry.repositories.getIamPolicy`
- `artifactregistry.repositories.setIamPolicy`

No customer `compute.projects.get` or `iam.serviceAccounts.get` grant is required.
The grant controller owns the Cluster grant condition. The NodePool controller
only has `get` access to IAMPolicyMembers in the configured regional namespace;
it does not write grants or call Google IAM.

## NodePool dispatch

Before recording a new dispatch commitment, the controller checks that the
exact grant is active, unconditional, not deleting, and `Ready=True` for its
current KCC generation. It checks again on the reconcile that actually sends
the first apply request. While waiting, `NodePoolAvailable` reports
`GARReaderGrantPending` or `GARReaderGrantCheckFailed` and the controller retries.

An observed worker version, an acknowledged IAM dispatch for the object and
parent, or persisted ApplyDesires for the placed NodePool group count as
started. A pending IAM receipt without downstream evidence does not count
across restarts. A partially delivered apply with persisted ApplyDesires can
resume. Once started, scale-out, replacement, and upgrades are not gated;
workers can still fail to pull images if the grant is lost. Deletion never
reads KCC.

## Lifecycle

- Existing Clusters are discovered on startup; no recreation is needed.
- Same-project Clusters share a grant; different projects get separate grants.
- Every extant Cluster retains access, regardless of readiness or deletion state.
- Remove the declaration only when its owner namespace is empty and no Cluster
  in another namespace references the same canonical project number.
  Normal Cluster finalization owns worker teardown; GAR does not watch NodePools.
- Cleanup marks the declaration draining, rechecks live Cluster inventory, and
  deletes only matching Gecko-managed objects with UID/resource-version guards.
  This is not a cross-API transaction; forced finalizer removal bypasses teardown.
- Retained cleanup schedules a one-minute retry under the original owner. The
  declaration may remain `draining` without being deleted; ownership is not
  transferred to another namespace.

Declarations use `gar-quay-reader-<hash>` names (hashing repository, member, and
role), project labels, and no per-Cluster owner references. Consumer inventory
comes from the live Cluster API rather than an annotation on the declaration.
Inspect current consumers with:

```sh
kubectl get clusters.gcp.managed.openshift.io -n PROJECT_ID
```

Existing default-SA grants are not automatically converted or removed while
Clusters remain.

Consumer inventory is local to the controller's configured Gecko API. Independent
deployments sharing the same repository, principal set, and role manage one
Google IAM membership. One deployment's cleanup can temporarily revoke access
needed by another. A healthy KCC with a surviving declaration and IAM permissions
can restore it on a later reconciliation; recovery time is not guaranteed. This
is an accepted shared-dev limitation, not cross-deployment ownership coordination.

## Status and development validation

KCC owns reconciliation status. Declaration existence is not proof of success:
inspect `Ready=True` and ensure `status.observedGeneration` matches
`metadata.generation`. Gecko's private Cluster status shows the last observation
as `GARReaderGrantReady`: `True` means KCC reported the matching grant ready,
`False` means it wasn't ready, and `Unknown` means Gecko couldn't check it. The
condition's `observedGeneration` identifies the Cluster revision, not the
age of the observation. An authenticated pull must verify effective access.
KCC readiness can remain stale after external IAM changes until its next
reconciliation, and IAM propagation can lag a successful reconciliation.

For an authorized dev rollout, check:

1. Existing/new Clusters are adopted; same-project Clusters share one grant and
   another project gets a separate grant.
2. Create a new NodePool while its grant is pending. Confirm the waiting status
   and no downstream dispatch, then let KCC report Ready for the current
   generation and confirm the same NodePool dispatches without recreation.
   Confirm an already-dispatched NodePool and deletion don't wait on KCC.
3. Access remains through deleting Clusters and is revoked only after the last
   Cluster is fully removed through normal worker teardown.
4. Project-owned default and non-default accounts can pull from GAR; unrelated IAM
    bindings/accounts remain untouched. Exercise concurrent arrivals and deletion/recreation.

An earlier dev build (`53fb6ad`) demonstrated declaration reconciliation and
automatic restoration of a manually removed Reader membership. That result does
not validate the latest grant-only refactor or authenticated image pulls; their
live validation remains pending. Fake-client unit tests cover grant identity,
reconciliation, guarded cleanup, API failures/recovery, and command configuration.
They do not verify live IAM propagation or authenticated image pulls.
