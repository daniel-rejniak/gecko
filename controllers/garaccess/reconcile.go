package garaccess

import (
	"context"
	"fmt"
	"time"

	privatev1 "github.com/openshift-online/gecko/platform-api/api/private/v1"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

func (r *Reconciler) ensureGrant(ctx context.Context, project, member string) (reconcile.Result, Readiness, error) {
	desired := desiredGrant(r.config, project, member)
	existing := NewPolicyMember()
	err := r.kcc.Get(ctx, client.ObjectKeyFromObject(desired), existing)
	observation := observeGrant(existing, desired, err)
	if apierrors.IsNotFound(err) {
		if err := r.kcc.Create(ctx, desired); err != nil {
			return reconcile.Result{}, observation, fmt.Errorf("create GAR Reader grant for %s: %w", project, err)
		}
		r.log.Infof(ctx, "gar-access: created %s/%s for %s", desired.GetNamespace(), desired.GetName(), project)
		return reconcile.Result{RequeueAfter: retryPending}, observation, nil
	}
	if err != nil {
		return reconcile.Result{}, observation, fmt.Errorf("get GAR Reader grant for %s: %w", project, err)
	}
	matches, err := matchesGrant(existing, desired)
	if err != nil {
		return reconcile.Result{}, observation, err
	}
	if !matches {
		return reconcile.Result{}, observation, fmt.Errorf("IAMPolicyMember %s does not match the Gecko-owned grant for %s", existing.GetName(), project)
	}
	if !existing.GetDeletionTimestamp().IsZero() {
		// KCC's final deletion event queues grant recreation if consumers remain.
		return reconcile.Result{}, observation, nil
	}
	annotations := existing.GetAnnotations()
	_, hasLegacyConsumers := annotations[consumersKey]
	if annotations[stateAnnotation] != "active" || hasLegacyConsumers {
		if annotations == nil {
			annotations = map[string]string{}
		}
		annotations[stateAnnotation] = "active"
		delete(annotations, consumersKey)
		existing.SetAnnotations(annotations)
		if err := r.kcc.Update(ctx, existing); err != nil {
			return reconcile.Result{}, observation, fmt.Errorf("update GAR grant metadata for %s: %w", project, err)
		}
	}
	return reconcile.Result{}, observation, nil
}

// Cleanup retains every owner-namespace Cluster and exact canonical principal
// references in other namespaces. Cluster finalization still owns worker cleanup.
func (r *Reconciler) clustersRemain(ctx context.Context, project, member string) (bool, error) {
	var clusters privatev1.ClusterList
	if err := r.gecko.List(ctx, &clusters); err != nil {
		return false, fmt.Errorf("list Clusters before GAR grant cleanup for %s: %w", project, err)
	}
	for i := range clusters.Items {
		cluster := &clusters.Items[i]
		if cluster.Namespace == project {
			return true, nil
		}
		gcp := cluster.Spec.Platform.GCP
		if gcp == nil {
			continue
		}
		number := gcp.WorkloadIdentity.ProjectNumber
		if projectNumberPattern.MatchString(number) &&
			fmt.Sprintf("principalSet://cloudresourcemanager.googleapis.com/projects/%s/type/ServiceAccount", number) == member {
			return true, nil
		}
	}
	return false, nil
}

// removeGrants runs after Reconcile has observed no Cluster consumers.
func (r *Reconciler) removeGrants(ctx context.Context, project string) (reconcile.Result, error) {
	policies := &unstructured.UnstructuredList{}
	policies.SetGroupVersionKind(schema.GroupVersionKind{
		Group: "iam.cnrm.cloud.google.com", Version: "v1beta1", Kind: "IAMPolicyMemberList",
	})
	if err := r.kcc.List(ctx, policies, client.InNamespace(r.config.IAMNamespace),
		client.MatchingLabels{managedLabel: managedBy, projectLabel: project}); err != nil {
		return reconcile.Result{}, fmt.Errorf("list GAR Reader grants for %s: %w", project, err)
	}
	retained := false
	for i := range policies.Items {
		policy := &policies.Items[i]
		if len(r.PolicyMemberToProject(ctx, policy)) == 0 {
			continue
		}
		member, found, err := unstructured.NestedString(policy.Object, "spec", "member")
		if err != nil {
			return reconcile.Result{}, fmt.Errorf("read spec.member of IAMPolicyMember %s: %w", policy.GetName(), err)
		}
		if !found {
			return reconcile.Result{}, fmt.Errorf("IAMPolicyMember %s is missing spec.member", policy.GetName())
		}
		matches, err := matchesGrant(policy, desiredGrant(r.config, project, member))
		if err != nil {
			return reconcile.Result{}, err
		}
		if !matches {
			return reconcile.Result{}, fmt.Errorf("refuse to delete unexpected IAMPolicyMember %s", policy.GetName())
		}
		if !policy.GetDeletionTimestamp().IsZero() {
			// KCC events resume this candidate; still inspect the other grants.
			continue
		}
		// Mark revocation before the final live Cluster-inventory check.
		annotations := policy.GetAnnotations()
		_, hasLegacyConsumers := annotations[consumersKey]
		if annotations[stateAnnotation] != "draining" || hasLegacyConsumers {
			if annotations == nil {
				annotations = map[string]string{}
			}
			annotations[stateAnnotation] = "draining"
			delete(annotations, consumersKey)
			policy.SetAnnotations(annotations)
			if err := r.kcc.Update(ctx, policy); err != nil {
				return reconcile.Result{}, fmt.Errorf("mark GAR Reader grant draining for %s: %w", project, err)
			}
		}
		remaining, err := r.clustersRemain(ctx, project, member)
		if err != nil {
			return reconcile.Result{}, err
		}
		if remaining {
			retained = true
			continue
		}
		uid, version := policy.GetUID(), policy.GetResourceVersion()
		if err := r.kcc.Delete(ctx, policy, client.Preconditions{UID: &uid, ResourceVersion: &version}); client.IgnoreNotFound(err) != nil {
			return reconcile.Result{}, fmt.Errorf("delete GAR Reader grant for %s: %w", project, err)
		}
		r.log.Infof(ctx, "gar-access: deleting %s/%s for %s", policy.GetNamespace(), policy.GetName(), project)
		return reconcile.Result{RequeueAfter: retryPending}, nil
	}
	if retained {
		return reconcile.Result{RequeueAfter: time.Minute}, nil
	}
	return reconcile.Result{}, nil
}
