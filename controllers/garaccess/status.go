package garaccess

import (
	"context"
	"errors"
	"fmt"

	privatev1 "github.com/openshift-online/gecko/platform-api/api/private/v1"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"sigs.k8s.io/controller-runtime/pkg/client"
)

func (r *Reconciler) reportReadiness(ctx context.Context, clusters []privatev1.Cluster, observation Readiness) error {
	var patchErr error
	for i := range clusters {
		cluster := &clusters[i]
		status, reason := observation.Status, observation.Reason
		if status == "" {
			status = metav1.ConditionUnknown
		}
		project := cluster.Namespace
		if _, err := customerPrincipalSet(cluster); err != nil {
			status, reason = metav1.ConditionUnknown, "InvalidProjectIdentity"
		} else {
			project = fmt.Sprintf("%s (%s)", project, cluster.Spec.Platform.GCP.WorkloadIdentity.ProjectNumber)
		}
		message := fmt.Sprintf("Gecko could not determine Config Connector readiness for project %s and repository %s", project, r.config.Repository)
		switch status {
		case metav1.ConditionTrue:
			message = fmt.Sprintf("Config Connector reports the Reader grant ready for project %s and repository %s; image pulls are not verified", project, r.config.Repository)
		case metav1.ConditionFalse:
			message = fmt.Sprintf("The Reader grant for project %s and repository %s is not ready", project, r.config.Repository)
		}
		before := cluster.DeepCopy()
		if !meta.SetStatusCondition(&cluster.Status.Conditions, metav1.Condition{
			Type: grantReadyCondition, Status: status, Reason: reason,
			Message: message, ObservedGeneration: cluster.Generation,
		}) {
			continue
		}
		err := r.gecko.Status().Patch(ctx, cluster, client.MergeFromWithOptions(before, client.MergeFromWithOptimisticLock{}))
		if err != nil && !apierrors.IsNotFound(err) {
			patchErr = errors.Join(patchErr, fmt.Errorf("record GAR Reader grant readiness on Cluster %s/%s: %w", cluster.Namespace, cluster.Name, err))
		}
	}
	return patchErr
}
