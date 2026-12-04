package nodepool

import (
	"context"
	"fmt"

	"github.com/openshift-online/gecko/controllers/garaccess"
	privatev1 "github.com/openshift-online/gecko/platform-api/api/private/v1"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"sigs.k8s.io/controller-runtime/pkg/client"
)

const (
	garGrantPending     = "GARReaderGrantPending"
	garGrantCheckFailed = "GARReaderGrantCheckFailed"
)

// WithGARReader configures the direct regional KCC reader and grant identity.
func (r *Reconciler) WithGARReader(reader client.Reader, config garaccess.Config) *Reconciler {
	r.garReader, r.garConfig = reader, config
	return r
}

func (r *Reconciler) waitForGAR(ctx context.Context, before, np *privatev1.NodePool, cluster *privatev1.Cluster, managementCluster, groupKey string) (bool, error) {
	if r.garReader == nil || np.Status.Version != "" {
		return false, nil
	}
	if receipt := dispatchedReceipt(np.Status.IAMDispatch); receipt != nil &&
		receipt.ObjectUID == string(np.UID) && receipt.ClusterUID == string(cluster.UID) {
		return false, nil
	}

	// A pending IAM receipt is written before Apply and is not evidence of
	// delivery. Check the placed group for persisted ApplyDesires to recover
	// both legacy and interrupted writes without waiting on KCC again.
	history, err := r.transport.GetDeleteStatus(ctx, managementCluster, groupKey)
	if err != nil {
		return true, r.reportGARWait(ctx, before, np, garaccess.Readiness{
			Status: metav1.ConditionUnknown, Reason: "DispatchHistoryUnavailable",
		})
	}
	if history.ApplyDesiresCount > 0 {
		return false, nil
	}
	observation := garaccess.CheckGrant(ctx, r.garReader, r.garConfig, cluster)
	if observation.Status == metav1.ConditionTrue {
		if isWaitingOnGAR(np) {
			r.log.Infof(ctx, "nodepool %s/%s: %s (%s)", np.Namespace, np.Name, observation.Reason, observation.Key)
		}
		return false, nil
	}
	return true, r.reportGARWait(ctx, before, np, observation)
}

func (r *Reconciler) reportGARWait(ctx context.Context, before, np *privatev1.NodePool, observation garaccess.Readiness) error {
	reason, message := garGrantPending, "Waiting for access to platform images in Artifact Registry"
	switch {
	case observation.Reason == "DispatchHistoryUnavailable":
		reason, message = garGrantCheckFailed, "Unable to determine whether the NodePool has already been dispatched"
	case observation.Status == metav1.ConditionUnknown:
		reason, message = garGrantCheckFailed, "Unable to verify Artifact Registry access for workers"
	}
	if !setWaitingNPConditionsWithResourceReason(np, reason, message, observation.Reason) {
		return nil
	}
	r.log.Infof(ctx, "nodepool %s/%s: %s (%s)", np.Namespace, np.Name, observation.Reason, observation.Key)
	err := r.client.Status().Patch(ctx, np, client.MergeFromWithOptions(before, client.MergeFromWithOptimisticLock{}))
	if err != nil && !apierrors.IsConflict(err) {
		return fmt.Errorf("record GAR dispatch gate: %w", err)
	}
	return nil
}

func isWaitingOnGAR(np *privatev1.NodePool) bool {
	condition := meta.FindStatusCondition(np.Status.Conditions, "NodePoolAvailable")
	return condition != nil && (condition.Reason == garGrantPending || condition.Reason == garGrantCheckFailed)
}
