package nodepool

import (
	"context"
	"fmt"

	"github.com/openshift-online/gecko/controllers/client/transport"
	"github.com/openshift-online/gecko/controllers/garaccess"
	"github.com/openshift-online/gecko/controllers/util/logger"
	privatev1 "github.com/openshift-online/gecko/platform-api/api/private/v1"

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

func (r *Reconciler) garWaitReason(ctx context.Context, np *privatev1.NodePool, cluster *privatev1.Cluster, log logger.Logger) (reason, message string, err error) {
	if r.garReader == nil || np.Status.Version != "" {
		return "", "", nil
	}
	if receipt := dispatchedReceipt(np.Status.IAMDispatch); receipt != nil &&
		receipt.ObjectUID == string(np.UID) && receipt.ClusterUID == string(cluster.UID) {
		return "", "", nil
	}

	groupKey, err := transport.NodePoolGroupKey(np.Namespace, np.Spec.ClusterID, np.Name)
	if err != nil {
		return "", "", fmt.Errorf("build group key: %w", err)
	}
	// A pending receipt isn't proof of dispatch, but a persisted ApplyDesire is.
	history, err := r.transport.GetDeleteStatus(ctx, cluster.Status.PlacementResult.ManagementClusterName, groupKey)
	if err != nil {
		log.Debugf(ctx, "nodepool %s: DispatchHistoryUnavailable", np.Name)
		return garGrantCheckFailed, "Unable to determine whether the NodePool has already been dispatched", nil
	}
	if history.ApplyDesiresCount > 0 {
		return "", "", nil
	}

	grant := garaccess.CheckGrant(ctx, r.garReader, r.garConfig, cluster)
	log.Debugf(ctx, "nodepool %s: %s (%s)", np.Name, grant.Reason, grant.Key)
	switch grant.Status {
	case metav1.ConditionTrue:
		return "", "", nil
	case metav1.ConditionUnknown:
		return garGrantCheckFailed, "Unable to verify Artifact Registry access for workers", nil
	default:
		return garGrantPending, "Waiting for access to platform images in Artifact Registry", nil
	}
}

func isWaitingOnGAR(np *privatev1.NodePool) bool {
	condition := meta.FindStatusCondition(np.Status.Conditions, "NodePoolAvailable")
	return condition != nil && (condition.Reason == garGrantPending || condition.Reason == garGrantCheckFailed)
}
