package garaccess

import (
	"context"

	privatev1 "github.com/openshift-online/gecko/platform-api/api/private/v1"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"sigs.k8s.io/controller-runtime/pkg/client"
)

const (
	grantReadyCondition = "GARReaderGrantReady"
	grantDeleting       = "GrantDeleting"
)

// Readiness is the last observation of the expected KCC declaration, not a
// check of effective IAM permissions or of registry connectivity.
type Readiness struct {
	Status metav1.ConditionStatus
	Reason string
	Key    client.ObjectKey
}

// CheckGrant reads the expected declaration using the regional Kubernetes API.
func CheckGrant(ctx context.Context, reader client.Reader, config Config, cluster *privatev1.Cluster) Readiness {
	member, err := customerPrincipalSet(cluster)
	if err != nil {
		return Readiness{Status: metav1.ConditionUnknown, Reason: "InvalidProjectIdentity"}
	}
	desired := desiredGrant(config, cluster.Namespace, member)
	existing := NewPolicyMember()
	err = reader.Get(ctx, client.ObjectKeyFromObject(desired), existing)
	return observeGrant(existing, desired, err)
}

func observeGrant(existing, desired *unstructured.Unstructured, readErr error) Readiness {
	result := func(status metav1.ConditionStatus, reason string) Readiness {
		return Readiness{Status: status, Reason: reason, Key: client.ObjectKeyFromObject(desired)}
	}
	switch {
	case apierrors.IsNotFound(readErr):
		return result(metav1.ConditionFalse, "GrantMissing")
	case readErr != nil:
		return result(metav1.ConditionUnknown, "GrantReadFailed")
	case !existing.GetDeletionTimestamp().IsZero():
		return result(metav1.ConditionFalse, grantDeleting)
	}
	matches, err := matchesGrant(existing, desired)
	if err != nil {
		return result(metav1.ConditionUnknown, "GrantUnreadable")
	}
	if !matches {
		return result(metav1.ConditionFalse, "GrantMismatch")
	}
	if existing.GetAnnotations()[stateAnnotation] != "active" {
		return result(metav1.ConditionFalse, "GrantInactive")
	}
	observed, found, err := unstructured.NestedInt64(existing.Object, "status", "observedGeneration")
	if err != nil {
		return result(metav1.ConditionUnknown, "GrantUnreadable")
	}
	if !found {
		return result(metav1.ConditionFalse, "GrantReconciling")
	}
	if existing.GetGeneration() <= 0 || observed != existing.GetGeneration() {
		return result(metav1.ConditionFalse, "GrantStale")
	}
	conditions, _, err := unstructured.NestedSlice(existing.Object, "status", "conditions")
	if err != nil {
		return result(metav1.ConditionUnknown, "GrantUnreadable")
	}
	ready := ""
	for _, item := range conditions {
		condition, ok := item.(map[string]interface{})
		if !ok {
			return result(metav1.ConditionUnknown, "GrantUnreadable")
		}
		kind, found, err := unstructured.NestedString(condition, "type")
		if err != nil || !found {
			return result(metav1.ConditionUnknown, "GrantUnreadable")
		}
		if kind != "Ready" {
			continue
		}
		status, _, err := unstructured.NestedString(condition, "status")
		if err != nil || ready != "" || (status != "True" && status != "False" && status != "Unknown") {
			return result(metav1.ConditionUnknown, "GrantUnreadable")
		}
		ready = status
	}
	if ready == "True" {
		return result(metav1.ConditionTrue, "GrantReady")
	}
	return result(metav1.ConditionFalse, "GrantReconciling")
}
