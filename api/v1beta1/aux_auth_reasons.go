package v1beta1

// AuxAuthReason is the reason label of the operator's
// bloodraven_aux_auth_total and the sidecar's
// bloodraven_sidecar_operator_report_rejected_total: whether a sidecar's
// /active-site report was accepted, or why not (ActiveSiteAnswer's
// rejectReason). The values are internal/auxreason's catalog, which the
// sidecar uses because it does not import this package; the two are
// pinned together (internal/apiregistry TestAuxReasonCatalogMatchesAPI).
type AuxAuthReason string

const (
	// AuxAuthReasonOK: accepted, from an IP of the token's pod.
	AuxAuthReasonOK AuxAuthReason = "ok"
	// AuxAuthReasonRemoteMismatch: accepted, from another address than its
	// pod's IP (SNAT, a service mesh, a proxy).
	AuxAuthReasonRemoteMismatch AuxAuthReason = "remote-mismatch"
	// AuxAuthReasonNoReport: the request carried no report.
	AuxAuthReasonNoReport AuxAuthReason = "no-report"
	// AuxAuthReasonNoToken: the request carried no bearer token.
	AuxAuthReasonNoToken AuxAuthReason = "no-token"
	// AuxAuthReasonMalformed: not a bearer token of the expected shape.
	AuxAuthReasonMalformed AuxAuthReason = "malformed"
	// AuxAuthReasonInvalid: the TokenReview did not authenticate the token.
	AuxAuthReasonInvalid AuxAuthReason = "invalid"
	// AuxAuthReasonWrongAudience: the token is not for the bloodraven-aux
	// audience.
	AuxAuthReasonWrongAudience AuxAuthReason = "wrong-audience"
	// AuxAuthReasonPodMismatch: the token's pod is not the pod the report
	// names, or not a pod of the group.
	AuxAuthReasonPodMismatch AuxAuthReason = "pod-mismatch"
	// AuxAuthReasonSiteMismatch: the token's pod is not of the site the
	// report names.
	AuxAuthReasonSiteMismatch AuxAuthReason = "site-mismatch"
	// AuxAuthReasonUnverifiable: the review failed or timed out, or the pod
	// could not be bound.
	AuxAuthReasonUnverifiable AuxAuthReason = "unverifiable"
	// AuxAuthReasonRateLimited: no review budget was left.
	AuxAuthReasonRateLimited AuxAuthReason = "rate-limited"
	// AuxAuthReasonUnknown: a reject reason outside this set (an answer from
	// a newer operator), so the sidecar's label stays bounded.
	AuxAuthReasonUnknown AuxAuthReason = "unknown"
)
