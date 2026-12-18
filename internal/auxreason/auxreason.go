// Package auxreason is the catalog of reasons the operator gives for a
// sidecar's /active-site report: accepted (ok, or accepted from another
// address than its pod's IP) or why it was not accepted. The sidecar,
// which does not import api/v1beta1, spells its reject reasons with these
// constants, and the operator's verifier its metric labels;
// internal/apiregistry pins the
// catalog to api/v1beta1's AuxAuthReason constants
// (TestAuxReasonCatalogMatchesAPI).
package auxreason

// Reason is one value of the catalog.
type Reason string

// Accepted reports.
const (
	// OK: accepted, from an IP of the token's pod.
	OK Reason = "ok"
	// RemoteMismatch: accepted, from another address than its pod's IP
	// (SNAT, a mesh, a proxy). Observed, never rejected.
	RemoteMismatch Reason = "remote-mismatch"
)

// Rejected reports: the wire values of ActiveSiteAnswer.RejectReason.
const (
	// NoReport: the request carried no report.
	NoReport Reason = "no-report"
	// NoToken: no Authorization header.
	NoToken Reason = "no-token"
	// Malformed: not a bearer token of the expected shape.
	Malformed Reason = "malformed"
	// Invalid: the TokenReview did not authenticate the token.
	Invalid Reason = "invalid"
	// WrongAudience: the token is not for the bloodraven-aux audience.
	WrongAudience Reason = "wrong-audience"
	// PodMismatch: the token's pod is not the pod the report names, or not
	// a pod of the group.
	PodMismatch Reason = "pod-mismatch"
	// SiteMismatch: the token's pod is not of the site the report names.
	SiteMismatch Reason = "site-mismatch"
	// Unverifiable: the review failed or timed out, or the pod could not
	// be bound.
	Unverifiable Reason = "unverifiable"
	// RateLimited: no review budget left.
	RateLimited Reason = "rate-limited"
)

// Unknown is the label of a reject reason outside the catalog (an answer
// from a newer operator): metric labels stay bounded.
const Unknown Reason = "unknown"

// Rejected lists every reject reason on the wire.
var Rejected = []Reason{NoReport, NoToken, Malformed, Invalid, WrongAudience, PodMismatch, SiteMismatch, Unverifiable, RateLimited}

// All lists every value of the catalog.
var All = append([]Reason{OK, RemoteMismatch, Unknown}, Rejected...)

// Label is the catalog value of a reject reason, Unknown for any other
// string.
func Label(reason string) Reason {
	switch reason {
	case string(NoReport):
		return NoReport
	case string(NoToken):
		return NoToken
	case string(Malformed):
		return Malformed
	case string(Invalid):
		return Invalid
	case string(WrongAudience):
		return WrongAudience
	case string(PodMismatch):
		return PodMismatch
	case string(SiteMismatch):
		return SiteMismatch
	case string(Unverifiable):
		return Unverifiable
	case string(RateLimited):
		return RateLimited
	}
	return Unknown
}
