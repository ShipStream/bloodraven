package controller

import (
	"maps"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
)

// specHashInputsRevision names the set of pod template inputs
// ComputeSpecHash covers. It is part of rendererIdentity, not of the hash:
// a change to the set moves the identity, so every Deployment an earlier
// set hashed reads as another renderer's (renderedByOther) and is checked
// by legacyPodTemplateDrift and paced, also when two builds share an image
// reference. Bump it with any change to what the hash covers.
const specHashInputsRevision = "315+imagePullSecrets"

// The names of the containers the operator renders into a site's pod.
const (
	mysqlContainerName       = "mysql"
	sidecarContainerName     = "sidecar"
	configInitContainerName  = "init"
	keyringInitContainerName = "keyring-init"
)

// encryptSystemTablespaceEnv is the sidecar variable rendered when
// encryptionAtRest.coverage.systemTablespace is on.
const encryptSystemTablespaceEnv = "BLOODRAVEN_KEYRING_ENCRYPT_SYSTEM_TABLESPACE"

// legacyTemplateIgnoredAnnotations are pod template annotations that are
// neither the operator's nor spec.podAnnotations: kubectl rollout restart
// writes this one, and it restarted the pods already.
var legacyTemplateIgnoredAnnotations = map[string]bool{
	"kubectl.kubernetes.io/restartedAt": true,
}

// legacyPodTemplateDrift compares live's pod template with the running
// render on the inputs writeOptionalPodTemplateInputs added to the hash
// (#315), and names the first that differs, or returns "".
//
// spec.imagePullSecrets is left out on purpose: no earlier release rendered
// it, so there is no older-renderer value to catch, and pull Secrets that
// were patched onto a Deployment by hand or by a mutating webhook must not
// roll a group that leaves the field unset.
//
// Those inputs enter the hash only off their default, so a group that sets
// one back to its default (or empty) hashes exactly as before #315. A
// Deployment an operator before #315 wrote may still carry the old value:
// that operator never rolled the change, and the hashes match. So whenever
// a Deployment another renderer wrote has the desired hash, its template
// is compared on these inputs before it is restamped or left alone; a
// difference is drift like a hash change. Once the running renderer has
// written or restamped it, the hash alone decides again.
//
// The comparison leaves out what the operator itself owns (its labels and
// annotations, by key and by its domain) and kubectl's restart stamp, so
// it does not see a difference the render would not remove.
func legacyPodTemplateDrift(fg *v1beta1.MysqlFailoverGroup, site v1beta1.SiteSpec, live *appsv1.Deployment) string {
	tpl := &live.Spec.Template
	operatorLabels := commonLabels(fg.Name, site.Name)
	labelKey := func(k string) bool {
		_, own := operatorLabels[k]
		return !own && !operatorDomainKey(k)
	}
	if !maps.Equal(filterKeys(tpl.Labels, labelKey), filterKeys(userPodLabels(fg, site.Name), labelKey)) {
		return "podLabels"
	}
	annotationKey := func(k string) bool {
		return !operatorDomainKey(k) && !legacyTemplateIgnoredAnnotations[k]
	}
	if !maps.Equal(filterKeys(tpl.Annotations, annotationKey), filterKeys(userPodAnnotations(fg), annotationKey)) {
		return "podAnnotations"
	}
	if want := fg.Spec.TerminationGracePeriodSeconds; want != nil {
		if got := tpl.Spec.TerminationGracePeriodSeconds; got == nil || *got != *want {
			return "terminationGracePeriodSeconds"
		}
	}
	if unexpectedContainer(tpl.Spec.Containers, fg.Spec.ExtraContainers, mysqlContainerName, sidecarContainerName) {
		return "extraContainers"
	}
	if unexpectedContainer(tpl.Spec.InitContainers, fg.Spec.ExtraInitContainers, configInitContainerName, keyringInitContainerName) {
		return "extraInitContainers"
	}
	var sidecar *corev1.Container
	for i := range tpl.Spec.Containers {
		if tpl.Spec.Containers[i].Name == sidecarContainerName {
			sidecar = &tpl.Spec.Containers[i]
		}
	}
	if sidecar == nil {
		return "sidecar"
	}
	env := make(map[string]string, len(sidecar.Env))
	for _, e := range sidecar.Env {
		env[e.Name] = e.Value
	}
	switch {
	case env["LEASE_TIMEOUT"] != sidecarLeaseTimeout(fg):
		return "sidecar.leaseTimeout"
	case env["PEER_CHECK_INTERVAL"] != sidecarPeerCheckInterval(fg):
		return "sidecar.peerCheckInterval"
	case env["BLOODRAVEN_ADDRESS"] != defaultOperatorEndpoint(fg):
		return "sidecar.operatorEndpoint"
	}
	if fg.Spec.EncryptionEnabled() {
		cov := fg.Spec.EffectiveEncryptionCoverage()
		want := cov.SystemTablespace != nil && *cov.SystemTablespace
		if _, got := env[encryptSystemTablespaceEnv]; got != want {
			return "encryptionAtRest.coverage.systemTablespace"
		}
	}
	return ""
}

// operatorDomainKey reports whether a label or annotation key is in the
// operator's own domain (role, healthy, spec-hash, storage-restart, and
// any an earlier release wrote).
func operatorDomainKey(k string) bool {
	return strings.HasPrefix(k, "bloodraven.shipstream.io/")
}

func filterKeys(m map[string]string, keep func(string) bool) map[string]string {
	out := make(map[string]string, len(m))
	for k, v := range m {
		if keep(k) {
			out[k] = v
		}
	}
	return out
}

// unexpectedContainer reports whether live holds a container that is
// neither one of the operator's (builtin) nor one of extras. Only that
// direction can hide behind a matching hash: extras that are set move it.
func unexpectedContainer(live, extras []corev1.Container, builtin ...string) bool {
	known := make(map[string]bool, len(builtin)+len(extras))
	for _, name := range builtin {
		known[name] = true
	}
	for _, c := range extras {
		known[c.Name] = true
	}
	for _, c := range live {
		if !known[c.Name] {
			return true
		}
	}
	return false
}
