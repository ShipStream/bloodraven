package auxauth

import (
	corev1 "k8s.io/api/core/v1"

	"github.com/shipstream/bloodraven/internal/sidecar"
)

// SidecarContainerName is the name of the sidecar container in a group's
// pods.
const SidecarContainerName = "sidecar"

// SidecarMountsAuxToken reports whether a pod spec's sidecar container
// mounts the projected aux token (sidecar.AuxTokenVolumeName, audience
// sidecar.AuxAudience) at sidecar.AuxTokenMountPath. Only the sidecar
// container counts: an extra container may project tokens of its own. A
// pod without it runs a template from before authenticated reports.
func SidecarMountsAuxToken(spec *corev1.PodSpec) bool {
	projected := false
	for _, v := range spec.Volumes {
		if v.Name != sidecar.AuxTokenVolumeName || v.Projected == nil {
			continue
		}
		for _, src := range v.Projected.Sources {
			if src.ServiceAccountToken != nil && src.ServiceAccountToken.Audience == sidecar.AuxAudience {
				projected = true
			}
		}
	}
	if !projected {
		return false
	}
	for _, c := range spec.Containers {
		if c.Name != SidecarContainerName {
			continue
		}
		for _, m := range c.VolumeMounts {
			if m.Name == sidecar.AuxTokenVolumeName && m.MountPath == sidecar.AuxTokenMountPath {
				return true
			}
		}
	}
	return false
}

// podHasIP reports whether ip is one of pod's IPs.
func podHasIP(pod *corev1.Pod, ip string) bool {
	if ip == "" {
		return false
	}
	if pod.Status.PodIP == ip {
		return true
	}
	for _, p := range pod.Status.PodIPs {
		if p.IP == ip {
			return true
		}
	}
	return false
}
