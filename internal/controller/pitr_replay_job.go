package controller

import (
	"fmt"
	"slices"
	"strconv"
	"strings"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"

	"github.com/shipstream/bloodraven/api/v1beta1"
)

const (
	pitrToolsVolumeName = "pitr-tools"
	pitrToolsMountPath  = "/pitr-tools"
	// pitrReplayPort is where the restore pod serves the replay to the
	// target. NetworkPolicies name it.
	pitrReplayPort = 3307

	minReplayRelayBudget = 256 * mebibyte
	maxReplayRelayBudget = 1024 * mebibyte
)

// offerParallelReplay lets the Job of an initFromBackup restore with
// pointInTime replay the binlogs through a replication channel of the target:
// restore.py runs `bloodraven pitr-replay`, which serves them from this pod
// and decides whether they qualify. No other restore gets it, because the
// target has to be a server that nothing else uses.
//
// The replay needs both images at once, and pitr-download hands its binary
// over in a volume of its own. The staging volume is for binlogs only.
func offerParallelReplay(fg *v1beta1.MysqlFailoverGroup, site string, job *batchv1.Job) error {
	pod := &job.Spec.Template.Spec
	download := slices.IndexFunc(pod.InitContainers, func(c corev1.Container) bool { return c.Name == restorePITRInitContainerName })
	main := slices.IndexFunc(pod.Containers, func(c corev1.Container) bool { return c.Name == backupJobContainerName })
	if download < 0 || main < 0 {
		return fmt.Errorf("internal error: a restore Job with pointInTime has no container %s or %s", restorePITRInitContainerName, backupJobContainerName)
	}
	c := &pod.Containers[main]
	if fg.Annotations[v1beta1.PITRReplayModeAnnotation] == v1beta1.PITRReplayModeSerial {
		c.Env = append(c.Env, corev1.EnvVar{Name: "BLOODRAVEN_PITR_REPLAY_MODE", Value: v1beta1.PITRReplayModeSerial})
		return nil
	}

	var serverIDs []string
	for i := range fg.Spec.Sites {
		id, err := fg.Spec.Sites[i].MySQLServerID()
		if err != nil {
			return err
		}
		serverIDs = append(serverIDs, strconv.FormatUint(uint64(id), 10))
	}

	pod.Volumes = append(pod.Volumes, corev1.Volume{
		Name:         pitrToolsVolumeName,
		VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}},
	})
	d := &pod.InitContainers[download]
	d.Env = append(d.Env, corev1.EnvVar{Name: "BLOODRAVEN_PITR_REPLAY_TOOL_DIR", Value: pitrToolsMountPath})
	d.VolumeMounts = append(d.VolumeMounts, corev1.VolumeMount{Name: pitrToolsVolumeName, MountPath: pitrToolsMountPath})

	c.VolumeMounts = append(c.VolumeMounts, corev1.VolumeMount{Name: pitrToolsVolumeName, MountPath: pitrToolsMountPath, ReadOnly: true})
	c.Ports = append(c.Ports, corev1.ContainerPort{Name: "pitr-replay", ContainerPort: pitrReplayPort, Protocol: corev1.ProtocolTCP})
	c.Env = append(c.Env,
		corev1.EnvVar{Name: "BLOODRAVEN_PITR_REPLAY_MODE", Value: "parallel"},
		corev1.EnvVar{Name: "BLOODRAVEN_PITR_REPLAY_TOOL", Value: pitrToolsMountPath + "/bloodraven"},
		corev1.EnvVar{Name: "POD_IP", ValueFrom: &corev1.EnvVarSource{FieldRef: &corev1.ObjectFieldSelector{FieldPath: "status.podIP"}}},
		corev1.EnvVar{Name: "BLOODRAVEN_PITR_REPLAY_PORT", Value: strconv.Itoa(pitrReplayPort)},
		corev1.EnvVar{Name: "BLOODRAVEN_PITR_RELAY_BUDGET", Value: strconv.FormatInt(replayRelayBudget(fg, site), 10)},
		corev1.EnvVar{Name: "BLOODRAVEN_PITR_AVOID_SERVER_IDS", Value: strings.Join(serverIDs, ",")},
	)
	if fg.Spec.TLS != nil {
		c.Env = append(c.Env,
			// The target reads this file, in its own container.
			corev1.EnvVar{Name: "BLOODRAVEN_PITR_REPLAY_SOURCE_CA", Value: mysqlTLSMountPath + "/ca.crt"},
			corev1.EnvVar{Name: "BLOODRAVEN_PITR_REPLAY_TLS_CERT", Value: mysqlTLSMountPath + "/tls.crt"},
			corev1.EnvVar{Name: "BLOODRAVEN_PITR_REPLAY_TLS_KEY", Value: mysqlTLSMountPath + "/tls.key"},
		)
	}
	return nil
}

// replayRelayBudget is how many bytes of relay log the replay may keep on the
// target's data volume. Its size is a guess when the volume is unknown, and
// then the smallest budget is right.
func replayRelayBudget(fg *v1beta1.MysqlFailoverGroup, site string) int64 {
	return min(max(restoreTargetVolume(fg, site)/20, minReplayRelayBudget), maxReplayRelayBudget)
}
