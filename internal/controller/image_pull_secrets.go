package controller

import (
	"context"
	"fmt"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/log"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
)

// imagePullSecretProblems returns, per pull Secret the group names in
// field, why the kubelet cannot pull with it: it is missing, or its type
// is not a registry credential. Secrets it cannot read are left out.
func (r *MysqlFailoverGroupReconciler) imagePullSecretProblems(ctx context.Context, fg *v1beta1.MysqlFailoverGroup, refs []corev1.LocalObjectReference) []string {
	var problems []string
	names := make([]string, 0, len(refs))
	for _, ref := range refs {
		names = append(names, ref.Name)
	}
	slices.Sort(names)
	for _, name := range slices.Compact(names) {
		if name == "" {
			continue
		}
		var secret corev1.Secret
		if err := r.Get(ctx, types.NamespacedName{Namespace: fg.Namespace, Name: name}, &secret); err != nil {
			if errors.IsNotFound(err) {
				problems = append(problems, fmt.Sprintf("%q not found", name))
			} else {
				log.FromContext(ctx).V(1).Info("could not read image pull secret", "secret", name, "error", err.Error())
			}
			continue
		}
		if secret.Type != corev1.SecretTypeDockerConfigJson && secret.Type != corev1.SecretTypeDockercfg {
			problems = append(problems, fmt.Sprintf("%q has type %q, not %s or %s", name, secret.Type, corev1.SecretTypeDockerConfigJson, corev1.SecretTypeDockercfg))
		}
	}
	return problems
}

// warnOnImagePullSecrets emits an ImagePullSecretInvalid Warning for each
// pull Secret list of the group that names a Secret the kubelet cannot
// pull with. It never blocks the render: an image already cached on a node
// starts without the Secret, so a typo would otherwise surface only when a
// pod lands on a node that has to pull.
func (r *MysqlFailoverGroupReconciler) warnOnImagePullSecrets(ctx context.Context, fg *v1beta1.MysqlFailoverGroup) {
	if r.Recorder == nil {
		return
	}
	lists := []struct {
		field string
		refs  []corev1.LocalObjectReference
	}{{"spec.imagePullSecrets", fg.Spec.ImagePullSecrets}}
	if fg.Spec.Backup != nil {
		lists = append(lists, struct {
			field string
			refs  []corev1.LocalObjectReference
		}{"spec.backup.imagePullSecrets", fg.Spec.Backup.ImagePullSecrets})
	}
	for _, l := range lists {
		if problems := r.imagePullSecretProblems(ctx, fg, l.refs); len(problems) > 0 {
			r.Recorder.Eventf(fg, corev1.EventTypeWarning, v1beta1.EventImagePullSecretInvalid,
				"%s: %s; pods that have to pull from a registry only that Secret grants wait in ImagePullBackOff",
				l.field, strings.Join(problems, "; "))
		}
	}
}
