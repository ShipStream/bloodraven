package controller

import (
	"context"
	"errors"
	"maps"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/client"
)

// errStatusFenceUnmoved is returned when a status-fence patch returns a nil
// error without advancing the object's resourceVersion. The API server skips
// a no-op patch without bumping resourceVersion, so a nil error alone does
// not prove that a pending status write conditioned on the read version can
// no longer commit.
var errStatusFenceUnmoved = errors.New("status fence did not move the object's resourceVersion")

// fenceStatusWrites advances base's resourceVersion with a metadata merge
// patch conditioned on base's resourceVersion (MergeFromWithOptimisticLock).
// Once it returns nil, any status write conditioned on base's or an older
// resourceVersion — such as an ambiguous write whose response was lost — can
// no longer commit.
//
// If edit is non-nil, it is applied to a copy of base's annotations. When
// edit is nil or makes no net change to the annotations, fenceAnnotation is
// bumped via nextStatusFenceValue so the patch always changes at least one
// byte and the API server cannot skip it as a no-op.
//
// A nil error from Patch is accepted as proof only when the returned object's
// resourceVersion is non-empty and strictly different from base's; otherwise
// errStatusFenceUnmoved is returned. base is never modified.
func fenceStatusWrites(
	ctx context.Context,
	writer client.Writer,
	base client.Object,
	fenceAnnotation string,
	now time.Time,
	edit func(annotations map[string]string),
) error {
	baseRV := base.GetResourceVersion()
	if baseRV == "" {
		return errors.New("status fence requires a non-empty base resourceVersion")
	}
	fenced := base.DeepCopyObject().(client.Object)
	annotations := fenced.GetAnnotations()
	if annotations == nil {
		annotations = map[string]string{}
	}
	if edit != nil {
		edit(annotations)
	}
	if maps.Equal(base.GetAnnotations(), annotations) {
		annotations[fenceAnnotation] = nextStatusFenceValue(annotations[fenceAnnotation], now)
	}
	fenced.SetAnnotations(annotations)
	patch := client.MergeFromWithOptions(base.DeepCopyObject().(client.Object), client.MergeFromWithOptimisticLock{})
	if err := writer.Patch(ctx, fenced, patch); err != nil {
		return err
	}
	if fenced.GetResourceVersion() == "" || fenced.GetResourceVersion() == baseRV {
		return errStatusFenceUnmoved
	}
	return nil
}

// nextStatusFenceValue is the fence value for now, moved past prev by a
// nanosecond when the clock has not advanced past it (a coarse clock, two
// fences in one tick), so the fence always changes the annotation.
func nextStatusFenceValue(prev string, now time.Time) string {
	v := FormatStatusFenceValue(now)
	if t, err := time.Parse(statusFenceLayout, prev); err == nil && !now.After(t) {
		v = FormatStatusFenceValue(t.Add(time.Nanosecond))
	}
	return v
}
