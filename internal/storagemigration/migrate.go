// Package storagemigration is `kubectl bloodraven migrate-storage` (C-7 and
// C-5b of proposals/20-api-v1beta1.md, requirements U-10 to U-13): after the
// CRDs of a release that changes the storage version were applied, it
// rewrites every Bloodraven object at the new storage version and then
// trims the old version out of each CRD's status.storedVersions. Only then
// can a later release remove the old version from the CRDs.
//
// Order of work, and what each step guarantees:
//
//  1. Permissions. The caller's permissions are checked with
//     SelfSubjectAccessReviews before anything is read in bulk or written.
//  2. CRDs. Every CRD must be installed and store at the version this
//     command migrates to.
//  3. Objects. Every object of the five kinds is validated against the
//     installed schema as a create would be (internal/crdcompat). An object
//     that does not conform is listed and nothing is written: rewriting it
//     would persist what the API server pruned from it.
//  4. Rewrite. Each object is written back unchanged, with an empty merge
//     patch that the API server applies to the object it holds and encodes
//     at the storage version. Because the patch carries no
//     resourceVersion, a concurrent writer (the operator writes status all
//     the time) cannot make it fail; the server retries it on the fresh
//     object. Objects are never deleted or recreated.
//  5. Trim. status.storedVersions of a CRD is set to the storage version
//     only after every object of its kind was rewritten. From the moment
//     the CRDs were applied the API server writes that version only, so an
//     object created or changed while this command runs needs no rewrite.
//  6. Owner references. Objects the operator created before the upgrade
//     (Deployments, PVCs, Jobs, Secrets, MysqlBackups of a group, ...) name
//     their owner through the old version. Their apiVersion is rewritten
//     to the storage version (internal/ownerrefs), because the garbage
//     collector cannot resolve an owner through a version the CRDs no
//     longer serve. The operator does the same for each owner it
//     reconciles; this step covers every namespace at once. It runs even
//     when every object is already stored at the storage version, and it
//     has its own permissions (OwnerReferencePermissions, a separate
//     example ClusterRole): an account without them gets steps 1 to 5 and
//     a report that step 6 was skipped. Its failures never hold back steps
//     4 and 5, which do not depend on it.
//
// The command can be run again at any time: a kind that is already
// migrated is skipped.
package storagemigration

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sort"
	"strings"
	"text/tabwriter"
	"time"

	authorizationv1 "k8s.io/api/authorization/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/metadata"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/shipstream/bloodraven/internal/crdcompat"
	"github.com/shipstream/bloodraven/internal/ownerrefs"
)

// DocsURL is where a refusal sends the reader.
const DocsURL = "https://bloodraven.dev/docs/configuration/crd-versioning#storage-version-migration"

// Options configures Run.
type Options struct {
	// Client reads and writes CustomResourceDefinitions and creates
	// SelfSubjectAccessReviews. Its scheme needs apiextensions/v1 and
	// authorization/v1.
	Client client.Client
	// Dynamic reads and rewrites the objects. The typed client is not
	// used: it cannot decode an object that does not fit the schema.
	Dynamic dynamic.Interface
	// Metadata reads and rewrites the owner references of the objects the
	// operator owns (step 6). Only their metadata is read.
	Metadata metadata.Interface
	// DryRun makes every check and reports what would be done, and writes
	// nothing.
	DryRun bool
	// Out receives the report.
	Out io.Writer

	// conflictRetries and conflictBackoff bound the retries of one
	// object's rewrite (tests shorten the backoff).
	conflictRetries int
	conflictBackoff time.Duration
}

// Permission is one permission migrate-storage needs.
type Permission struct {
	Group, Resource, Subresource, Name, Verb string
	// Write is true for the permissions a dry run does not use.
	Write bool
}

func (p Permission) String() string {
	resource := p.Resource
	if p.Subresource != "" {
		resource += "/" + p.Subresource
	}
	group := p.Group
	if group == "" {
		group = "the core group"
	}
	out := fmt.Sprintf("%s %s in %s", p.Verb, resource, group)
	if p.Name != "" {
		out += " (" + p.Name + ")"
	}
	return out
}

// RequiredPermissions lists what the caller needs, in the order it is
// checked. The example ClusterRole bloodraven-storage-migrator
// (examples/storage-migrator-clusterrole.yaml) grants exactly this.
func RequiredPermissions() []Permission {
	var out []Permission
	for _, r := range crdcompat.Resources {
		for _, verb := range []string{"get", "list", "patch"} {
			out = append(out, Permission{Group: crdcompat.Group, Resource: r.Plural, Verb: verb, Write: verb == "patch"})
		}
	}
	for _, r := range crdcompat.Resources {
		out = append(out,
			Permission{Group: apiextensionsv1.GroupName, Resource: "customresourcedefinitions", Name: r.CRDName(), Verb: "get"},
			Permission{Group: apiextensionsv1.GroupName, Resource: "customresourcedefinitions", Subresource: "status", Name: r.CRDName(), Verb: "update", Write: true},
		)
	}
	return out
}

// OwnerReferencePermissions lists what step 6 needs besides
// RequiredPermissions: list and patch on the kinds the operator owns,
// except the Bloodraven kinds that RequiredPermissions covers. The example
// ClusterRole bloodraven-owner-reference-migrator
// (examples/owner-reference-migrator-clusterrole.yaml) grants exactly this.
// served, when not nil, drops the optional kinds the cluster does not
// serve.
func OwnerReferencePermissions(served func(ownerrefs.Resource) bool) []Permission {
	var out []Permission
	for _, r := range ownerrefs.Dependents {
		if r.Group == crdcompat.Group || (served != nil && !served(r)) {
			continue
		}
		out = append(out,
			Permission{Group: r.Group, Resource: r.Resource, Verb: "list"},
			Permission{Group: r.Group, Resource: r.Resource, Verb: "patch", Write: true},
		)
	}
	return out
}

// OwnerReferenceDocsURL is where the report of step 6 sends the reader.
const OwnerReferenceDocsURL = "https://bloodraven.dev/docs/configuration/crd-versioning#owner-references"

// Refusal is an error that says the migration was not started, or not
// finished, for a reason the report already spelled out.
type Refusal struct{ Reason string }

func (r *Refusal) Error() string { return r.Reason }

func refuse(format string, args ...any) error {
	return &Refusal{Reason: fmt.Sprintf(format, args...)}
}

// Run migrates the stored objects of the five kinds to the storage
// version. See the package comment for the steps.
func Run(ctx context.Context, o Options) error {
	if o.conflictRetries == 0 {
		o.conflictRetries = 8
	}
	if o.conflictBackoff == 0 {
		o.conflictBackoff = 250 * time.Millisecond
	}
	target := crdcompat.StorageVersion
	say := func(format string, args ...any) { fmt.Fprintf(o.Out, format+"\n", args...) }

	// 1. Permissions.
	missing, err := missingPermissions(ctx, o.Client, RequiredPermissions(), o.DryRun)
	if err != nil {
		return err
	}
	if len(missing) > 0 {
		say("Missing permissions:")
		for _, p := range missing {
			say("  %s", p)
		}
		say("")
		say("Nothing was changed. Bind the bloodraven-storage-migrator ClusterRole to the account that runs this command: %s", DocsURL)
		return refuse("%d permission(s) missing", len(missing))
	}

	// 2. CRDs.
	get := func(ctx context.Context, name string) (*apiextensionsv1.CustomResourceDefinition, error) {
		crd := &apiextensionsv1.CustomResourceDefinition{}
		return crd, o.Client.Get(ctx, client.ObjectKey{Name: name}, crd)
	}
	installed, err := crdcompat.InstalledCRDs(ctx, get)
	if err != nil {
		return err
	}
	var crdProblems []string
	pending := map[string]bool{} // CRD names whose storedVersions still list another version
	say("CustomResourceDefinitions:")
	tw := tabwriter.NewWriter(o.Out, 0, 4, 2, ' ', 0)
	for _, r := range crdcompat.Resources {
		name := r.CRDName()
		crd := installed[name]
		if crd == nil {
			crdProblems = append(crdProblems, name+" is not installed")
			fmt.Fprintf(tw, "  %s\tnot installed\t\n", name)
			continue
		}
		stored := crdcompat.StoredAs(crd)
		fmt.Fprintf(tw, "  %s\tstorage version %s\tstoredVersions %s\n", name, stored, strings.Join(crd.Status.StoredVersions, ","))
		if v := crdcompat.Version(crd, target); v == nil || !v.Served || stored != target {
			crdProblems = append(crdProblems, fmt.Sprintf("%s stores objects as %s, and this command migrates to %s", name, stored, target))
			continue
		}
		if len(crd.Status.StoredVersions) != 1 || crd.Status.StoredVersions[0] != target {
			pending[name] = true
		}
	}
	_ = tw.Flush()
	say("")
	if len(crdProblems) > 0 {
		for _, p := range crdProblems {
			say("  %s", p)
		}
		say("")
		say("Nothing was changed. Apply the CRDs of the release you are upgrading to first, and use the kubectl-bloodraven of that release: %s", DocsURL)
		return refuse("%d CustomResourceDefinition(s) are not ready for the migration", len(crdProblems))
	}
	if len(pending) == 0 {
		say("Every Bloodraven object is already stored as %s/%s.", crdcompat.Group, target)
		say("")
		return ownerReferences(ctx, o, true, false)
	}

	// 3. Objects, before any write.
	list := crdcompat.DynamicLister(o.Dynamic)
	check, err := crdcompat.CheckObjects(ctx, list, installed)
	if err != nil {
		return err
	}
	total := 0
	for _, n := range check.Checked {
		total += n
	}
	if len(check.Problems) > 0 {
		say("%d of %d object(s) do not conform to the installed schema:", len(check.Problems), total)
		for _, p := range check.Problems {
			say("  %s", p)
		}
		say("")
		say("Nothing was changed. An object that does not fit the schema was stored by a release whose schema differs. Rewriting it would make permanent what the API server now drops from it. See the migration table for what each field became: %s", DocsURL)
		return refuse("%d object(s) do not conform to the installed schema", len(check.Problems))
	}
	say("%d object(s) checked against the installed schema: all conform.", total)
	say("")

	if o.DryRun {
		say("Dry run: would rewrite the objects of %s and set their storedVersions to %s.", strings.Join(sortedKeys(pending), ", "), target)
		say("")
		return ownerReferences(ctx, o, false, false)
	}

	// 4. Rewrite.
	say("Rewriting objects as %s/%s:", crdcompat.Group, target)
	var failures []string
	trimmable := map[string]bool{}
	tw = tabwriter.NewWriter(o.Out, 0, 4, 2, ' ', 0)
	for _, r := range crdcompat.Resources {
		if !pending[r.CRDName()] {
			fmt.Fprintf(tw, "  %s\talready migrated\t\n", r.Kind)
			continue
		}
		rewritten, failed, err := rewriteAll(ctx, o, list, r)
		if err != nil {
			_ = tw.Flush()
			return err
		}
		fmt.Fprintf(tw, "  %s\t%d written back\t%d failed\n", r.Kind, rewritten, len(failed))
		failures = append(failures, failed...)
		if len(failed) == 0 {
			trimmable[r.CRDName()] = true
		}
	}
	_ = tw.Flush()
	say("")

	// 5. Trim, per kind, only where every object was rewritten.
	say("Setting status.storedVersions:")
	tw = tabwriter.NewWriter(o.Out, 0, 4, 2, ' ', 0)
	for _, r := range crdcompat.Resources {
		name := r.CRDName()
		if !trimmable[name] {
			continue
		}
		if err := trimStoredVersions(ctx, o, name, target); err != nil {
			failures = append(failures, fmt.Sprintf("%s: %v", name, err))
			fmt.Fprintf(tw, "  %s\tnot changed: %v\n", name, err)
			continue
		}
		fmt.Fprintf(tw, "  %s\t[%s]\n", name, target)
	}
	_ = tw.Flush()
	say("")
	// The storage outcome is reported before step 6 starts, so an
	// interrupt or a failure of step 6 cannot hide it.
	if len(failures) > 0 {
		say("Storage migration not finished:")
		for _, f := range failures {
			say("  %s", f)
		}
		say("")
		say("The objects that were rewritten stay rewritten, and status.storedVersions was left alone for every kind with a failure. Run the command again.")
		say("")
	}
	ownerErr := ownerReferences(ctx, o, false, len(failures) > 0)
	if len(failures) > 0 {
		return refuse("%d object(s) or CustomResourceDefinition(s) were not migrated", len(failures))
	}
	return ownerErr
}

// ownerReferences is step 6: it rewrites the owner references that name a
// Bloodraven object through the deprecated version, and ends the report.
// migrated says that every object was already stored at the storage
// version, so this run changed nothing else; storageFailed that steps 4 or
// 5 did not finish, which Run reported and refuses for. It returns a Refusal when a
// kind could not be checked or a reference could not be rewritten, also in
// a dry run, whose checks were then incomplete.
func ownerReferences(ctx context.Context, o Options, migrated, storageFailed bool) error {
	target := crdcompat.StorageVersion
	say := func(format string, args ...any) { fmt.Fprintf(o.Out, format+"\n", args...) }
	// storageDone ends the report of a run whose storage migration
	// finished in this run.
	storageDone := func() {
		if !migrated && !storageFailed && !o.DryRun {
			say("Done. Every Bloodraven object is stored as %s/%s.", crdcompat.Group, target)
		}
	}

	served := func(r ownerrefs.Resource) bool { return !r.Optional || o.serves(r) }
	missing, err := missingPermissions(ctx, o.Client, OwnerReferencePermissions(served), o.DryRun)
	if err != nil {
		return err
	}
	if len(missing) > 0 {
		say("Owner references to Bloodraven objects: not checked. The account lacks:")
		for _, p := range missing {
			say("  %s", p)
		}
		say("")
		say("The operator rewrites them for each owner it reconciles. To check and rewrite them here, also bind the bloodraven-owner-reference-migrator ClusterRole to the account: %s", OwnerReferenceDocsURL)
		say("")
		storageDone()
		switch {
		case o.DryRun:
			say("Dry run: nothing was changed.")
		case migrated:
			say("Nothing to do for the storage migration.")
		}
		return nil
	}

	scan, err := ownerrefs.Find(ctx, o.Metadata, "")
	if err != nil {
		return err
	}
	say("Owner references to Bloodraven objects:")
	tw := tabwriter.NewWriter(o.Out, 0, 4, 2, ' ', 0)
	stale := map[string][]ownerrefs.Dependent{}
	for _, d := range scan.Stale {
		stale[d.Resource.Kind] = append(stale[d.Resource.Kind], d)
	}
	notServed := map[string]bool{}
	for _, k := range scan.NotServed {
		notServed[k] = true
	}
	var failures []string
	rewrittenAny := false
	for _, r := range ownerrefs.Dependents {
		deps := stale[r.Kind]
		switch err, unchecked := scan.Unchecked[r.Kind]; {
		case unchecked:
			failures = append(failures, fmt.Sprintf("%s: could not be listed: %v", r.Kind, err))
			fmt.Fprintf(tw, "  %s\tnot checked\t%d found before the failure\n", r.Kind, len(deps))
			if o.DryRun || len(deps) == 0 {
				continue
			}
		case notServed[r.Kind]:
			fmt.Fprintf(tw, "  %s\tnot served by this cluster\t\n", r.Kind)
			continue
		case len(deps) == 0:
			fmt.Fprintf(tw, "  %s\t%d checked\tall name %s\n", r.Kind, scan.Checked[r.Kind], ownerrefs.Target)
			continue
		case o.DryRun:
			fmt.Fprintf(tw, "  %s\t%d checked\t%d would be rewritten\n", r.Kind, scan.Checked[r.Kind], len(deps))
			continue
		}
		rewritten := 0
		for _, d := range deps {
			if err := rewriteOwnerReferences(ctx, o, d); err != nil {
				if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
					_ = tw.Flush()
					return err
				}
				msg := fmt.Sprintf("%s: %v", d, err)
				if apierrors.IsForbidden(err) {
					msg += " (on a cluster with the OwnerReferencesPermissionEnforcement admission plugin, changing an owner reference also needs delete on the object)"
				}
				failures = append(failures, msg)
				continue
			}
			rewritten++
		}
		rewrittenAny = rewrittenAny || rewritten > 0
		if _, unchecked := scan.Unchecked[r.Kind]; !unchecked {
			fmt.Fprintf(tw, "  %s\t%d checked\t%d rewritten to %s\t%d failed\n", r.Kind, scan.Checked[r.Kind], rewritten, ownerrefs.Target, len(deps)-rewritten)
		}
	}
	_ = tw.Flush()
	say("")

	if o.DryRun {
		for _, d := range scan.Stale {
			say("  would rewrite: %s", d)
		}
		if len(scan.Stale) > 0 {
			say("")
		}
		if len(failures) > 0 {
			say("Not checked:")
			for _, f := range failures {
				say("  %s", f)
			}
			say("")
			say("Dry run: nothing was changed, and the checks above are incomplete.")
			return refuse("%d kind(s) of owner reference could not be checked", len(failures))
		}
		say("Dry run: nothing was changed.")
		return nil
	}
	if len(failures) > 0 {
		say("Owner references not finished:")
		for _, f := range failures {
			say("  %s", f)
		}
		say("")
		say("A reference that was not rewritten keeps %s; the references that were rewritten stay rewritten. Run the command again.", ownerrefs.Old)
		say("")
		storageDone()
		return refuse("%d owner reference(s) or kind(s) were not checked or rewritten", len(failures))
	}
	if migrated && !rewrittenAny {
		say("Every owner reference to a Bloodraven object, on the kinds the operator creates, already names %s. Nothing to do.", ownerrefs.Target)
		return nil
	}
	say("Every owner reference to a Bloodraven object, on the kinds the operator creates, names %s.", ownerrefs.Target)
	storageDone()
	return nil
}

// serves reports whether the cluster serves r. Only a definite answer that
// it does not (no match in discovery) counts: a discovery error keeps r.
func (o Options) serves(r ownerrefs.Resource) bool {
	if o.Client == nil {
		return true
	}
	gvk := r.GVK()
	_, err := o.Client.RESTMapper().RESTMapping(gvk.GroupKind(), gvk.Version)
	return !meta.IsNoMatchError(err)
}

// rewriteOwnerReferences rewrites the stale references of d. When the patch
// fails it reads the object again (a list by name, so it needs only the
// list permission the scan uses): a dependent that is gone or no longer
// stale is done, references that moved are patched as they are now, and
// unchanged references are patched again after a backoff when the failure
// may heal (ownerrefs.Retryable). A refusal is returned at once.
func rewriteOwnerReferences(ctx context.Context, o Options, d ownerrefs.Dependent) error {
	for attempt := 0; ; attempt++ {
		err := ownerrefs.Rewrite(ctx, o.Metadata, d)
		if err == nil || attempt >= o.conflictRetries || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return err
		}
		fresh, gerr := o.Metadata.Resource(d.Resource.GVR()).Namespace(d.Namespace).List(ctx,
			metav1.ListOptions{FieldSelector: "metadata.name=" + d.Name})
		if gerr != nil {
			if !ownerrefs.Retryable(gerr) {
				return err
			}
		} else {
			var current *metav1.PartialObjectMetadata
			for i := range fresh.Items {
				if fresh.Items[i].Name == d.Name {
					current = &fresh.Items[i]
				}
			}
			if current == nil {
				return nil
			}
			refs := current.GetOwnerReferences()
			stale := ownerrefs.Stale(refs, "")
			if len(stale) == 0 {
				return nil
			}
			if equalRefs(refs, d.Refs) && !ownerrefs.Retryable(err) {
				// The references did not move: the API server refused
				// the patch for a reason a retry does not change.
				return err
			}
			d.Refs, d.Stale = refs, stale
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(o.conflictBackoff << min(attempt, 4)):
		}
	}
}

func equalRefs(a, b []metav1.OwnerReference) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].UID != b[i].UID || a[i].APIVersion != b[i].APIVersion {
			return false
		}
	}
	return true
}

func sortedKeys(m map[string]bool) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// missingPermissions returns the permissions of perms the caller lacks. A
// dry run needs the read permissions only.
func missingPermissions(ctx context.Context, c client.Client, perms []Permission, dryRun bool) ([]Permission, error) {
	var missing []Permission
	for _, p := range perms {
		if dryRun && p.Write {
			continue
		}
		review := &authorizationv1.SelfSubjectAccessReview{Spec: authorizationv1.SelfSubjectAccessReviewSpec{
			ResourceAttributes: &authorizationv1.ResourceAttributes{
				Group: p.Group, Resource: p.Resource, Subresource: p.Subresource, Name: p.Name, Verb: p.Verb,
			},
		}}
		if err := c.Create(ctx, review); err != nil {
			return nil, fmt.Errorf("check permission %q: %w", p, err)
		}
		if !review.Status.Allowed {
			missing = append(missing, p)
		}
	}
	return missing, nil
}

// rewriteAll writes every object of r back unchanged. It returns how many
// were written and one line per object that could not be.
//
// The write is an empty merge patch without a resourceVersion: the API
// server applies it to the object it holds at that moment and encodes the
// result at the storage version, so the object is stored again exactly as
// it is, status included. A read-modify-write (Get, then Update with the
// read resourceVersion) loses to a writer that updates the object more
// often than one round trip, and the operator's status writes can; the
// server retries a patch against the fresh object itself. An object that
// is already stored at the storage version encodes to the same bytes, and
// the API server then writes nothing.
func rewriteAll(ctx context.Context, o Options, list crdcompat.Lister, r crdcompat.Resource) (rewritten int, failed []string, err error) {
	res := o.Dynamic.Resource(r.GVR(crdcompat.StorageVersion))
	err = crdcompat.EachObject(ctx, list, r, func(obj *unstructured.Unstructured) error {
		ns, name := obj.GetNamespace(), obj.GetName()
		for attempt := 0; ; attempt++ {
			_, werr := res.Namespace(ns).Patch(ctx, name, types.MergePatchType, []byte("{}"), metav1.PatchOptions{})
			switch {
			case werr == nil:
				rewritten++
				return nil
			case apierrors.IsNotFound(werr):
				// Deleted since it was listed: nothing is stored.
				return nil
			case apierrors.IsConflict(werr) && attempt < o.conflictRetries:
				// The API server gave up its own retries against another
				// writer (the operator's status writes). That write was
				// already encoded at the storage version, but only a write
				// of our own proves it: retry.
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-time.After(o.conflictBackoff):
				}
			case apierrors.IsConflict(werr):
				failed = append(failed, fmt.Sprintf("%s %s/%s: still changing after %d attempts (another writer keeps updating it); this is not a schema problem, run the command again",
					r.Kind, ns, name, attempt+1))
				return nil
			case errors.Is(werr, context.Canceled), errors.Is(werr, context.DeadlineExceeded):
				return werr
			default:
				failed = append(failed, fmt.Sprintf("%s %s/%s: the API server refused the write: %v", r.Kind, ns, name, werr))
				return nil
			}
		}
	})
	return rewritten, failed, err
}

// trimStoredVersions sets the CRD's status.storedVersions to target. It
// re-reads the CRD first: the storage version must still be target, or
// objects written since would be stored at a version the list no longer
// names.
func trimStoredVersions(ctx context.Context, o Options, name, target string) error {
	for attempt := 0; ; attempt++ {
		crd := &apiextensionsv1.CustomResourceDefinition{}
		if err := o.Client.Get(ctx, client.ObjectKey{Name: name}, crd); err != nil {
			return err
		}
		if stored := crdcompat.StoredAs(crd); stored != target {
			return fmt.Errorf("its storage version changed to %s while the objects were rewritten", stored)
		}
		if len(crd.Status.StoredVersions) == 1 && crd.Status.StoredVersions[0] == target {
			return nil
		}
		crd.Status.StoredVersions = []string{target}
		err := o.Client.Status().Update(ctx, crd)
		if err == nil {
			return nil
		}
		if !apierrors.IsConflict(err) || attempt >= o.conflictRetries {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(o.conflictBackoff):
		}
	}
}
