package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/shipstream/bloodraven/internal/crdcompat"
	"github.com/shipstream/bloodraven/internal/ownerrefs"
)

func TestReportCRDCheck(t *testing.T) {
	older := crdcompat.Finding{Subject: "mysqlfailovergroups.shipstream.io", Detail: "the installed CustomResourceDefinition is older than this operator needs: status.rollout is missing"}
	newer := crdcompat.Finding{Subject: "mysqldatabases.shipstream.io", Detail: "the installed CustomResourceDefinition is newer than this operator: spec.futureField is not known to this build"}
	rule := crdcompat.Finding{Subject: "MysqlBackup orders/nightly", Detail: "the stored object breaks a validation rule of the installed schema: spec.profileName: Too long"}

	for _, tc := range []struct {
		name      string
		report    crdcompat.StartupReport
		mode      string
		wantErr   string
		wantNewer string
		wantLogs  []string
		noLogs    []string
	}{
		{name: "clean", report: crdcompat.StartupReport{Checked: map[string]int{"MysqlFailoverGroup": 2, "MysqlBackup": 5}}, mode: crdCheckEnforce,
			wantLogs: []string{msgCRDCheckPassed, "objects=7"}, noLogs: []string{"level=WARN", "level=ERROR"}},
		{name: "a newer CRD and a broken rule only warn", report: crdcompat.StartupReport{NewerCRDs: []crdcompat.Finding{newer}, RuleViolations: []crdcompat.Finding{rule}}, mode: crdCheckEnforce,
			wantNewer: newer.String(),
			wantLogs:  []string{msgCRDCheckNewerCRD, "spec.futureField", msgCRDCheckRuleViolation, "MysqlBackup orders/nightly", msgCRDCheckPassed},
			noLogs:    []string{"level=ERROR"}},
		{name: "an older CRD refuses", report: crdcompat.StartupReport{Refusals: []crdcompat.Finding{older}, NewerCRDs: []crdcompat.Finding{newer}}, mode: crdCheckEnforce,
			wantErr:  "1 problem(s) with the installed CRDs or the stored objects, the first: mysqlfailovergroups.shipstream.io: the installed CustomResourceDefinition is older",
			wantLogs: []string{"level=ERROR", msgCRDCheckRefused, "status.rollout is missing", crdCheckDocs}, noLogs: []string{msgCRDCheckPassed}},
		{name: "the break-glass starts anyway and says so", report: crdcompat.StartupReport{Refusals: []crdcompat.Finding{older}}, mode: crdCheckWarn,
			wantLogs: []string{"level=ERROR", msgCRDCheckRefused, msgCRDCheckOverridden}, noLogs: []string{msgCRDCheckPassed}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var logs bytes.Buffer
			newerCRDs, err := reportCRDCheck(tc.report, tc.mode, slog.New(slog.NewTextHandler(&logs, nil)))
			if (err == nil) != (tc.wantErr == "") || (err != nil && !strings.Contains(err.Error(), tc.wantErr)) {
				t.Fatalf("error = %v, want %q", err, tc.wantErr)
			}
			if newerCRDs != tc.wantNewer {
				t.Fatalf("newer CRDs = %q, want %q", newerCRDs, tc.wantNewer)
			}
			for _, want := range tc.wantLogs {
				if !strings.Contains(logs.String(), want) {
					t.Errorf("the log lacks %q:\n%s", want, logs.String())
				}
			}
			for _, not := range tc.noLogs {
				if strings.Contains(logs.String(), not) {
					t.Errorf("the log has %q:\n%s", not, logs.String())
				}
			}
		})
	}
}

func TestRunCRDCheckRejectsAnUnknownMode(t *testing.T) {
	if _, err := runCRDCheck(t.Context(), nil, "off", slog.New(slog.DiscardHandler)); err == nil || !strings.Contains(err.Error(), `want "enforce" or "warn"`) {
		t.Fatalf("mode off = %v, want it refused: there is no way to switch the check off silently", err)
	}
}

func TestCRDCheckErrorNamesAMissingPermission(t *testing.T) {
	forbidden := apierrors.NewForbidden(schema.GroupResource{Group: "apiextensions.k8s.io", Resource: "customresourcedefinitions"},
		"mysqlfailovergroups.shipstream.io", errors.New("RBAC: clusterrole lacks the rule"))
	wrapped := fmt.Errorf("read CustomResourceDefinition mysqlfailovergroups.shipstream.io: %w", forbidden)
	if !isForbidden(wrapped) {
		t.Fatal("a wrapped Forbidden is not recognised")
	}
	if msg := crdCheckError(wrapped).Error(); !strings.Contains(msg, "ClusterRole lacks a permission") || !strings.Contains(msg, "upgrade the RBAC with the operator") {
		t.Fatalf("message = %q, want it to say the role must be upgraded", msg)
	}
	other := crdCheckError(errors.New("connection refused"))
	if isForbidden(other) || strings.Contains(other.Error(), "ClusterRole") {
		t.Fatalf("an unreachable API server is reported as a permission problem: %v", other)
	}
}

func TestReportOwnerRefCheck(t *testing.T) {
	job := ownerrefs.Resource{Group: "batch", Version: "v1", Resource: "jobs", Kind: "Job"}
	stale := func(name string) ownerrefs.Dependent {
		return ownerrefs.Dependent{Resource: job, Namespace: "orders", Name: name, Stale: []int{0},
			Refs: []metav1.OwnerReference{{APIVersion: "shipstream.io/v1alpha1", Kind: "MysqlBackup", Name: name, UID: "u"}}}
	}
	var many []ownerrefs.Dependent
	for i := 0; i < 7; i++ {
		many = append(many, stale(fmt.Sprintf("job-%d", i)))
	}
	for _, tc := range []struct {
		name     string
		scan     ownerrefs.Scan
		err      error
		wantLogs []string
		noLogs   []string
	}{
		{name: "clean", scan: ownerrefs.Scan{Checked: map[string]int{"Job": 3, "Secret": 2}},
			wantLogs: []string{"level=INFO", `msg="` + msgCRDCheckOwnerRefsOK + `"`, "checked=5"}, noLogs: []string{"level=WARN"}},
		{name: "stale dependents warn with a few examples", scan: ownerrefs.Scan{Stale: many},
			wantLogs: []string{"level=WARN", msgCRDCheckOwnerRefs, "dependents=7", `byKind="Job=7"`, "Job orders/job-4", crdCheckOwnerRefDocs},
			noLogs:   []string{"job-5", "level=ERROR"}},
		{name: "stale dependents from a complete scan", scan: ownerrefs.Scan{Stale: many[:1]},
			wantLogs: []string{`msg="` + msgCRDCheckOwnerRefs + `"`, "partial=false"}, noLogs: []string{msgCRDCheckOwnerRefsSkip}},
		{name: "a kind that cannot be listed", scan: ownerrefs.Scan{Unchecked: map[string]error{"Lease": errors.New("forbidden")}},
			wantLogs: []string{msgCRDCheckOwnerRefsSkip, "kind=Lease", "forbidden"}, noLogs: []string{`msg="` + msgCRDCheckOwnerRefs + `"`}},
		{name: "a scan that failed", err: errors.New("context deadline exceeded"),
			wantLogs: []string{msgCRDCheckOwnerRefsSkip, "deadline"}, noLogs: []string{`msg="` + msgCRDCheckOwnerRefs + `"`}},
		// A scan cut short still names what it found before.
		{name: "a scan that failed after finding stale dependents", scan: ownerrefs.Scan{Stale: many[:2],
			Unchecked: map[string]error{"Secret": context.DeadlineExceeded}}, err: context.DeadlineExceeded,
			wantLogs: []string{msgCRDCheckOwnerRefsSkip, "deadline", `msg="` + msgCRDCheckOwnerRefs + `"`, "dependents=2", "partial=true"},
			noLogs:   []string{"kind=Secret"}},
		{name: "stale dependents beside a kind that cannot be listed", scan: ownerrefs.Scan{Stale: many[:1],
			Unchecked: map[string]error{"Lease": errors.New("forbidden")}},
			wantLogs: []string{"kind=Lease", `msg="` + msgCRDCheckOwnerRefs + `"`, "partial=true"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var logs bytes.Buffer
			reportOwnerRefCheck(tc.scan, tc.err, slog.New(slog.NewTextHandler(&logs, nil)))
			for _, want := range tc.wantLogs {
				if !strings.Contains(logs.String(), want) {
					t.Errorf("the log lacks %q:\n%s", want, logs.String())
				}
			}
			for _, not := range tc.noLogs {
				if strings.Contains(logs.String(), not) {
					t.Errorf("the log has %q:\n%s", not, logs.String())
				}
			}
		})
	}
}
