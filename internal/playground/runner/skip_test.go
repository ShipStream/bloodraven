package runner

import (
	"encoding/xml"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestSkipReasonUnwraps(t *testing.T) {
	err := fmt.Errorf("precheck: %w", Skip("no %s profile", "object-store"))
	reason, ok := skipReason(err)
	if !ok || reason != "no object-store profile" {
		t.Fatalf("skipReason = %q, %v; want the wrapped reason", reason, ok)
	}
	if _, ok := skipReason(errors.New("boom")); ok {
		t.Fatal("a plain error must not read as a skip")
	}
	if _, ok := skipReason(nil); ok {
		t.Fatal("nil must not read as a skip")
	}
}

func TestWriteJUnitRecordsSkips(t *testing.T) {
	path := filepath.Join(t.TempDir(), "junit.xml")
	results := []Result{
		{ID: "01", Passed: true, Duration: time.Second},
		{ID: "81", Passed: true, Skipped: true, SkipReason: "GCS is not supported by this release", Duration: time.Millisecond},
	}
	if err := WriteJUnit(path, results); err != nil {
		t.Fatal(err)
	}
	body, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var got JUnitTestSuite
	if err := xml.Unmarshal(body, &got); err != nil {
		t.Fatal(err)
	}
	if got.Tests != 2 || got.Failures != 0 || got.Skipped != 1 {
		t.Fatalf("suite counts tests=%d failures=%d skipped=%d, want 2/0/1", got.Tests, got.Failures, got.Skipped)
	}
	if got.Cases[0].Skipped != nil {
		t.Fatal("a pass must not carry <skipped>")
	}
	if got.Cases[1].Skipped == nil || got.Cases[1].Skipped.Message != "GCS is not supported by this release" {
		t.Fatalf("skipped case = %+v, want the reason", got.Cases[1].Skipped)
	}
	if got.Cases[1].Failure != nil {
		t.Fatal("a skip must not carry <failure>")
	}
}
