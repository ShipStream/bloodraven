package component

import (
	"strings"
	"testing"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/controller"
	"github.com/shipstream/bloodraven/internal/testing/fakemysql"
)

// Issue #398: a tenant password with a backslash on servers whose global
// sql_mode includes NO_BACKSLASH_ESCAPES. The reconciler's sessions are
// pinned (controller.AdminSessionInitStatements, which the production
// dialer sends as a DSN parameter), so the Secret's password is what MySQL
// stores; a tenant an older operator stored with doubled backslashes is
// drift at the next verification, which the full path repairs.

const sqlModeTenantPass = `a\b'c`

// newNoBackslashEscapesHarness is the two-site verification harness with
// NO_BACKSLASH_ESCAPES in both servers' global sql_mode and the owner
// password sqlModeTenantPass. pinned selects the production session init;
// without it the reconciler's sessions are the unpinned ones of operators
// before #398.
func newNoBackslashEscapesHarness(t *testing.T) *mdbVerifyHarness {
	t.Helper()
	owner := mdbOwnerSecret()
	owner.Data["password"] = []byte(sqlModeTenantPass)
	h := newMdbVerifyHarness(t, withUID(mdbCR()), mdbGroup("dc1"), mdbOperatorSecret(), owner)
	for _, s := range h.servers {
		s.Mu.Lock()
		s.GlobalSQLMode = "STRICT_TRANS_TABLES,NO_BACKSLASH_ESCAPES"
		s.Mu.Unlock()
	}
	h.pin(true)
	return h
}

func (h *mdbVerifyHarness) pin(pinned bool) {
	if pinned {
		h.r.OpenDB = h.cluster.Dialer(controller.AdminSessionInitStatements()...)
	} else {
		h.r.OpenDB = h.cluster.Dialer()
	}
}

func sqlModeTenant(password string) fakemysql.Tenant {
	t := ownerTenant()
	t.Owner.Password = password
	return t
}

func (h *mdbVerifyHarness) noPasswordUnverifiableEvent() {
	h.t.Helper()
	h.sawEvent("") // drain
	for _, e := range h.seenEvents {
		if strings.Contains(e, "TenantPasswordUnverifiable") {
			h.t.Fatalf("the removed TenantPasswordUnverifiable event was recorded: %s", e)
		}
	}
}

func TestTenantPasswordStoredAsSecretUnderNoBackslashEscapes(t *testing.T) {
	h := newNoBackslashEscapesHarness(t)
	h.readyAndApplied()
	for _, site := range []string{"dc1", "dc2"} {
		if pw, _ := h.servers[site].PasswordOf(mdbOwnerUser, "%"); pw != sqlModeTenantPass {
			t.Fatalf("%s stores %q; want the Secret's password", site, pw)
		}
	}
	dc2 := h.servers["dc2"]
	base := dc2.Counters()
	h.promote("dc2")
	h.reconcile()
	mdb := h.requireReady()
	if mdb.Status.ActiveSite != "dc2" {
		t.Fatalf("not verified on dc2: %q", mdb.Status.ActiveSite)
	}
	if d := dc2.Counters().Sub(base); d.ExecAttempts != 0 {
		t.Fatalf("a correctly stored backslash password was re-applied: %+v", d)
	}
	if h.sawEvent(v1beta1.EventTenantRepairedAfterFailover) {
		t.Fatal("a correctly stored backslash password was reported as drift")
	}
	if err := dc2.AssertTenant(sqlModeTenant(sqlModeTenantPass)); err != nil {
		t.Fatal(err)
	}
	h.noPasswordUnverifiableEvent()
}

func TestTenantPasswordStoredDoubledIsRepairedAtFailover(t *testing.T) {
	h := newNoBackslashEscapesHarness(t)
	// An operator before the pin applied the tenant.
	h.pin(false)
	h.readyAndApplied()
	doubled := strings.ReplaceAll(sqlModeTenantPass, `\`, `\\`)
	for _, site := range []string{"dc1", "dc2"} {
		if pw, _ := h.servers[site].PasswordOf(mdbOwnerUser, "%"); pw != doubled {
			t.Fatalf("test premise broken: %s stores %q, not the doubled form", site, pw)
		}
	}
	// The upgraded operator (a new process) verifies at the next failover.
	h.restart()
	h.pin(true)
	h.promote("dc2")
	h.reconcile()
	mdb := h.requireReady()
	if mdb.Status.ActiveSite != "dc2" {
		t.Fatalf("not repaired on dc2: %q", mdb.Status.ActiveSite)
	}
	if !h.sawEvent(v1beta1.EventTenantRepairedAfterFailover) {
		t.Fatal("the doubled password was not reported as drift and repaired")
	}
	if err := h.servers["dc2"].AssertTenant(sqlModeTenant(sqlModeTenantPass)); err != nil {
		t.Fatalf("not repaired: %v", err)
	}
	if db, err := h.cluster.Dialer()(mdbOwnerUser, sqlModeTenantPass, siteAddr("dc2"), ""); err != nil {
		t.Fatalf("the Secret's password does not log in after the repair: %v", err)
	} else {
		_ = db.Close()
	}
	h.noPasswordUnverifiableEvent()
}
