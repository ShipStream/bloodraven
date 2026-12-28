package sidecar

import "testing"

// An operator that comes back after an outage and has not classified the
// group's sites yet knows nothing it could fail over on. When it is gone
// again before the primary's own sidecar asked it, a peer that took its
// answer for the end of the outage would let the primary fence itself
// (#419). The peer keeps reporting the outage until an answer rests on
// observed sites.
func TestInitializingAnswer_DoesNotEndAnAttestedOutage(t *testing.T) {
	rig := newFenceRig(t)
	state := func() (reachable bool, runMs int64) {
		return rig.fm.PeerPing().OperatorReachable, rig.fm.Report().ReachableForMs
	}
	rig.setOperator(activeIs("iad"))
	rig.tick()
	rig.tick()
	if reachable, run := state(); !reachable || run == 0 {
		t.Fatalf("reachable=%v run=%dms while the operator answers", reachable, run)
	}

	// An answer from an initializing operator without an outage before it (a
	// quick leader change) is no outage.
	initializing := &ActiveSiteAnswer{Protocol: FenceProtocol, Accepted: true, Initializing: true}
	rig.setOperator(initializing)
	rig.tick()
	if reachable, run := state(); !reachable || run == 0 {
		t.Fatalf("reachable=%v run=%dms: an initializing answer started an outage", reachable, run)
	}

	rig.setOperator(nil)
	rig.tick()
	if reachable, _ := state(); reachable {
		t.Fatal("the outage is not reported")
	}
	lease := rig.fm.lastBloodravenOK
	rig.setOperator(initializing)
	rig.tick()
	rig.tick()
	if reachable, run := state(); reachable || run != 0 {
		t.Fatalf("reachable=%v run=%dms: an initializing answer ended the reported outage", reachable, run)
	}
	if !rig.fm.lastBloodravenOK.After(lease) {
		t.Fatal("an initializing answer did not renew this sidecar's own lease")
	}

	// A demotion ends the attestation whatever else the answer says.
	demoting := *initializing
	demoting.Demotes = demotionSet("iad", "tok-1")
	rig.setOperator(&demoting)
	rig.tick()
	if reachable, _ := state(); !reachable {
		t.Fatal("the outage is still reported after an answer that demotes a site")
	}

	rig.setOperator(nil)
	rig.tick()
	rig.setOperator(activeIs("iad"))
	rig.tick()
	rig.clk.Advance(1)
	if reachable, _ := state(); !reachable {
		t.Fatal("an answer from an operator that observed its sites did not end the outage")
	}
}

// A peer that pings while the answer that ends an outage is applied finds an
// attestation or a view to renew its lease from, never neither.
func TestInitializingAnswer_ViewIsPublishedBeforeTheOutageEnds(t *testing.T) {
	rig := newFenceRig(t)
	rig.setOperator(activeIs("iad"))
	rig.tick()
	rig.setOperator(nil)
	rig.tick()
	rig.setOperator(&ActiveSiteAnswer{Protocol: FenceProtocol, Accepted: true, Initializing: true})
	rig.tick()
	rig.setOperator(activeIs("iad"))
	stop, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		for {
			if p := rig.fm.PeerPing(); p.OperatorReachable && p.View == nil {
				t.Error("the operator is reported reachable without a view")
				return
			}
			select {
			case <-stop:
				return
			default:
			}
		}
	}()
	rig.tick()
	close(stop)
	<-done
	if !rig.fm.PeerPing().OperatorReachable {
		t.Fatal("the outage did not end")
	}
}
