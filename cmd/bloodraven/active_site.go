package main

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"time"

	"k8s.io/apimachinery/pkg/types"

	"github.com/shipstream/bloodraven/internal/auxauth"
	"github.com/shipstream/bloodraven/internal/controller"
	"github.com/shipstream/bloodraven/internal/sidecar"
)

// reportVerifier authenticates /active-site reports (auxauth.Verifier).
type reportVerifier interface {
	Verify(ctx context.Context, req auxauth.Request) auxauth.Result
}

// newActiveSiteHandler serves /active-site, in this order: the arrival
// time; the query (400); the manager (503 or 404, with no TokenReview, so
// requests no manager answers cost no API call); the report; its
// authentication, bounded and outside every manager lock; the answer. Every
// caller gets the same answer, with whether its report was accepted; only
// an accepted report is fence evidence.
func newActiveSiteHandler(runner *controller.TopologyManagerRunner, verifier reportVerifier) http.Handler {
	return http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		arrival := time.Now()
		rw.Header().Set("Content-Type", "application/json")
		ns := r.URL.Query().Get("namespace")
		group := r.URL.Query().Get("group")
		if ns == "" || group == "" {
			rw.WriteHeader(http.StatusBadRequest)
			_ = json.NewEncoder(rw).Encode(map[string]string{"error": "namespace and group query parameters are required"})
			return
		}
		nn := types.NamespacedName{Namespace: ns, Name: group}
		uid, answers := runner.ActiveSiteIncarnation(nn)
		if !answers {
			writeNoActiveSiteManager(rw, runner, nn)
			return
		}
		var report *sidecar.SidecarReport
		if rep, ok := sidecar.ParseSidecarReport(r.URL.Query()); ok {
			report = &rep
		}
		remote := r.RemoteAddr
		if host, _, err := net.SplitHostPort(remote); err == nil {
			remote = host
		}
		req := controller.AuxRequest{Remote: remote, Arrival: arrival}
		if verifier != nil {
			res := verifier.Verify(r.Context(), auxauth.Request{Namespace: ns, Group: group, GroupUID: uid, Report: report,
				Authorization: r.Header.Get("Authorization"), Remote: remote, Arrival: arrival})
			req.Accepted, req.Reason, req.RemotePod, req.RemotePodUID = res.Accepted, res.Reason, res.RemotePod, res.RemotePodUID
			if res.Listed != nil {
				req.Listed = make([]controller.ListedPod, len(res.Listed))
				for i, p := range res.Listed {
					req.Listed[i] = controller.ListedPod{Name: p.Name, Site: p.Site, UID: p.UID, Ending: p.Ending, Terminal: p.Terminal}
				}
			}
		} else if report == nil {
			req.Reason = sidecar.RejectNoReport
		} else {
			req.Reason = sidecar.RejectUnverifiable
		}
		answer, found := runner.SidecarActiveSiteFor(nn, uid, report, req)
		if !found {
			// The manager stopped (replaced or retired) while the request
			// was authenticated, or the group was recreated under its name
			// (another incarnation, which the request was not
			// authenticated for): nothing answers for the group now, and a
			// stale manager's view must not reach a sidecar.
			writeNoActiveSiteManager(rw, runner, nn)
			return
		}
		answer.Namespace, answer.Group = ns, group
		_ = json.NewEncoder(rw).Encode(answer)
	})
}

// writeNoActiveSiteManager answers a request no running manager answers:
// 503 while this replica runs no group or the group's manager is being
// replaced, 404 for a group it does not run.
func writeNoActiveSiteManager(rw http.ResponseWriter, runner *controller.TopologyManagerRunner, nn types.NamespacedName) {
	if len(runner.AllStatuses()) == 0 || runner.ManagesGroup(nn) {
		// Close the keep-alive connection so sidecars do not stay pinned
		// to a non-leader replica behind the aux Service.
		rw.Header().Set("Connection", "close")
		rw.WriteHeader(http.StatusServiceUnavailable)
		_ = json.NewEncoder(rw).Encode(map[string]string{"error": "no active topology managers"})
		return
	}
	rw.WriteHeader(http.StatusNotFound)
	_ = json.NewEncoder(rw).Encode(map[string]string{"error": "failover group not found"})
}
