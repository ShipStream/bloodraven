package sidecar

import (
	"errors"
	"io"
	"log/slog"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/shipstream/bloodraven/internal/auxreason"
	"github.com/shipstream/bloodraven/internal/metrics"
)

// operatorClient is the only HTTP client that talks to the operator's
// /active-site endpoint (plans/final.md §1.6). It is separate from the
// client the monitor uses for its peers so the sidecar's aux token goes to
// the operator only:
//
//   - it attaches the projected ServiceAccount token (AuxTokenFileEnv) as a
//     bearer token on each request, read from the file every time, so a
//     kubelet rotation is picked up without a cache;
//   - it never follows a redirect (an answer that redirects is not the
//     operator's), so the token is never sent anywhere else;
//   - it has its own transport, unless a test or harness injected one.
//
// It also keeps what the operator said about this sidecar's reports
// (ActiveSiteAnswer.Accepted and RejectReason) for /status, the metric and
// the WARN line.
type operatorClient struct {
	client    *http.Client
	tokenFile string
	logger    *slog.Logger
	now       func() time.Time
	// rec is the acceptance record, shared by the monitor's client and the
	// startup safety net's.
	rec *operatorReportRecord
}

// operatorReportRecord is what the operator said about this sidecar's
// reports, whichever client sent them.
type operatorReportRecord struct {
	mu sync.Mutex
	// status is the latest acceptance state; nil before the first answer
	// from an operator that authenticates reports.
	status *OperatorReportStatus
	// warned is the reject reason last logged at WARN ("" after an
	// accepted answer), so the line is logged once per reason change.
	warned string
	// tokenWarned is the token problem last logged ("" once a token was
	// read).
	tokenWarned string
}

// OperatorReportStatus is /status's operatorReport: whether the operator
// accepted this sidecar's latest report, why not, and since when that has
// been the case.
type OperatorReportStatus struct {
	Accepted     bool      `json:"accepted"`
	RejectReason string    `json:"rejectReason,omitempty"`
	Since        time.Time `json:"since"`
}

// auxTokenFile is the configured token path: BLOODRAVEN_AUX_TOKEN_FILE, or
// the path the operator's pod template mounts it at.
func auxTokenFile() string {
	if p := strings.TrimSpace(os.Getenv(AuxTokenFileEnv)); p != "" {
		return p
	}
	return DefaultAuxTokenFile
}

// newOperatorClient builds the operator client. base, when it carries a
// transport (a test server's, the deterministic harness's), lends it its
// transport and timeout; otherwise the client gets a transport of its own,
// so operator requests never share a connection pool with peer requests.
func newOperatorClient(base *http.Client, tokenFile string, logger *slog.Logger, now func() time.Time) *operatorClient {
	if logger == nil {
		logger = slog.Default()
	}
	if now == nil {
		now = time.Now
	}
	c := &http.Client{Timeout: httpRequestTimeout}
	if base != nil {
		c.Transport = base.Transport
		if base.Timeout > 0 {
			c.Timeout = base.Timeout
		}
	}
	if c.Transport == nil {
		if dt, ok := http.DefaultTransport.(*http.Transport); ok {
			c.Transport = dt.Clone()
		}
	}
	c.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return &operatorClient{client: c, tokenFile: tokenFile, logger: logger, now: now, rec: &operatorReportRecord{}}
}

// withOwnTransport is a client of the same token file and acceptance
// record with a transport of its own (the startup safety net's request,
// which predates the monitor's loop).
func (c *operatorClient) withOwnTransport() *operatorClient {
	o := newOperatorClient(nil, c.tokenFile, c.logger, c.now)
	o.rec = c.rec
	return o
}

// errAuxTokenTooLarge: the token file holds more than MaxAuxTokenBytes.
var errAuxTokenTooLarge = errors.New("aux token file exceeds the size limit")

// readToken reads the token file. A missing file (an image rolled forward
// on an older pod template) is no error: the request goes without a
// token, and the operator answers it as not accepted (no-token).
func (c *operatorClient) readToken() (string, error) {
	if c.tokenFile == "" {
		return "", nil
	}
	f, err := os.Open(c.tokenFile)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return "", nil
		}
		return "", err
	}
	defer f.Close()
	b, err := io.ReadAll(io.LimitReader(f, MaxAuxTokenBytes+1))
	if err != nil {
		return "", err
	}
	if len(b) > MaxAuxTokenBytes {
		return "", errAuxTokenTooLarge
	}
	return strings.TrimSpace(string(b)), nil
}

// do sends req to the operator with the aux token attached.
func (c *operatorClient) do(req *http.Request) (*http.Response, error) {
	token, err := c.readToken()
	c.noteToken(token, err)
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	return c.client.Do(req)
}

// noteToken logs a token that could not be read, once per problem.
func (c *operatorClient) noteToken(token string, err error) {
	problem := ""
	switch {
	case err != nil:
		problem = err.Error()
	case token == "":
		problem = "missing"
	}
	c.rec.mu.Lock()
	changed := problem != c.rec.tokenWarned
	c.rec.tokenWarned = problem
	c.rec.mu.Unlock()
	if !changed || problem == "" {
		return
	}
	if err != nil {
		c.logger.Warn("aux token unreadable; reporting to the operator without it", "file", c.tokenFile, "error", err)
		return
	}
	c.logger.Debug("aux token file missing; reporting to the operator without it", "file", c.tokenFile)
}

// noteAnswer records what an operator that authenticates reports said
// about this request's report.
func (c *operatorClient) noteAnswer(a ActiveSiteAnswer, operator string) {
	if a.Protocol < FenceProtocolPodEvidence {
		return
	}
	reason := ""
	if !a.Accepted {
		reason = a.RejectReason
		if reason == "" {
			reason = RejectInvalid
		}
		metrics.SidecarOperatorReportRejectedTotal.WithLabelValues(string(auxreason.Label(reason))).Inc()
	}
	now := c.now()
	r := c.rec
	r.mu.Lock()
	if r.status == nil || r.status.Accepted != a.Accepted || r.status.RejectReason != reason {
		r.status = &OperatorReportStatus{Accepted: a.Accepted, RejectReason: reason, Since: now}
	}
	warn := !a.Accepted && reason != r.warned
	if a.Accepted {
		r.warned = ""
	} else {
		r.warned = reason
	}
	r.mu.Unlock()
	if warn {
		c.logger.Warn("operator did not accept this sidecar's report", "reason", reason, "operator", operator)
	}
}

// reportStatus is the latest acceptance state, nil before the first answer
// from an operator that authenticates reports.
func (c *operatorClient) reportStatus() *OperatorReportStatus {
	c.rec.mu.Lock()
	defer c.rec.mu.Unlock()
	if c.rec.status == nil {
		return nil
	}
	s := *c.rec.status
	return &s
}
