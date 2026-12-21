package auxauth

import (
	"encoding/base64"
	"encoding/json"
	"slices"
	"strings"
	"time"

	"github.com/shipstream/bloodraven/internal/sidecar"
)

// tokenClaims are the claims of a projected ServiceAccount token the
// operator reads before and after a TokenReview. Before, only to reject a
// token that cannot be one without an API call (precheck); after, only as
// the fallback for the pod identity when the review's extras lack it,
// which is safe because the review authenticated the token.
type tokenClaims struct {
	Issuer   string        `json:"iss"`
	Audience audienceClaim `json:"aud"`
	Expiry   int64         `json:"exp"`
	Kube     struct {
		Namespace string `json:"namespace"`
		Pod       struct {
			Name string `json:"name"`
			UID  string `json:"uid"`
		} `json:"pod"`
		ServiceAccount struct {
			Name string `json:"name"`
		} `json:"serviceaccount"`
	} `json:"kubernetes.io"`
}

// audienceClaim is the JWT aud claim: a string or a list of strings.
type audienceClaim []string

func (a *audienceClaim) UnmarshalJSON(b []byte) error {
	var one string
	if err := json.Unmarshal(b, &one); err == nil {
		*a = audienceClaim{one}
		return nil
	}
	var many []string
	if err := json.Unmarshal(b, &many); err != nil {
		return err
	}
	*a = many
	return nil
}

// decodeClaims decodes a JWT's payload without verifying it.
func decodeClaims(token string) (tokenClaims, bool) {
	parts := strings.Split(token, ".")
	if len(parts) != 3 || parts[0] == "" || parts[1] == "" || parts[2] == "" {
		return tokenClaims{}, false
	}
	payload, err := base64.RawURLEncoding.DecodeString(strings.TrimRight(parts[1], "="))
	if err != nil {
		return tokenClaims{}, false
	}
	var c tokenClaims
	if err := json.Unmarshal(payload, &c); err != nil {
		return tokenClaims{}, false
	}
	return c, true
}

// precheck rejects, without an API call, a token that cannot be a live
// projected aux token: not three JWT segments, an undecodable payload, no
// issuer or an expiry not in the future (malformed), or an audience
// without sidecar.AuxAudience (wrong-audience). It returns the decoded
// claims and "" when the token may be one.
func precheck(token string, now time.Time) (tokenClaims, string) {
	c, ok := decodeClaims(token)
	if !ok || c.Issuer == "" || c.Expiry == 0 || !time.Unix(c.Expiry, 0).After(now) {
		return tokenClaims{}, sidecar.RejectMalformed
	}
	if !slices.Contains(c.Audience, sidecar.AuxAudience) {
		return tokenClaims{}, sidecar.RejectWrongAudience
	}
	return c, ""
}
