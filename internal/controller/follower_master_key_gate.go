package controller

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"slices"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/mysql"
)

// keyringPass carries what one encryption reconcile pass learns across its
// sites.
type keyringPass struct {
	// followerKeyRequests are the follower InnoDB master key requests of
	// the pass: sites other than the active primary that the seal gate
	// holds for a missing key, and replicas whose admin rotation is not
	// proven settled yet. The topology manager serves them
	// (SetFollowerKeyRequests).
	followerKeyRequests []followerKeyRequest
}

// requestFollowerKey asks the topology manager to create site's InnoDB
// master key. A rotation requested for the site wins: rotating creates a
// key. Nil-safe (tests drive single sites without a pass).
func (p *keyringPass) requestFollowerKey(site string) {
	if p == nil || slices.ContainsFunc(p.followerKeyRequests, func(r followerKeyRequest) bool { return r.Site == site }) {
		return
	}
	p.followerKeyRequests = append(p.followerKeyRequests, followerKeyRequest{Site: site, Kind: followerKeyCreate})
}

// followerRotationRequest is the rotation request of site from baseline.
func followerRotationRequest(site string, baseline *v1beta1.KeyringRotationBaseline) followerKeyRequest {
	req := followerKeyRequest{Site: site, Kind: followerKeyRotate}
	if baseline != nil {
		req.Baseline = slices.Clone(baseline.InnoDBKeys)
		req.BaselineServerUUID = baseline.ServerUUID
	}
	return req
}

// requestFollowerRotation asks the topology manager to rotate site's
// InnoDB master key away from baseline. It supersedes a creation request
// for the site. Nil-safe.
func (p *keyringPass) requestFollowerRotation(site string, baseline *v1beta1.KeyringRotationBaseline) {
	if p == nil {
		return
	}
	req := followerRotationRequest(site, baseline)
	for i := range p.followerKeyRequests {
		if p.followerKeyRequests[i].Site == site {
			p.followerKeyRequests[i] = req
			return
		}
	}
	p.followerKeyRequests = append(p.followerKeyRequests, req)
}

// dropFollowerKey withdraws the pass's request for site. Nil-safe.
func (p *keyringPass) dropFollowerKey(site string) {
	if p == nil {
		return
	}
	p.followerKeyRequests = slices.DeleteFunc(p.followerKeyRequests, func(r followerKeyRequest) bool { return r.Site == site })
}

// masterKeyGateMarker is the fixed part of the message of a site the seal
// gate holds.
const masterKeyGateMarker = "not sealing until it has an InnoDB master key"

// innodbMasterKeyGate decides whether a site whose escrow (escrowed, the
// bytes just proven equal to the live keyring) is otherwise ready may be
// sealed: its server must have a usable InnoDB master key
// (mysql.InnoDBMasterKeyUsable). A sealed keyring can never gain a key, and
// a server without one fails the first encrypted DDL: ERROR 3185 to a
// client, error 1533 in a replica's applier (issue #175).
//
// A sidecar that reports the verdict (InnoDBMasterKeyReported) must say
// usable: nil from it means it cannot tell right now (MySQL not answering,
// evidence too old), and that blocks. The escrowed bytes must then hold at
// least one InnoDB master key too, since a usable key always lives in the
// keyring that is sealed. A sidecar that predates the verdict falls back
// to the bytes alone, any InnoDB master key: it cannot tell a key of a
// previous identity (a clone recipient's) from its own, a residual of the
// upgrade window that ends when the operator upgrade rolls the sidecars.
// Bytes that are not a keyring document block (fail closed).
func innodbMasterKeyGate(live *mysql.KeyringStatus, escrowed []byte) (ok bool, why string) {
	const unreadable = "the escrowed keyring cannot be read as a keyring document"
	has, parsed := mysql.KeyringDocumentHasInnoDBKey(escrowed, "")
	if live.InnoDBMasterKeyReported {
		switch {
		case live.InnoDBMasterKey == nil:
			return false, "waiting for the sidecar to determine whether MySQL has a usable InnoDB master key"
		case !*live.InnoDBMasterKey:
			return false, "MySQL has no usable InnoDB master key"
		case !parsed:
			return false, unreadable
		case !has:
			return false, "the sidecar reports a usable InnoDB master key, but the escrowed keyring holds none"
		}
		return true, ""
	}
	switch {
	case !parsed:
		return false, unreadable
	case !has:
		return false, "the escrowed keyring holds no InnoDB master key"
	}
	return true, ""
}

// knownKeyless reports whether the sidecar says, with a verdict, that the
// server has no usable InnoDB master key.
func knownKeyless(live *mysql.KeyringStatus) bool {
	return live != nil && live.InnoDBMasterKeyReported && live.InnoDBMasterKey != nil && !*live.InnoDBMasterKey
}

// masterKeyGateMessage is the status message of a site the seal gate
// holds. It says who creates the missing key: the primary's sidecar, or
// the operator on a follower, with that request's state.
func (r *MysqlFailoverGroupReconciler) masterKeyGateMessage(fg *v1beta1.MysqlFailoverGroup, site string, version int32, why string) string {
	msg := fmt.Sprintf("keyring escrowed (v%d), but %s; %s", version, why, masterKeyGateMarker)
	if site == fg.Status.ActiveSite {
		return msg + " (the sidecar creates the primary's key)"
	}
	return msg + " (" + r.followerKeyRequestState(fg, site) + ")"
}

// followerKeyRequestState describes the operator's follower key creation
// for site, as the group's topology manager last reported it.
func (r *MysqlFailoverGroupReconciler) followerKeyRequestState(fg *v1beta1.MysqlFailoverGroup, site string) string {
	if r.Runner == nil {
		return "the operator creates it on this follower"
	}
	st := r.Runner.FollowerKeyState(types.NamespacedName{Namespace: fg.Namespace, Name: fg.Name}, site)
	switch {
	case !st.Running:
		return "the operator creates it on this follower once the group's topology manager runs"
	case st.LastError != "":
		return "the operator's last attempt to create it on this follower failed: " + truncateStatusError(st.LastError) + "; retrying"
	}
	return "the operator is creating it on this follower"
}

// FollowerRotationWaitMarker is the message of a rotating replica whose
// new InnoDB master key the operator has not rotated (or proven) yet.
const FollowerRotationWaitMarker = "waiting for the operator to rotate the replica's InnoDB master key"

// FollowerRotationHealthyPrimaryNote is added while the group's topology
// manager leaves no room for follower key work: it rotates a replica only
// while exactly one healthy primary serves and no failover, re-assert or
// recovery is pending.
const FollowerRotationHealthyPrimaryNote = "the operator rotates replicas only while the primary is healthy"

// followerRotationSettledWaitMarker is the message of a rotating replica
// whose new key is escrowed while the operator has not yet seen the
// rotation end on the server (FollowerKeyRotationSettled).
const followerRotationSettledWaitMarker = "the new master key is escrowed; waiting for MySQL to finish re-wrapping the tablespace keys"

// followerRotationRequestState is the message of a rotating replica that
// waits for the operator's rotation, as the group's topology manager last
// reported it: lead, then why the manager cannot serve it now and its
// last failure.
func (r *MysqlFailoverGroupReconciler) followerRotationRequestState(fg *v1beta1.MysqlFailoverGroup, site, lead string) string {
	msg := lead
	if r.Runner == nil {
		return msg
	}
	st := r.Runner.FollowerKeyState(types.NamespacedName{Namespace: fg.Namespace, Name: fg.Name}, site)
	switch {
	case !st.Running:
		msg += " (once the group's topology manager runs)"
	case !st.WindowOpen:
		msg += " (" + FollowerRotationHealthyPrimaryNote + ")"
	}
	if st.LastError != "" {
		msg += "; the last attempt failed: " + truncateStatusError(st.LastError) + "; retrying"
	}
	return msg
}

// followerRotationSettled reports whether the group's topology manager has
// settled site's rotation from baseline (Runner.FollowerKeyRotationSettled):
// the request it checked must be the one from this baseline, so a check
// made for an earlier baseline (one derived for another server identity)
// never settles a proof against this one. False without a runner or a
// running manager: a rotation is never sealed without a manager's check
// of the server.
func (r *MysqlFailoverGroupReconciler) followerRotationSettled(fg *v1beta1.MysqlFailoverGroup, site string, baseline *v1beta1.KeyringRotationBaseline) bool {
	return r.Runner != nil && r.Runner.FollowerKeyRotationSettled(types.NamespacedName{Namespace: fg.Namespace, Name: fg.Name},
		followerRotationRequest(site, baseline))
}

// rotationRefusedEscrowUnreadable defers a rotation whose baseline cannot
// be read; the request is kept and retried.
const rotationRefusedEscrowUnreadable = "the escrow it would rotate from cannot be read"

// readRotationBaseline reads a rotation's baseline from the escrow Secret
// secret: the InnoDB master key data_ids its keyring document holds, and
// the document's size in bytes. readable is false when the Secret is
// missing or does not hold a keyring document; err is a failed read. Each
// escrow version is an immutable Secret, so the cached read is the stored
// one.
func (r *MysqlFailoverGroupReconciler) readRotationBaseline(ctx context.Context, namespace, secret string) (b *v1beta1.KeyringRotationBaseline, size int, readable bool, err error) {
	if secret == "" {
		return nil, 0, false, nil
	}
	var sec corev1.Secret
	if err := r.Get(ctx, types.NamespacedName{Namespace: namespace, Name: secret}, &sec); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, 0, false, nil
		}
		return nil, 0, false, fmt.Errorf("get escrow secret %s: %w", secret, err)
	}
	raw := sec.Data[v1beta1.KeyringDataFileName]
	ids, ok := mysql.KeyringDocumentInnoDBKeys(raw)
	if !ok {
		return nil, 0, false, nil
	}
	slices.Sort(ids)
	return &v1beta1.KeyringRotationBaseline{EscrowSecret: secret, InnoDBKeys: slices.Compact(ids)}, len(raw), true, nil
}

// rotationEscrowHeadroom is the room, in keyring document bytes, a
// rotation must leave under the escrow transport's limit: one more InnoDB
// master key element is under 200 bytes
// ({"user":"","data_id":"INNODBKey-<server_uuid>-<id>","data_type":"AES",
// "data":"<64 hex>","extension":[]}), and the rest is margin.
const rotationEscrowHeadroom = 1024

// rotationEscrowFits reports whether site's keyring, size bytes now, can
// still be escrowed after a rotation adds a key: the sidecar's escrow
// request for it (KeyringEscrowRequest, the keyring base64-encoded) must
// stay within maxKeyringBytes, the limit of the operator's escrow
// endpoint. A rotation whose keyring could not be escrowed would leave its
// new key, under which MySQL re-wraps every tablespace key, only in the
// running pod's memory-backed keyring, the site promotion-blocked and
// never sealed. why describes a refusal.
func rotationEscrowFits(fg *v1beta1.MysqlFailoverGroup, site string, size int) (bool, string) {
	envelope, err := json.Marshal(KeyringEscrowRequest{
		Namespace: fg.Namespace, Group: fg.Name, Site: site,
		Digest: keyringDigest(nil),
	})
	if err != nil {
		return false, "cannot size the escrow request: " + err.Error()
	}
	need := len(envelope) + base64.StdEncoding.EncodedLen(size+rotationEscrowHeadroom)
	if need <= maxKeyringBytes {
		return true, ""
	}
	return false, fmt.Sprintf("the keyring it would rotate (%d bytes) leaves no room under the escrow limit for a new key "+
		"(an escrow request of about %d bytes, the limit is %d): the new key could never be escrowed", size, need, maxKeyringBytes)
}

// maxRotationBaselineKeys is the most InnoDB master keys a rotation
// baseline can list: the MaxItems of
// KeyringRotationBaseline.InnoDBKeys. A status write with more is
// rejected, and with it every other change of the pass.
const maxRotationBaselineKeys = 4096

// boundRotationBaseline fits b, read from the escrow, into the status
// field it is stored in. A baseline within maxRotationBaselineKeys is kept
// whole. A larger one keeps only the keys of the server's own identity,
// the only ones a rotation's proof concerns, and records that identity
// (ServerUUID): the proof is then judged on it even while the sidecar
// cannot report the identity. The identity comes from the site's sidecar,
// read only in that case (live, or fetch when live is nil). The baseline
// is never truncated: a dropped key would later count as proof.
//
// ok false refuses the rotation: retry when the identity is unknown for
// now (the sidecar cannot be read, or cannot sample the server), for good
// when the sidecar predates reporting it or the identity alone has more
// keys than the field holds.
func (r *MysqlFailoverGroupReconciler) boundRotationBaseline(ctx context.Context, fg *v1beta1.MysqlFailoverGroup, site string,
	b *v1beta1.KeyringRotationBaseline, live *mysql.KeyringStatus, fetch keyringStatusFetcher) (out *v1beta1.KeyringRotationBaseline, ok bool, why string, retry bool) {
	if b == nil || len(b.InnoDBKeys) <= maxRotationBaselineKeys {
		return b, true, "", false
	}
	tooMany := fmt.Sprintf("the escrow it would rotate from (%s) holds %d InnoDB master keys, more than a rotation baseline can record (%d)",
		b.EscrowSecret, len(b.InnoDBKeys), maxRotationBaselineKeys)
	if live == nil {
		var err error
		if live, err = fetch(ctx, fg, site); err != nil {
			return nil, false, tooMany + "; waiting for the sidecar to report the server's identity: " + err.Error(), true
		}
	}
	switch {
	case live.ServerUUID == "" && live.InnoDBMasterKeyReported:
		return nil, false, tooMany + "; waiting for the sidecar to report the server's identity", true
	case live.ServerUUID == "":
		return nil, false, tooMany + ", and the sidecar predates reporting the server's identity, which would let only its own keys be recorded", false
	}
	own := make([]string, 0, len(b.InnoDBKeys))
	prefix := mysql.InnoDBMasterKeyPrefix + live.ServerUUID + "-"
	for _, id := range b.InnoDBKeys {
		if strings.HasPrefix(id, prefix) {
			own = append(own, id)
		}
	}
	if len(own) > maxRotationBaselineKeys {
		return nil, false, fmt.Sprintf("%s, and %d of them are the server's own (%s)", tooMany, len(own), live.ServerUUID), false
	}
	return &v1beta1.KeyringRotationBaseline{EscrowSecret: b.EscrowSecret, InnoDBKeys: own, ServerUUID: live.ServerUUID}, true, "", false
}

// rotationProof returns the InnoDB master keys of escrowed, a keyring
// document, that prove a rotation from baseline: named for serverUUID and
// not in the baseline. While the sidecar cannot report the server's
// identity (serverUUID empty), a baseline that records the identity it
// lists (ServerUUID) is judged on that one; otherwise (a sidecar that
// predates reporting it, with a baseline of every key) on any InnoDB
// master key outside the baseline. Bytes that are not a keyring document
// prove nothing.
func rotationProof(escrowed []byte, serverUUID string, baseline *v1beta1.KeyringRotationBaseline) []string {
	ids, ok := mysql.KeyringDocumentInnoDBKeys(escrowed)
	if !ok || baseline == nil {
		return nil
	}
	if serverUUID == "" {
		serverUUID = baseline.ServerUUID
	}
	return mysql.InnoDBMasterKeysNotIn(ids, serverUUID, baseline.InnoDBKeys)
}

// truncateStatusError caps an error copied into a status message.
func truncateStatusError(s string) string {
	if len(s) > maxSidecarErrorInStatus {
		return s[:maxSidecarErrorInStatus] + "…"
	}
	return s
}

// sealedMissingMasterKeyNote is appended to the message of a Sealed site
// whose MySQL has no usable InnoDB master key (sealed before the seal gate
// existed). Its presence is what siteMissingInnoDBMasterKey and the
// bloodraven_keyring_innodb_master_key_missing gauge read, and what keeps
// the KeyringMissingInnoDBMasterKey Event to one per transition.
const sealedMissingMasterKeyNote = "MySQL has no usable InnoDB master key and the sealed keyring cannot store one, so the first encrypted DDL here fails; " +
	"rotate this site's keyring to give it one (replicas first, then a planned failover and the former primary): " +
	"see \"Sealed site without an InnoDB master key\" in the encryption-at-rest docs"

// siteMissingInnoDBMasterKey reports whether site's status carries the
// missing-key note.
func siteMissingInnoDBMasterKey(site *v1beta1.SiteEncryptionStatus) bool {
	return strings.Contains(site.Message, sealedMissingMasterKeyNote)
}

// missingMasterKeySuffix returns the missing-key note, prefixed for
// appending, when msg carries it, else "": a Sealed site's message
// rewritten for another reason keeps it.
func missingMasterKeySuffix(msg string) string {
	if strings.Contains(msg, sealedMissingMasterKeyNote) {
		return "; " + sealedMissingMasterKeyNote
	}
	return ""
}

// sealedSiteKeyless decides whether a sealed site lacks a usable InnoDB
// master key: the sidecar's verdict when it reports one, else (a sidecar
// that predates it) whether the sealed bytes hold no InnoDB master key at
// all. known is false when it cannot tell: no live view (an unreachable
// sidecar keeps the previous verdict), a sidecar that reports the verdict
// as unknown right now, or bytes that are not a keyring document.
func sealedSiteKeyless(escrowed []byte, live *mysql.KeyringStatus) (keyless, known bool) {
	if live == nil {
		return false, false
	}
	if live.InnoDBMasterKeyReported {
		if live.InnoDBMasterKey == nil {
			return false, false
		}
		return !*live.InnoDBMasterKey, true
	}
	if live.InnoDBMasterKey != nil {
		return !*live.InnoDBMasterKey, true
	}
	has, parsed := mysql.KeyringDocumentHasInnoDBKey(escrowed, "")
	if !parsed {
		return false, false
	}
	return !has, true
}

// reportSealedMissingMasterKey reports a Sealed site without a usable
// InnoDB master key: a Warning Event when it is first seen, and the note in
// the site's message (which drives the gauge) for as long as it lasts. The
// site stays Sealed: unsealing it would roll its pod, and the remedy, a
// rotation, is the administrator's to schedule (replicas first).
func (r *MysqlFailoverGroupReconciler) reportSealedMissingMasterKey(
	fg *v1beta1.MysqlFailoverGroup, site *v1beta1.SiteEncryptionStatus, escrowed []byte, live *mysql.KeyringStatus,
) {
	if site.Phase != v1beta1.KeyringPhaseSealed {
		return
	}
	keyless, known := sealedSiteKeyless(escrowed, live)
	if !known {
		return
	}
	noted := siteMissingInnoDBMasterKey(site)
	switch {
	case keyless && !noted:
		site.Message = fmt.Sprintf("sealed against %s; %s", site.KeyringSecret, sealedMissingMasterKeyNote)
		r.Recorder.Eventf(fg, corev1.EventTypeWarning, v1beta1.EventKeyringMissingInnoDBMasterKey,
			"site %s: %s", site.Name, sealedMissingMasterKeyNote)
	case !keyless && noted:
		site.Message = fmt.Sprintf("sealed against %s", site.KeyringSecret)
	}
}

// siteMysqldGoneProbe is the evidence a withdrawal asks for when a site
// whose rotation's fence is owed does not answer (rotationOwedRefusal):
// whether the mysqld of running, the site's Deployment as it is, is gone,
// read without a cache from the site's pods and their nodes.
func (r *MysqlFailoverGroupReconciler) siteMysqldGoneProbe(running *appsv1.Deployment) mysqldGoneProbe {
	reader := client.Reader(r.Client)
	if r.APIReader != nil {
		reader = r.APIReader
	}
	return func(ctx context.Context) (bool, string, error) {
		pods, err := recipientPods(ctx, reader, running)
		if err != nil {
			return false, "", err
		}
		return sitePodsMysqldGone(ctx, pods, func(ctx context.Context, name string) (*corev1.Node, error) {
			var node corev1.Node
			if err := reader.Get(ctx, types.NamespacedName{Name: name}, &node); err != nil {
				return nil, err
			}
			return &node, nil
		})
	}
}

// sitePodsMysqldGone reports whether none of pods (the site's pods that may
// hold a mysqld, recipientPods) can still run the mysqld that ran a
// rotation, and why: there is no such pod, or each one is terminating,
// has its mysql container not running (waiting, a crash loop, or
// terminated), or sits on a node that is missing or not Ready. In each case
// the pod's keyring, and any rotation in it, is gone or going whatever the
// operator writes, so a Deployment write no longer decides its fate. A
// running mysql container on a Ready node is never gone, answering or not.
// A node that cannot be read is an error.
func sitePodsMysqldGone(ctx context.Context, pods []corev1.Pod,
	node func(ctx context.Context, name string) (*corev1.Node, error)) (bool, string, error) {
	if len(pods) == 0 {
		return true, "the site has no pod", nil
	}
	reasons := make([]string, 0, len(pods))
	for i := range pods {
		pod := &pods[i]
		why, err := podMysqldGone(ctx, pod, node)
		if err != nil {
			return false, "", err
		}
		if why == "" {
			return false, "", nil
		}
		reasons = append(reasons, pod.Name+": "+why)
	}
	return true, strings.Join(reasons, "; "), nil
}

// podMysqldGone returns why pod's mysqld is gone, or "" when it may run.
func podMysqldGone(ctx context.Context, pod *corev1.Pod, node func(ctx context.Context, name string) (*corev1.Node, error)) (string, error) {
	if pod.DeletionTimestamp != nil {
		return "terminating", nil
	}
	running := false
	for _, cs := range pod.Status.ContainerStatuses {
		if cs.Name == mysqlContainerName && cs.State.Running != nil {
			running = true
		}
	}
	if !running {
		return "its mysql container is not running", nil
	}
	if pod.Spec.NodeName == "" {
		return "", nil
	}
	n, err := node(ctx, pod.Spec.NodeName)
	switch {
	case apierrors.IsNotFound(err):
		return "its node " + pod.Spec.NodeName + " no longer exists", nil
	case err != nil:
		return "", fmt.Errorf("read node %s: %w", pod.Spec.NodeName, err)
	}
	for _, c := range n.Status.Conditions {
		if c.Type == corev1.NodeReady {
			if c.Status == corev1.ConditionTrue {
				return "", nil
			}
			return "its node " + pod.Spec.NodeName + " is not Ready", nil
		}
	}
	return "its node " + pod.Spec.NodeName + " reports no Ready condition", nil
}
