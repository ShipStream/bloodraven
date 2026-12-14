package controller

import (
	"fmt"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/mysql"
)

// keyringPass carries what one encryption reconcile pass learns across its
// sites.
type keyringPass struct {
	// followerKeySites are the sites other than the active primary that
	// the seal gate holds for a missing InnoDB master key. The topology
	// manager creates their keys (SetFollowerMasterKeySites).
	followerKeySites []string
}

// requestFollowerKey asks the topology manager to create site's InnoDB
// master key. Nil-safe (tests drive single sites without a pass).
func (p *keyringPass) requestFollowerKey(site string) {
	if p == nil || slices.Contains(p.followerKeySites, site) {
		return
	}
	p.followerKeySites = append(p.followerKeySites, site)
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
	running, lastErr := r.Runner.FollowerMasterKeyState(types.NamespacedName{Namespace: fg.Namespace, Name: fg.Name}, site)
	switch {
	case !running:
		return "the operator creates it on this follower once the group's topology manager runs"
	case lastErr != "":
		if len(lastErr) > maxSidecarErrorInStatus {
			lastErr = lastErr[:maxSidecarErrorInStatus] + "…"
		}
		return "the operator's last attempt to create it on this follower failed: " + lastErr + "; retrying"
	}
	return "the operator is creating it on this follower"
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
