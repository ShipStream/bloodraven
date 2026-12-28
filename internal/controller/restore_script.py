#!/usr/bin/env mysqlsh --py -f
# Bloodraven restore script. Executed inside a restore Job running the
# mysqlsh image. Loads a previous dump into an empty MySQL instance via
# util.loadDump(), and optionally replays archived binlogs up to a
# point-in-time target (PITR) on top of the loaded dump.
#
# Required env:
#   BLOODRAVEN_MYSQL_HOST       host[:port] or [ipv6]:port of the target
#   BLOODRAVEN_INPUT_URL        dump source (local path or s3 prefix)
#   BLOODRAVEN_LOAD_OPTIONS     JSON object with util.loadDump() options
#   BLOODRAVEN_MYSQL_CREDS_DIR  directory with MYSQL_USER / MYSQL_PASSWORD files
#
# Optional env (full-dump only):
#   BLOODRAVEN_TLS=1                  require TLS on the session
#   BLOODRAVEN_S3_BUCKET              bucket name (S3 sources)
#   BLOODRAVEN_S3_ENDPOINT_OVERRIDE   non-AWS endpoint
#   BLOODRAVEN_AWS_CREDS_DIR          directory with AWS_* files (S3 sources)
#   MYSQL_USER / MYSQL_PASSWORD       legacy env-var fallback (not recommended)
#
# Optional in-place restore env (destructive; used by spec.restoreInPlace):
#   BLOODRAVEN_DROP_SCHEMAS           comma-separated list of schemas to DROP
#                                     before running util.loadDump(). Used by
#                                     in-place per-schema restore to clear the
#                                     target schema in the live primary.
#   BLOODRAVEN_DROP_ALL_USER_SCHEMAS=1  drop every non-system schema before
#                                     loading. Used by in-place full-instance
#                                     restore to wipe the live primary's
#                                     user data. System schemas (mysql,
#                                     information_schema, performance_schema,
#                                     sys) are never dropped.
#   BLOODRAVEN_REQUIRE_OFFLINE_MODE=1 refuse to run the destructive preflight
#                                     unless @@GLOBAL.offline_mode is ON. The
#                                     operator sets it to fence application
#                                     sessions during a full-instance restore.
#   BLOODRAVEN_RESET_REPLICATION=1    run STOP REPLICA; RESET REPLICA ALL
#                                     before loading. Used by in-place
#                                     full-instance restore on the active
#                                     primary so the incoming load does not
#                                     collide with the old replication
#                                     metadata.
#
# Optional server settings env (initFromBackup and full-instance
# restoreInPlace; absent = change no server setting for speed):
#   BLOODRAVEN_RESTORE_SETTINGS       JSON object, version 1:
#                                       v                  1
#                                       relaxReplaySync    commit without syncing
#                                                          each transaction during
#                                                          the binlog replay
#                                       redoCapacityBytes  redo log capacity to raise
#                                                          to for the load, 0 = leave
#                                       disableRedoLog     load without the InnoDB redo
#                                                          log (initFromBackup only)
#                                       configured         the group's own values,
#                                                          which are put back
#                                     See "Temporary server settings" below.
#
# Optional PITR env (enables post-load binlog replay; see
# site/content/docs/7.backup-and-restore/2.backup-restore.md):
#   BLOODRAVEN_PITR_MODE              timestamp or latest. Its presence turns
#                                     replay on.
#   BLOODRAVEN_PITR_STOP_DATETIME     the target, timestamp mode only, in the
#                                     canonical form 2006-01-02T15:04:05.000000Z
#                                     (the operator normalizes the spec).
#   BLOODRAVEN_PITR_ALLOW_PARTIAL     true accepts an archive with no
#                                     transaction at or after the target.
#   BLOODRAVEN_PITR_EXCLUDE_GTIDS     X, never replayed.
#   BLOODRAVEN_PITR_LOCAL_DIR         the staging directory the
#                                     `bloodraven pitr-download` init
#                                     container filled: coverage.json
#                                     (version 2) plus exactly the files it
#                                     lists.
#   BLOODRAVEN_PITR_EXPECTED_SOURCE_UID  the source group's UID, when known.
#   BLOODRAVEN_PITR_VERDICT_PATH      where the success verdict is written;
#                                     defaults to /dev/termination-log.
#   BLOODRAVEN_VERIFY_PITR_MODE       set by verification Jobs, which never
#                                     accept a Partial outcome.
#   BLOODRAVEN_TERMINATION_MESSAGE_LIMIT  the bytes the kubelet keeps of this
#                                     container's termination message: 12 KiB
#                                     shared by the pod's containers, at most
#                                     4 KiB each. The controller renders it
#                                     from the pod's container count; it
#                                     defaults to 3072, the share of the
#                                     largest PITR pod (dump-meta,
#                                     pitr-download, decrypt-download, main).
#
# Optional parallel replay env (initFromBackup with pointInTime; see "Parallel
# replay" below):
#   BLOODRAVEN_PITR_REPLAY_MODE       parallel or serial. Unset is serial too,
#                                     for restores the operator never replays
#                                     in parallel.
#   BLOODRAVEN_PITR_REPLAY_TOOL       the bloodraven binary, whose pitr-replay
#                                     command does the replay.
#   POD_IP                            where the target reaches this pod.
#   BLOODRAVEN_PITR_REPLAY_PORT       the port pitr-replay listens on.
#   BLOODRAVEN_PITR_RELAY_BUDGET      bytes of relay log it may keep on the
#                                     target.
#   BLOODRAVEN_PITR_AVOID_SERVER_IDS  the server ids of the group's sites.
#   BLOODRAVEN_PITR_REPLAY_SOURCE_CA  the CA file on the TARGET, by which it
#                                     verifies pitr-replay, and
#   BLOODRAVEN_PITR_REPLAY_TLS_CERT / _KEY  the certificate and key pitr-replay
#                                     serves: all three with spec.tls only.
import array
import bisect
import hashlib
import json
import os
import re
import shutil
import signal
import ssl
import subprocess
import sys
import tempfile
import time
import urllib.parse

import mysqlsh  # type: ignore


def _bool(name, default=False):
    v = os.environ.get(name)
    if v is None:
        return default
    return v.strip().lower() in ("1", "true", "yes", "on")


def _tls_options():
    """MySQL TLS options for this job, as (ssl_mode, ssl_ca).

    BLOODRAVEN_TLS is set by the operator whenever the failover group has
    spec.tls, which also means mysqld runs with
    require_secure_transport=ON. TLS-enabled jobs require the mounted CA
    to be present and usable so they cannot silently downgrade to an
    encrypted-but-unverified connection. PREFERRED (the client default)
    is kept for non-TLS groups so their behaviour is unchanged.
    """
    if not _bool("BLOODRAVEN_TLS"):
        return "PREFERRED", ""
    ca = (os.environ.get("BLOODRAVEN_TLS_CA_FILE") or "").strip()
    if not ca:
        raise RuntimeError(
            "BLOODRAVEN_TLS=1 requires BLOODRAVEN_TLS_CA_FILE"
        )
    try:
        # Validate before either mysqlsh or the PITR mysql client connects.
        ssl.create_default_context(cafile=ca)
    except (OSError, ssl.SSLError) as exc:
        raise RuntimeError(
            "BLOODRAVEN_TLS_CA_FILE is not a usable CA file: {}".format(exc)
        ) from exc
    return "VERIFY_CA", ca

def _host_port(addr, default_port=3306):
    if not addr:
        return addr, default_port
    if addr.startswith("["):
        close = addr.find("]")
        if close == -1:
            return addr, default_port
        host = addr[1:close]
        rest = addr[close + 1:]
        if rest.startswith(":"):
            try:
                return host, int(rest[1:])
            except ValueError:
                return host, default_port
        return host, default_port
    if ":" in addr:
        host, port = addr.rsplit(":", 1)
        try:
            return host, int(port)
        except ValueError:
            return addr, default_port
    return addr, default_port


def _read_cred_file(dirpath, key):
    path = os.path.join(dirpath, key)
    try:
        with open(path, "r") as f:
            return f.read().strip()
    except OSError:
        return None


def _read_mysql_cred_file(dirpath, key):
    """Preserve Secret contents, including whitespace and line endings."""
    try:
        with open(os.path.join(dirpath, key), "rb") as f:
            return f.read().decode("utf-8")
    except OSError:
        return None


def _int_env(name):
    try:
        return int(os.environ.get(name, "0") or "0")
    except ValueError:
        return 0


def _escape_token(value):
    return urllib.parse.quote(str(value or ""), safe="")


def _resolve_credentials():
    creds_dir = os.environ.get("BLOODRAVEN_MYSQL_CREDS_DIR")
    user = None
    password = None
    if creds_dir:
        user = _read_mysql_cred_file(creds_dir, "MYSQL_USER")
        password = _read_mysql_cred_file(creds_dir, "MYSQL_PASSWORD")
    if user is None:
        user = os.environ.get("MYSQL_USER")
    if password is None:
        password = os.environ.get("MYSQL_PASSWORD")
    if not user:
        print("BLOODRAVEN_LOAD_FAILED: no MYSQL_USER in creds dir or env",
              file=sys.stderr, flush=True)
        sys.exit(2)
    return user, password or ""


def _aws_creds_failed(msg):
    print("BLOODRAVEN_LOAD_FAILED: {}".format(msg), file=sys.stderr, flush=True)
    sys.exit(2)


def _configure_aws_creds_dir():
    """When BLOODRAVEN_AWS_CREDS_DIR is set, read the AWS_* files out of
    it and assemble a standard ~/.aws/credentials file so the AWS SDK
    inside mysqlsh's S3 client picks them up. The reconciler mounts the
    required credentialsSecretName here, so a missing key or an unwritable
    credentials file fails the job rather than letting the SDK fall back
    to ambient (instance profile / IRSA) credentials."""
    aws_dir = os.environ.get("BLOODRAVEN_AWS_CREDS_DIR")
    if not aws_dir:
        return
    access_key = _read_cred_file(aws_dir, "AWS_ACCESS_KEY_ID")
    secret_key = _read_cred_file(aws_dir, "AWS_SECRET_ACCESS_KEY")
    session = _read_cred_file(aws_dir, "AWS_SESSION_TOKEN")
    region = _read_cred_file(aws_dir, "AWS_REGION")
    if not access_key or not secret_key:
        _aws_creds_failed(
            "S3 credentials Secret mounted at {} must contain non-empty "
            "AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY".format(aws_dir))
    home = os.environ.get("HOME", "/tmp")
    aws_conf_dir = os.path.join(home, ".aws")
    try:
        os.makedirs(aws_conf_dir, exist_ok=True)
    except OSError as e:
        _aws_creds_failed("could not create {}: {}".format(aws_conf_dir, e))
    creds_path = os.path.join(aws_conf_dir, "credentials")
    lines = [
        "[default]",
        "aws_access_key_id = {}".format(access_key),
        "aws_secret_access_key = {}".format(secret_key),
    ]
    if session:
        lines.append("aws_session_token = {}".format(session))
    try:
        with open(creds_path, "w") as f:
            f.write("\n".join(lines) + "\n")
        os.chmod(creds_path, 0o600)
    except OSError as e:
        _aws_creds_failed("could not write {}: {}".format(creds_path, e))
    os.environ["AWS_SHARED_CREDENTIALS_FILE"] = creds_path
    if region and not os.environ.get("AWS_REGION"):
        os.environ["AWS_REGION"] = region


# --------------------------------------------------------------------
# In-place restore preflight: drop schemas / reset replication
# --------------------------------------------------------------------
#
# For in-place restore (spec.restoreInPlace) the target mysqld is
# already live and may hold either an older copy of the schema we are
# about to re-load (per-schema) or a full pre-restore dataset
# (full-instance). util.loadDump() will not replace existing objects,
# so we have to clear the target explicitly before calling it.
#
# These helpers are no-ops unless the corresponding env vars are set,
# so the bootstrap restore path (initFromBackup) continues to run
# against an empty datadir with no preflight side effects.

# System schemas that must never be dropped.
_SYSTEM_SCHEMAS = frozenset({
    "mysql",
    "information_schema",
    "performance_schema",
    "sys",
})


def _maybe_reset_replication(session):
    """STOP REPLICA; RESET REPLICA ALL on the target before loading.

    Used by in-place full-instance restore so the loaded dump cannot
    collide with the old replication metadata (e.g. a replication
    channel pointing at the peer site that is about to be re-cloned).
    """
    if not _bool("BLOODRAVEN_RESET_REPLICATION"):
        return
    print("BLOODRAVEN_RESET_REPLICATION_START", flush=True)
    # Both statements are best-effort. A MySQL instance that has never
    # been configured as a replica (no channel metadata — common for
    # the primary of a fresh-deployed failover group) will error on
    # either STOP REPLICA or RESET REPLICA ALL depending on the server
    # version, and a legitimate in-place restore against such a
    # primary must still succeed. We swallow the errors rather than
    # sniff specific error codes because the desired post-condition
    # ("replication metadata cleared") is already true in the
    # no-channel case.
    try:
        session.run_sql("STOP REPLICA")
    except Exception as e:  # noqa: BLE001
        print("BLOODRAVEN_RESET_REPLICATION_STOP_IGNORED: {}".format(e),
              flush=True)
    try:
        session.run_sql("RESET REPLICA ALL")
    except Exception as e:  # noqa: BLE001
        print("BLOODRAVEN_RESET_REPLICATION_RESET_IGNORED: {}".format(e),
              flush=True)
    print("BLOODRAVEN_RESET_REPLICATION_DONE", flush=True)


def _list_user_schemas(session):
    """Return every schema on the target minus the system schemas."""
    res = session.run_sql("SHOW DATABASES")
    rows = res.fetch_all()
    return [r[0] for r in rows if r[0] not in _SYSTEM_SCHEMAS]


def _drop_schemas(session, schemas):
    """DROP DATABASE IF EXISTS on each schema, refusing to touch the
    system schemas even if the caller accidentally lists one."""
    for s in schemas:
        if not s:
            continue
        if s in _SYSTEM_SCHEMAS:
            print("BLOODRAVEN_DROP_SKIPPED_SYSTEM_SCHEMA schema={}".format(s),
                  flush=True)
            continue
        print("BLOODRAVEN_DROP_SCHEMA schema={}".format(s), flush=True)
        session.run_sql("DROP DATABASE IF EXISTS `{}`".format(s.replace("`", "``")))


def _maybe_preflight_drops(session):
    """Perform any destructive pre-load cleanup requested via env vars.

    Supports two modes:
      - BLOODRAVEN_DROP_SCHEMAS: explicit comma-separated list.
      - BLOODRAVEN_DROP_ALL_USER_SCHEMAS=1: drop every non-system schema.

    Both can be set; the explicit list runs first for predictable
    logging, then the full-instance sweep picks up anything left."""
    explicit = os.environ.get("BLOODRAVEN_DROP_SCHEMAS", "").strip()
    if explicit:
        schemas = [s.strip() for s in explicit.split(",") if s.strip()]
        if schemas:
            print("BLOODRAVEN_DROP_SCHEMAS_START count={}".format(len(schemas)),
                  flush=True)
            _drop_schemas(session, schemas)
            print("BLOODRAVEN_DROP_SCHEMAS_DONE", flush=True)

    if _bool("BLOODRAVEN_DROP_ALL_USER_SCHEMAS"):
        user_schemas = _list_user_schemas(session)
        print("BLOODRAVEN_DROP_ALL_USER_SCHEMAS_START count={}".format(
              len(user_schemas)), flush=True)
        _drop_schemas(session, user_schemas)
        print("BLOODRAVEN_DROP_ALL_USER_SCHEMAS_DONE", flush=True)


# --------------------------------------------------------------------
# PITR: segment replay on top of the loaded dump (site/content/docs/
# 7.backup-and-restore/2.backup-restore.md, "Point-in-time recovery (PITR)")
# --------------------------------------------------------------------
#
# The `bloodraven dump-meta` and `bloodraven pitr-download` init containers
# have already identified the dump and the source archive, planned the
# replay (internal/pitrplan) and staged exactly the files the plan reads,
# with coverage.json version 2 beside them in BLOODRAVEN_PITR_LOCAL_DIR:
#
#   /pitr-binlogs/
#   ├── coverage.json
#   ├── a/mysql-bin.000010.<id>
#   └── b/mysql-bin.000004.<id>
#
# This script trusts none of it. Before the load it re-checks the plan's
# structure, digests and identity (_read_pitr_coverage), and its set algebra
# with the server's own GTID functions (_verify_pitr_plan, R1 and R3-R5).
# After the load it proves the loaded state is the plan's baseline (R2),
# replays every segment with `mysqlbinlog --include-gtids=<segment>
# --start-position=<the segment's first transaction>` into ONE mysql session
# (_run_pitr_segments, which admits a transaction only if its GTID_NEXT is
# in the segment and requires the emitted set to be exactly the segment's),
# and proves the result is exactly the
# target history minus the exclusions (_verify_pitr_result, R6). Only then
# does it write the verdict the controller certifies the Job from.

_PITR_STOP = re.compile(r"^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}\.[0-9]{6}Z$")
_ARCHIVE_ID = re.compile(r"^ar1-[a-z2-7]{26}$")
_SHA256 = re.compile(r"^[0-9a-f]{64}$")
_GTID_SET_CHARS = re.compile(r"^[0-9A-Za-z:,_-]*$")
_GTID_INTERVAL = re.compile(r"^([0-9]+)(?:-([0-9]+))?$")
_MYSQLSH_MYSQLBINLOG = "/usr/libexec/mysqlsh/mysqlbinlog"
# Binlog framing, for _check_segment_start: the common event header is 19
# bytes (type at 4, event size at 9, end position at 13); a GTID_LOG_EVENT
# body starts with flags (1), the source UUID (16) and the number (8).
_EVENT_HEADER_SIZE = 19
_GTID_LOG_EVENT = 33
_GTID_TAGGED_LOG_EVENT = 42
_GTID_BODY_SIZE = 1 + 16 + 8
_PITR_OUTCOMES = {"timestamp": ("TargetCovered", "Partial"), "latest": ("ArchiveHead",)}
# The verdict must fit this container's share of the kubelet's termination
# messages (_termination_limit) together with the RESULT line (bounded to
# 2 KiB of GTIDs) and the optional on-history line.
_VERDICT_MAX = 1024
_RESULT_GTIDS_MAX = 2048
_ON_HISTORY_GTIDS_MAX = 768
_TERMINATION_LIMIT_DEFAULT = 3072
# Log lines that carry a whole GTID set are bounded; a cut one ends with
# this marker, as pitr-download's do.
_LOG_GTIDS_MAX = 65536


def _termination_limit():
    """The bytes the kubelet keeps of this container's termination message.
    It divides 12 KiB among the pod's containers and keeps at most 4 KiB of
    each; the largest PITR pod has four (dump-meta, pitr-download,
    decrypt-download and this one), so 3072 is the default."""
    try:
        n = int(os.environ.get("BLOODRAVEN_TERMINATION_MESSAGE_LIMIT", "") or _TERMINATION_LIMIT_DEFAULT)
    except ValueError:
        n = _TERMINATION_LIMIT_DEFAULT
    if n <= 0:
        n = _TERMINATION_LIMIT_DEFAULT
    return min(n, 4096)


def _bounded_log(value, limit=_LOG_GTIDS_MAX):
    return value if len(value) <= limit else value[:limit] + "..."


def _write_termination(message, path=None, limit=3072):
    """Record a compact message for the controller. The kubelet keeps only
    the last 4096 bytes, so the stable reason comes first and stays short."""
    if len(message) > limit:
        message = message[:limit] + " ... (truncated; see container log)"
    try:
        with open(path or os.environ.get("BLOODRAVEN_TERMINATION_LOG", "/dev/termination-log"), "w") as f:
            f.write(message)
    except OSError:
        pass


def _fail(message):
    print(message, file=sys.stderr, flush=True)
    _write_termination(message)
    sys.exit(2)


class _PITRRefusal(Exception):
    """A refusal whose message starts with its token."""


def _gtid_normalize(value):
    return "".join(str(value or "").split())


def _gtid_count(value):
    """The number of GTIDs in a canonical set, tags included
    ("uuid:tag:1-5:7,uuid2:3" counts 7). Only used for reporting."""
    total = 0
    for member in _gtid_normalize(value).split(","):
        if not member:
            continue
        for part in member.split(":")[1:]:
            m = _GTID_INTERVAL.match(part)
            if m is None:
                continue  # a tag
            lo = int(m.group(1))
            hi = int(m.group(2) or lo)
            total += max(0, hi - lo + 1)
    return total


def _sql_text(session, sql, args):
    row = session.run_sql(sql, list(args)).fetch_one()
    return "" if row is None or row[0] is None else _gtid_normalize(row[0])


def _gtid_subtract(session, a, b):
    return _sql_text(session, "SELECT GTID_SUBTRACT(?, ?)", (a, b))


def _gtid_subset(session, a, b):
    row = session.run_sql("SELECT GTID_SUBSET(?, ?)", [a, b]).fetch_one()
    return row is not None and row[0] is not None and int(row[0]) == 1


def _gtid_equal(session, a, b):
    return _gtid_subset(session, a, b) and _gtid_subset(session, b, a)


def _gtid_intersect(session, a, b):
    return _gtid_subtract(session, a, _gtid_subtract(session, a, b))


def _gtid_union(*sets):
    return ",".join(_gtid_normalize(s) for s in sets if _gtid_normalize(s))


def _gtid_canonical(*sets):
    """The union of sets with each source's intervals merged, so a set
    accumulated over many segments stays as compact as MySQL would print
    it (F039)."""
    return _gtid_format(_gtid_intervals(_gtid_union(*sets)), limit=None)


def _gtid_cardinality(value):
    """The number of distinct GTIDs in a set."""
    return sum(hi - lo + 1 for ivs in _gtid_intervals(value).values() for lo, hi in ivs)


def _gtid_uuids(value):
    """The server UUIDs (lower case, tags dropped) a set names."""
    return {sid.split(":", 1)[0] for sid in _gtid_intervals(value)}


def _gtid_executed(session):
    return _sql_text(session, "SELECT @@global.gtid_executed", ())


def _pitr_request():
    """The replay the operator rendered, or None without PITR."""
    mode = os.environ.get("BLOODRAVEN_PITR_MODE", "").strip()
    if not mode:
        return None
    stop = os.environ.get("BLOODRAVEN_PITR_STOP_DATETIME", "").strip()
    if mode not in _PITR_OUTCOMES:
        _fail("PITRCoverageInvalid: unsupported BLOODRAVEN_PITR_MODE {!r}".format(mode))
    if mode == "timestamp" and not _PITR_STOP.match(stop):
        _fail("PITRCoverageInvalid: BLOODRAVEN_PITR_STOP_DATETIME {!r} is not a canonical microsecond UTC time".format(stop))
    if mode == "latest" and stop:
        _fail("PITRCoverageInvalid: latest mode has no stop time, but BLOODRAVEN_PITR_STOP_DATETIME is set")
    return {
        "mode": mode,
        "stop": stop if mode == "timestamp" else None,
        "allowPartial": os.environ.get("BLOODRAVEN_PITR_ALLOW_PARTIAL", "false") == "true",
        "excluded": _gtid_normalize(os.environ.get("BLOODRAVEN_PITR_EXCLUDE_GTIDS", "")),
        "localDir": os.environ.get("BLOODRAVEN_PITR_LOCAL_DIR", "/pitr-binlogs"),
        "expectedSourceUID": os.environ.get("BLOODRAVEN_PITR_EXPECTED_SOURCE_UID", "").strip(),
        "verification": os.environ.get("BLOODRAVEN_VERIFY_PITR_MODE", "none") not in ("", "none"),
    }


def _require(cond, message):
    if not cond:
        raise ValueError(message)


def _gtid_field(obj, key):
    value = obj[key]
    _require(isinstance(value, str), "{} must be a GTID set string".format(key))
    _require(_GTID_SET_CHARS.match(value) is not None, "{} is not a GTID set".format(key))
    return value


def _staged_files(local_dir):
    """Every regular file under local_dir except coverage.json, relative."""
    root = os.path.realpath(local_dir)
    found = set()
    for dirpath, _dirs, names in os.walk(root):
        for name in names:
            full = os.path.join(dirpath, name)
            rel = os.path.relpath(full, root)
            if rel == "coverage.json":
                continue
            _require(os.path.isfile(full) and not os.path.islink(full), "staged entry {} is not a regular file".format(rel))
            found.add(rel)
    return found


def _sha256_file(path):
    digest = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _check_segment_start(k, seg, entry):
    """A segment's startPosition must be the offset of a GTID event of its
    staged file. mysqlbinlog starts decoding there without checking: at
    another event of a transaction it would emit that transaction's body
    with no GTID_NEXT of its own, which mysql would run under whatever
    GTID_NEXT is in effect (seen with mysqlbinlog 9.7.1), and the per-
    segment GTID_NEXT check cannot see such a transaction. So before the
    load this checks the bytes: a GTID event is framed at that offset (its
    size fits the file and its end position is offset + size, as the server
    writes it), and an untagged one names a GTID the segment replays. The
    replay then proves the emitted set is exactly the segment's."""
    pos = seg.get("startPosition")
    _require(type(pos) is int, "segments[{}].startPosition is missing or not an integer (was coverage.json written by an older pitr-download?)".format(k))
    size = os.path.getsize(entry["_path"])
    _require(4 <= pos and pos + _EVENT_HEADER_SIZE <= size,
             "segments[{}].startPosition {} is outside its file {} ({} bytes)".format(k, pos, entry["path"], size))
    with open(entry["_path"], "rb") as f:
        f.seek(pos)
        event = f.read(_EVENT_HEADER_SIZE + _GTID_BODY_SIZE)
    kind = event[4]
    length = int.from_bytes(event[9:13], "little")
    end = int.from_bytes(event[13:17], "little")
    _require(kind in (_GTID_LOG_EVENT, _GTID_TAGGED_LOG_EVENT),
             "segments[{}].startPosition {} of {} is not a GTID event (event type {})".format(k, pos, entry["path"], kind))
    # The header's end position is 32 bits wide.
    _require(length >= _EVENT_HEADER_SIZE and pos + length <= size and end == (pos + length) & 0xFFFFFFFF,
             "segments[{}].startPosition {} of {} does not frame an event (size {}, end position {})".format(k, pos, entry["path"], length, end))
    if kind == _GTID_LOG_EVENT:
        _require(length >= _EVENT_HEADER_SIZE + _GTID_BODY_SIZE and len(event) == _EVENT_HEADER_SIZE + _GTID_BODY_SIZE,
                 "segments[{}].startPosition {} of {} is a truncated GTID event".format(k, pos, entry["path"]))
        sid = event[20:36].hex()
        gtid = "{}-{}-{}-{}-{}:{}".format(sid[0:8], sid[8:12], sid[12:16], sid[16:20], sid[20:32], int.from_bytes(event[36:44], "little"))
        _require(_SegmentCheck(seg["gtids"]).admit(gtid),
                 "segments[{}].startPosition {} of {} is the GTID event of {}, which the segment does not replay".format(k, pos, entry["path"], gtid))


def _read_pitr_coverage(req):
    """Load and re-validate coverage.json (§4.13 checks 1-6) without the
    server. Identity disagreements refuse PITRArchiveIdentityMismatch; every
    other failure refuses PITRCoverageInvalid."""
    local_dir = req["localDir"]
    try:
        with open(os.path.join(local_dir, "coverage.json")) as f:
            cov = json.load(f)
        _require(isinstance(cov, dict), "coverage must be an object")
        # 1. version
        _require(type(cov.get("version")) is int and cov["version"] == 2, "unsupported coverage version {!r}".format(cov.get("version")))
        # 3. a refusal is never replayed
        _require(cov.get("refusalReason", "") == "", "coverage records a refusal: {}".format(cov.get("refusalReason")))
        # 2. the request
        _require(cov.get("mode") == req["mode"], "coverage mode {!r} differs from the requested mode {!r}".format(cov.get("mode"), req["mode"]))
        _require(cov.get("stopTime") == req["stop"], "coverage stop time {!r} differs from the requested {!r}".format(cov.get("stopTime"), req["stop"]))
        _require(type(cov.get("allowPartial")) is bool and cov["allowPartial"] == req["allowPartial"], "coverage partial policy differs from the request")
        # 3. the outcome
        outcome = cov.get("outcome")
        _require(outcome in _PITR_OUTCOMES[req["mode"]], "outcome {!r} is not valid in {} mode".format(outcome, req["mode"]))
        if outcome == "Partial":
            _require(req["allowPartial"], "a Partial outcome was not authorized")
            _require(not req["verification"], "a verification does not accept a Partial outcome")
        if outcome == "TargetCovered":
            _require(isinstance(cov.get("witness"), dict) and cov["witness"].get("gtid"), "a TargetCovered plan names no witness")
        for key in ("baseline", "excluded", "lineage", "replay", "postStop", "divergent", "onHistoryExclusions", "lost"):
            _gtid_field(cov, key)
        _require(_gtid_normalize(cov["excluded"]) == req["excluded"], "coverage exclusions differ from BLOODRAVEN_PITR_EXCLUDE_GTIDS")
        # 5. staged files: paths under the staging directory, digests, set
        root = os.path.realpath(local_dir)
        files = cov.get("files")
        _require(isinstance(files, list), "files must be a list")
        listed = set()
        for i, entry in enumerate(files):
            _require(isinstance(entry, dict), "files[{}] must be an object".format(i))
            rel = entry.get("path")
            _require(isinstance(rel, str) and rel and not os.path.isabs(rel), "files[{}].path is invalid".format(i))
            full = os.path.realpath(os.path.join(root, rel))
            _require(os.path.commonpath([root, full]) == root and full != root, "files[{}].path escapes the staging directory".format(i))
            rel = os.path.relpath(full, root)
            _require(rel not in listed, "files[{}].path {} is listed twice".format(i, rel))
            _require(_SHA256.match(str(entry.get("sha256", ""))) is not None, "files[{}].sha256 is invalid".format(i))
            _require(isinstance(entry.get("site"), str) and entry["site"], "files[{}].site is empty".format(i))
            _require(isinstance(entry.get("name"), str) and entry["name"], "files[{}].name is empty".format(i))
            _gtid_field(entry, "previousGTIDs")
            _gtid_field(entry, "gtids")
            _require(os.path.isfile(full), "staged file {} is missing".format(rel))
            _require(_sha256_file(full) == entry["sha256"], "staged file {} differs from the verified archive object".format(rel))
            entry["_path"] = full
            listed.add(rel)
        staged = _staged_files(local_dir)
        _require(staged == listed, "staged files differ from coverage: unlisted {}, missing {}".format(sorted(staged - listed), sorted(listed - staged)))
        # 6. segments
        segments = cov.get("segments")
        _require(isinstance(segments, list), "segments must be a list")
        transactions = 0
        for k, seg in enumerate(segments):
            _require(isinstance(seg, dict), "segments[{}] must be an object".format(k))
            _require(type(seg.get("file")) is int and 0 <= seg["file"] < len(files), "segments[{}].file is out of range".format(k))
            _require(_gtid_normalize(_gtid_field(seg, "gtids")) != "", "segments[{}] includes no GTID".format(k))
            _gtid_field(seg, "startPredecessors")
            _require(type(seg.get("transactions")) is int and seg["transactions"] > 0, "segments[{}].transactions is invalid".format(k))
            # Each GTID is one transaction: a count that disagrees would
            # only be found after the segment is streamed (F154).
            _require(seg["transactions"] == _gtid_cardinality(seg["gtids"]),
                     "segments[{}] counts {} transactions but includes {} GTIDs".format(k, seg["transactions"], _gtid_cardinality(seg["gtids"])))
            _check_segment_start(k, seg, files[seg["file"]])
            transactions += seg["transactions"]
        _require(type(cov.get("replayedTransactionCount")) is int and cov["replayedTransactionCount"] == transactions,
                 "replayedTransactionCount differs from the segments' transactions")
        sites = cov.get("sites")
        _require(isinstance(sites, list) and all(isinstance(x, str) and x for x in sites), "sites must be a list of names")
        archive, dump = cov.get("archive"), cov.get("dump")
        _require(isinstance(archive, dict) and isinstance(dump, dict), "archive and dump must be objects")
        _require(_ARCHIVE_ID.match(str(archive.get("archiveID", ""))) is not None, "archive.archiveID is malformed")
        _require(archive.get("encryptionMode") in ("None", "Passphrase"), "archive.encryptionMode is invalid")
        source = archive.get("source")
        _require(isinstance(source, dict) and source.get("uid") and source.get("namespace") and source.get("name"), "archive.source is incomplete")
    except (OSError, ValueError, KeyError, TypeError, AttributeError) as e:
        _fail("PITRCoverageInvalid: {}".format(e))
    # 4. identity
    if source["uid"] != dump.get("sourceUID"):
        _fail("PITRArchiveIdentityMismatch: the archive was created by group uid {} but the dump was taken from uid {}".format(source["uid"], dump.get("sourceUID")))
    if req["expectedSourceUID"] and source["uid"] != req["expectedSourceUID"]:
        _fail("PITRArchiveIdentityMismatch: the archive was created by group uid {}, but the restored backup's source group is uid {}".format(source["uid"], req["expectedSourceUID"]))
    if dump.get("pitrArchiveID") and dump["pitrArchiveID"] != archive["archiveID"]:
        _fail("PITRArchiveIdentityMismatch: the dump was stamped with archive {} but the plan read archive {}".format(dump["pitrArchiveID"], archive["archiveID"]))
    return cov


def _resolve_mysqlbinlog():
    """D-32: PATH first (mysqlsh puts its libexec on it), then mysqlsh's
    bundled copy; without either, replay is unsupported."""
    found = shutil.which("mysqlbinlog")
    if found:
        return found
    if os.path.isfile(_MYSQLSH_MYSQLBINLOG) and os.access(_MYSQLSH_MYSQLBINLOG, os.X_OK):
        return _MYSQLSH_MYSQLBINLOG
    _fail("PITRReplayUnsupported: no mysqlbinlog on PATH or at {}".format(_MYSQLSH_MYSQLBINLOG))


def _verify_pitr_plan(session, cov):
    """R1 and R3-R5 with the server's GTID functions. They depend only on the
    plan, so they run before the load touches the target; R4 takes E0 as the
    plan's baseline, which R2 proves after the load."""
    baseline, excluded, lineage = cov["baseline"], cov["excluded"], cov["lineage"]
    replay = cov["replay"]
    segments = cov["segments"]
    try:
        # R1: disjoint segments whose union is replay = lineage ∖ baseline ∖ excluded.
        union = ""
        for k, seg in enumerate(segments):
            overlap = _gtid_intersect(session, seg["gtids"], union)
            if overlap:
                raise _PITRRefusal("PITRCoverageInvalid: R1: segment {} repeats {}".format(k, overlap))
            union = _gtid_canonical(union, seg["gtids"])
        if not _gtid_equal(session, union, replay):
            raise _PITRRefusal("PITRCoverageInvalid: R1: the segments replay {} but the plan's replay set is {}".format(union, replay))
        want = _gtid_subtract(session, _gtid_subtract(session, lineage, baseline), excluded)
        if not _gtid_equal(session, replay, want):
            raise _PITRRefusal("PITRCoverageInvalid: R1: replay {} is not lineage minus baseline minus excluded ({})".format(replay, want))
        # R6 refuses a replayed server that holds anything staged after
        # the stop; a plan whose history already holds some of it can be
        # refused before the load (F159).
        conflict = _gtid_intersect(session, cov["postStop"], _gtid_subtract(session, lineage, excluded))
        if conflict:
            raise _PITRRefusal("PITRCoverageInvalid: R6: postStop holds {}, which the target history replays".format(conflict))
        # R3
        if not _gtid_subset(session, baseline, lineage):
            raise _PITRRefusal("PITRCoverageInvalid: R3: the baseline holds {}, outside the lineage".format(_gtid_subtract(session, baseline, lineage)))
        common = _gtid_intersect(session, baseline, excluded)
        if common:
            raise _PITRRefusal("PITRExcludeIntersectsBackup: excludeGtids holds {}, which the backup already contains".format(common))
        for key in ("divergent", "lost", "onHistoryExclusions"):
            if not _gtid_subset(session, cov[key], excluded):
                raise _PITRRefusal("PITRCoverageInvalid: R3: {} holds {}, which is not excluded".format(key, _gtid_subtract(session, cov[key], excluded)))
        # R4: every segment starts where the previous one left the server,
        # and is a range of its own file: its GTIDs are the file's, none
        # precedes its start, and its start lies inside the file.
        applied = baseline
        files = cov["files"]
        for k, seg in enumerate(segments):
            start = _gtid_subtract(session, seg["startPredecessors"], excluded)
            if not _gtid_equal(session, start, applied):
                raise _PITRRefusal("PITRCoverageInvalid: R4: segment {} starts after {} but the server will hold {}".format(k, start, applied))
            entry = files[seg["file"]]
            outside = _gtid_subtract(session, seg["gtids"], entry["gtids"])
            if outside:
                raise _PITRRefusal("PITRCoverageInvalid: R4: segment {} replays {}, which its file {} does not hold".format(k, outside, entry["path"]))
            again = _gtid_intersect(session, seg["gtids"], seg["startPredecessors"])
            if again:
                raise _PITRRefusal("PITRCoverageInvalid: R4: segment {} replays {}, which precede its own start".format(k, again))
            if not _gtid_subset(session, entry["previousGTIDs"], seg["startPredecessors"]) or \
                    not _gtid_subset(session, seg["startPredecessors"], _gtid_union(entry["previousGTIDs"], entry["gtids"])):
                raise _PITRRefusal("PITRCoverageInvalid: R4: segment {} starts after {}, which is no position of its file {}".format(k, seg["startPredecessors"], entry["path"]))
            applied = _gtid_canonical(applied, seg["gtids"])
        # R5
        if cov["outcome"] in ("ArchiveHead", "Partial") and not _gtid_normalize(replay):
            raise _PITRRefusal("PITRNoArchivedReplay: nothing is archived beyond the backup")
    except _PITRRefusal as e:
        _fail(str(e))
    except Exception as e:  # noqa: BLE001
        _fail("PITRCoverageInvalid: cannot check the plan with the server's GTID functions: {}".format(e))


def _other_target_server(session):
    """Why the session is not known to be on the server the operator created
    this Job for, "" when it is. Another one, a new data directory say, is one
    nobody cleans up after this Job. An operator that does not name it renders
    no variable."""
    want = os.environ.get("BLOODRAVEN_RESTORE_TARGET_SERVER_UUID", "").strip().lower()
    if not want:
        return ""
    try:
        row = session.run_sql("SELECT @@server_uuid").fetch_one()
        uuid = "" if row is None or row[0] is None else str(row[0]).strip().lower()
    except Exception as e:  # noqa: BLE001
        return "cannot confirm that the target is the server {} this Job was created for ({})".format(want, e)
    if uuid != want:
        return "the target is the server {}, not {}, which this Job was created for".format(uuid or "unknown", want)
    return ""


def _verify_target_server(session, outcome):
    other = _other_target_server(session)
    if other:
        _fail("BLOODRAVEN_RESTORE_TARGET_REPLACED: {}; {}".format(other, outcome))


def _target_local_gtids(session, cov):
    """The target's own history before the load (F004). A fresh restore
    target may already hold transactions it executed itself: the image's
    initialization, or the operator's credential reconcile (CREATE USER,
    GRANT) on the writable target before the restore Job loads it. The load
    (updateGtidSet "replace") keeps them beside the dump's set, so R2 and R6
    expect them too, exactly. They must be the target server's own: any
    other server's transaction means the target is not fresh, and a target
    UUID that the plan names could collide with replayed transactions."""
    try:
        executed = _gtid_executed(session)
        row = session.run_sql("SELECT @@server_uuid").fetch_one()
        uuid = "" if row is None or row[0] is None else str(row[0]).strip().lower()
    except Exception as e:  # noqa: BLE001
        _fail("PITRCoverageInvalid: cannot read the target's gtid_executed and server_uuid before the load: {}".format(e))
    if not executed:
        return ""
    foreign = sorted(_gtid_uuids(executed) - {uuid})
    if not uuid or foreign:
        _fail("PITRCoverageInvalid: the restore target already holds transactions of other servers ({}); a point-in-time restore needs a fresh target: "
              "empty it (or recreate its PVC) and retry".format(",".join(foreign) or executed))
    named = set()
    for key in ("baseline", "lineage", "excluded", "postStop", "divergent", "lost", "onHistoryExclusions"):
        named |= _gtid_uuids(cov[key])
    if uuid in named:
        _fail("PITRCoverageInvalid: the restore target's server_uuid {} is a server of the restored history; its own transactions ({}) would collide with "
              "the replay; give the target a new server_uuid (an empty datadir) and retry".format(uuid, executed))
    print("BLOODRAVEN_PITR_TARGET_LOCAL gtids={}".format(_bounded_log(executed)), flush=True)
    return executed


def _verify_pitr_baseline(session, cov, local=""):
    """R2: the loaded server's gtid_executed is the plan's baseline (E0) and
    the target's own transactions from before the load. Returns it."""
    try:
        executed = _gtid_executed(session)
        want = _gtid_union(cov["baseline"], local)
        if not _gtid_equal(session, executed, want):
            _fail("PITRCoverageInvalid: R2: the loaded dump holds {} but the plan starts from {}{}".format(
                executed, cov["baseline"], " and the target's own {}".format(local) if local else ""))
    except SystemExit:
        raise
    except Exception as e:  # noqa: BLE001
        _fail("PITRCoverageInvalid: cannot read the loaded dump's gtid_executed: {}".format(e))
    return executed


def _open_check_session(conn, what):
    """A fresh session for a proof after a long step (the load, the
    replay): the main session may have outlived wait_timeout meanwhile
    (F038). A failure to connect is an operational failure, not a
    mismatch."""
    try:
        return mysqlsh.globals.shell.open_session(conn)
    except Exception as e:  # noqa: BLE001
        _fail("BLOODRAVEN_PITR_FAILED: cannot open a session to {}: {}".format(what, e))


def _mysql_replay_command(host, port, user):
    # --skip-reconnect: a client that reconnected to a restarted server would
    # go on past transactions the server lost.
    cmd = ["mysql", "--binary-mode", "--skip-reconnect", "-h", host, "-P", str(port), "-u", user]
    # The C client defaults to --ssl-mode=PREFERRED; match the mysqlsh
    # session instead of relying on that default.
    ssl_mode, ssl_ca = _tls_options()
    if ssl_mode != "PREFERRED":
        cmd.append("--ssl-mode=" + ssl_mode)
        if ssl_ca:
            cmd.append("--ssl-ca=" + ssl_ca)
    return cmd


def _kill(proc):
    try:
        proc.send_signal(signal.SIGKILL)
    except (OSError, ValueError):
        pass
    try:
        proc.wait()
    except Exception:  # noqa: BLE001
        pass


_GTID_NEXT = re.compile(rb"^SET @@SESSION\.GTID_NEXT= '([^']*)'")
# mysqlbinlog prints each GTID event as a "#<date> <time> server id …
# end_log_pos … GTID …" comment header, then version-gated "/*!…*/" and
# "# …" lines, then the GTID_NEXT assignment. Only an assignment in that
# position is a transaction boundary: a statement's text may hold a line
# that reads like one (F156).
_GTID_EVENT_HEADER = re.compile(rb"^#[0-9]{6} +[0-9]{1,2}:[0-9]{2}:[0-9]{2} server id [0-9]+ +end_log_pos [0-9]+ .*\t(?:GTID|Anonymous_GTID)\t")


def _gtid_intervals(value):
    """A GTID set as {source id: sorted, merged [(lo, hi)]}, the source id
    being the lower-case "uuid" or "uuid:tag"."""
    out = {}
    for member in _gtid_normalize(value).split(","):
        if not member:
            continue
        parts = member.split(":")
        uuid = parts[0].lower()
        sid = uuid
        for part in parts[1:]:
            m = _GTID_INTERVAL.match(part)
            if m is None:
                sid = uuid + ":" + part.lower()
                continue
            lo = int(m.group(1))
            out.setdefault(sid, []).append((lo, int(m.group(2) or lo)))
    for sid, ivs in out.items():
        ivs.sort()
        merged = []
        for lo, hi in ivs:
            if merged and lo <= merged[-1][1] + 1:
                merged[-1] = (merged[-1][0], max(hi, merged[-1][1]))
            else:
                merged.append((lo, hi))
        out[sid] = merged
    return out


def _gtid_format(intervals, limit=512):
    text = ",".join(sid + "".join(":{}".format(lo) if lo == hi else ":{}-{}".format(lo, hi) for lo, hi in intervals[sid])
                    for sid in sorted(intervals))
    return text if limit is None or len(text) <= limit else text[:limit] + "..."


class _SegmentCheck:
    """P6: what mysqlbinlog actually emits for a segment, from the GTID_NEXT
    assignments in its output, must be exactly the segment's set: each one
    is checked before its transaction reaches mysql, and the whole set
    after the segment. The emitted GTIDs are kept as merged intervals per
    source, compact for the long runs a segment holds (F155)."""

    def __init__(self, gtids):
        self.want = _gtid_intervals(gtids)
        self.starts = {sid: [lo for lo, _ in ivs] for sid, ivs in self.want.items()}
        self.seen = {}
        self.count = 0
        self.repeated = False

    def admit(self, gtid):
        sid, _, gno = gtid.rpartition(":")
        sid = sid.lower()
        if not gno.isdigit() or sid not in self.want:
            return False
        n = int(gno)
        i = bisect.bisect_right(self.starts[sid], n) - 1
        if i < 0 or n > self.want[sid][i][1]:
            return False
        self.count += 1
        starts, ends = self.seen.setdefault(sid, (array.array("q"), array.array("q")))
        j = bisect.bisect_right(starts, n) - 1
        if j >= 0 and n <= ends[j]:
            self.repeated = True
        elif j >= 0 and ends[j] + 1 == n:
            ends[j] = n
            if j + 1 < len(starts) and starts[j + 1] == n + 1:
                ends[j] = ends[j + 1]
                del starts[j + 1]
                del ends[j + 1]
        elif j + 1 < len(starts) and starts[j + 1] == n + 1:
            starts[j + 1] = n
        else:
            starts.insert(j + 1, n)
            ends.insert(j + 1, n)
        return True

    def emitted(self):
        """The emitted set as intervals, and whether any GTID repeated."""
        return {sid: list(zip(starts, ends)) for sid, (starts, ends) in self.seen.items()}, self.repeated


# mysql reads its input ahead of the statements it runs, so the segment a
# failure is reported against is where it was detected; the failing
# statement may be from an earlier segment (F158).
_DETECTED_AT = "segment is where the failure was detected; the failing statement may be from an earlier segment"


def _run_pitr_segments(host, port, user, password, cov, mysqlbinlog):
    """Replay every segment, in order, into ONE mysql session. If any
    mysqlbinlog fails, cannot start, or emits a transaction its segment
    does not replay, mysql is SIGKILLed before it can commit what it has
    buffered of a partial stream (closing stdin would let it run that)."""
    segments = cov["segments"]
    files = cov["files"]
    print("BLOODRAVEN_PITR_START mode={} stop={} segments={} transactions={}".format(
          cov["mode"], cov.get("stopTime") or "none", len(segments), cov["replayedTransactionCount"]), flush=True)
    if not segments:
        print("BLOODRAVEN_PITR_COMPLETE segments=0", flush=True)
        return
    env = dict(os.environ)
    # MYSQL_PWD keeps the password off argv and procfs.
    env["MYSQL_PWD"] = password
    try:
        mysql = subprocess.Popen(_mysql_replay_command(host, port, user), stdin=subprocess.PIPE, env=env)
    except OSError as e:
        _fail("BLOODRAVEN_PITR_FAILED: cannot start mysql: {}".format(e))
    for k, seg in enumerate(segments):
        entry = files[seg["file"]]
        label = entry["site"] + "/" + entry["name"]
        print("BLOODRAVEN_PITR_SEGMENT k={} file={} gtids={} transactions={}".format(
              k, _escape_token(label), _gtid_count(seg["gtids"]), seg["transactions"]), flush=True)
        check = _SegmentCheck(seg["gtids"])
        try:
            # --start-position is the offset of the segment's first
            # transaction (_check_segment_start), so the file is not
            # decoded from its start; mysqlbinlog still reads the file's
            # FORMAT_DESCRIPTION event and emits its BINLOG statement.
            binlog = subprocess.Popen([mysqlbinlog, "--include-gtids=" + _gtid_normalize(seg["gtids"]),
                                       "--start-position={}".format(seg["startPosition"]), entry["_path"]],
                                      stdout=subprocess.PIPE)
        except OSError as e:
            # E2BIG, ENOENT, EACCES: nothing of this segment reached mysql.
            _kill(mysql)
            _fail("BLOODRAVEN_PITR_FAILED: cannot start mysqlbinlog for segment={}: {}".format(k, e))
        broken = None
        unexpected = None
        header = False
        try:
            for line in binlog.stdout:
                if header and line.startswith(b"SET @@SESSION.GTID_NEXT="):
                    header = False
                    m = _GTID_NEXT.match(line)
                    value = m.group(1).decode("ascii", "replace") if m else line[:200].decode("ascii", "replace").strip()
                    if value.upper() != "AUTOMATIC" and not check.admit(value):
                        unexpected = value
                        break
                elif header:
                    header = line.startswith(b"/*!") or line.startswith(b"# ")
                else:
                    header = _GTID_EVENT_HEADER.match(line) is not None
                mysql.stdin.write(line)
        except OSError as e:  # BrokenPipeError, ConnectionResetError, a read error
            broken = e
        finally:
            binlog.stdout.close()
        if unexpected is not None:
            _kill(binlog)
            _kill(mysql)
            _fail("PITRReplayMismatch: segment {} ({}): mysqlbinlog emitted {}, which the segment does not replay".format(k, label, unexpected))
        if broken is not None:
            # mysql may still be running and waiting for input (a read
            # error on mysqlbinlog's output); it must not run what it has
            # buffered, so it is killed unless it already exited (F157).
            _kill(binlog)
            try:
                rc = mysql.wait(timeout=5)
            except subprocess.TimeoutExpired:
                _kill(mysql)
                rc = mysql.returncode
            _fail("BLOODRAVEN_PITR_FAILED: mysql exit={} segment={} ({}; {})".format(rc, k, _DETECTED_AT, broken))
        rc = binlog.wait()
        if rc != 0:
            _kill(mysql)
            _fail("BLOODRAVEN_PITR_FAILED: mysqlbinlog exit={} segment={}".format(rc, k))
        emitted, repeated = check.emitted()
        if repeated or emitted != check.want or check.count != seg["transactions"]:
            _kill(mysql)
            _fail("PITRReplayMismatch: segment {} ({}): mysqlbinlog emitted {} transactions ({}{}) but the segment replays {} ({})".format(
                k, label, check.count, _gtid_format(emitted), ", some twice" if repeated else "", seg["transactions"], _gtid_format(check.want)))
    try:
        mysql.stdin.close()
    except OSError:
        pass
    rc = mysql.wait()
    if rc != 0:
        _fail("BLOODRAVEN_PITR_FAILED: mysql exit={} segment={} ({})".format(rc, len(segments) - 1, _DETECTED_AT))
    print("BLOODRAVEN_PITR_COMPLETE segments={}".format(len(segments)), flush=True)


# --------------------------------------------------------------------
# Parallel replay
# --------------------------------------------------------------------
#
# The operator offers it for initFromBackup only. `bloodraven pitr-replay`
# serves the planned transactions of the staged files to the target as a
# replication source, and the target's replication channel bloodraven_pitr
# applies them with several workers. It replaces _run_pitr_segments and nothing
# else: R1 to R6, the durability of the replay and the verdict stay the same.
#
# It is an optimisation. Whatever it does not support is replayed serially, but
# only while nothing was started: pitr-replay says so with exit code 3, and
# this script then proves for itself that the channel is absent and
# gtid_executed is still what R2 proved. After any other exit there is no
# second way: the restore fails.
#
# A channel that is left behind goes on changing the target. Until it is
# confirmed gone nothing here puts the server's settings back; the operator
# removes the channel first and then does that.

_REPLAY_CHANNEL = "bloodraven_pitr"
_REPLAY_SERIAL, _REPLAY_FAILED_CLEAN = 3, 4  # pitr-replay's exit codes


def _replay_channel_present(session):
    """Whether the target has the channel, running or not. SHOW REPLICA STATUS
    lists it whatever performance_schema is set to."""
    result = session.run_sql("SHOW REPLICA STATUS")
    names = [str(name).lower() for name in result.get_column_names()]
    rows = result.fetch_all()
    if not rows:
        return False
    channel = names.index("channel_name")
    return any(str(row[channel]).lower() == _REPLAY_CHANNEL for row in rows)


def _refuse_replay_channel(session):
    """Before the load. The operator removes such a channel before it creates
    the Job; one that is there now can change the target at any time."""
    try:
        present = _replay_channel_present(session)
    except Exception as e:  # noqa: BLE001
        _fail("BLOODRAVEN_PITR_FAILED: cannot read the target's replication channels, which needs REPLICATION CLIENT; nothing was loaded: {}".format(e))
    if present:
        _fail("BLOODRAVEN_PITR_FAILED: the target has the replication channel {} of an earlier restore; nothing was loaded".format(_REPLAY_CHANNEL))


def _cannot_remove_channel(session):
    """Why this account could not remove the channel once it is there, or
    None. An account that may create it but lacks RELOAD would fail a restore
    that succeeds serially, and the operator, which uses the same account,
    could not repair it. The server checks the privilege before it looks for
    the channel, which is known to be absent."""
    try:
        session.run_sql("RESET REPLICA ALL FOR CHANNEL '{}'".format(_REPLAY_CHANNEL))
        return "the server removed a replication channel that was not there"
    except Exception as e:  # noqa: BLE001
        if "(3074)" in str(e):  # ER_REPLICA_CHANNEL_DOES_NOT_EXIST
            return None
        return "this account cannot remove a replication channel: {}".format(e)


def _parallel_command(host, port, cov_dir, server_uuid, base_gtids):
    """pitr-replay's command line. Raises ValueError when something it needs
    was not rendered."""
    env = {}
    for name in ("REPLAY_TOOL", "REPLAY_PORT", "RELAY_BUDGET", "AVOID_SERVER_IDS"):
        env[name] = os.environ.get("BLOODRAVEN_PITR_" + name, "").strip()
        _require(env[name], "BLOODRAVEN_PITR_{} is not set".format(name))
    pod_ip = os.environ.get("POD_IP", "").strip()
    _require(pod_ip, "POD_IP is not set")
    cmd = [env["REPLAY_TOOL"], "pitr-replay",
           "--coverage", os.path.join(cov_dir, "coverage.json"), "--dir", cov_dir,
           "--target-host", host, "--target-port", str(port),
           "--advertise-host", pod_ip, "--listen-port", env["REPLAY_PORT"],
           "--server-uuid", server_uuid, "--base-gtids", base_gtids,
           "--relay-budget", env["RELAY_BUDGET"], "--avoid-server-ids", env["AVOID_SERVER_IDS"]]
    ssl_mode, ssl_ca = _tls_options()
    if ssl_mode != "PREFERRED":
        cmd += ["--target-ca", ssl_ca]
        for name, flag in (("SOURCE_CA", "--source-ca"), ("TLS_CERT", "--tls-cert"), ("TLS_KEY", "--tls-key")):
            value = os.environ.get("BLOODRAVEN_PITR_REPLAY_" + name, "").strip()
            _require(value, "BLOODRAVEN_PITR_REPLAY_{} is not set".format(name))
            cmd += [flag, value]
    return cmd


def _run_replay_tool(cmd, env):
    """(exit code, last line of its stderr, whether SIGTERM arrived); the exit
    code is None if it could not be started. The kubelet signals this process
    only, so SIGTERM is passed on, and the tool gets to remove its channel."""
    proc = None
    signals = []

    def forward(signum, _frame):
        signals.append(signum)
        if proc is not None:
            proc.send_signal(signum)

    previous = signal.signal(signal.SIGTERM, forward)
    try:
        try:
            proc = subprocess.Popen(cmd, stderr=subprocess.PIPE, env=env)
        except OSError as e:
            return None, "cannot start pitr-replay: {}".format(e), bool(signals)
        last = ""
        try:
            if signals:  # it arrived before proc was set
                proc.send_signal(signals[0])
            for line in iter(lambda: proc.stderr.readline(65536), b""):
                line = line.decode("utf-8", "replace").rstrip()
                print(line, file=sys.stderr, flush=True)
                last = line or last
            return proc.wait(), last, bool(signals)
        except Exception as e:  # noqa: BLE001
            _kill(proc)
            return -signal.SIGKILL, "cannot follow it: {}".format(e), bool(signals)
    finally:
        signal.signal(signal.SIGTERM, signal.SIG_DFL if previous is None else previous)


def _replay_serially(reason):
    print("BLOODRAVEN_PITR_SERIAL reason={}".format(json.dumps(reason)), file=sys.stderr, flush=True)
    return False


def _run_parallel_replay(host, port, user, password, conn, cov_dir, base, settings):
    """Replay the plan through the channel. Returns whether it was replayed:
    False leaves the target as R2 proved it, for the serial replay. base is
    the gtid_executed R2 proved."""
    if settings.boot is None:
        return _replay_serially("cannot prove that the server does not restart during the replay")
    tmp = None
    try:
        tmp = tempfile.mkdtemp(prefix="pitr-replay-")
        base_file = os.path.join(tmp, "base-gtids")
        with open(base_file, "w") as f:
            f.write(base)
        cmd = _parallel_command(host, port, cov_dir, settings.boot[0], base_file)
        # From here on the channel may exist.
        settings.channel_unknown = True
        rc, last, stopped = _run_replay_tool(cmd, dict(os.environ, MYSQL_USER=user, MYSQL_PWD=password))
    except (OSError, ValueError, RuntimeError) as e:
        settings.channel_unknown = False
        return _replay_serially(str(e))
    finally:
        if tmp:
            shutil.rmtree(tmp, ignore_errors=True)
    if rc is None:
        _replay_serially(last)
        rc = _REPLAY_SERIAL

    def fail(what):
        _fail("BLOODRAVEN_PITR_FAILED: pitr-replay exit={}{}{}{}".format(
            rc, " after SIGTERM" if stopped else "", what, ": " + last if last else ""))

    if rc not in (0, _REPLAY_SERIAL, _REPLAY_FAILED_CLEAN):
        # A statement of the tool may still take effect on the server, so a
        # read here would prove nothing.
        fail("; the operator removes its replication channel {}".format(_REPLAY_CHANNEL))
    try:
        session = mysqlsh.globals.shell.open_session(conn)
        # Another server's answer says nothing about the one that was replayed.
        _verify_target_server(session, "what pitr-replay (exit={}) left on that server is not known".format(rc))
        present = _replay_channel_present(session)
    except Exception as e:  # noqa: BLE001
        fail(", but cannot confirm that its replication channel {} is gone ({})".format(_REPLAY_CHANNEL, e))
    if present:
        fail(", but its replication channel {} is still there; the operator removes it".format(_REPLAY_CHANNEL))
    settings.channel_unknown = False
    if rc == 0:
        return True
    if rc == _REPLAY_FAILED_CLEAN or stopped:
        fail("")
    try:
        executed = _gtid_executed(session)
        unchanged = _gtid_equal(session, executed, base)
    except Exception as e:  # noqa: BLE001
        fail(", but cannot confirm that it changed nothing ({})".format(e))
    if not unchanged:
        fail(", but gtid_executed is {} and was {} before it".format(_bounded_log(executed, 512), _bounded_log(base, 512)))
    return False


def _verify_pitr_result(session, cov, local=""):
    """R6: the server holds exactly the target history minus X (and the
    target's own transactions from before the load), and nothing staged
    after the stop or outside the history. Returns S. A failure to read the
    server is operational, not a mismatch (F038)."""
    try:
        executed = _gtid_executed(session)
        want = _gtid_union(_gtid_subtract(session, cov["lineage"], cov["excluded"]), local)
        if not _gtid_equal(session, executed, want):
            raise _PITRRefusal("PITRReplayMismatch: R6: replay left gtid_executed {} but the target history minus excludeGtids{} is {} (missing {}, extra {})".format(
                executed, " plus the target's own transactions" if local else "", want, _gtid_subtract(session, want, executed), _gtid_subtract(session, executed, want)))
        leaked = _gtid_intersect(session, executed, _gtid_union(cov["postStop"], cov["divergent"]))
        if leaked:
            raise _PITRRefusal("PITRReplayMismatch: R6: replay applied {}, which is after the stop or outside the target history".format(leaked))
    except _PITRRefusal as e:
        _fail(str(e))
    except Exception as e:  # noqa: BLE001
        _fail("BLOODRAVEN_PITR_FAILED: cannot read the replayed gtid_executed to prove the replay (R6): {}".format(e))
    return executed


def _print_pitr_findings(cov):
    if cov["outcome"] == "Partial":
        print("BLOODRAVEN_PITR_PARTIAL requested={} newest={}".format(
              cov.get("stopTime"), cov.get("newestReplayedCommitTime") or "none"), flush=True)
    divergent = _gtid_normalize(cov["divergent"])
    if divergent:
        print("BLOODRAVEN_PITR_DIVERGENT count={}".format(_gtid_count(divergent)), flush=True)
        print("BLOODRAVEN_PITR_DIVERGENT_SET gtids={}".format(_bounded_log(divergent)), flush=True)
    on_history = _gtid_normalize(cov["onHistoryExclusions"])
    if on_history:
        print("BLOODRAVEN_PITR_ON_HISTORY_EXCLUSIONS gtids={}".format(_bounded_log(on_history)), flush=True)


def _bounded(items, limit=8):
    items = list(items)
    if len(items) > limit:
        items = items[:limit] + ["+{}".format(len(items) - limit)]
    return ",".join(items)


def _pitr_verdict_message(cov, executed, limit=None):
    """The controller certifies a PITR Job only from this message, read from
    the main container's termination message. It is written last, after
    every check and the replay. Line 1 is the verdict (≤ 1 KiB); line 2
    carries S, or only its digest when S is longer than 2 KiB; line 3, when
    present, carries the on-history exclusions. The whole message fits the
    kubelet's share for this container (limit): the optional on-history
    line goes first, then S gives way to its digest; no line is ever cut
    (F040)."""
    limit = limit or _termination_limit()
    segments, files = cov["segments"], cov["files"]
    used = sorted({seg["file"] for seg in segments})
    last = ""
    if segments:
        entry = files[segments[-1]["file"]]
        last = entry["site"] + "/" + entry["name"]
    archive = cov["archive"]
    executed_sha = hashlib.sha256(executed.encode("utf-8")).hexdigest()

    def verdict(sites):
        return " ".join([
            "BLOODRAVEN_PITR_VERDICT",
            "v=2",
            "mode={}".format(cov["mode"]),
            "stop={}".format(_escape_token(cov.get("stopTime") or "")),
            "outcome={}".format(cov["outcome"]),
            "archive={}".format(archive["archiveID"]),
            "encryptionMode={}".format(archive["encryptionMode"]),
            "sourceUID={}".format(_escape_token(archive["source"]["uid"])),
            "sourceNamespace={}".format(_escape_token(archive["source"]["namespace"])),
            "sourceName={}".format(_escape_token(archive["source"]["name"])),
            "segments={}".format(len(segments)),
            "files={}".format(len(used)),
            "transactions={}".format(int(cov["replayedTransactionCount"])),
            "lastFile={}".format(_escape_token(last)),
            "newest={}".format(_escape_token(cov.get("newestReplayedCommitTime") or "")),
            "divergent={}".format(_gtid_count(cov["divergent"])),
            "onHistoryExcluded={}".format(_gtid_count(cov["onHistoryExclusions"])),
            "executedSha256={}".format(executed_sha),
            "sites={}".format(_escape_token(sites)),
        ])

    line = verdict(_bounded(cov["sites"]))
    if len(line) > _VERDICT_MAX:
        line = verdict("+{}".format(len(cov["sites"])))
    if len(line) > _VERDICT_MAX:
        _fail("PITRCoverageInvalid: the verdict exceeds {} bytes".format(_VERDICT_MAX))
    digest_line = "BLOODRAVEN_PITR_RESULT v=1 executedSha256={}".format(executed_sha)
    result = digest_line
    if len(executed) <= _RESULT_GTIDS_MAX:
        result = "BLOODRAVEN_PITR_RESULT v=1 executed={}".format(executed)
    on_history = _gtid_normalize(cov["onHistoryExclusions"])
    extra = []
    if on_history and len(on_history) <= _ON_HISTORY_GTIDS_MAX:
        extra = ["BLOODRAVEN_PITR_ON_HISTORY_EXCLUSIONS gtids={}".format(on_history)]
    for lines in ([line, result] + extra, [line, result], [line, digest_line]):
        message = "\n".join(lines)
        if len(message.encode("utf-8")) <= limit:
            return message
    _fail("PITRCoverageInvalid: the verdict exceeds the {}-byte termination message".format(limit))


def _write_pitr_verdict(cov, executed):
    message = _pitr_verdict_message(cov, executed)
    print(message.split("\n")[1], flush=True)
    # Already within the container's share: written whole, never cut.
    _write_termination(message, os.environ.get("BLOODRAVEN_PITR_VERDICT_PATH"), limit=len(message))


# --------------------------------------------------------------------
# local_infile: a hard precondition of the load
# --------------------------------------------------------------------
#
# util.loadDump() loads table data with LOAD DATA LOCAL INFILE, which the
# server rejects unless the global system variable local_infile is ON.
# Production primaries run with the hardened MySQL 8 default local_infile
# =OFF, so the load simply cannot succeed there until it is enabled.
#
# That makes it a PRECONDITION, not a best-effort nicety: it is enabled
# and verified BEFORE the destructive preflight runs. Enabling it after
# the drops (or letting a failed enable through) is what dropped a live
# schema and then failed inside load_dump() with "local_infile disabled
# in server" — the schema was gone with nothing to reload it from. If it
# cannot be turned on we abort while the data is still intact.
#
# The prior value is put back once the load finishes, so the security
# posture outside the load window is unchanged. The verification path
# already starts its throwaway mysqld with --local-infile=1, so there the
# value reads back ON and this is a no-op with nothing to restore.


def _read_local_infile(session):
    """Return @@GLOBAL.local_infile as 1/0, or None if it cannot be read."""
    try:
        row = session.run_sql("SELECT @@GLOBAL.local_infile").fetch_one()
    except Exception as e:  # noqa: BLE001
        print("BLOODRAVEN_LOCAL_INFILE_READ_FAILED: {}".format(e),
              file=sys.stderr, flush=True)
        return None
    if not row or row[0] is None:
        return None
    try:
        return int(row[0])
    except (TypeError, ValueError):
        # Some builds report ON/OFF rather than 1/0.
        return 1 if str(row[0]).strip().upper() in ("ON", "1", "TRUE") else 0


def _prepare_local_infile(session, state):
    """Guarantee @@GLOBAL.local_infile=ON before anything destructive runs.

    Returns the value to restore after the load (0), or None when the server
    was already ON and there is nothing to put back. Exits(2) — with NOTHING
    yet dropped — when the variable cannot be read, enabled, or verified,
    because a load that is certain to fail must not be preceded by a DROP.
    """
    prev = _read_local_infile(session)
    if prev is None:
        print("BLOODRAVEN_LOCAL_INFILE_UNAVAILABLE: cannot read "
              "@@GLOBAL.local_infile; refusing to run a destructive restore "
              "whose load would then fail", file=sys.stderr, flush=True)
        sys.exit(2)
    state["previous"] = prev
    if prev == 1:
        # Already ON — nothing to change and nothing to restore.
        return None

    try:
        session.run_sql("SET GLOBAL local_infile=ON")
    except Exception as e:  # noqa: BLE001
        print("BLOODRAVEN_LOCAL_INFILE_UNAVAILABLE: cannot enable "
              "local_infile (the restore user needs SYSTEM_VARIABLES_ADMIN): "
              "{}".format(e), file=sys.stderr, flush=True)
        sys.exit(2)

    # Read it back: a SET that did not stick would put us right back in the
    # drop-then-fail hole this check exists to prevent.
    if _read_local_infile(session) != 1:
        print("BLOODRAVEN_LOCAL_INFILE_UNAVAILABLE: local_infile is still OFF "
              "after SET GLOBAL local_infile=ON", file=sys.stderr, flush=True)
        sys.exit(2)

    print("BLOODRAVEN_LOCAL_INFILE_ENABLED prev=OFF", flush=True)
    return prev


def _require_offline_mode(session):
    """Exit(2), with nothing dropped, when BLOODRAVEN_REQUIRE_OFFLINE_MODE is
    set and @@GLOBAL.offline_mode is not ON: the operator's application fence
    is missing, so connected applications would race the DROP and load."""
    if not _bool("BLOODRAVEN_REQUIRE_OFFLINE_MODE"):
        return
    try:
        row = session.run_sql("SELECT @@GLOBAL.offline_mode").fetch_one()
        on = bool(row) and str(row[0]).strip().upper() in ("1", "ON", "TRUE")
    except Exception as e:  # noqa: BLE001
        print("BLOODRAVEN_OFFLINE_FENCE_MISSING: cannot read "
              "@@GLOBAL.offline_mode: {}".format(e), file=sys.stderr, flush=True)
        sys.exit(2)
    if not on:
        print("BLOODRAVEN_OFFLINE_FENCE_MISSING: @@GLOBAL.offline_mode is OFF; "
              "refusing to drop schemas while application sessions can connect",
              file=sys.stderr, flush=True)
        sys.exit(2)
    print("BLOODRAVEN_OFFLINE_FENCE_OK", flush=True)


def _claim_full_restore(session):
    if not _bool("BLOODRAVEN_RESTORE_EXECUTION_LOCK"):
        return
    # The session remains open until the loader has finished. A second pod
    # cannot mutate this mysqld while the first pod holds the lock.
    deadline = int(os.environ.get("BLOODRAVEN_RESTORE_JOB_DEADLINE", "7200"))
    session_timeout = min(31536000, deadline + 300)
    session.run_sql("SET SESSION wait_timeout = ?, SESSION interactive_timeout = ?",
                    [session_timeout, session_timeout])
    row = session.run_sql("SELECT GET_LOCK('bloodraven_in_place_restore', 0)").fetch_one()
    if not row or row[0] != 1:
        raise RuntimeError("another full-instance loader already holds the execution lock")
    row = session.run_sql("SELECT @@GLOBAL.event_scheduler").fetch_one()
    if not row or row[0] not in ("OFF", "DISABLED"):
        raise RuntimeError("event_scheduler is enabled; refusing to drop schemas")
    row = session.run_sql(
        "SELECT COUNT(*) FROM performance_schema.threads WHERE NAME = 'thread/sql/event_worker'"
    ).fetch_one()
    if not row or row[0] != 0:
        raise RuntimeError("an event worker is still running; refusing to drop schemas")


def _restore_local_infile(session, prev):
    """Restore @@GLOBAL.local_infile to the value _prepare_local_infile
    captured. No-op when prev is None (unchanged / already ON)."""
    if prev is None:
        return
    want = "ON" if prev == 1 else "OFF"
    session.run_sql("SET GLOBAL local_infile={}".format(want))
    if _read_local_infile(session) != prev:
        raise RuntimeError("local_infile readback did not match restored value {}".format(want))
    print("BLOODRAVEN_LOCAL_INFILE_RESTORED value={}".format(want), flush=True)


# --------------------------------------------------------------------
# Temporary server settings
# --------------------------------------------------------------------
#
# BLOODRAVEN_RESTORE_SETTINGS lets the script change server settings that make
# the restore faster, on a target no application can reach:
#
#   - the redo log capacity, raised before the load;
#   - the InnoDB redo log itself, off for the load of an empty new server
#     only. A mysqld that dies meanwhile refuses to start again, so its data
#     directory has to be discarded, which costs nothing but this load;
#   - sync_binlog=0, and innodb_flush_log_at_trx_commit=2 where it is 1, for
#     the binlog replay only. The flush setting never becomes 0: a mysqld that
#     dies would then keep GTIDs in its binlog whose rows InnoDB lost, and R6
#     compares GTIDs only.
#
# The values put back are the configured ones the operator rendered, never
# what the server held before: after a killed attempt that is the temporary
# value. Changing a setting is an optimisation, so failing to is a warning.
# Failing to put a sync setting back fails the restore: the server would go
# live losing acknowledged commits in a crash. So does a redo log that stays
# off, for the same reason and because CLONE refuses such a server. A redo log
# that stays larger loses nothing, so that is a warning too. The operator puts
# back what is left, and everything a SIGKILLed script never got to.
#
# While syncing is relaxed a crash can lose transactions the server had
# acknowledged. The replay therefore counts only if the server started once
# from before the change until after R6, and only after everything it wrote was
# flushed to disk (_flush_logs). A parallel replay needs the same proof of one
# start, relaxed or not.

_SETTINGS_KEYS = {"v", "relaxReplaySync", "redoCapacityBytes", "disableRedoLog", "configured"}
_SETTINGS_CONFIGURED = {
    "sync_binlog": re.compile(r"[0-9]{1,10}"),
    "innodb_flush_log_at_trx_commit": re.compile(r"[012]"),
    "innodb_redo_log_capacity": re.compile(r"DEFAULT|[0-9]{1,15}"),
}
_SYNC_SETTINGS = ("sync_binlog", "innodb_flush_log_at_trx_commit")
_REDO_SETTING = "innodb_redo_log_capacity"
_REDO_LEFT = "cannot put the redo log capacity back; the operator does"
# The server rounds the redo log capacity down to whole MiB.
_REDO_UNIT = 1024 * 1024
_REDO_DEFAULT = 100 * _REDO_UNIT  # what DEFAULT sets
# The server's start time is its clock less Uptime, read apart, so it can
# differ by a second or two within one boot, if a sample took no longer than
# _BOOT_SAMPLE_SECONDS.
_BOOT_TOLERANCE = 2
_BOOT_SAMPLE_SECONDS = 1
_BOOT_TRIES = 3  # before the replay, which can also run with full syncing
_BOOT_PROOF_SECONDS = 60  # after it, when no proof costs the whole restore
_CLOCK_DRIFT = 0.001


def _restore_settings():
    """The parsed BLOODRAVEN_RESTORE_SETTINGS, or None when it is absent.
    Anything but a well-formed version 1 document fails the restore while
    the target is untouched."""
    raw = os.environ.get("BLOODRAVEN_RESTORE_SETTINGS")
    if raw is None:
        return None
    try:
        doc = json.loads(raw)
        _require(isinstance(doc, dict), "not an object")
        _require(type(doc.get("v")) is int and doc["v"] == 1, "unsupported version {!r}".format(doc.get("v")))
        _require(set(doc) == _SETTINGS_KEYS, "unexpected or missing fields: {}".format(sorted(set(doc) ^ _SETTINGS_KEYS)))
        _require(type(doc["relaxReplaySync"]) is bool, "relaxReplaySync is not a boolean")
        _require(type(doc["redoCapacityBytes"]) is int and doc["redoCapacityBytes"] >= 0, "redoCapacityBytes is not a size")
        _require(type(doc["disableRedoLog"]) is bool, "disableRedoLog is not a boolean")
        # A crash would cost a live server its data directory.
        _require(not doc["disableRedoLog"] or not (os.environ.get("BLOODRAVEN_DROP_SCHEMAS", "").strip() or _bool("BLOODRAVEN_DROP_ALL_USER_SCHEMAS")),
                 "disableRedoLog is only for a new server, not for a restore in place")
        configured = doc["configured"]
        _require(isinstance(configured, dict) and set(configured) == set(_SETTINGS_CONFIGURED), "configured does not name exactly {}".format(sorted(_SETTINGS_CONFIGURED)))
        for name, pattern in _SETTINGS_CONFIGURED.items():
            _require(isinstance(configured[name], str) and pattern.fullmatch(configured[name]), "configured.{} is {!r}".format(name, configured[name]))
    except ValueError as e:
        _fail("BLOODRAVEN_RESTORE_SETTINGS_INVALID: {}".format(e))
    return doc


def _read_global(session, name):
    row = session.run_sql("SELECT @@GLOBAL." + name).fetch_one()
    if row is None or row[0] is None:
        raise RuntimeError("{} reads as NULL".format(name))
    return int(row[0])


def _global_status(session, name):
    """A status variable, or None. SHOW needs no performance_schema grant."""
    row = session.run_sql("SHOW GLOBAL STATUS LIKE '{}'".format(name)).fetch_one()
    return None if row is None or row[1] is None else str(row[1]).strip()


class _SlowSample(RuntimeError):
    pass


def _server_boot(session):
    """((server_uuid, start time in Unix seconds, uptime), begin, end): the
    server's boot, and when it was read on this process's clock. Raises on a
    sample that took too long to compare."""
    begin = time.monotonic()
    uptime = _global_status(session, "Uptime")
    row = session.run_sql("SELECT @@server_uuid, UNIX_TIMESTAMP()").fetch_one()
    if not uptime or row is None or not row[0] or row[1] is None:
        raise RuntimeError("the server does not report its server_uuid and uptime")
    end = time.monotonic()
    if end - begin > _BOOT_SAMPLE_SECONDS:
        raise _SlowSample("reading them took {:.1f}s, more than {}s".format(end - begin, _BOOT_SAMPLE_SECONDS))
    return (str(row[0]).strip().lower(), int(row[1]) - int(uptime), int(uptime)), begin, end


def _redo_log_enabled(session):
    value = (_global_status(session, "Innodb_redo_log_enabled") or "").upper()
    if value not in ("ON", "OFF"):
        raise RuntimeError("the server does not report whether its InnoDB redo log is enabled")
    return value == "ON"


def _flush_logs(session):
    """Sync what InnoDB and the binlog hold in memory or in the page cache.
    NO_WRITE_TO_BINLOG: a logged FLUSH would add a GTID that R6 refuses."""
    session.run_sql("FLUSH NO_WRITE_TO_BINLOG ENGINE LOGS")
    session.run_sql("FLUSH NO_WRITE_TO_BINLOG BINARY LOGS")


def _settings_warning(what, error):
    print("BLOODRAVEN_RESTORE_SETTINGS_WARNING: {}: {}".format(what, error), file=sys.stderr, flush=True)


class _ServerSettings:
    """The temporary settings of one restore. Every method does nothing
    without a settings document."""

    def __init__(self, doc, conn):
        self.doc = doc
        self.conn = conn
        self.redo_pending = False  # the redo log may be left raised
        self.boot = None  # set while the replay needs its proof
        self.boot_read = 0.0  # when boot was read, on this process's clock
        self.sync_pending = False  # a sync setting may be left to put back
        self.redo_off = False  # the redo log may be left disabled
        self.relaxed = False  # commit syncing may have been relaxed
        self.channel_unknown = False  # the replay channel may be there

    def _new_session(self):
        """A session of its own, for a change. The first one may have ended
        since, and the address may lead to another server."""
        session = mysqlsh.globals.shell.open_session(self.conn)
        other = _other_target_server(session)
        if other:
            raise RuntimeError(other)
        return session

    def raise_redo(self, session):
        """Only from the server's default, which the put-back sets again.
        The raised size itself is what a killed attempt left. Any other one
        was set at runtime or with SET PERSIST, and nothing could put it
        back."""
        want = self.doc["redoCapacityBytes"] if self.doc else 0
        if not want:
            return
        try:
            have = _read_global(session, _REDO_SETTING)
            left = have == want // _REDO_UNIT * _REDO_UNIT
            if left or have != _REDO_DEFAULT:
                self.redo_pending = left
                print("BLOODRAVEN_RESTORE_REDO_CAPACITY_KEPT bytes={}".format(have), flush=True)
                return
            self.redo_pending = True
            session.run_sql("SET GLOBAL {}={}".format(_REDO_SETTING, want))
            print("BLOODRAVEN_RESTORE_REDO_CAPACITY_RAISED from={} to={}".format(have, want), flush=True)
        except Exception as e:  # noqa: BLE001
            _settings_warning("cannot raise the redo log capacity; loading with the configured one", e)

    def disable_redo_log(self, session):
        """Only on a server without user schemas. A server that refuses
        loads with its redo log on. One that holds schemas never loads with
        it off: a crash would cost those too."""
        if not self.doc or not self.doc["disableRedoLog"]:
            return
        try:
            schemas = _list_user_schemas(session)
            # OFF already: an earlier attempt was killed.
            self.redo_off = not _redo_log_enabled(session)
            if schemas:
                self._require_redo_log(session)
                print("BLOODRAVEN_RESTORE_REDO_LOG_KEPT schemas={}".format(len(schemas)), flush=True)
                return
            self.redo_off = True
            session.run_sql("ALTER INSTANCE DISABLE INNODB REDO_LOG")
            print("BLOODRAVEN_RESTORE_REDO_LOG_DISABLED", flush=True)
        except Exception as e:  # noqa: BLE001
            _settings_warning("cannot turn the InnoDB redo log off for the load", e)

    def _enable_redo_log(self, session):
        """ENABLE returns once everything the load wrote is flushed, which
        can take a while."""
        if not self.redo_off:
            return
        if not _redo_log_enabled(session):
            session.run_sql("ALTER INSTANCE ENABLE INNODB REDO_LOG")
            if not _redo_log_enabled(session):
                raise RuntimeError("the InnoDB redo log is still disabled after ALTER INSTANCE ENABLE INNODB REDO_LOG")
            print("BLOODRAVEN_RESTORE_REDO_LOG_ENABLED", flush=True)
        self.redo_off = False

    def load_done(self):
        """Right after the load, before anything is proven or replayed: a
        server whose redo log does not come back fails the restore. On a new
        session, as the load may have outlasted the main one."""
        if not self.redo_off:
            return
        self._require_redo_log()

    def _require_redo_log(self, session=None):
        try:
            self._enable_redo_log(session or self._new_session())
        except Exception as e:  # noqa: BLE001
            _fail("BLOODRAVEN_RESTORE_SETTINGS_PUT_BACK_FAILED: cannot turn the InnoDB redo log back on: {}".format(e))

    @staticmethod
    def _sample_boot(session):
        for left in reversed(range(_BOOT_TRIES)):
            try:
                boot, _, since = _server_boot(session)
                break
            except _SlowSample:
                if not left:
                    raise
        # verify_same_boot could miss a restart this soon after a start.
        _require(boot[2] > _BOOT_TOLERANCE, "the server started only {}s ago".format(boot[2]))
        return boot, since

    def watch_boot(self, session):
        """For a parallel replay, which must run within one start of the
        server also when nothing is relaxed. Leaves boot None if that cannot
        be proven later."""
        if self.boot is None:
            try:
                self.boot, self.boot_read = self._sample_boot(session)
            except Exception as e:  # noqa: BLE001
                _settings_warning("cannot prove a parallel replay", e)

    def relax_sync(self, session):
        if not self.doc or not self.doc["relaxReplaySync"]:
            return
        self.sync_pending = True
        try:
            boot, since = self._sample_boot(session)
            # Also proves, before anything depends on it, that this account
            # may flush.
            _flush_logs(session)
        except Exception as e:  # noqa: BLE001
            _settings_warning("cannot prove a relaxed replay; replaying with the configured commit syncing", e)
            return
        # From here on the replay needs the proof, even if a SET fails: it
        # may have taken effect.
        self.boot, self.boot_read = boot, since
        self.relaxed = True
        try:
            session.run_sql("SET GLOBAL sync_binlog=0")
            if _read_global(session, "innodb_flush_log_at_trx_commit") == 1:
                session.run_sql("SET GLOBAL innodb_flush_log_at_trx_commit=2")
            print("BLOODRAVEN_RESTORE_SYNC_RELAXED", flush=True)
        except Exception as e:  # noqa: BLE001
            _settings_warning("cannot relax commit syncing for the replay", e)

    def _ensure(self, session, name):
        want = int(self.doc["configured"][name])
        if _read_global(session, name) == want:
            return
        session.run_sql("SET GLOBAL {}={}".format(name, want))
        have = _read_global(session, name)
        if have != want:
            raise RuntimeError("{} reads {} after it was set to {}".format(name, have, want))

    def _ensure_redo(self, session):
        """Only a raise is undone: this run's, or the same one left by a
        killed attempt. Any other value is somebody else's. The server
        shrinks the log in the background."""
        raised = self.doc["redoCapacityBytes"] // _REDO_UNIT * _REDO_UNIT
        have = _read_global(session, _REDO_SETTING)
        if have != raised:
            return
        want = self.doc["configured"][_REDO_SETTING]
        session.run_sql("SET GLOBAL {}={}".format(_REDO_SETTING, want))
        have = _read_global(session, _REDO_SETTING)
        if want == "DEFAULT":
            ok = have != raised
        else:
            ok = have in (int(want), int(want) // _REDO_UNIT * _REDO_UNIT)
        if not ok:
            raise RuntimeError("{} reads {} after it was set to {}".format(_REDO_SETTING, have, want))

    def _pending(self):
        return self.redo_off or self.sync_pending or self.redo_pending

    def put_back(self, session):
        """Set and read back the configured values, every one even if
        another fails. Raises when the redo log or a sync setting is not in
        place."""
        errors = []
        try:
            self._enable_redo_log(session)
        except Exception as e:  # noqa: BLE001
            errors.append(str(e))
        if self.sync_pending:
            for name in _SYNC_SETTINGS:
                try:
                    self._ensure(session, name)
                except Exception as e:  # noqa: BLE001
                    errors.append(str(e))
            self.sync_pending = bool(errors)
        if self.redo_pending:
            try:
                self._ensure_redo(session)
                self.redo_pending = False
            except Exception as e:  # noqa: BLE001
                _settings_warning(_REDO_LEFT, e)
        if errors:
            raise RuntimeError("; ".join(errors))
        if not self._pending():
            print("BLOODRAVEN_RESTORE_SETTINGS_PUT_BACK", flush=True)

    def finish(self, session=None):
        """The successful path: put everything back, then make what a relaxed
        replay wrote durable. A sync setting that is not back fails the
        restore. Without a session it opens one: the load may have outlasted
        the main session."""
        if not self._pending():
            return
        try:
            if session is None:
                session = self._new_session()
            self.put_back(session)
        except Exception as e:  # noqa: BLE001
            if self.sync_pending:
                _fail("BLOODRAVEN_RESTORE_SETTINGS_PUT_BACK_FAILED: {}".format(e))
            _settings_warning(_REDO_LEFT, e)
        if self.relaxed:
            try:
                _flush_logs(session)
            except Exception as e:  # noqa: BLE001
                _fail("BLOODRAVEN_PITR_FAILED: cannot flush the replayed transactions to disk: {}".format(e))

    def verify_same_boot(self, session):
        """After R6: the server that proved the replay is the one that ran
        all of it, so no crash lost part of it meanwhile. Its start time must
        be the same, and its uptime must have grown by the time that passed
        here: a clock step could make the start time of another boot match."""
        if self.boot is None:
            return
        deadline = time.monotonic() + _BOOT_PROOF_SECONDS
        while True:
            try:
                session = session or mysqlsh.globals.shell.open_session(self.conn)
                (uuid, started, uptime), read, _ = _server_boot(session)
                break
            except Exception as e:  # noqa: BLE001
                if time.monotonic() >= deadline:
                    _fail("BLOODRAVEN_PITR_FAILED: cannot prove that the server did not restart during the replay: {}".format(e))
                if not isinstance(e, _SlowSample):
                    session = None  # it may be gone
            time.sleep(1)
        elapsed = read - self.boot_read
        # The script and the server may run on nodes whose clocks drift apart.
        grown = uptime - self.boot[2] >= elapsed - _BOOT_TOLERANCE - elapsed * _CLOCK_DRIFT
        if uuid != self.boot[0] or abs(started - self.boot[1]) > _BOOT_TOLERANCE or not grown:
            _fail("BLOODRAVEN_PITR_FAILED: the server restarted during the replay, or its clock was set back (server_uuid {} started at {} with uptime {}s, "
                  "before the replay {} at {} with uptime {}s, {:.0f}s earlier); "
                  "a crash can lose replayed rows: empty the target and retry".format(
                      uuid, started, uptime, *self.boot, elapsed))

    def abandon(self):
        """One more try, best effort, at whatever is still left when the
        restore ends, failed or not. The operator puts back the rest."""
        if not self._pending():
            return
        if self.channel_unknown:
            _settings_warning("the configured settings are left for the operator to put back",
                              "the replication channel {} is not confirmed gone".format(_REPLAY_CHANNEL))
            return
        try:
            session = self._new_session()
            self.put_back(session)
            session.close()
        except Exception as e:  # noqa: BLE001
            _settings_warning("cannot put the configured settings back; the operator does", e)
            if self.redo_off:
                print("BLOODRAVEN_RESTORE_REDO_LOG_LEFT_DISABLED: if mysqld died during the load, it does not start again with this data directory "
                      "(MY-013598): discard it and restore again", file=sys.stderr, flush=True)


def _target_coordinates(session):
    gtid = ""
    try:
        row = session.run_sql("SELECT @@global.gtid_executed").fetch_one()
        if row and row[0] is not None:
            gtid = str(row[0]).replace("\n", "")
    except Exception as e:  # noqa: BLE001
        print("BLOODRAVEN_COORDINATES_GTID_IGNORED: {}".format(e), flush=True)

    binlog_file = ""
    binlog_pos = 0
    try:
        try:
            row = session.run_sql("SHOW BINARY LOG STATUS").fetch_one()
        except Exception:  # noqa: BLE001
            row = session.run_sql("SHOW MASTER STATUS").fetch_one()
        if row:
            binlog_file = str(row[0] or "")
            binlog_pos = int(row[1] or 0)
    except Exception as e:  # noqa: BLE001
        print("BLOODRAVEN_COORDINATES_BINLOG_IGNORED: {}".format(e), flush=True)
    return gtid, binlog_file, binlog_pos


def _print_restore_complete(session):
    target_gtid, target_file, target_pos = _target_coordinates(session)
    parts = [
        "BLOODRAVEN_RESTORE_COMPLETE",
        "sourceSizeBytes={}".format(_int_env("BLOODRAVEN_SOURCE_SIZE_BYTES")),
        "sourceGtidExecuted={}".format(_escape_token(os.environ.get("BLOODRAVEN_SOURCE_GTID_EXECUTED", ""))),
        "sourceBinlogFile={}".format(_escape_token(os.environ.get("BLOODRAVEN_SOURCE_BINLOG_FILE", ""))),
        "sourceBinlogPos={}".format(_int_env("BLOODRAVEN_SOURCE_BINLOG_POS")),
        "targetGtidExecuted={}".format(_escape_token(target_gtid)),
        "targetBinlogFile={}".format(_escape_token(target_file)),
        "targetBinlogPos={}".format(target_pos),
    ]
    print(" ".join(parts), flush=True)


# --------------------------------------------------------------------
# Main
# --------------------------------------------------------------------


def _load(session, input_url, opts, settings):
    """Everything destructive: the in-place preflight and the dump load."""
    # util.loadDump() needs @@GLOBAL.local_infile=ON. Establish that FIRST:
    # everything below this line is destructive, and a load that cannot
    # possibly succeed must not be preceded by a DROP. Exits(2) here leave
    # the target untouched. The prior value is put back in the finally,
    # which also runs on the sys.exit(2) paths below, so a hardened primary
    # ends up OFF again whatever happens.
    local_infile_state = {"previous": None}
    try:
        _claim_full_restore(session)
        _prepare_local_infile(session, local_infile_state)
        # Destructive preflight for in-place restore. The bootstrap restore
        # path does not set any of the triggering env vars, so these are
        # no-ops outside of spec.restoreInPlace.
        _require_offline_mode(session)
        try:
            _maybe_reset_replication(session)
            _maybe_preflight_drops(session)
        except Exception as e:  # noqa: BLE001
            print("BLOODRAVEN_PREFLIGHT_FAILED: {}".format(e), file=sys.stderr,
                  flush=True)
            sys.exit(2)

        # After the drops, which free the space the larger log takes.
        settings.raise_redo(session)
        settings.disable_redo_log(session)
        try:
            mysqlsh.globals.util.load_dump(input_url, opts)
        except Exception as e:  # noqa: BLE001
            print("BLOODRAVEN_LOAD_FAILED: {}".format(e), file=sys.stderr,
                  flush=True)
            sys.exit(2)
    finally:
        _restore_local_infile(session, local_infile_state["previous"])

    print("BLOODRAVEN_LOAD_COMPLETE input={}".format(input_url), flush=True)


def main():
    settings_doc = _restore_settings()
    host = os.environ["BLOODRAVEN_MYSQL_HOST"]
    input_url = os.environ["BLOODRAVEN_INPUT_URL"]
    user, password = _resolve_credentials()

    opts = json.loads(os.environ.get("BLOODRAVEN_LOAD_OPTIONS") or "{}")

    bucket = os.environ.get("BLOODRAVEN_S3_BUCKET")
    if bucket:
        opts["s3BucketName"] = bucket
    endpoint = os.environ.get("BLOODRAVEN_S3_ENDPOINT_OVERRIDE")
    if endpoint:
        opts["s3EndpointOverride"] = endpoint

    # mysqlsh writes its default `load-progress.<uid>.json` beside the dump:
    # impossible on the read-only local mounts, and unwanted in an S3 backup
    # prefix. Both Job builders set BLOODRAVEN_LOAD_PROGRESS_FILE="" to
    # disable tracking; when the variable is set the caller owns progressFile.
    progress_file = os.environ.get("BLOODRAVEN_LOAD_PROGRESS_FILE")
    if progress_file is not None:
        opts["progressFile"] = progress_file

    _configure_aws_creds_dir()

    host_only, port = _host_port(host)
    _ssl_mode, _ssl_ca = _tls_options()
    conn = {
        "host": host_only,
        "port": port,
        "user": user,
        "password": password,
        "ssl-mode": _ssl_mode,
    }
    if _ssl_ca:
        conn["ssl-ca"] = _ssl_ca

    # Every coverage refusal is known before the load: validate it while the
    # target is still untouched.
    pitr = _pitr_request()
    coverage = None
    mysqlbinlog = None
    if pitr is not None:
        coverage = _read_pitr_coverage(pitr)
        if coverage["segments"]:
            mysqlbinlog = _resolve_mysqlbinlog()

    print("BLOODRAVEN_LOAD_START host={} input={}".format(host, input_url),
          flush=True)

    mysqlsh.globals.shell.connect(conn)

    session = mysqlsh.globals.session
    _verify_target_server(session, "nothing was loaded")
    # Set only for initFromBackup, the one restore that ever creates the
    # channel. It comes first: with the channel there, what the target holds
    # is not final, and emptying it would not help.
    replay_mode = os.environ.get("BLOODRAVEN_PITR_REPLAY_MODE", "").strip()
    serial_reason = None
    if replay_mode:
        _refuse_replay_channel(session)
        if replay_mode != "parallel":
            serial_reason = "the replay mode is {}".format(replay_mode)
    local = ""
    if coverage is not None:
        # The plan's set algebra, before anything destructive runs, and
        # the target's own history the load will keep.
        _verify_pitr_plan(session, coverage)
        local = _target_local_gtids(session, coverage)

    settings = _ServerSettings(settings_doc, conn)
    try:
        _load(session, input_url, opts, settings)
        settings.load_done()

        # Optional PITR replay on top of the loaded dump. Each proof runs on
        # a session opened after the step before it, which may have outlasted
        # the server's wait_timeout.
        executed = None
        if coverage is None:
            settings.finish()
        else:
            check = _open_check_session(conn, "prove the loaded baseline (R2)")
            _verify_target_server(check, "nothing was replayed")
            base = _verify_pitr_baseline(check, coverage, local)
            _print_pitr_findings(coverage)
            if coverage["segments"]:
                settings.relax_sync(check)
            if coverage["segments"] and replay_mode and not serial_reason:
                serial_reason = _cannot_remove_channel(check)
            parallel = bool(coverage["segments"] and replay_mode) and not serial_reason
            if parallel:
                settings.watch_boot(check)
            check.close()
            if parallel:
                parallel = _run_parallel_replay(host_only, port, user, password, conn, pitr["localDir"], base, settings)
            elif coverage["segments"] and serial_reason:
                _replay_serially(serial_reason)
            if not parallel:
                _run_pitr_segments(host_only, port, user, password, coverage, mysqlbinlog)
            session = _open_check_session(conn, "prove the replay (R6)")
            _verify_target_server(session, "what was replayed is not proven")
            settings.finish(session)
            executed = _verify_pitr_result(session, coverage, local)
            settings.verify_same_boot(session)
    finally:
        settings.abandon()

    _print_restore_complete(session)
    if coverage is not None:
        _write_pitr_verdict(coverage, executed)


if __name__ == "__main__":
    main()
