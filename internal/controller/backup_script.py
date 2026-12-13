#!/usr/bin/env mysqlsh --py -f
# Bloodraven dump script. Executed inside a backup Job running the
# mysqlsh image. All configuration is passed via environment variables
# (mostly paths) plus credential files mounted under
# /run/bloodraven/{mysql,aws}-creds so that plaintext secrets never end
# up in /proc/PID/environ.
#
# Required env:
#   BLOODRAVEN_MYSQL_HOST       host[:port] or [ipv6]:port of the MySQL service
#   BLOODRAVEN_OUTPUT_URL       dump destination (local path or s3 prefix)
#   BLOODRAVEN_DUMP_OPTIONS     JSON object with util.dumpInstance() options
#   BLOODRAVEN_MYSQL_CREDS_DIR  directory with MYSQL_USER / MYSQL_PASSWORD files
#
# Optional env:
#   BLOODRAVEN_TLS=1                  require TLS on the session
#   BLOODRAVEN_S3_BUCKET              bucket name (S3 targets)
#   BLOODRAVEN_S3_ENDPOINT_OVERRIDE   non-AWS endpoint
#   BLOODRAVEN_AWS_CREDS_DIR          directory with AWS_* files (S3 targets)
#   MYSQL_USER / MYSQL_PASSWORD       legacy env-var fallback (not recommended)
#
# When run as the mysqlsh-dump init container of an encrypted backup
# Job, this script writes the dump to a local staging directory and
# drops a BLOODRAVEN_DUMP_META.json sidecar with the captured GTID /
# binlog coordinates. The subsequent bloodraven encrypt-upload main
# container reads that JSON and re-emits the fields on its own
# BLOODRAVEN_DUMP_COMPLETE sentinel, so the operator log-tail parser
# sees the same surface whether the Job is encrypted or not.
import datetime
import json
import os
import ssl
import subprocess
import sys
import urllib.parse

import mysqlsh  # type: ignore


# ----------------------------------------------------------------------
# Helpers
# ----------------------------------------------------------------------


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
        # Load the trust store now, before mysqlsh opens a connection. This
        # rejects missing, unreadable, empty, and malformed CA files.
        ssl.create_default_context(cafile=ca)
    except (OSError, ssl.SSLError) as exc:
        raise RuntimeError(
            "BLOODRAVEN_TLS_CA_FILE is not a usable CA file: {}".format(exc)
        ) from exc
    return "VERIFY_CA", ca

def _host_port(addr, default_port=3306):
    """Split host[:port], tolerating IPv6 literals like '[::1]:3306'."""
    if not addr:
        return addr, default_port
    if addr.startswith("["):
        # IPv6 literal: "[::1]:3306" or "[::1]".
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


def _resolve_credentials():
    """Read MYSQL_USER / MYSQL_PASSWORD from the mounted creds dir, falling
    back to environment variables for backward compatibility. The file
    path wins; this matches the mount layout the reconciler prefers."""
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
        print("BLOODRAVEN_DUMP_FAILED: no MYSQL_USER in creds dir or env",
              file=sys.stderr, flush=True)
        sys.exit(2)
    return user, password or ""


def _aws_creds_failed(msg):
    print("BLOODRAVEN_DUMP_FAILED: {}".format(msg), file=sys.stderr, flush=True)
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


def _capture_gtid_metadata(session):
    """Best-effort capture of GTID + binlog coordinates at dump time.
    Any exception is swallowed so non-GTID or old-MySQL instances don't
    fail the backup. Returns a dict with gtidExecuted, binlogFile,
    binlogPos — any of which may be empty strings / 0."""
    meta = {"gtidExecuted": "", "binlogFile": "", "binlogPos": 0}
    try:
        r = session.run_sql("SELECT @@global.gtid_executed").fetch_one()
        if r and r[0] is not None:
            meta["gtidExecuted"] = str(r[0]).replace("\n", "").replace(" ", "")
    except Exception:  # noqa: BLE001
        pass
    # MySQL 8.4+: SHOW BINARY LOG STATUS. Older: SHOW MASTER STATUS.
    for stmt in ("SHOW BINARY LOG STATUS", "SHOW MASTER STATUS"):
        try:
            res = session.run_sql(stmt)
            row = res.fetch_one()
            if row is None:
                continue
            cols = [c.get_column_label() for c in res.get_columns()]
            row_map = dict(zip(cols, list(row)))
            if "File" in row_map and row_map["File"]:
                meta["binlogFile"] = str(row_map["File"])
            if "Position" in row_map and row_map["Position"] is not None:
                try:
                    meta["binlogPos"] = int(row_map["Position"])
                except (TypeError, ValueError):
                    pass
            break
        except Exception:  # noqa: BLE001
            continue
    return meta


# The dumped server's UTC clock in the stamp's wire layout (µs, "Z"),
# independent of the session time zone. The backup-stamp init container
# reads serverClock.start with the same expression.
_SERVER_CLOCK_SQL = (
    "SELECT DATE_FORMAT(UTC_TIMESTAMP(6), '%Y-%m-%dT%H:%i:%s.%fZ')"
)


def _server_clock(session):
    """Read the dumped server's clock for the backup stamp's
    serverClock.end. Unlike the GTID capture this is not best effort: a
    stamp without an end refuses PITR (PITRBackupIncomplete), so a failure
    here fails the backup."""
    r = session.run_sql(_SERVER_CLOCK_SQL).fetch_one()
    if not r or not r[0]:
        raise RuntimeError("UTC_TIMESTAMP(6) returned no value")
    return str(r[0])


def _server_uuid(session):
    r = session.run_sql("SELECT @@global.server_uuid").fetch_one()
    if not r or not r[0]:
        raise RuntimeError("@@server_uuid returned no value")
    return str(r[0]).lower()


def _server_clock_after_dump(conn, server_uuid):
    """serverClock.end through a fresh connection. The session opened
    before the dump sits idle while dump_instance works on its own
    connections, and the server drops it once the dump outlasts
    wait_timeout (MySQL error 4031, reproduced with mysqlsh against
    mysql:9.7, F027), which would fail a completed dump. The fresh session
    must reach the server that was dumped."""
    fresh = mysqlsh.globals.shell.open_session(conn)
    try:
        got = _server_uuid(fresh)
        if got != server_uuid:
            raise RuntimeError(
                "{} now reaches server {}, not the dumped server {}".format(
                    conn.get("host"), got, server_uuid))
        return _server_clock(fresh)
    finally:
        try:
            fresh.close()
        except Exception:  # noqa: BLE001
            pass


def _check_stamp():
    """Before mysqlsh writes anything, require the dump location to still
    hold this backup's unfinished stamp (review F016). On a store without
    atomic create, a same-name backup of another namespace sharing the
    prefix may have replaced the stamp since the backup-stamp init container
    wrote it; dumping then would interleave the two backups' objects. Runs
    the bloodraven binary the init container installed
    (BLOODRAVEN_STAMP_TOOL), so only plaintext Jobs check here; an encrypted
    Job's uploader checks before it uploads."""
    tool = os.environ.get("BLOODRAVEN_STAMP_TOOL")
    if not tool:
        return
    res = subprocess.run([tool, "backup-stamp", "--check"])
    if res.returncode != 0:
        raise RuntimeError(
            "backup-stamp --check exited {}".format(res.returncode))


def _finish_stamp(output, end, dump_began):
    """Add serverClock.end to the backup stamp. A plaintext Job runs the
    bloodraven binary the backup-stamp init container installed
    (BLOODRAVEN_STAMP_TOOL); an encrypted Job's uploader finishes the stamp
    after the upload, so the end travels in BLOODRAVEN_DUMP_META.json.

    Returns (end_in_meta, inventory): inventory is the schema inventory
    line (issue #373) to print after the completion sentinel, or None when
    this Job reports none here (an encrypted Job's uploader reports it, and
    a Job built before the inventory existed installed a tool that does not
    know the flags, so BLOODRAVEN_DUMP_INVENTORY gates them). The tool reads
    the inventory beside the end step it has to run anyway and never waits
    for it, so the inventory costs the Job no time and cannot fail it."""
    tool = os.environ.get("BLOODRAVEN_STAMP_TOOL")
    if tool:
        argv = [tool, "backup-stamp", "--end", end]
        if not _bool("BLOODRAVEN_DUMP_INVENTORY"):
            res = subprocess.run(argv)
            if res.returncode != 0:
                raise RuntimeError(
                    "backup-stamp --end exited {}".format(res.returncode))
            return False, None
        argv.append("--inventory")
        if dump_began:
            argv += ["--dump-began", dump_began]
        res = subprocess.run(argv, stdout=subprocess.PIPE)
        inventory = _split_inventory(res.stdout)
        if res.returncode != 0:
            raise RuntimeError(
                "backup-stamp --end exited {}".format(res.returncode))
        if inventory is None:
            inventory = _format_unknown_inventory(
                output, "backup-stamp --end --inventory printed no inventory")
        return False, inventory
    if output.startswith("s3://") or not os.path.isdir(output):
        raise RuntimeError(
            "BLOODRAVEN_STAMP_TOOL is unset and the dump is not staged "
            "locally; nothing can finish the backup stamp")
    return True, None


def _dump_size_bytes(output, opts):
    """Return the total size in bytes of a local dump output directory.
    Remote (S3) outputs return 0 — we don't walk the bucket. The mysqlsh
    side of the dump utility returns neither a size nor a manifest, so
    the Go parser treats 0 as 'unknown'."""
    if not output or output.startswith("s3://"):
        return 0
    if "s3BucketName" in (opts or {}):
        return 0
    if not os.path.isdir(output):
        return 0
    total = 0
    for root, _dirs, files in os.walk(output):
        for name in files:
            try:
                total += os.path.getsize(os.path.join(root, name))
            except OSError:
                continue
    return total


def _human_bytes(n):
    """Binary-unit human-readable byte count matching the Go helper."""
    unit = 1024.0
    if n < unit:
        return "{} B".format(int(n))
    suffixes = ["KiB", "MiB", "GiB", "TiB", "PiB", "EiB"]
    value = float(n) / unit
    idx = 0
    while value >= unit and idx < len(suffixes) - 1:
        value /= unit
        idx += 1
    return "{:.1f} {}".format(value, suffixes[idx])


def _escape_token(v):
    """Percent-encode a version-2 sentinel value without losing identity."""
    return urllib.parse.quote("" if v is None else str(v), safe="/:,@")


def _format_dump_complete(output, size_bytes, human, meta):
    tokens = [
        "v=2",
        "location={}".format(_escape_token(output)),
        "sizeBytes={}".format(size_bytes),
        "size={}".format(_escape_token(human)),
        "gtidExecuted={}".format(_escape_token(meta.get("gtidExecuted", ""))),
        "binlogFile={}".format(_escape_token(meta.get("binlogFile", ""))),
        "binlogPos={}".format(int(meta.get("binlogPos", 0) or 0)),
    ]
    return "BLOODRAVEN_DUMP_COMPLETE " + " ".join(tokens)


_SCHEMAS_PREFIX = "BLOODRAVEN_DUMP_SCHEMAS"


def _format_unknown_inventory(output, reason):
    return "{} v=2 location={} state=Unknown reason={}".format(
        _SCHEMAS_PREFIX, _escape_token(output), _escape_token(reason[:512]))


def _split_inventory(stdout):
    """Forward the end step's captured output, except its inventory line,
    which is returned so it can be printed right after the completion
    sentinel. Nothing here may fail the backup: on any problem the output is
    passed through as it is and no inventory is returned."""
    try:
        line = None
        for raw in stdout.decode("utf-8", "replace").splitlines():
            if raw.startswith(_SCHEMAS_PREFIX + " "):
                line = raw
            elif raw:
                print(raw, flush=True)
        return line
    except Exception:  # noqa: BLE001
        return None


def _utc_now():
    """The pod's clock in the stamp's wire layout; None if unreadable."""
    try:
        return datetime.datetime.now(datetime.timezone.utc).strftime(
            "%Y-%m-%dT%H:%M:%S.%fZ")
    except Exception:  # noqa: BLE001
        return None


# ----------------------------------------------------------------------
# Main
# ----------------------------------------------------------------------


def main():
    host = os.environ["BLOODRAVEN_MYSQL_HOST"]
    output = os.environ["BLOODRAVEN_OUTPUT_URL"]
    user, password = _resolve_credentials()

    opts = json.loads(os.environ.get("BLOODRAVEN_DUMP_OPTIONS") or "{}")

    # Overlay S3 settings from dedicated env vars so the reconciler does
    # not need to embed the bucket into the shared options JSON.
    bucket = os.environ.get("BLOODRAVEN_S3_BUCKET")
    if bucket:
        opts["s3BucketName"] = bucket
    endpoint = os.environ.get("BLOODRAVEN_S3_ENDPOINT_OVERRIDE")
    if endpoint:
        opts["s3EndpointOverride"] = endpoint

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

    print("BLOODRAVEN_DUMP_START host={} output={}".format(host, output),
          flush=True)

    mysqlsh.globals.shell.connect(conn)
    session = mysqlsh.globals.session

    meta = _capture_gtid_metadata(session)
    try:
        server_uuid = _server_uuid(session)
    except Exception as e:  # noqa: BLE001
        print("BLOODRAVEN_DUMP_FAILED: read server_uuid: {}".format(e),
              file=sys.stderr, flush=True)
        sys.exit(2)

    try:
        _check_stamp()
    except Exception as e:  # noqa: BLE001
        print("BLOODRAVEN_DUMP_FAILED: backup stamp: {}".format(e),
              file=sys.stderr, flush=True)
        sys.exit(2)

    # The dumping process's clock just before the dump: mysqlsh writes the
    # dump's begin and end with the same clock, which ties the metadata the
    # inventory is read from to this attempt.
    dump_began = _utc_now()
    try:
        mysqlsh.globals.util.dump_instance(output, opts)
    except Exception as e:  # noqa: BLE001
        print("BLOODRAVEN_DUMP_FAILED: {}".format(e), file=sys.stderr,
              flush=True)
        sys.exit(2)

    # serverClock.end is read on the dumped server once the dump has
    # succeeded (D-52). A failure leaves the stamp without an end, which
    # every later PITR refuses, so it fails the backup too.
    try:
        server_clock_end = _server_clock_after_dump(conn, server_uuid)
        end_in_meta, inventory = _finish_stamp(
            output, server_clock_end, dump_began)
    except Exception as e:  # noqa: BLE001
        print("BLOODRAVEN_DUMP_FAILED: backup stamp: {}".format(e),
              file=sys.stderr, flush=True)
        sys.exit(2)

    size_bytes = _dump_size_bytes(output, opts)
    human = _human_bytes(size_bytes) if size_bytes > 0 else ""

    # When the dump wrote to a local staging dir (encrypted-Job init
    # container), drop a sidecar JSON with the captured coordinates
    # so the main `bloodraven encrypt-upload` container can forward
    # them verbatim on its own DUMP_COMPLETE sentinel.
    if not output.startswith("s3://") and os.path.isdir(output):
        try:
            meta_path = os.path.join(output, "BLOODRAVEN_DUMP_META.json")
            with open(meta_path, "w") as f:
                doc = {
                    "gtidExecuted": meta.get("gtidExecuted", ""),
                    "binlogFile": meta.get("binlogFile", ""),
                    "binlogPos": int(meta.get("binlogPos", 0) or 0),
                }
                if end_in_meta:
                    doc["serverClockEnd"] = server_clock_end
                json.dump(doc, f)
            os.chmod(meta_path, 0o600)
        except OSError as e:  # noqa: BLE001
            if end_in_meta:
                # The uploader cannot finish the stamp without it.
                print("BLOODRAVEN_DUMP_FAILED: could not write dump meta: {}".format(e),
                      file=sys.stderr, flush=True)
                sys.exit(2)
            print("BLOODRAVEN_DUMP_WARN: could not write dump meta: {}".format(e),
                  file=sys.stderr, flush=True)

    # Versioned percent encoding preserves identity and whitespace in values.
    print(_format_dump_complete(output, size_bytes, human, meta), flush=True)

    # The schema inventory goes on its own line right after the completion
    # sentinel, so that however large it is it cannot cost the sentinel. It
    # was collected with the stamp's end step; nothing runs here.
    if inventory:
        print(inventory, flush=True)


if __name__ == "__main__":
    main()
