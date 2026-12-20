// Package mysql opens an authenticated connection to a MySQL pod in
// the playground via a port-forwarded SPDY tunnel.
package mysql

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/base64"
	"errors"
	"fmt"
	"strings"

	gomysql "github.com/go-sql-driver/mysql"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	pgkube "github.com/shipstream/bloodraven/internal/playground/kube"
)

// SiteClient is a port-forwarded MySQL connection to a single site
// pod. Close it when done; long-lived clients across scenario phases
// risk SPDY tunnel drops (see runner design risk #6).
type SiteClient struct {
	Site string
	DB   *sql.DB

	pf *pgkube.PortForward
}

// Close releases the SPDY tunnel and the underlying *sql.DB.
func (c *SiteClient) Close() error {
	var firstErr error
	if c.DB != nil {
		if err := c.DB.Close(); err != nil {
			firstErr = err
		}
	}
	if c.pf != nil {
		c.pf.Stop()
	}
	return firstErr
}

// Credentials carries the MySQL account the runner connects as.
type Credentials struct {
	RootUser     string
	RootPassword string
}

// LoadCredentials resolves the account the runner connects as: the
// group's operator account, from the Secret spec.credentials.operatorSecretName
// names (keys username and password). Every install has that account and
// it holds every privilege (the operator's first-boot init grants it ALL
// WITH GRANT OPTION), so the runner works against a production-shaped
// install as well as the playground, whose operator Secret is
// mysql-credentials with username root.
func LoadCredentials(ctx context.Context, k *pgkube.Client, namespace, fg string) (Credentials, error) {
	if namespace == "" {
		namespace = pgkube.PlaygroundNamespace
	}
	mfg, err := k.GetMFGNamed(ctx, namespace, fg)
	if err != nil {
		return Credentials{}, fmt.Errorf("get the group to find its operator Secret: %w", err)
	}
	name := mfg.Spec.Credentials.OperatorSecretName
	if name == "" {
		return Credentials{}, fmt.Errorf("group %s/%s has no spec.credentials.operatorSecretName", namespace, mfg.Name)
	}
	secret, err := k.Kubernetes.CoreV1().Secrets(namespace).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return Credentials{}, fmt.Errorf("get operator Secret %s: %w", name, err)
	}
	user, err := decodeKey(secret, "username")
	if err != nil {
		return Credentials{}, err
	}
	pass, err := decodeKey(secret, "password")
	if err != nil {
		return Credentials{}, err
	}
	return Credentials{
		RootUser:     user,
		RootPassword: pass,
	}, nil
}

func decodeKey(secret *corev1.Secret, key string) (string, error) {
	if v, ok := secret.Data[key]; ok {
		return string(v), nil
	}
	if v, ok := secret.StringData[key]; ok {
		return v, nil
	}
	// Defensive: handle the case where the Secret was loaded as raw
	// base64 by a non-decoded path (e.g. stored as annotation).
	if v, ok := secret.Annotations[key]; ok {
		raw, err := base64.StdEncoding.DecodeString(v)
		if err != nil {
			return "", fmt.Errorf("decode key %s: %w", key, err)
		}
		return strings.TrimSpace(string(raw)), nil
	}
	return "", fmt.Errorf("key %s not found in Secret %s", key, secret.Name)
}

// Open builds a SiteClient for the named site by port-forwarding its
// MySQL container on port 3306 and dialling the resulting local port
// with go-sql-driver/mysql.
func Open(ctx context.Context, k *pgkube.Client, namespace, fg, site string, creds Credentials) (*SiteClient, error) {
	if namespace == "" {
		namespace = pgkube.PlaygroundNamespace
	}
	pod, err := k.GetSiteMysqlPod(ctx, namespace, fg, site)
	if err != nil {
		return nil, err
	}
	return OpenPod(ctx, k, namespace, pod.Name, site, creds)
}

// OpenPod is Open for one named pod of site: the connection reaches that
// pod's mysqld and no other, even while the site has several pods or after
// the pod is replaced (the connection then fails rather than reaching the
// replacement).
func OpenPod(ctx context.Context, k *pgkube.Client, namespace, podName, site string, creds Credentials) (*SiteClient, error) {
	if namespace == "" {
		namespace = pgkube.PlaygroundNamespace
	}
	pf, err := k.PortForwardPod(ctx, namespace, podName, 3306)
	if err != nil {
		return nil, fmt.Errorf("port-forward mysql for site %s: %w", site, err)
	}
	// tls=preferred negotiates TLS when the server advertises it and
	// falls back to plaintext when it does not, without verifying the
	// certificate. That covers both playground shapes with no detection
	// logic: the default (no spec.tls) and the encryption-at-rest
	// playground, where the operator sets require_secure_transport=ON and
	// a plaintext connection would simply be refused. Certificate
	// verification is deliberately skipped — the playground CA is
	// generated on the fly by setup.sh when BLOODRAVEN_SETUP_TLS=1,
	// and the tunnel is a port-forward to localhost.
	dsn := fmt.Sprintf("%s:%s@tcp(127.0.0.1:%d)/?multiStatements=true&parseTime=true&tls=preferred",
		creds.RootUser, creds.RootPassword, pf.LocalPort)
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		pf.Stop()
		return nil, fmt.Errorf("open mysql for site %s: %w", site, err)
	}
	db.SetMaxOpenConns(2)
	db.SetMaxIdleConns(1)
	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		pf.Stop()
		return nil, fmt.Errorf("ping mysql for site %s: %w", site, err)
	}
	return &SiteClient{
		Site: site,
		DB:   db,
		pf:   pf,
	}, nil
}

// readRetry runs a read once more when its pooled connection turned out to
// be dead: the server killed it (a planned failover's drain, a fence that
// evicts sessions) and the driver reports "invalid connection" instead of
// letting database/sql retry on a new one. Only reads are retried; a
// statement that changes state may have run.
func readRetry(read func() error) error {
	err := read()
	if errors.Is(err, gomysql.ErrInvalidConn) || errors.Is(err, driver.ErrBadConn) {
		err = read()
	}
	return err
}

// SuperReadOnly returns the value of @@super_read_only.
func (c *SiteClient) SuperReadOnly(ctx context.Context) (bool, error) {
	var v int
	if err := readRetry(func() error { return c.DB.QueryRowContext(ctx, "SELECT @@super_read_only").Scan(&v) }); err != nil {
		return false, fmt.Errorf("query super_read_only: %w", err)
	}
	return v == 1, nil
}

// ReadOnly returns the value of @@read_only.
func (c *SiteClient) ReadOnly(ctx context.Context) (bool, error) {
	var v int
	if err := readRetry(func() error { return c.DB.QueryRowContext(ctx, "SELECT @@read_only").Scan(&v) }); err != nil {
		return false, fmt.Errorf("query read_only: %w", err)
	}
	return v == 1, nil
}

// GtidExecuted returns @@gtid_executed.
func (c *SiteClient) GtidExecuted(ctx context.Context) (string, error) {
	var v string
	if err := readRetry(func() error { return c.DB.QueryRowContext(ctx, "SELECT @@global.gtid_executed").Scan(&v) }); err != nil {
		return "", fmt.Errorf("query gtid_executed: %w", err)
	}
	return strings.TrimSpace(v), nil
}

// SetSuperReadOnly toggles @@super_read_only. When on is false, it
// also clears @@read_only so writes succeed (used by split-brain
// scenarios). When on is true, it asserts super_read_only and the
// engine clears read_only implicitly.
func (c *SiteClient) SetSuperReadOnly(ctx context.Context, on bool) error {
	q := "SET GLOBAL super_read_only = ON"
	if !on {
		q = "SET GLOBAL super_read_only = OFF; SET GLOBAL read_only = OFF"
	}
	_, err := c.DB.ExecContext(ctx, q)
	return err
}

// ReplicaStatus is the small slice of SHOW REPLICA STATUS the runner
// needs for assertions. Empty struct means no replication configured.
type ReplicaStatus struct {
	Configured       bool
	IORunning        bool
	SQLRunning       bool
	SourceHost       string
	LastIOError      string
	LastSQLError     string
	ExecutedGtidSet  string
	RetrievedGtidSet string
	SecondsBehindSrc *int64
}

// ShowReplicaStatus issues SHOW REPLICA STATUS and returns the small
// subset the chaos runner asserts against.
func (c *SiteClient) ShowReplicaStatus(ctx context.Context) (ReplicaStatus, error) {
	var rows *sql.Rows
	err := readRetry(func() error {
		var qerr error
		rows, qerr = c.DB.QueryContext(ctx, "SHOW REPLICA STATUS")
		return qerr
	})
	if err != nil {
		return ReplicaStatus{}, fmt.Errorf("show replica status: %w", err)
	}
	defer rows.Close()
	if !rows.Next() {
		return ReplicaStatus{Configured: false}, nil
	}
	cols, err := rows.Columns()
	if err != nil {
		return ReplicaStatus{}, fmt.Errorf("replica status columns: %w", err)
	}
	vals := make([]any, len(cols))
	ptrs := make([]any, len(cols))
	for i := range vals {
		ptrs[i] = &vals[i]
	}
	if err := rows.Scan(ptrs...); err != nil {
		return ReplicaStatus{}, fmt.Errorf("scan replica status: %w", err)
	}
	colMap := make(map[string]any, len(cols))
	for i, name := range cols {
		colMap[name] = vals[i]
	}
	rs := ReplicaStatus{Configured: true}
	rs.IORunning = asString(colMap["Replica_IO_Running"]) == "Yes"
	rs.SQLRunning = asString(colMap["Replica_SQL_Running"]) == "Yes"
	rs.SourceHost = asString(colMap["Source_Host"])
	rs.LastIOError = asString(colMap["Last_IO_Error"])
	rs.LastSQLError = asString(colMap["Last_SQL_Error"])
	rs.ExecutedGtidSet = strings.TrimSpace(asString(colMap["Executed_Gtid_Set"]))
	rs.RetrievedGtidSet = strings.TrimSpace(asString(colMap["Retrieved_Gtid_Set"]))
	if v, ok := colMap["Seconds_Behind_Source"]; ok && v != nil {
		if sbs, err := asInt64(v); err == nil {
			rs.SecondsBehindSrc = &sbs
		}
	}
	return rs, nil
}

// Exec runs a statement and returns the affected row count.
func (c *SiteClient) Exec(ctx context.Context, query string, args ...any) (int64, error) {
	res, err := c.DB.ExecContext(ctx, query, args...)
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

// ScalarInt runs a query and decodes the first column of the first
// row as an int64.
func (c *SiteClient) ScalarInt(ctx context.Context, query string, args ...any) (int64, error) {
	var v int64
	err := readRetry(func() error { return c.DB.QueryRowContext(ctx, query, args...).Scan(&v) })
	return v, err
}

// ScalarString runs a query and decodes the first column of the
// first row as a string.
func (c *SiteClient) ScalarString(ctx context.Context, query string, args ...any) (string, error) {
	var v string
	err := readRetry(func() error { return c.DB.QueryRowContext(ctx, query, args...).Scan(&v) })
	return v, err
}

func asString(v any) string {
	if v == nil {
		return ""
	}
	switch t := v.(type) {
	case []byte:
		return string(t)
	case string:
		return t
	default:
		return fmt.Sprintf("%v", t)
	}
}

func asInt64(v any) (int64, error) {
	if v == nil {
		return 0, fmt.Errorf("nil value")
	}
	switch t := v.(type) {
	case []byte:
		var i int64
		_, err := fmt.Sscan(string(t), &i)
		return i, err
	case string:
		var i int64
		_, err := fmt.Sscan(t, &i)
		return i, err
	case int64:
		return t, nil
	case uint64:
		return int64(t), nil
	default:
		return 0, fmt.Errorf("unsupported type %T", v)
	}
}
