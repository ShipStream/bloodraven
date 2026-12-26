package main

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"encoding/pem"
	"math/big"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/shipstream/bloodraven/internal/pitrplan"
	"github.com/shipstream/bloodraven/internal/pitrreplay"
)

func TestPITRReplayOptions(t *testing.T) {
	dir := t.TempDir()
	write := func(name string, data []byte) string {
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, data, 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	const set = "11111111-1111-1111-1111-111111111111:1-5:tag:1-2"
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{SerialNumber: big.NewInt(1), NotAfter: time.Now().Add(time.Hour), IsCA: true, BasicConstraintsValid: true}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	cert := write("tls.crt", pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}))
	certKey := write("tls.key", pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER}))
	// The command line of _parallel_command in restore_script.py.
	good := []string{"--coverage", "/c/coverage.json", "--dir", "/c", "--target-host", "db.ns.svc", "--target-port", "3306", "--advertise-host", "10.0.0.7",
		"--listen-port", "3307", "--server-uuid", "u", "--base-gtids", write("base", []byte(set+"\n")), "--relay-budget", "268435456", "--avoid-server-ids", "101,102"}
	withTLS := append(slices.Clone(good), "--target-ca", cert, "--source-ca", "/etc/ca.crt", "--tls-cert", cert, "--tls-key", certKey)
	env := map[string]string{"MYSQL_USER": "root", "MYSQL_PWD": "secret"}
	getenv := func(name string) string { return env[name] }

	o, err := pitrReplayOptions(good, getenv)
	if err != nil {
		t.Fatal(err)
	}
	if !o.Base.Equal(pitrplan.MustParseSet(set)) || o.User != "root" || o.Password != "secret" || o.TargetHost != "db.ns.svc" || o.TargetPort != 3306 || o.AdvertiseHost != "10.0.0.7" ||
		o.ListenPort != 3307 || o.RelayBudget != 256<<20 || !slices.Equal(o.AvoidServerIDs, []uint32{101, 102}) || o.TargetTLS != nil || o.Certificate != nil {
		t.Errorf("options %+v", o)
	}
	if o, err = pitrReplayOptions(withTLS, getenv); err != nil || o.TargetTLS == nil || o.Certificate == nil || o.SourceCA != "/etc/ca.crt" {
		t.Errorf("with TLS: %+v, %v", o, err)
	}

	set1 := func(args []string, flag, value string) []string {
		args = slices.Clone(args)
		args[slices.Index(args, flag)+1] = value
		return args
	}
	for name, c := range map[string]struct {
		args []string
		want string
	}{
		"no uuid":                 {set1(good, "--server-uuid", ""), "--server-uuid is required"},
		"a host name":             {set1(good, "--advertise-host", "pod"), "not an IP address"},
		"no budget":               {set1(good, "--relay-budget", "0"), "--relay-budget is required"},
		"a bad set":               {set1(good, "--base-gtids", write("bad", []byte("x:y"))), "--base-gtids"},
		"no base file":            {set1(good, "--base-gtids", filepath.Join(dir, "none")), "no such file"},
		"a bad server id":         {set1(good, "--avoid-server-ids", "101,x"), "--avoid-server-ids"},
		"an unknown flag":         {append(slices.Clone(good), "--fast"), "not defined"},
		"a certificate alone":     {append(slices.Clone(good), "--tls-cert", cert, "--tls-key", certKey), "go together"},
		"a CA without the others": {append(slices.Clone(good), "--source-ca", "/ca"), "go together"},
		"no certificate file":     {set1(withTLS, "--tls-cert", filepath.Join(dir, "none")), "no such file"},
	} {
		if _, err := pitrReplayOptions(c.args, getenv); err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: %v, want %q", name, err, c.want)
		}
	}
	env["MYSQL_USER"] = ""
	if _, err := pitrReplayOptions(good, getenv); err == nil || !strings.Contains(err.Error(), "MYSQL_USER") {
		t.Errorf("no user: %v", err)
	}
	// Nothing was started, so restore.py may go on serially.
	if code := runPITRReplay(nil); code != int(pitrreplay.Serial) {
		t.Errorf("no options: exit code %d", code)
	}
}
