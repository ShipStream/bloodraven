package main

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"

	"github.com/shipstream/bloodraven/internal/pitrplan"
	"github.com/shipstream/bloodraven/internal/pitrreplay"
)

// pitrReplayToolDirEnv makes pitr-download copy this binary into a directory
// it shares with the mysqlsh container, which runs pitr-replay from there.
const pitrReplayToolDirEnv = "BLOODRAVEN_PITR_REPLAY_TOOL_DIR"

// runPITRReplay is `bloodraven pitr-replay`. It returns the exit code by
// which restore.py goes on (pitrreplay.Outcome). Its last line on stderr says
// why the replay failed.
func runPITRReplay(args []string) int {
	logger := log.New(os.Stderr, "", 0)
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	outcome := pitrreplay.Serial
	opts, err := pitrReplayOptions(args, os.Getenv)
	if err == nil {
		opts.Logf = logger.Printf
		outcome, err = pitrreplay.Run(ctx, opts)
	}
	switch {
	case outcome == pitrreplay.Serial:
		reason, _ := json.Marshal(oneLine(err.Error()))
		logger.Printf("BLOODRAVEN_PITR_SERIAL reason=%s", reason)
	case err != nil:
		logger.Printf("pitr-replay: %s", oneLine(err.Error()))
	}
	return int(outcome)
}

// oneLine keeps a message on the one line that restore.py takes.
func oneLine(s string) string { return strings.Join(strings.Fields(s), " ") }

func pitrReplayOptions(args []string, getenv func(string) string) (pitrreplay.Options, error) {
	var o pitrreplay.Options
	fs := flag.NewFlagSet("pitr-replay", flag.ContinueOnError)
	fs.StringVar(&o.CoverageFile, "coverage", "", "coverage.json of the plan")
	fs.StringVar(&o.Dir, "dir", "", "directory with the staged binlog files")
	fs.StringVar(&o.TargetHost, "target-host", "", "MySQL server to replay into")
	fs.IntVar(&o.TargetPort, "target-port", 3306, "its port")
	fs.StringVar(&o.AdvertiseHost, "advertise-host", "", "address at which the target reaches this process")
	fs.IntVar(&o.ListenPort, "listen-port", 3307, "port to listen on")
	fs.StringVar(&o.ServerUUID, "server-uuid", "", "server_uuid the target must have")
	fs.Int64Var(&o.RelayBudget, "relay-budget", 0, "bytes of relay log the target may hold")
	fs.StringVar(&o.SourceCA, "source-ca", "", "CA file on the target that verifies --tls-cert")
	base := fs.String("base-gtids", "", "file with the target's gtid_executed before the replay")
	avoid := fs.String("avoid-server-ids", "", "comma-separated server ids that the source must not use")
	ca := fs.String("target-ca", "", "CA file that verifies the target")
	cert := fs.String("tls-cert", "", "certificate to serve")
	key := fs.String("tls-key", "", "its key")
	if err := fs.Parse(args); err != nil {
		return o, err
	}
	o.User, o.Password = getenv("MYSQL_USER"), getenv("MYSQL_PWD")
	for name, value := range map[string]string{"--coverage": o.CoverageFile, "--dir": o.Dir, "--target-host": o.TargetHost,
		"--server-uuid": o.ServerUUID, "--base-gtids": *base, "MYSQL_USER": o.User} {
		if value == "" {
			return o, fmt.Errorf("%s is required", name)
		}
	}
	if net.ParseIP(o.AdvertiseHost) == nil {
		return o, fmt.Errorf("--advertise-host %q is not an IP address", o.AdvertiseHost)
	}
	if o.RelayBudget <= 0 {
		return o, errors.New("--relay-budget is required")
	}
	if (o.SourceCA == "") != (*cert == "") || (*cert == "") != (*key == "") {
		return o, errors.New("--source-ca, --tls-cert and --tls-key go together")
	}
	data, err := os.ReadFile(*base)
	if err != nil {
		return o, err
	}
	if o.Base, err = pitrplan.ParseSet(string(data)); err != nil {
		return o, fmt.Errorf("--base-gtids: %w", err)
	}
	for _, s := range strings.Split(*avoid, ",") {
		if s = strings.TrimSpace(s); s == "" {
			continue
		}
		id, err := strconv.ParseUint(s, 10, 32)
		if err != nil {
			return o, fmt.Errorf("--avoid-server-ids: %w", err)
		}
		o.AvoidServerIDs = append(o.AvoidServerIDs, uint32(id))
	}
	if *ca != "" {
		if o.TargetTLS, err = verifyCATLSConfig(*ca); err != nil {
			return o, err
		}
	}
	if *cert != "" {
		pair, err := tls.LoadX509KeyPair(*cert, *key)
		if err != nil {
			return o, err
		}
		o.Certificate = &pair
	}
	return o, nil
}
