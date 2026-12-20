package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/google/uuid"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/shipstream/bloodraven/api/v1beta1"
)

type sealBinlogOutput struct {
	Namespace   string                    `json:"namespace"`
	Group       string                    `json:"group"`
	RequestedID string                    `json:"requestedID,omitempty"`
	Status      *v1beta1.BinlogSealStatus `json:"status,omitempty"`
}

func runSealBinlog(args []string, stdout, stderr *os.File) error {
	fs := flag.NewFlagSet("seal-binlog", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var cf commonFlags
	registerCommonFlags(fs, &cf)
	statusOnly := fs.Bool("status", false, "read the annotation and latest seal receipt, without writing")
	requestID := fs.String("request-id", "", "canonical UUIDv7 to submit or retry (default: a new UUIDv7)")
	fs.Usage = func() {
		fmt.Fprintln(stderr, "Usage: kubectl bloodraven seal-binlog <group> [--request-id UUIDv7 | --status] [-o json]")
		fs.PrintDefaults()
	}
	positional, err := parseFlagsAndArgs(fs, args)
	if err != nil {
		return err
	}
	if len(positional) != 1 || (*statusOnly && *requestID != "") {
		fs.Usage()
		return fmt.Errorf("provide a group and at most one of --status and --request-id")
	}
	if cf.output != "table" && cf.output != "json" {
		return fmt.Errorf("seal-binlog supports JSON output")
	}
	cl, ns, err := cf.newClient()
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	var fg v1beta1.MysqlFailoverGroup
	if err := cl.Get(ctx, client.ObjectKey{Namespace: ns, Name: positional[0]}, &fg); err != nil {
		return err
	}
	reportID := fg.Annotations[v1beta1.BinlogSealAnnotation]
	if !*statusOnly {
		id := *requestID
		if id == "" {
			generated, err := uuid.NewV7()
			if err != nil {
				return err
			}
			id = generated.String()
		}
		reportID = id
		patched, err := sealRequestPatch(&fg, id)
		if err != nil {
			return err
		}
		if patched != nil {
			if err := cl.Patch(ctx, patched, client.MergeFromWithOptions(&fg, client.MergeFromWithOptimisticLock{})); err != nil {
				return fmt.Errorf("submit binlog seal %s: %w", id, err)
			}
			fg = *patched
		}
	}
	return json.NewEncoder(stdout).Encode(sealBinlogOutput{
		Namespace: ns, Group: fg.Name, RequestedID: reportID, Status: fg.Status.BinlogSeal,
	})
}

func sealRequestPatch(fg *v1beta1.MysqlFailoverGroup, id string) (*v1beta1.MysqlFailoverGroup, error) {
	if !v1beta1.ValidBinlogSealRequestID(id) {
		return nil, fmt.Errorf("request ID must be a canonical UUIDv7")
	}
	current := fg.Annotations[v1beta1.BinlogSealAnnotation]
	if id == current {
		return nil, nil
	}
	var last *v1beta1.BinlogSealRequestStatus
	if fg.Status.BinlogSeal != nil {
		last = fg.Status.BinlogSeal.Request
	}
	if last != nil {
		if id == last.ID {
			return nil, nil
		}
		if id < last.ID {
			return nil, fmt.Errorf("request ID must be newer than the last accepted seal %s", last.ID)
		}
		switch last.Phase {
		case "Pending", "Rotating", "AwaitingArchive":
			return nil, fmt.Errorf("seal %s is still %s", last.ID, last.Phase)
		}
	}
	if v1beta1.ValidBinlogSealRequestID(current) && (last == nil || current > last.ID) {
		return nil, fmt.Errorf("seal %s is already submitted", current)
	}
	patched := fg.DeepCopy()
	if patched.Annotations == nil {
		patched.Annotations = make(map[string]string)
	}
	patched.Annotations[v1beta1.BinlogSealAnnotation] = id
	return patched, nil
}
