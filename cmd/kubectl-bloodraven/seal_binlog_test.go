package main

import (
	"testing"

	"github.com/shipstream/bloodraven/api/v1beta1"
)

func TestSealBinlogPatchIdempotency(t *testing.T) {
	const first = "01900000-0000-7000-8000-000000000001"
	const second = "01900000-0000-7000-8000-000000000002"
	fg := &v1beta1.MysqlFailoverGroup{}
	submitted, err := sealRequestPatch(fg, first)
	if err != nil || submitted.Annotations[v1beta1.BinlogSealAnnotation] != first {
		t.Fatalf("submit: %+v, %v", submitted, err)
	}
	if patch, err := sealRequestPatch(submitted, first); err != nil || patch != nil {
		t.Fatalf("retry = %+v, %v", patch, err)
	}
	if _, err := sealRequestPatch(submitted, second); err == nil {
		t.Fatal("overwrote an unaccepted request")
	}
	submitted.Status.BinlogSeal = &v1beta1.BinlogSealStatus{Request: &v1beta1.BinlogSealRequestStatus{ID: first, Phase: "Succeeded"}}
	if patch, err := sealRequestPatch(submitted, second); err != nil || patch.Annotations[v1beta1.BinlogSealAnnotation] != second {
		t.Fatalf("follow-up = %+v, %v", patch, err)
	}
}
