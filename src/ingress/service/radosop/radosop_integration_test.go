// SPDX-License-Identifier: LGPL-2.1-or-later

// Purpose: Integration tests for radosop compound operations with librados.
// Spec reference: PLAN_v1.md section 21.6 (I-CAS-01, I-CAS-02, I-CAS-03, I-CAS-04); docs/PLANS/gc/PLAN_v1.md section 5.
// Key Invariant: Verifies atomic compare-and-swap behavior against a live RADOS cluster.
// Boundary: Requires running Ceph cluster and build tags librados + integration.

//go:build librados && integration

package radosop

import (
	"bytes"
	"errors"
	"flag"
	"fmt"
	"syscall"
	"testing"
	"time"

	"github.com/ceph/go-ceph/rados"
)

var (
	confFlag = flag.String("conf", "", "Path to ceph.conf")
	poolFlag = flag.String("pool", "tiering-state", "Pool name for test")
	nsFlag   = flag.String("ns", "", "Namespace for test")
	userFlag = flag.String("user", "client.rgw-tier-helper", "Ceph client identity")
	keyFlag  = flag.String("keyring", "", "Path to keyring")
)

func getOmapVal(ioctx *rados.IOContext, oid, key string) ([]byte, bool, error) {
	op := rados.CreateReadOp()
	defer op.Release()
	it := op.GetOmapValuesByKeys([]string{key})
	err := op.Operate(ioctx, oid, rados.OperationNoFlag)
	if err != nil {
		if errors.Is(err, rados.ErrNotFound) {
			return nil, false, nil
		}
		return nil, false, err
	}
	entry, err := it.Next()
	if err != nil {
		return nil, false, err
	}
	if entry == nil {
		return nil, false, nil
	}
	return entry.Value, true, nil
}

func setupTestIOContext(t *testing.T) (*rados.Conn, *rados.IOContext) {
	t.Helper()
	if *confFlag == "" {
		t.Skip("skipping integration test: -conf not provided")
	}

	conn, err := rados.NewConnWithClusterAndUser("ceph", *userFlag)
	if err != nil {
		t.Fatalf("failed to create rados conn: %v", err)
	}
	if err := conn.ReadConfigFile(*confFlag); err != nil {
		conn.Shutdown()
		t.Fatalf("failed to read ceph conf %q: %v", *confFlag, err)
	}
	if *keyFlag != "" {
		_ = conn.SetConfigOption("keyring", *keyFlag)
	}
	if err := conn.Connect(); err != nil {
		conn.Shutdown()
		t.Fatalf("failed to connect to cluster: %v", err)
	}

	ioctx, err := conn.OpenIOContext(*poolFlag)
	if err != nil {
		conn.Shutdown()
		t.Fatalf("failed to open ioctx on pool %q: %v", *poolFlag, err)
	}
	if *nsFlag != "" {
		ioctx.SetNamespace(*nsFlag)
	}
	return conn, ioctx
}

func TestCASBasic(t *testing.T) {
	conn, ioctx := setupTestIOContext(t)
	defer func() {
		ioctx.Destroy()
		conn.Shutdown()
	}()

	oid := fmt.Sprintf("test-cas-%d", time.Now().UnixNano())
	defer func() {
		_ = ioctx.Delete(oid)
	}()

	k1 := "key1"
	v1 := []byte("val-1")
	v2 := []byte("val-2")
	v3 := []byte("val-3")

	// I-CAS-03: OID does not exist yet; CAS absent OK; object and key exist
	err := Operate(ioctx, oid, CmpSet{
		CreateIdempotent: true,
		CmpEq:            []KV{{Key: k1, Val: nil}},
		Set:              []KV{{Key: k1, Val: v1}},
	})
	if err != nil {
		t.Fatalf("I-CAS-03 failed: expected absent CAS on non-existent OID to succeed, got: %v", err)
	}

	got, present, err := getOmapVal(ioctx, oid, k1)
	if err != nil || !present || !bytes.Equal(got, v1) {
		t.Fatalf("I-CAS-03 failed: expected key %s to have value %s, got present=%v, val=%s, err=%v", k1, v1, present, got, err)
	}

	// I-CAS-02: CAS absent when K already exists -> ErrCASConflict
	err = Operate(ioctx, oid, CmpSet{
		CreateIdempotent: true,
		CmpEq:            []KV{{Key: k1, Val: nil}},
		Set:              []KV{{Key: k1, Val: v2}},
	})
	if !errors.Is(err, ErrCASConflict) {
		t.Fatalf("I-CAS-02 failed: expected ErrCASConflict when setting with absent condition on existing key, got: %v", err)
	}

	// I-CAS-01: CAS(v1->v2) OK
	err = Operate(ioctx, oid, CmpSet{
		CreateIdempotent: true,
		CmpEq:            []KV{{Key: k1, Val: v1}},
		Set:              []KV{{Key: k1, Val: v2}},
	})
	if err != nil {
		t.Fatalf("I-CAS-01 step 2 failed: expected CAS(v1->v2) to succeed, got: %v", err)
	}

	got, present, err = getOmapVal(ioctx, oid, k1)
	if err != nil || !present || !bytes.Equal(got, v2) {
		t.Fatalf("I-CAS-01 step 2 failed: expected key %s to have value %s, got present=%v, val=%s, err=%v", k1, v2, present, got, err)
	}

	// I-CAS-01: CAS(v1->v3) ErrCASConflict; value is still v2
	err = Operate(ioctx, oid, CmpSet{
		CreateIdempotent: true,
		CmpEq:            []KV{{Key: k1, Val: v1}},
		Set:              []KV{{Key: k1, Val: v3}},
	})
	if !errors.Is(err, ErrCASConflict) || !errors.Is(err, syscall.ECANCELED) {
		t.Fatalf("I-CAS-01 step 3 failed: expected ErrCASConflict and syscall.ECANCELED on stale old value, got: %v", err)
	}

	got, present, err = getOmapVal(ioctx, oid, k1)
	if err != nil || !present || !bytes.Equal(got, v2) {
		t.Fatalf("I-CAS-01 step 3 failed: expected key %s to still have value %s, got present=%v, val=%s, err=%v", k1, v2, present, got, err)
	}

	// I-CAS-04: K = "a\xffb" and K2 = "a\xffbx" on same OID; CAS on K does not alter K2
	kBinary1 := "a\xffb"
	kBinary2 := "a\xffbx"
	vBin1 := []byte("bin-val-1")
	vBin2 := []byte("bin-val-2")
	vBin1Next := []byte("bin-val-1-updated")

	// Set kBinary2 first
	err = Operate(ioctx, oid, CmpSet{
		CreateIdempotent: true,
		CmpEq:            []KV{{Key: kBinary2, Val: nil}},
		Set:              []KV{{Key: kBinary2, Val: vBin2}},
	})
	if err != nil {
		t.Fatalf("I-CAS-04 setup failed: %v", err)
	}

	// CAS on kBinary1 absent -> vBin1
	err = Operate(ioctx, oid, CmpSet{
		CreateIdempotent: true,
		CmpEq:            []KV{{Key: kBinary1, Val: nil}},
		Set:              []KV{{Key: kBinary1, Val: vBin1}},
	})
	if err != nil {
		t.Fatalf("I-CAS-04 step 1 failed: %v", err)
	}

	// Update kBinary1 vBin1 -> vBin1Next
	err = Operate(ioctx, oid, CmpSet{
		CreateIdempotent: true,
		CmpEq:            []KV{{Key: kBinary1, Val: vBin1}},
		Set:              []KV{{Key: kBinary1, Val: vBin1Next}},
	})
	if err != nil {
		t.Fatalf("I-CAS-04 step 2 failed: %v", err)
	}

	// Verify kBinary2 is untouched and equals vBin2
	got2, present2, err := getOmapVal(ioctx, oid, kBinary2)
	if err != nil || !present2 || !bytes.Equal(got2, vBin2) {
		t.Fatalf("I-CAS-04 failed: expected key %q to remain %s, got present=%v, val=%s, err=%v", kBinary2, vBin2, present2, got2, err)
	}
}
