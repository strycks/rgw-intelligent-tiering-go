// SPDX-License-Identifier: LGPL-2.1-or-later

// Command rgw-tier-transition-cli provides a command-line interface for communicating
// with rgw-tier-transitiond.
//
// Outputs a single-line JSON response containing execution outcome and object snapshot.
// Exit codes:
//
//	0: DISCOVERED, COMPLETED, ALREADY_IN_TARGET
//	2: STALE (due to mtime mismatch; daemon does not check OLH epoch)
//	3: NOT_FOUND
//	4: BUSY, OVERLOADED, RETRYABLE, UNKNOWN, INVALID_REQUEST, UNSUPPORTED, INTERNAL_ERROR, SHUTTING_DOWN
//	5: Transport error
package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"strconv"
	"time"

	"github.com/strycks/rgw-tiering-transition/client"
	"github.com/strycks/rgw-tiering-transition/protocol"
)

type cliOutput struct {
	Outcome         string `json:"outcome"`
	ErrorCode       int32  `json:"error_code"`
	MtimeNs         string `json:"mtime_ns"`
	OLHEpoch        uint64 `json:"olh_epoch"`
	Size            uint64 `json:"size"`
	StorageClass    string `json:"storage_class"`
	DurationUs      uint64 `json:"duration_us"`
	Message         string `json:"message"`
	SnapshotFlags   uint8  `json:"snapshot_flags"`
	SnapshotPresent bool   `json:"snapshot_present"`
	IDTagReal       bool   `json:"id_tag_real"`
	IsCurrent       bool   `json:"is_current"`
	JobID           string `json:"job_id"`
}

func toCLIOutput(resp protocol.Response) cliOutput {
	return cliOutput{
		Outcome:         resp.Outcome.String(),
		ErrorCode:       resp.ErrorCode,
		MtimeNs:         strconv.FormatUint(resp.MtimeNs, 10),
		OLHEpoch:        resp.OLHEpoch,
		Size:            resp.Size,
		StorageClass:    resp.StorageClass,
		DurationUs:      resp.DurationUs,
		Message:         resp.Message,
		SnapshotFlags:   resp.SnapshotFlags,
		SnapshotPresent: (resp.SnapshotFlags & protocol.SnapshotPresent) != 0,
		IDTagReal:       (resp.SnapshotFlags & protocol.SnapshotIDTagReal) != 0,
		IsCurrent:       (resp.SnapshotFlags & protocol.SnapshotIsCurrent) != 0,
		JobID:           resp.JobID,
	}
}

func defaultJobID() string {
	var b [4]byte
	_, _ = rand.Read(b[:])
	return fmt.Sprintf("job-%d-%s", time.Now().Unix(), hex.EncodeToString(b[:]))
}

func main() {
	socketPath := flag.String("socket", "/run/rgw-tiering/transition.sock", "Path to daemon Unix domain socket")
	opStr := flag.String("op", "transition", "Operation: 'discover' or 'transition'")
	jobID := flag.String("job-id", "", "Job ID (default: auto-generated timestamp + random)")
	tenant := flag.String("tenant", "", "Tenant ID (optional)")
	bucket := flag.String("bucket", "", "Bucket name (mandatory)")
	bucketID := flag.String("bucket-id", "", "Bucket instance ID (mandatory)")
	object := flag.String("object", "", "Object name (mandatory)")
	versionID := flag.String("version-id", "", "Version ID (empty or 'null' for unversioned)")
	targetClass := flag.String("target", "", "Target storage class (for transition)")
	expectedMtimeStr := flag.String("expected-mtime-ns", "", "Expected mtime in nanoseconds since epoch")
	timeout := flag.Duration("timeout", 30*time.Minute, "Operation timeout")

	flag.Parse()

	if *bucket == "" || *bucketID == "" || *object == "" {
		fmt.Fprintf(os.Stderr, "Error: --bucket, --bucket-id, and --object are required\n")
		os.Exit(4)
	}

	if *jobID == "" {
		*jobID = defaultJobID()
	}

	var op protocol.Op
	switch *opStr {
	case "discover", "DISCOVER":
		op = protocol.OpDiscover
	case "transition", "TRANSITION":
		op = protocol.OpTransition
	default:
		fmt.Fprintf(os.Stderr, "Error: invalid --op %q (must be discover or transition)\n", *opStr)
		os.Exit(4)
	}

	var expectedMtime *uint64
	if *expectedMtimeStr != "" {
		val, err := strconv.ParseUint(*expectedMtimeStr, 10, 64)
		if err != nil {
			fmt.Fprintf(os.Stderr, "Error: invalid --expected-mtime-ns %q: %v\n", *expectedMtimeStr, err)
			os.Exit(4)
		}
		expectedMtime = &val
	}

	key, err := protocol.StorageKey(*object, *versionID)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error: constructing storage key: %v\n", err)
		os.Exit(4)
	}

	req := protocol.Request{
		JobID:              *jobID,
		Tenant:             *tenant,
		BucketInstanceID:   *bucketID,
		BucketName:         *bucket,
		Key:                key,
		TargetStorageClass: *targetClass,
		ExpectedMtimeNs:    expectedMtime,
	}

	c := client.NewClient(*socketPath, 5*time.Second)
	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()

	var resp protocol.Response
	if op == protocol.OpDiscover {
		resp, err = c.Discover(ctx, req)
	} else {
		resp, err = c.Transition(ctx, req)
	}

	if err != nil {
		fmt.Fprintf(os.Stderr, "Transport/daemon error: %v\n", err)
		os.Exit(5)
	}

	out := toCLIOutput(resp)

	jsonBytes, err := json.Marshal(out)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error formatting JSON: %v\n", err)
		os.Exit(4)
	}
	fmt.Println(string(jsonBytes))

	switch resp.Outcome {
	case protocol.OutcomeDiscovered, protocol.OutcomeCompleted, protocol.OutcomeAlreadyInTarget:
		os.Exit(0)
	case protocol.OutcomeStale:
		os.Exit(2)
	case protocol.OutcomeNotFound:
		os.Exit(3)
	default:
		os.Exit(4)
	}
}
