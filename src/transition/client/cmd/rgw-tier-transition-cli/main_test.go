// SPDX-License-Identifier: LGPL-2.1-or-later

package main

import (
	"testing"

	"github.com/strycks/rgw-tiering-transition/protocol"
)

func TestToCLIOutput_Flags(t *testing.T) {
	cases := []struct {
		name          string
		flags         uint8
		wantPresent   bool
		wantIdTagReal bool
		wantIsCurrent bool
	}{
		{"None", 0, false, false, false},
		{"PresentOnly", protocol.SnapshotPresent, true, false, false},
		{"IdTagRealOnly", protocol.SnapshotIDTagReal, false, true, false},
		{"IsCurrentOnly", protocol.SnapshotIsCurrent, false, false, true},
		{
			"PresentAndIdTagReal",
			protocol.SnapshotPresent | protocol.SnapshotIDTagReal,
			true, true, false,
		},
		{
			"PresentAndIsCurrent",
			protocol.SnapshotPresent | protocol.SnapshotIsCurrent,
			true, false, true,
		},
		{
			"AllFlags",
			protocol.SnapshotPresent | protocol.SnapshotIDTagReal | protocol.SnapshotIsCurrent,
			true, true, true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			resp := protocol.Response{
				Outcome:       protocol.OutcomeCompleted,
				ErrorCode:     0,
				JobID:         "job-12345",
				SnapshotFlags: tc.flags,
				MtimeNs:       1700000000123456789,
				OLHEpoch:      42,
				Size:          1024,
				StorageClass:  "COLD",
				DurationUs:    5000,
				Message:       "test message",
			}

			out := toCLIOutput(resp)

			if out.Outcome != "COMPLETED" {
				t.Errorf("got Outcome %s, want COMPLETED", out.Outcome)
			}
			if out.JobID != "job-12345" {
				t.Errorf("got JobID %s, want job-12345", out.JobID)
			}
			if out.SnapshotFlags != tc.flags {
				t.Errorf("got SnapshotFlags %d, want %d", out.SnapshotFlags, tc.flags)
			}
			if out.SnapshotPresent != tc.wantPresent {
				t.Errorf("got SnapshotPresent %v, want %v", out.SnapshotPresent, tc.wantPresent)
			}
			if out.IDTagReal != tc.wantIdTagReal {
				t.Errorf("got IDTagReal %v, want %v", out.IDTagReal, tc.wantIdTagReal)
			}
			if out.IsCurrent != tc.wantIsCurrent {
				t.Errorf("got IsCurrent %v, want %v", out.IsCurrent, tc.wantIsCurrent)
			}
			if out.MtimeNs != "1700000000123456789" {
				t.Errorf("got MtimeNs %s, want 1700000000123456789", out.MtimeNs)
			}
		})
	}
}
