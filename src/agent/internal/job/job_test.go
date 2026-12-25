// SPDX-License-Identifier: LGPL-2.1-or-later

package job

import (
	"regexp"
	"testing"
)

func TestJobInflightKeyNoCollision(t *testing.T) {
	j1 := Job{Day: 10, Tenant: "a.b", BucketInstance: "c", ShardVersion: 0, Shard: 1, Key: "k"}
	j2 := Job{Day: 20, Tenant: "a", BucketInstance: "b.c", ShardVersion: 0, Shard: 1, Key: "k"}
	if j1.InflightKey() == j2.InflightKey() {
		t.Fatalf("InflightKey collision between (a.b, c) and (a, b.c)")
	}

	j3 := Job{Day: 10, Tenant: "", BucketInstance: "inst", ShardVersion: 1, Shard: 0, Key: "k\xff1"}
	j4 := Job{Day: 10, Tenant: "", BucketInstance: "inst", ShardVersion: 1, Shard: 0, Key: "k\xff2"}
	if j3.InflightKey() == j4.InflightKey() {
		t.Fatalf("InflightKey collision between different keys")
	}
}

func TestNewJobID(t *testing.T) {
	re := regexp.MustCompile(`^[0-9a-f]{16}$`)
	id1 := NewJobID()
	id2 := NewJobID()
	if !re.MatchString(id1) {
		t.Fatalf("NewJobID() = %q does not match ^[0-9a-f]{16}$", id1)
	}
	if !re.MatchString(id2) {
		t.Fatalf("NewJobID() = %q does not match ^[0-9a-f]{16}$", id2)
	}
	if id1 == id2 {
		t.Fatalf("NewJobID() returned duplicate ids: %q", id1)
	}
}
