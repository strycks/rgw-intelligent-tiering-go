// SPDX-License-Identifier: LGPL-2.1-or-later

// Package job defines the unit of work and in-flight identity representation for rgw-tiering-agent.
// Spec: docs/PLANS/agent/PLAN_v1.md §11.1
// Invariant: InflightKey uniquely distinguishes (Tenant, BucketInstance, ShardVersion, Shard, Key) without collision.
// Boundary: Does not evaluate transitions or execute RADOS I/O.

package job

import (
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
)

// Job represents an evaluation task emitted by Scheduler and processed by Worker.
type Job struct {
	Day            int64  // Day index D from schedule OID; -1 for subcommand eval
	Tenant         string
	BucketInstance string
	ShardVersion   uint64
	Shard          uint64
	Key            string // Raw byte representation of storage key K
}

// InflightKey returns canonical binary key:
// u32be(len T) || T || u32be(len B) || B || u64be(V) || u64be(S) || u32be(len K) || K
func (j Job) InflightKey() string {
	tLen := len(j.Tenant)
	bLen := len(j.BucketInstance)
	kLen := len(j.Key)
	buf := make([]byte, 4+tLen+4+bLen+8+8+4+kLen)

	offset := 0
	binary.BigEndian.PutUint32(buf[offset:offset+4], uint32(tLen))
	offset += 4
	copy(buf[offset:offset+tLen], j.Tenant)
	offset += tLen

	binary.BigEndian.PutUint32(buf[offset:offset+4], uint32(bLen))
	offset += 4
	copy(buf[offset:offset+bLen], j.BucketInstance)
	offset += bLen

	binary.BigEndian.PutUint64(buf[offset:offset+8], j.ShardVersion)
	offset += 8

	binary.BigEndian.PutUint64(buf[offset:offset+8], j.Shard)
	offset += 8

	binary.BigEndian.PutUint32(buf[offset:offset+4], uint32(kLen))
	offset += 4
	copy(buf[offset:offset+kLen], j.Key)

	return string(buf)
}

// NewJobID generates a 16-character lowercase hex string from 8 random bytes.
func NewJobID() string {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		// Fallback panic in impossible scenario of system CSPRNG failure
		panic("crypto/rand read failed: " + err.Error())
	}
	return hex.EncodeToString(b[:])
}
