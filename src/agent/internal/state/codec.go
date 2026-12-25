// SPDX-License-Identifier: LGPL-2.1-or-later

// Package state implements binary encoding and decoding for tiering_state v1.
// Spec: docs/PLANS/agent/PLAN_v1.md section 6
// Invariant: Encode output is deterministic and always >= 44 bytes; Decode rejects all corrupt or unaligned bytes.
// Boundary: Pure codec; does not manage storage OIDs or evaluate policy.

package state

import (
	"encoding/binary"
	"errors"
	"math"
)

// ErrStateCorrupt indicates the binary state buffer violated v1 format invariants.
var ErrStateCorrupt = errors.New("corrupt tiering_state v1 payload")

const (
	FormatVersion byte = 1

	FlagDeleted byte = 0x01
	FlagPending byte = 0x02

	BaseStateLen = 44
)

// Pending describes in-progress lease and target for an asynchronous object transition.
type Pending struct {
	LeaseUntilUnixMs uint64
	Target           string
	JobID            string
}

// State represents the durable tiering state persisted in RADOS OMAP.
type State struct {
	Generation  uint64
	Score       float64
	LastEvalDay int64
	NextEvalDay int64
	LastCnt     int64
	Deleted     bool
	Pending     *Pending
}

func validateState(s *State) error {
	if s.Generation < 1 {
		return ErrStateCorrupt
	}
	if math.IsNaN(s.Score) || math.IsInf(s.Score, 0) || s.Score < 0 {
		return ErrStateCorrupt
	}
	if s.LastEvalDay < 0 {
		return ErrStateCorrupt
	}
	if s.NextEvalDay != -1 && s.NextEvalDay <= s.LastEvalDay {
		return ErrStateCorrupt
	}
	if s.LastCnt < 0 {
		return ErrStateCorrupt
	}
	if s.Deleted && s.Pending != nil {
		return ErrStateCorrupt
	}
	if s.Deleted {
		// Invariant: I10: a tombstone always has next_eval_day > last_eval_day (its GC due day).
		if s.Score != 0 || s.NextEvalDay == -1 {
			return ErrStateCorrupt
		}
	}
	if s.Pending != nil {
		if s.NextEvalDay != -1 {
			return ErrStateCorrupt
		}
		targetLen := len(s.Pending.Target)
		if targetLen < 1 || targetLen > 128 {
			return ErrStateCorrupt
		}
		for i := 0; i < targetLen; i++ {
			c := s.Pending.Target[i]
			if c < 0x21 || c > 0x7E {
				return ErrStateCorrupt
			}
		}
		if len(s.Pending.JobID) != 16 {
			return ErrStateCorrupt
		}
		for i := 0; i < 16; i++ {
			c := s.Pending.JobID[i]
			isHex := (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')
			if !isHex {
				return ErrStateCorrupt
			}
		}
	}
	return nil
}

// Encode serializes State into big-endian byte slice.
func Encode(s State) ([]byte, error) {
	// Normalize -0.0 to +0.0
	if s.Score == 0.0 {
		s.Score = 0.0
	}

	if err := validateState(&s); err != nil {
		return nil, err
	}

	var flags byte
	if s.Deleted {
		flags |= FlagDeleted
	}
	if s.Pending != nil {
		flags |= FlagPending
	}

	totalLen := BaseStateLen
	if s.Pending != nil {
		totalLen = 70 + len(s.Pending.Target)
	}

	buf := make([]byte, totalLen)
	buf[0] = FormatVersion
	buf[1] = flags
	buf[2] = 0x00
	buf[3] = 0x00

	binary.BigEndian.PutUint64(buf[4:12], s.Generation)

	scoreBits := math.Float64bits(s.Score)
	if s.Score == 0.0 {
		scoreBits = 0 // guarantee positive zero bits
	}
	binary.BigEndian.PutUint64(buf[12:20], scoreBits)

	binary.BigEndian.PutUint64(buf[20:28], uint64(s.LastEvalDay))
	binary.BigEndian.PutUint64(buf[28:36], uint64(s.NextEvalDay))
	binary.BigEndian.PutUint64(buf[36:44], uint64(s.LastCnt))

	if s.Pending != nil {
		binary.BigEndian.PutUint64(buf[44:52], s.Pending.LeaseUntilUnixMs)
		targetBytes := []byte(s.Pending.Target)
		targetLen := len(targetBytes)
		buf[52] = byte(targetLen)
		copy(buf[53:53+targetLen], targetBytes)

		jobOffset := 53 + targetLen
		buf[jobOffset] = 16
		copy(buf[jobOffset+1:jobOffset+1+16], s.Pending.JobID)
	}

	return buf, nil
}

// Decode deserializes State strictly from big-endian bytes.
func Decode(b []byte) (State, error) {
	bLen := len(b)
	if bLen < BaseStateLen {
		return State{}, ErrStateCorrupt
	}

	if b[0] != FormatVersion {
		return State{}, ErrStateCorrupt
	}

	flags := b[1]
	if (flags & 0xFC) != 0 { // bits 2..7 must be 0
		return State{}, ErrStateCorrupt
	}
	isDeleted := (flags & FlagDeleted) != 0
	isPending := (flags & FlagPending) != 0
	if isDeleted && isPending {
		return State{}, ErrStateCorrupt
	}

	if b[2] != 0 || b[3] != 0 {
		return State{}, ErrStateCorrupt
	}

	if !isPending && bLen != BaseStateLen {
		return State{}, ErrStateCorrupt
	}

	gen := binary.BigEndian.Uint64(b[4:12])
	scoreBits := binary.BigEndian.Uint64(b[12:20])
	score := math.Float64frombits(scoreBits)
	if score == 0.0 {
		score = 0.0
	}

	lastEvalDay := int64(binary.BigEndian.Uint64(b[20:28]))
	nextEvalDay := int64(binary.BigEndian.Uint64(b[28:36]))
	lastCnt := int64(binary.BigEndian.Uint64(b[36:44]))

	var pending *Pending
	if isPending {
		if bLen < 53 {
			return State{}, ErrStateCorrupt
		}
		lease := binary.BigEndian.Uint64(b[44:52])
		targetLen := int(b[52])
		if targetLen < 1 || targetLen > 128 {
			return State{}, ErrStateCorrupt
		}
		expectedTotalLen := 70 + targetLen
		if bLen != expectedTotalLen {
			return State{}, ErrStateCorrupt
		}
		target := string(b[53 : 53+targetLen])

		jobOffset := 53 + targetLen
		jobLen := int(b[jobOffset])
		if jobLen != 16 {
			return State{}, ErrStateCorrupt
		}
		jobID := string(b[jobOffset+1 : jobOffset+1+16])

		pending = &Pending{
			LeaseUntilUnixMs: lease,
			Target:           target,
			JobID:            jobID,
		}
	}

	st := State{
		Generation:  gen,
		Score:       score,
		LastEvalDay: lastEvalDay,
		NextEvalDay: nextEvalDay,
		LastCnt:     lastCnt,
		Deleted:     isDeleted,
		Pending:     pending,
	}

	if err := validateState(&st); err != nil {
		return State{}, err
	}

	return st, nil
}
