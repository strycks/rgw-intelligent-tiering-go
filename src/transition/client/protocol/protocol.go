// SPDX-License-Identifier: LGPL-2.1-or-later

// Package protocol implements the wire framing, codecs, and validation rules for
// the Ceph Reef native transition daemon (rgw-tier-transitiond).
//
// Responsibilities:
// - Encodes Request frames and decodes Response frames over stream sockets.
// - Enforces length boundaries, ASCII printable checks, and UTF-8 storage key constraints.
// - Provides StorageKey normalization for unversioned, null-versioned, and versioned keys.
//
// Ownership: Pure codec package without network I/O or external dependencies.
package protocol

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"unicode/utf8"
)

// Wire constants matching daemon/protocol.h
var (
	Magic = [4]byte{'R', 'G', 'W', 'T'}
)

const (
	Version uint8 = 0x01

	MsgTypeDiscover   uint8 = 0x01
	MsgTypeTransition uint8 = 0x02
	MsgTypeResponse   uint8 = 0x81

	HeaderLen          = 12
	MaxRequestPayload  = 8192
	MaxResponsePayload = 4096

	ReqFlagHasExpectedMtime uint8 = 0x01

	SnapshotPresent   uint8 = 0x01
	SnapshotIDTagReal uint8 = 0x02
	SnapshotIsCurrent uint8 = 0x04
)

// Op specifies the request operation type.
type Op uint8

const (
	OpDiscover   Op = 0x01
	OpTransition Op = 0x02
)

func (op Op) String() string {
	switch op {
	case OpDiscover:
		return "DISCOVER"
	case OpTransition:
		return "TRANSITION"
	default:
		return fmt.Sprintf("UNKNOWN_OP(%d)", op)
	}
}

// Outcome represents the execution result from the daemon.
type Outcome uint8

const (
	OutcomeDiscovered      Outcome = 1
	OutcomeCompleted       Outcome = 2
	OutcomeAlreadyInTarget Outcome = 3
	OutcomeStale           Outcome = 4
	OutcomeNotFound        Outcome = 5
	OutcomeBusy            Outcome = 6
	OutcomeOverloaded      Outcome = 7
	OutcomeRetryable       Outcome = 8
	OutcomeUnknown         Outcome = 9
	OutcomeInvalidRequest  Outcome = 10
	OutcomeUnsupported     Outcome = 11
	OutcomeInternalError   Outcome = 12
	OutcomeShuttingDown    Outcome = 13
)

func (o Outcome) String() string {
	switch o {
	case OutcomeDiscovered:
		return "DISCOVERED"
	case OutcomeCompleted:
		return "COMPLETED"
	case OutcomeAlreadyInTarget:
		return "ALREADY_IN_TARGET"
	case OutcomeStale:
		return "STALE"
	case OutcomeNotFound:
		return "NOT_FOUND"
	case OutcomeBusy:
		return "BUSY"
	case OutcomeOverloaded:
		return "OVERLOADED"
	case OutcomeRetryable:
		return "RETRYABLE"
	case OutcomeUnknown:
		return "UNKNOWN"
	case OutcomeInvalidRequest:
		return "INVALID_REQUEST"
	case OutcomeUnsupported:
		return "UNSUPPORTED"
	case OutcomeInternalError:
		return "INTERNAL_ERROR"
	case OutcomeShuttingDown:
		return "SHUTTING_DOWN"
	default:
		return fmt.Sprintf("INVALID_OUTCOME(%d)", o)
	}
}

// Request holds typed parameters for a DISCOVER or TRANSITION operation.
type Request struct {
	JobID              string
	Tenant             string
	BucketInstanceID   string
	BucketName         string
	Key                []byte
	TargetStorageClass string
	ExpectedMtimeNs    *uint64
}

// Response represents a decoded response frame from the daemon.
type Response struct {
	Outcome       Outcome
	SnapshotFlags uint8
	Reserved      uint16
	ErrorCode     int32
	MtimeNs       uint64
	OLHEpoch      uint64
	Size          uint64
	DurationUs    uint64
	StorageClass  string
	JobID         string
	Message       string
}

// ErrorCodeNoSuchBucket is error_code of a NOT_FOUND response when the bucket instance itself is gone.
const ErrorCodeNoSuchBucket int32 = -2002

// IsBucketNotFound reports NOT_FOUND caused by a missing bucket instance (get_bucket ENOENT).
func (r Response) IsBucketNotFound() bool {
	return r.Outcome == OutcomeNotFound && r.ErrorCode == ErrorCodeNoSuchBucket
}

// StorageKey constructs the canonical binary storage key K.
// - Unversioned or versionID == "null": K = objectName
// - Versioned: K = objectName || 0xFF || versionID
func StorageKey(objectName, versionID string) ([]byte, error) {
	if objectName == "" {
		return nil, errors.New("empty object name")
	}
	if !utf8.ValidString(objectName) {
		return nil, errors.New("object name is not valid UTF-8")
	}
	for i := 0; i < len(objectName); i++ {
		if objectName[i] == 0x00 || objectName[i] == 0xFF {
			return nil, errors.New("object name contains NUL or 0xFF byte")
		}
	}

	if versionID == "" || versionID == "null" {
		return []byte(objectName), nil
	}

	for i := 0; i < len(versionID); i++ {
		if versionID[i] == 0x00 || versionID[i] == 0xFF {
			return nil, errors.New("version ID contains NUL or 0xFF byte")
		}
	}

	k := make([]byte, 0, len(objectName)+1+len(versionID))
	k = append(k, objectName...)
	k = append(k, 0xFF)
	k = append(k, versionID...)
	return k, nil
}

// ValidateStorageKey checks whether key satisfies Section 5.1 constraints.
func ValidateStorageKey(key []byte) error {
	if len(key) == 0 {
		return errors.New("empty storage key")
	}
	if len(key) > 4096 {
		return errors.New("storage key exceeds 4096 bytes")
	}

	countFF := 0
	posFF := -1
	for i, b := range key {
		if b == 0x00 {
			return errors.New("storage key contains NUL byte")
		}
		if b == 0xFF {
			countFF++
			posFF = i
		}
	}

	if countFF == 0 {
		if !utf8.Valid(key) {
			return errors.New("unversioned storage key is not valid UTF-8")
		}
		return nil
	}

	if countFF == 1 {
		prefix := key[:posFF]
		suffix := key[posFF+1:]
		if len(prefix) == 0 {
			return errors.New("empty object name before 0xFF delimiter")
		}
		if len(suffix) == 0 {
			return errors.New("empty version ID after 0xFF delimiter")
		}
		if bytes.Equal(suffix, []byte("null")) {
			return errors.New("version ID 'null' is forbidden after 0xFF delimiter")
		}
		if !utf8.Valid(prefix) {
			return errors.New("object name prefix is not valid UTF-8")
		}
		return nil
	}

	return errors.New("multiple 0xFF delimiters in storage key")
}

func isPrintableAsciiNoSpace(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] < 0x21 || s[i] > 0x7E {
			return false
		}
	}
	return true
}

func isPrintableAsciiWithSpace(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] < 0x20 || s[i] > 0x7E {
			return false
		}
	}
	return true
}

func containsNulOrFF(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] == 0x00 || s[i] == 0xFF {
			return true
		}
	}
	return false
}

func appendLP(buf *bytes.Buffer, data []byte) {
	var lenBytes [4]byte
	binary.BigEndian.PutUint32(lenBytes[:], uint32(len(data)))
	buf.Write(lenBytes[:])
	buf.Write(data)
}

func readLP(r *bytes.Reader) ([]byte, error) {
	var lenBytes [4]byte
	if _, err := io.ReadFull(r, lenBytes[:]); err != nil {
		return nil, err
	}
	length := binary.BigEndian.Uint32(lenBytes[:])
	if int64(length) > int64(r.Len()) {
		return nil, errors.New("length prefix exceeds available payload")
	}
	data := make([]byte, length)
	if _, err := io.ReadFull(r, data); err != nil {
		return nil, err
	}
	return data, nil
}

// EncodeRequest encodes a Request frame into wire bytes according to Section 6.
func EncodeRequest(op Op, req Request) ([]byte, error) {
	if req.JobID == "" || len(req.JobID) > 128 || !isPrintableAsciiNoSpace(req.JobID) {
		return nil, errors.New("invalid job_id")
	}
	if len(req.Tenant) > 256 || containsNulOrFF(req.Tenant) {
		return nil, errors.New("invalid tenant")
	}
	if req.BucketInstanceID == "" || len(req.BucketInstanceID) > 256 || containsNulOrFF(req.BucketInstanceID) {
		return nil, errors.New("invalid bucket_instance_id")
	}
	if req.BucketName == "" || len(req.BucketName) > 255 || containsNulOrFF(req.BucketName) {
		return nil, errors.New("invalid bucket_name")
	}
	if err := ValidateStorageKey(req.Key); err != nil {
		return nil, fmt.Errorf("invalid storage_key_K: %w", err)
	}

	var flags uint8
	var expectedMtime uint64

	switch op {
	case OpDiscover:
		if req.TargetStorageClass != "" {
			return nil, errors.New("discover request target_storage_class must be empty")
		}
		if req.ExpectedMtimeNs != nil && *req.ExpectedMtimeNs != 0 {
			return nil, errors.New("discover request must not set expected_mtime_ns")
		}
	case OpTransition:
		if req.TargetStorageClass == "" || len(req.TargetStorageClass) > 128 || !isPrintableAsciiNoSpace(req.TargetStorageClass) {
			return nil, errors.New("transition request target_storage_class is invalid")
		}
		if req.ExpectedMtimeNs != nil {
			flags |= ReqFlagHasExpectedMtime
			expectedMtime = *req.ExpectedMtimeNs
		}
	default:
		return nil, fmt.Errorf("unknown operation %d", op)
	}

	var payload bytes.Buffer
	appendLP(&payload, []byte(req.JobID))
	appendLP(&payload, []byte(req.Tenant))
	appendLP(&payload, []byte(req.BucketInstanceID))
	appendLP(&payload, []byte(req.BucketName))
	appendLP(&payload, req.Key)
	appendLP(&payload, []byte(req.TargetStorageClass))
	payload.WriteByte(flags)

	var mtimeBytes [8]byte
	binary.BigEndian.PutUint64(mtimeBytes[:], expectedMtime)
	payload.Write(mtimeBytes[:])

	if payload.Len() > MaxRequestPayload {
		return nil, errors.New("request payload exceeds MaxRequestPayload")
	}

	frame := make([]byte, HeaderLen+payload.Len())
	copy(frame[0:4], Magic[:])
	frame[4] = Version
	frame[5] = uint8(op)
	frame[6] = 0x00
	frame[7] = 0x00
	binary.BigEndian.PutUint32(frame[8:12], uint32(payload.Len()))
	copy(frame[12:], payload.Bytes())

	return frame, nil
}

// DecodeResponse decodes a complete Response frame from byte slice.
func DecodeResponse(frame []byte) (Response, error) {
	if len(frame) < HeaderLen {
		return Response{}, errors.New("response frame truncated; shorter than 12 bytes")
	}
	if !bytes.Equal(frame[0:4], Magic[:]) {
		return Response{}, errors.New("invalid magic; expected RGWT")
	}
	if frame[4] != Version {
		return Response{}, errors.New("invalid wire version")
	}
	if frame[5] != MsgTypeResponse {
		return Response{}, fmt.Errorf("invalid response msg_type: 0x%02x", frame[5])
	}
	reserved := binary.BigEndian.Uint16(frame[6:8])
	if reserved != 0 {
		return Response{}, errors.New("reserved field is non-zero")
	}
	payloadLen := binary.BigEndian.Uint32(frame[8:12])
	if payloadLen > MaxResponsePayload {
		return Response{}, errors.New("response payload exceeds MaxResponsePayload")
	}
	if len(frame) < HeaderLen+int(payloadLen) {
		return Response{}, errors.New("response frame truncated")
	}
	if len(frame) > HeaderLen+int(payloadLen) {
		return Response{}, errors.New("trailing bytes after response payload")
	}

	payload := frame[HeaderLen:]
	if len(payload) < 40 {
		return Response{}, errors.New("response payload shorter than fixed 40 bytes")
	}

	rawOutcome := payload[0]
	if rawOutcome < 1 || rawOutcome > 13 {
		return Response{}, fmt.Errorf("invalid response outcome code %d", rawOutcome)
	}

	resp := Response{
		Outcome:       Outcome(rawOutcome),
		SnapshotFlags: payload[1],
		Reserved:      binary.BigEndian.Uint16(payload[2:4]),
		ErrorCode:     int32(binary.BigEndian.Uint32(payload[4:8])),
		MtimeNs:       binary.BigEndian.Uint64(payload[8:16]),
		OLHEpoch:      binary.BigEndian.Uint64(payload[16:24]),
		Size:          binary.BigEndian.Uint64(payload[24:32]),
		DurationUs:    binary.BigEndian.Uint64(payload[32:40]),
	}

	if resp.Reserved != 0 {
		return Response{}, errors.New("response payload reserved field non-zero")
	}
	if (resp.SnapshotFlags & ^uint8(0x07)) != 0 {
		return Response{}, errors.New("reserved snapshot flags set")
	}

	r := bytes.NewReader(payload[40:])
	scBytes, err := readLP(r)
	if err != nil {
		return Response{}, fmt.Errorf("reading storage_class: %w", err)
	}
	resp.StorageClass = string(scBytes)

	jobBytes, err := readLP(r)
	if err != nil {
		return Response{}, fmt.Errorf("reading job_id: %w", err)
	}
	resp.JobID = string(jobBytes)

	msgBytes, err := readLP(r)
	if err != nil {
		return Response{}, fmt.Errorf("reading message: %w", err)
	}
	resp.Message = string(msgBytes)

	if r.Len() > 0 {
		return Response{}, errors.New("trailing bytes inside response payload")
	}

	if (resp.SnapshotFlags & SnapshotPresent) == 0 {
		if resp.MtimeNs != 0 || resp.OLHEpoch != 0 || resp.Size != 0 || resp.StorageClass != "" {
			return Response{}, errors.New("snapshot fields must be 0/empty when SnapshotPresent is unset")
		}
	}
	if resp.JobID != "" && (len(resp.JobID) > 128 || !isPrintableAsciiNoSpace(resp.JobID)) {
		return Response{}, errors.New("invalid response job_id")
	}
	if len(resp.Message) > 512 || !isPrintableAsciiWithSpace(resp.Message) {
		return Response{}, errors.New("invalid response message")
	}

	return resp, nil
}

// ReadResponse reads a complete Response frame from an io.Reader stream.
func ReadResponse(r io.Reader) (Response, error) {
	var header [HeaderLen]byte
	if _, err := io.ReadFull(r, header[:]); err != nil {
		return Response{}, err
	}

	if !bytes.Equal(header[0:4], Magic[:]) {
		return Response{}, errors.New("invalid magic; expected RGWT")
	}
	if header[4] != Version {
		return Response{}, errors.New("invalid wire version")
	}
	if header[5] != MsgTypeResponse {
		return Response{}, fmt.Errorf("invalid response msg_type: 0x%02x", header[5])
	}
	if binary.BigEndian.Uint16(header[6:8]) != 0 {
		return Response{}, errors.New("reserved field non-zero")
	}
	payloadLen := binary.BigEndian.Uint32(header[8:12])
	if payloadLen > MaxResponsePayload {
		return Response{}, errors.New("response payload exceeds MaxResponsePayload")
	}

	frame := make([]byte, HeaderLen+payloadLen)
	copy(frame[:HeaderLen], header[:])
	if _, err := io.ReadFull(r, frame[HeaderLen:]); err != nil {
		return Response{}, err
	}

	return DecodeResponse(frame)
}
