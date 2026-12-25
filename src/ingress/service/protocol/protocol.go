// SPDX-License-Identifier: LGPL-2.1-or-later

package protocol

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"regexp"
	"strconv"
	"strings"
	"unicode/utf8"
)

// ============================================================================
// Wire Protocol Constants and Invariants: AccessEventV1 (AGENTS_PLAN v3, section 6.1)
// Single active wire contract (no backward compatibility, no legacy fallback).
// ============================================================================

const (
	// Magic 4-byte identifier for RGW access tracking datagram packets
	Magic = "RGWA"

	// WireVersion 0x01 per section 6.1 (AccessEventV1)
	WireVersion byte = 0x01

	// WireFlags reserved = 0
	WireFlags byte = 0x00

	// HeaderSize fixed 12 bytes
	HeaderSize = 12

	// MaxIdentityBytes upper bound for wire payload (including bucket_name)
	MaxIdentityBytes = 4096

	// MaxPacketSize maximum datagram size = 12 + 4096 = 4108 bytes
	MaxPacketSize = HeaderSize + MaxIdentityBytes

	// StorageKeyDelimiter byte 0xFF delimiting object_name and version_id in storage key K
	StorageKeyDelimiter byte = 0xFF

	// Bootstrap constants for Bucket Control auto-provisioning (section 9.1)
	BootstrapShardVersion    uint64 = 0
	BootstrapNumShards       uint64 = 65536
	BootstrapReshardStatus          = ControlStatusActive
	BootstrapTargetNumShards uint64 = 65536

	ControlStatusActive     = "ACTIVE"
	ControlStatusResharding = "RESHARDING"
	ControlStatusDeleted    = "DELETED"
	ControlStatusPurged     = "PURGED"
	ControlKeyReshardStatus = "reshard_status"
	ControlKeyDeletedDay    = "deleted_day"
)

// ControlFields is the exact OMAP key list every reader requests from a bucket control object.
var ControlFields = []string{
	"bucket_name",
	"shard_version",
	"num_shards",
	"reshard_status",
	"target_num_shards",
	"deleted_day",
}

// ============================================================================
// Standard Protocol Error Definitions
// ============================================================================

var (
	ErrPacketTooShort     = errors.New("datagram smaller than header size")
	ErrBadMagic           = errors.New("invalid protocol magic, expected RGWA")
	ErrBadVersion         = errors.New("unsupported protocol wire version (expected 0x01)")
	ErrBadFlags           = errors.New("non-zero reserved flags in packet")
	ErrBadReserved        = errors.New("non-zero reserved field in packet")
	ErrIdentityTooLarge   = errors.New("payload length exceeds configured limit")
	ErrLengthMismatch     = errors.New("packet length does not match declared payload length")
	ErrTruncatedPayload   = errors.New("payload data truncated")
	ErrEmbeddedNUL        = errors.New("textual field contains embedded NUL byte")
	ErrRawFFNotAllowed    = errors.New("raw field contains forbidden 0xFF delimiter byte")
	ErrInvalidUTF8        = errors.New("object name is not valid UTF-8")
	ErrEmptyRequiredField = errors.New("required field (bucket instance, bucket name, or object name) is empty")
	ErrInvalidKind        = errors.New("invalid version kind, must be 'u' or 'v'")
	ErrInvalidInstance    = errors.New("invalid instance for given version kind")
	ErrInvalidStorageKey  = errors.New("malformed storage key K")
	ErrNegativeDayIndex   = errors.New("day index cannot be negative")
	ErrNegativeEpochDay   = ErrNegativeDayIndex // alias
	ErrModeCorrupt        = errors.New("tiering.mode object or day_seconds key is corrupt")
	ErrInvalidCounter     = errors.New("invalid or corrupt counter value")
	ErrPermanent          = errors.New("permanent store error (EACCES/EPERM/EINVAL/E2BIG)")
	ErrControlCorrupt     = fmt.Errorf("%w: bucket control object is corrupt or missing required keys", ErrPermanent)
)

const (
	ModeOID           = "tiering.mode"
	ModeKeyDaySeconds = "day_seconds"
	MaxShardCount     = uint64(1) << 32
)

var baseNamespaceRegex = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,62}$`)

// ============================================================================
// Identity and Event Data Structures
// ============================================================================

// BucketID uniquely identifies a bucket instance in memory and caches (section 7.1).
// Both Tenant and Instance are retained to prevent multi-tenant collision.
type BucketID struct {
	Tenant   string
	Instance string
}

// String returns standard representation Tenant.Instance (empty tenant begins with dot: .Instance)
func (b BucketID) String() string {
	return b.Tenant + "." + b.Instance
}

// ObjectID uniquely identifies an object/version in the Go ingress service.
// Key represents the exact storage key K.
type ObjectID struct {
	Bucket BucketID
	Key    string
}

// AccessEventV1 represents the decoded payload from wire v1 packet (section 6.1)
type AccessEventV1 struct {
	Tenant         string
	BucketInstance string
	BucketName     string
	ObjectName     string
	Kind           byte // 'u' or 'v'
	Instance       string
}

// AccessEvent represents internal event enriched with routing and object hashes
type AccessEvent struct {
	ID         ObjectID
	BucketName string
	WorkerHash uint32
	ObjectHash uint32
}

// ============================================================================
// DJB32 Hashing Algorithm and Worker / Shard Calculation
// ============================================================================

// DJB32 computes 32-bit unsigned hash over byte slices (section 7).
// Initialized with h = 5381, treating each byte as unsigned 0..255 (byte 0xFF = 255).
// Byte-level iteration is mandatory to avoid UTF-8 replacement character mangling.
func DJB32(data []byte) uint32 {
	var h uint32 = 5381
	for _, b := range data {
		h = h*33 + uint32(b)
	}
	return h
}

// WorkerInput constructs byte input for worker routing: T + "." + B + "." + K.
// Empty tenant preserves leading dot: "." + B + "." + K.
func WorkerInput(tenant, bucketInstance, storageKey string) []byte {
	var buf bytes.Buffer
	buf.WriteString(tenant)
	buf.WriteByte('.')
	buf.WriteString(bucketInstance)
	buf.WriteByte('.')
	buf.WriteString(storageKey)
	return buf.Bytes()
}

// WorkerID computes worker index [0..W-1] from workerHash
func WorkerID(workerHash uint32, workerShardCnt int) int {
	if workerShardCnt <= 0 {
		return 0
	}
	return int(uint64(workerHash) % uint64(workerShardCnt))
}

// ObjectShardID computes persisted shard number [0..numShards-1] from objectHash
func ObjectShardID(objectHash uint32, numShards uint64) uint64 {
	if numShards == 0 {
		return 0
	}
	return uint64(objectHash) % numShards
}

// ============================================================================
// Storage Key K Codec (Section 5)
// ============================================================================

// BuildStorageKey generates OMAP key K from objectName, kind, and instance:
// - normalized null/unversioned: K = objectName
// - non-null version: K = objectName || 0xFF || version_id
// Strict validation invariants:
// - objectName: non-empty, valid UTF-8, no NUL byte, no 0xFF byte
// - kind 'u': instance must be empty
// - kind 'v': instance non-empty, not literal "null", no NUL byte, no 0xFF byte
func BuildStorageKey(objectName string, kind byte, instance string) (string, error) {
	if objectName == "" {
		return "", ErrEmptyRequiredField
	}
	if strings.IndexByte(objectName, StorageKeyDelimiter) != -1 {
		return "", ErrRawFFNotAllowed
	}
	if !utf8.ValidString(objectName) {
		return "", ErrInvalidUTF8
	}
	if strings.IndexByte(objectName, 0) != -1 {
		return "", ErrEmbeddedNUL
	}

	if kind == 'u' {
		if instance != "" {
			return "", ErrInvalidInstance
		}
		return objectName, nil
	} else if kind == 'v' {
		if instance == "" || instance == "null" {
			return "", ErrInvalidInstance
		}
		if strings.IndexByte(instance, 0) != -1 {
			return "", ErrEmbeddedNUL
		}
		if strings.IndexByte(instance, StorageKeyDelimiter) != -1 {
			return "", ErrRawFFNotAllowed
		}
		return objectName + "\xff" + instance, nil
	}

	return "", ErrInvalidKind
}

// ParseStorageKey decodes storage key K per section 5.1:
// 1. No 0xFF: non-empty K is unversioned/null object name.
// 2. Exactly one 0xFF: prefix is object name, suffix is version ID.
// 3. Validates prefix (valid UTF-8, no NUL) and suffix (non-empty, != "null", no NUL, no 0xFF).
// 4. Multiple 0xFF bytes or malformed fields are rejected.
func ParseStorageKey(k string) (objectName string, instance string, isVersioned bool, err error) {
	if k == "" {
		return "", "", false, ErrInvalidStorageKey
	}

	idx := strings.IndexByte(k, StorageKeyDelimiter)
	if idx == -1 {
		// Null / unversioned object
		if !utf8.ValidString(k) || strings.IndexByte(k, 0) != -1 {
			return "", "", false, ErrInvalidStorageKey
		}
		return k, "", false, nil
	}

	// Verify no additional 0xFF delimiter byte exists
	if strings.IndexByte(k[idx+1:], StorageKeyDelimiter) != -1 {
		return "", "", false, ErrInvalidStorageKey // More than one 0xFF delimiter
	}

	prefix := k[:idx]
	suffix := k[idx+1:]

	if prefix == "" || suffix == "" || suffix == "null" {
		return "", "", false, ErrInvalidStorageKey
	}
	if !utf8.ValidString(prefix) || strings.IndexByte(prefix, 0) != -1 {
		return "", "", false, ErrInvalidStorageKey
	}
	if strings.IndexByte(suffix, 0) != -1 {
		return "", "", false, ErrInvalidStorageKey
	}

	return prefix, suffix, true, nil
}

// ============================================================================
// OID Builders (Section 8.1)
// ============================================================================

// ControlOID returns the OID of Bucket Control in state pool: T.B (or .B when tenant is empty)
func ControlOID(tenant, bucketInstance string) string {
	return tenant + "." + bucketInstance
}

// StateOID returns the OID of algorithm state in state pool: T.B.V.S
func StateOID(tenant, bucketInstance string, shardVersion, shardNumber uint64) string {
	return fmt.Sprintf("%s.%s.%d.%d", tenant, bucketInstance, shardVersion, shardNumber)
}

// CounterOID returns the OID of ingress cumulative counter in cnt pool: T.B.V.I.S
func CounterOID(tenant, bucketInstance string, shardVersion uint64, ingressID uint32, shardNumber uint64) string {
	return fmt.Sprintf("%s.%s.%d.%d.%d", tenant, bucketInstance, shardVersion, ingressID, shardNumber)
}

// ScheduleOID returns the OID of access schedule hint in schedule pool: D.T.B.V.S
// D is day index. Empty tenant produces double dot: D..B.V.S
func ScheduleOID(day int64, tenant, bucketInstance string, shardVersion, shardNumber uint64) (string, error) {
	if day < 0 {
		return "", ErrNegativeDayIndex
	}
	return fmt.Sprintf("%d.%s.%s.%d.%d", day, tenant, bucketInstance, shardVersion, shardNumber), nil
}

// DayIndex calculates UTC day index = floor(unixSeconds / ds).
// Returns error if unixSeconds < 0 or ds not in [1, 86400].
func DayIndex(unixSeconds int64, ds int64) (int64, error) {
	if unixSeconds < 0 {
		return 0, errors.New("unix seconds cannot be negative")
	}
	if ds < 1 || ds > 86400 {
		return 0, errors.New("day_seconds must be in [1, 86400]")
	}
	return unixSeconds / ds, nil
}

// ParseCanonicalInt64 parses an ASCII decimal string strictly:
// - Non-empty
// - Digits '0'-'9' only (no signs '+', '-', no whitespace, no trailing bytes, no NUL)
// - No leading zeros unless the string is exactly "0"
// - Fits within [0, math.MaxInt64]
func ParseCanonicalInt64(s string) (int64, error) {
	if s == "" {
		return 0, fmt.Errorf("%w: empty counter string", ErrInvalidCounter)
	}
	if len(s) > 1 && s[0] == '0' {
		return 0, fmt.Errorf("%w: leading zero in counter string %q", ErrInvalidCounter, s)
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return 0, fmt.Errorf("%w: non-digit character in counter string %q", ErrInvalidCounter, s)
		}
	}
	val, err := strconv.ParseInt(s, 10, 64)
	if err != nil || val < 0 {
		return 0, fmt.Errorf("%w: numeric overflow in counter string %q", ErrInvalidCounter, s)
	}
	return val, nil
}

// ParseCanonicalUint64 parses an ASCII decimal string strictly for uint64 values:
// - Non-empty
// - Digits '0'-'9' only
// - No leading zeros unless the string is exactly "0"
// - Fits within [min, max]
func ParseCanonicalUint64(s string, min, max uint64) (uint64, error) {
	if s == "" {
		return 0, fmt.Errorf("%w: empty numeric string", ErrControlCorrupt)
	}
	if len(s) > 1 && s[0] == '0' {
		return 0, fmt.Errorf("%w: leading zero in numeric string %q", ErrControlCorrupt, s)
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return 0, fmt.Errorf("%w: non-digit character in numeric string %q", ErrControlCorrupt, s)
		}
	}
	val, err := strconv.ParseUint(s, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("%w: numeric parse error %q: %v", ErrControlCorrupt, s, err)
	}
	if val < min || val > max {
		return 0, fmt.Errorf("%w: value %d out of bounds [%d, %d]", ErrControlCorrupt, val, min, max)
	}
	return val, nil
}

// ParseDaySeconds strictly parses canonical uint64 in [1, 86400] and returns int64.
func ParseDaySeconds(v string) (int64, error) {
	val, err := ParseCanonicalUint64(v, 1, 86400)
	if err != nil {
		return 0, fmt.Errorf("%w: %v", ErrModeCorrupt, err)
	}
	return int64(val), nil
}

// ValidateBaseNamespace validates base_namespace against ^[a-z0-9][a-z0-9-]{0,62}$
func ValidateBaseNamespace(base string) error {
	if !baseNamespaceRegex.MatchString(base) {
		return fmt.Errorf("invalid base namespace %q: must match ^[a-z0-9][a-z0-9-]{0,62}$", base)
	}
	return nil
}

// EffectiveNamespace computes effective_namespace = base_namespace + "-d" + decimal(ds)
func EffectiveNamespace(base string, ds int64) string {
	return fmt.Sprintf("%s-d%d", base, ds)
}

// BucketControl represents the textual OMAP fields stored in state pool at OID T.B
type BucketControl struct {
	BucketName      string `json:"bucket_name"`
	ShardVersion    uint64 `json:"shard_version"`
	NumShards       uint64 `json:"num_shards"`
	ReshardStatus   string `json:"reshard_status"`
	TargetNumShards uint64 `json:"target_num_shards"`
	DeletedDay      int64  `json:"deleted_day"`
}

// ParseBucketControl validates that the 5 required fields are present and canonical,
// and strictly validates deleted_day based on reshard_status (docs/PLANS/gc/PLAN_v1.md section 6.1).
func ParseBucketControl(fields map[string][]byte) (*BucketControl, error) {
	reqKeys := []string{"bucket_name", "shard_version", "num_shards", "reshard_status", "target_num_shards"}
	for _, k := range reqKeys {
		if _, exists := fields[k]; !exists {
			return nil, fmt.Errorf("%w: missing required control field %q", ErrControlCorrupt, k)
		}
	}

	bucketName := string(fields["bucket_name"])
	sVerStr := string(fields["shard_version"])
	numShardsStr := string(fields["num_shards"])
	status := string(fields["reshard_status"])
	tgtShardsStr := string(fields["target_num_shards"])

	shardVer, err := ParseCanonicalUint64(sVerStr, 0, math.MaxUint64)
	if err != nil {
		return nil, fmt.Errorf("%w: invalid shard_version %q: %v", ErrControlCorrupt, sVerStr, err)
	}

	numShards, err := ParseCanonicalUint64(numShardsStr, 1, MaxShardCount)
	if err != nil {
		return nil, fmt.Errorf("%w: invalid num_shards %q: %v", ErrControlCorrupt, numShardsStr, err)
	}

	tgtShards, err := ParseCanonicalUint64(tgtShardsStr, 1, MaxShardCount)
	if err != nil {
		return nil, fmt.Errorf("%w: invalid target_num_shards %q: %v", ErrControlCorrupt, tgtShardsStr, err)
	}

	var deletedDay int64 = -1
	if status == ControlStatusDeleted || status == ControlStatusPurged {
		raw, exists := fields[ControlKeyDeletedDay]
		if !exists {
			return nil, fmt.Errorf("%w: missing required %q for status %s", ErrControlCorrupt, ControlKeyDeletedDay, status)
		}
		val, err := ParseCanonicalInt64(string(raw))
		if err != nil {
			return nil, fmt.Errorf("%w: invalid %q %q: %v", ErrControlCorrupt, ControlKeyDeletedDay, string(raw), err)
		}
		deletedDay = val
	} else {
		if _, exists := fields[ControlKeyDeletedDay]; exists {
			return nil, fmt.Errorf("%w: unexpected %q present for status %s", ErrControlCorrupt, ControlKeyDeletedDay, status)
		}
	}

	return &BucketControl{
		BucketName:      bucketName,
		ShardVersion:    shardVer,
		NumShards:       numShards,
		ReshardStatus:   status,
		TargetNumShards: tgtShards,
		DeletedDay:      deletedDay,
	}, nil
}

// ============================================================================
// Wire Protocol v1 Packet Formatting / Parsing: AccessEventV1 (Section 6)
// ============================================================================

// FormatWirePacket serializes binary wire v1 packet (AccessEventV1):
// Header: "RGWA" || 0x01 || 0x00 || 0x0000 || u32be(payload_len)
// Payload: LP(tenant) || LP(bucket_instance) || LP(bucket_name) || LP(object_name) || kind || LP(instance)
func FormatWirePacket(tenant, bucketInstance, bucketName, objectName string, kind byte, instance string) ([]byte, error) {
	if bucketInstance == "" || bucketName == "" || objectName == "" {
		return nil, ErrEmptyRequiredField
	}
	// Check raw 0xFF byte first to clearly identify delimiter violations
	if strings.IndexByte(tenant, StorageKeyDelimiter) != -1 ||
		strings.IndexByte(bucketInstance, StorageKeyDelimiter) != -1 ||
		strings.IndexByte(bucketName, StorageKeyDelimiter) != -1 ||
		strings.IndexByte(objectName, StorageKeyDelimiter) != -1 ||
		strings.IndexByte(instance, StorageKeyDelimiter) != -1 {
		return nil, ErrRawFFNotAllowed
	}

	if !utf8.ValidString(objectName) {
		return nil, ErrInvalidUTF8
	}

	if kind == 'u' {
		if instance != "" {
			return nil, ErrInvalidInstance
		}
	} else if kind == 'v' {
		if instance == "" || instance == "null" {
			return nil, ErrInvalidInstance
		}
	} else {
		return nil, ErrInvalidKind
	}

	tBytes := []byte(tenant)
	bBytes := []byte(bucketInstance)
	bnBytes := []byte(bucketName)
	oBytes := []byte(objectName)
	iBytes := []byte(instance)

	payloadLen := 4 + len(tBytes) +
		4 + len(bBytes) +
		4 + len(bnBytes) +
		4 + len(oBytes) +
		1 +
		4 + len(iBytes)

	if payloadLen > MaxIdentityBytes {
		return nil, ErrIdentityTooLarge
	}

	pkt := make([]byte, HeaderSize+payloadLen)
	copy(pkt[:4], Magic)
	pkt[4] = WireVersion
	pkt[5] = WireFlags
	pkt[6] = 0x00
	pkt[7] = 0x00
	binary.BigEndian.PutUint32(pkt[8:12], uint32(payloadLen))

	offset := HeaderSize

	binary.BigEndian.PutUint32(pkt[offset:offset+4], uint32(len(tBytes)))
	offset += 4
	copy(pkt[offset:], tBytes)
	offset += len(tBytes)

	binary.BigEndian.PutUint32(pkt[offset:offset+4], uint32(len(bBytes)))
	offset += 4
	copy(pkt[offset:], bBytes)
	offset += len(bBytes)

	binary.BigEndian.PutUint32(pkt[offset:offset+4], uint32(len(bnBytes)))
	offset += 4
	copy(pkt[offset:], bnBytes)
	offset += len(bnBytes)

	binary.BigEndian.PutUint32(pkt[offset:offset+4], uint32(len(oBytes)))
	offset += 4
	copy(pkt[offset:], oBytes)
	offset += len(oBytes)

	pkt[offset] = kind
	offset += 1

	binary.BigEndian.PutUint32(pkt[offset:offset+4], uint32(len(iBytes)))
	offset += 4
	copy(pkt[offset:], iBytes)
	offset += len(iBytes)

	return pkt, nil
}

// DecodeWirePacket deserializes binary wire v1 packet, returning a fully validated AccessEventV1
func DecodeWirePacket(data []byte, maxIdentityBytes int) (*AccessEventV1, error) {
	if len(data) < HeaderSize {
		return nil, ErrPacketTooShort
	}

	if maxIdentityBytes <= 0 || maxIdentityBytes > MaxIdentityBytes {
		maxIdentityBytes = MaxIdentityBytes
	}

	if string(data[:4]) != Magic {
		return nil, ErrBadMagic
	}
	if data[4] != WireVersion {
		return nil, ErrBadVersion
	}
	if data[5] != WireFlags {
		return nil, ErrBadFlags
	}
	if data[6] != 0x00 || data[7] != 0x00 {
		return nil, ErrBadReserved
	}

	payloadLen := int(binary.BigEndian.Uint32(data[8:12]))
	if payloadLen <= 0 || payloadLen > maxIdentityBytes {
		return nil, ErrIdentityTooLarge
	}

	if len(data) != HeaderSize+payloadLen {
		return nil, ErrLengthMismatch
	}

	payload := data[HeaderSize : HeaderSize+payloadLen]
	totalLen := len(payload)
	offset := 0

	// 1. tenant
	if offset+4 > totalLen {
		return nil, ErrTruncatedPayload
	}
	tLen := int(binary.BigEndian.Uint32(payload[offset : offset+4]))
	offset += 4
	if offset+tLen > totalLen {
		return nil, ErrTruncatedPayload
	}
	tenantBytes := payload[offset : offset+tLen]
	offset += tLen

	// 2. bucket instance id
	if offset+4 > totalLen {
		return nil, ErrTruncatedPayload
	}
	bLen := int(binary.BigEndian.Uint32(payload[offset : offset+4]))
	offset += 4
	if offset+bLen > totalLen {
		return nil, ErrTruncatedPayload
	}
	bucketBytes := payload[offset : offset+bLen]
	offset += bLen

	// 3. bucket name
	if offset+4 > totalLen {
		return nil, ErrTruncatedPayload
	}
	bnLen := int(binary.BigEndian.Uint32(payload[offset : offset+4]))
	offset += 4
	if offset+bnLen > totalLen {
		return nil, ErrTruncatedPayload
	}
	bucketNameBytes := payload[offset : offset+bnLen]
	offset += bnLen

	// 4. object name
	if offset+4 > totalLen {
		return nil, ErrTruncatedPayload
	}
	oLen := int(binary.BigEndian.Uint32(payload[offset : offset+4]))
	offset += 4
	if offset+oLen > totalLen {
		return nil, ErrTruncatedPayload
	}
	objectBytes := payload[offset : offset+oLen]
	offset += oLen

	// 5. kind (1 byte)
	if offset+1 > totalLen {
		return nil, ErrTruncatedPayload
	}
	kind := payload[offset]
	offset += 1

	// 6. instance
	if offset+4 > totalLen {
		return nil, ErrTruncatedPayload
	}
	iLen := int(binary.BigEndian.Uint32(payload[offset : offset+4]))
	offset += 4
	if offset+iLen > totalLen {
		return nil, ErrTruncatedPayload
	}
	instanceBytes := payload[offset : offset+iLen]
	offset += iLen

	if offset != totalLen {
		return nil, ErrLengthMismatch
	}

	// Validate required fields
	if bLen == 0 || bnLen == 0 || oLen == 0 {
		return nil, ErrEmptyRequiredField
	}

	// Validate raw 0xFF delimiter byte
	if bytes.IndexByte(tenantBytes, StorageKeyDelimiter) != -1 ||
		bytes.IndexByte(bucketBytes, StorageKeyDelimiter) != -1 ||
		bytes.IndexByte(bucketNameBytes, StorageKeyDelimiter) != -1 ||
		bytes.IndexByte(objectBytes, StorageKeyDelimiter) != -1 ||
		bytes.IndexByte(instanceBytes, StorageKeyDelimiter) != -1 {
		return nil, ErrRawFFNotAllowed
	}

	// Validate UTF-8 encoding on object name
	if !utf8.Valid(objectBytes) {
		return nil, ErrInvalidUTF8
	}

	// Validate NUL bytes
	if bytes.IndexByte(tenantBytes, 0) != -1 ||
		bytes.IndexByte(bucketBytes, 0) != -1 ||
		bytes.IndexByte(bucketNameBytes, 0) != -1 ||
		bytes.IndexByte(objectBytes, 0) != -1 ||
		bytes.IndexByte(instanceBytes, 0) != -1 {
		return nil, ErrEmbeddedNUL
	}

	// Validate kind and instance consistency
	if kind == 'u' {
		if iLen != 0 {
			return nil, ErrInvalidInstance
		}
	} else if kind == 'v' {
		if iLen == 0 || (iLen == 4 && string(instanceBytes) == "null") {
			return nil, ErrInvalidInstance
		}
	} else {
		return nil, ErrInvalidKind
	}

	return &AccessEventV1{
		Tenant:         string(tenantBytes),
		BucketInstance: string(bucketBytes),
		BucketName:     string(bucketNameBytes),
		ObjectName:     string(objectBytes),
		Kind:           kind,
		Instance:       string(instanceBytes),
	}, nil
}
