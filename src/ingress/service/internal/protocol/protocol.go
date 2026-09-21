package protocol

import (
	"bytes"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"strings"
)

const (
	Magic            = "RGWA"
	WireVersion byte = 0x01
	WireFlags   byte = 0x00
	HeaderSize       = 12
	MaxIdentityBytes = 4096
	MaxPacketSize    = HeaderSize + MaxIdentityBytes
)

var (
	ErrPacketTooShort      = errors.New("datagram smaller than header size")
	ErrBadMagic            = errors.New("invalid protocol magic, expected RGWA")
	ErrBadVersion          = errors.New("unsupported protocol wire version")
	ErrBadFlags            = errors.New("non-zero reserved flags in packet")
	ErrBadReserved         = errors.New("non-zero reserved field in packet")
	ErrIdentityTooLarge    = errors.New("canonical identity length exceeds configured limit")
	ErrLengthMismatch      = errors.New("packet length does not match declared canonical length")
	ErrTruncatedPayload    = errors.New("canonical payload truncated")
	ErrEmbeddedNUL         = errors.New("textual field contains embedded NUL byte")
	ErrEmptyRequiredField  = errors.New("required bucket or key field is empty")
	ErrInvalidKind         = errors.New("invalid version kind, must be 'u' or 'v'")
	ErrInvalidInstance     = errors.New("invalid instance for given version kind")
)

type AccessEvent struct {
	Canonical string
	Hash      uint32
}

type CanonicalIdentity struct {
	Tenant    string
	Bucket    string
	ObjectKey string
	Kind      byte // 'u' or 'v'
	Instance  string
}

func DJB32(data []byte) uint32 {
	var h uint32 = 5381
	for _, b := range data {
		h = h*33 + uint32(b)
	}
	return h
}

func WorkerID(h uint32, workerShardCnt int) int {
	if workerShardCnt <= 0 {
		return 0
	}
	return int(uint64(h) % uint64(workerShardCnt))
}

func OmapShardID(h uint32, omapShardCnt uint64) uint64 {
	if omapShardCnt == 0 {
		return 0
	}
	return uint64(h) % omapShardCnt
}

func EncodeOMAPKey(canonical []byte) string {
	return base64.RawURLEncoding.EncodeToString(canonical)
}

func CounterOID(ingressID uint32, omapID uint64) string {
	return fmt.Sprintf("ingress_%d.cnt.shard.%d", ingressID, omapID)
}

func ScheduleOID(dateUTC string, omapID uint64) string {
	return fmt.Sprintf("day.%s.shard.%d", dateUTC, omapID)
}

func DecodePacket(data []byte, maxIdentityBytes int) (*AccessEvent, *CanonicalIdentity, error) {
	if len(data) < HeaderSize {
		return nil, nil, ErrPacketTooShort
	}

	if maxIdentityBytes <= 0 || maxIdentityBytes > MaxIdentityBytes {
		maxIdentityBytes = MaxIdentityBytes
	}

	if string(data[:4]) != Magic {
		return nil, nil, ErrBadMagic
	}
	if data[4] != WireVersion {
		return nil, nil, ErrBadVersion
	}
	if data[5] != WireFlags {
		return nil, nil, ErrBadFlags
	}
	if data[6] != 0x00 || data[7] != 0x00 {
		return nil, nil, ErrBadReserved
	}

	canonLen := int(binary.BigEndian.Uint32(data[8:12]))
	if canonLen <= 0 || canonLen > maxIdentityBytes {
		return nil, nil, ErrIdentityTooLarge
	}

	if len(data) != HeaderSize+canonLen {
		return nil, nil, ErrLengthMismatch
	}

	canonBytes := data[HeaderSize : HeaderSize+canonLen]
	ident, err := ParseCanonicalIdentity(canonBytes)
	if err != nil {
		return nil, nil, err
	}

	// Create owned immutable string copy
	canonStr := string(canonBytes)
	h := DJB32(canonBytes)

	event := &AccessEvent{
		Canonical: canonStr,
		Hash:      h,
	}

	return event, ident, nil
}

func ParseCanonicalIdentity(data []byte) (*CanonicalIdentity, error) {
	totalLen := len(data)
	offset := 0

	// 1. tenant
	if offset+4 > totalLen {
		return nil, ErrTruncatedPayload
	}
	tLen := int(binary.BigEndian.Uint32(data[offset : offset+4]))
	offset += 4
	if offset+tLen > totalLen {
		return nil, ErrTruncatedPayload
	}
	tenantBytes := data[offset : offset+tLen]
	offset += tLen

	// 2. bucket
	if offset+4 > totalLen {
		return nil, ErrTruncatedPayload
	}
	bLen := int(binary.BigEndian.Uint32(data[offset : offset+4]))
	offset += 4
	if offset+bLen > totalLen {
		return nil, ErrTruncatedPayload
	}
	bucketBytes := data[offset : offset+bLen]
	offset += bLen

	// 3. object_key
	if offset+4 > totalLen {
		return nil, ErrTruncatedPayload
	}
	kLen := int(binary.BigEndian.Uint32(data[offset : offset+4]))
	offset += 4
	if offset+kLen > totalLen {
		return nil, ErrTruncatedPayload
	}
	keyBytes := data[offset : offset+kLen]
	offset += kLen

	// 4. kind
	if offset+1 > totalLen {
		return nil, ErrTruncatedPayload
	}
	kind := data[offset]
	offset += 1

	// 5. instance
	if offset+4 > totalLen {
		return nil, ErrTruncatedPayload
	}
	iLen := int(binary.BigEndian.Uint32(data[offset : offset+4]))
	offset += 4
	if offset+iLen > totalLen {
		return nil, ErrTruncatedPayload
	}
	instanceBytes := data[offset : offset+iLen]
	offset += iLen

	if offset != totalLen {
		return nil, ErrLengthMismatch
	}

	// Validate semantics
	if bLen == 0 || kLen == 0 {
		return nil, ErrEmptyRequiredField
	}
	if bytes.IndexByte(tenantBytes, 0) != -1 ||
		bytes.IndexByte(bucketBytes, 0) != -1 ||
		bytes.IndexByte(keyBytes, 0) != -1 ||
		bytes.IndexByte(instanceBytes, 0) != -1 {
		return nil, ErrEmbeddedNUL
	}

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

	return &CanonicalIdentity{
		Tenant:    string(tenantBytes),
		Bucket:    string(bucketBytes),
		ObjectKey: string(keyBytes),
		Kind:      kind,
		Instance:  string(instanceBytes),
	}, nil
}

func EncodeCanonicalIdentity(id CanonicalIdentity) ([]byte, error) {
	if id.Bucket == "" || id.ObjectKey == "" {
		return nil, ErrEmptyRequiredField
	}
	if strings.IndexByte(id.Tenant, 0) != -1 ||
		strings.IndexByte(id.Bucket, 0) != -1 ||
		strings.IndexByte(id.ObjectKey, 0) != -1 ||
		strings.IndexByte(id.Instance, 0) != -1 {
		return nil, ErrEmbeddedNUL
	}

	if id.Kind == 'u' {
		if id.Instance != "" {
			return nil, ErrInvalidInstance
		}
	} else if id.Kind == 'v' {
		if id.Instance == "" || id.Instance == "null" {
			return nil, ErrInvalidInstance
		}
	} else {
		return nil, ErrInvalidKind
	}

	tBytes := []byte(id.Tenant)
	bBytes := []byte(id.Bucket)
	kBytes := []byte(id.ObjectKey)
	iBytes := []byte(id.Instance)

	totalLen := 4 + len(tBytes) + 4 + len(bBytes) + 4 + len(kBytes) + 1 + 4 + len(iBytes)
	if totalLen > MaxIdentityBytes {
		return nil, ErrIdentityTooLarge
	}

	buf := make([]byte, totalLen)
	offset := 0

	binary.BigEndian.PutUint32(buf[offset:offset+4], uint32(len(tBytes)))
	offset += 4
	copy(buf[offset:], tBytes)
	offset += len(tBytes)

	binary.BigEndian.PutUint32(buf[offset:offset+4], uint32(len(bBytes)))
	offset += 4
	copy(buf[offset:], bBytes)
	offset += len(bBytes)

	binary.BigEndian.PutUint32(buf[offset:offset+4], uint32(len(kBytes)))
	offset += 4
	copy(buf[offset:], kBytes)
	offset += len(kBytes)

	buf[offset] = id.Kind
	offset += 1

	binary.BigEndian.PutUint32(buf[offset:offset+4], uint32(len(iBytes)))
	offset += 4
	copy(buf[offset:], iBytes)
	offset += len(iBytes)

	return buf, nil
}

func FormatPacket(canonical []byte) ([]byte, error) {
	if len(canonical) == 0 || len(canonical) > MaxIdentityBytes {
		return nil, ErrIdentityTooLarge
	}

	pkt := make([]byte, HeaderSize+len(canonical))
	copy(pkt[:4], Magic)
	pkt[4] = WireVersion
	pkt[5] = WireFlags
	pkt[6] = 0x00
	pkt[7] = 0x00
	binary.BigEndian.PutUint32(pkt[8:12], uint32(len(canonical)))
	copy(pkt[12:], canonical)

	return pkt, nil
}
