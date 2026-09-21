package config

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

type Config struct {
	IngressIDFile             string `json:"ingress_id_file"`
	SocketPath                string `json:"socket_path"`
	LockPath                  string `json:"lock_path"`
	WorkerShardCnt            int    `json:"worker_shard_cnt"`
	OmapShardCnt              uint64 `json:"omap_shard_cnt"`
	MaxIdentityBytes          int    `json:"max_identity_bytes"`
	EventQueueCapacity        int    `json:"event_queue_capacity"`
	FlushQueueCapacity        int    `json:"flush_queue_capacity"`
	FlushIntervalMs           int    `json:"flush_interval_ms"`
	ActiveMaxKeys             int    `json:"active_max_keys"`
	ActiveMaxIdentityBytes    int    `json:"active_max_identity_bytes"`
	BatchMaxKeys              int    `json:"batch_max_keys"`
	BatchMaxBytes             int    `json:"batch_max_bytes"`
	RetryBaseMs               int    `json:"retry_base_ms"`
	RetryMaxMs                int    `json:"retry_max_ms"`
	ScheduleMaxAttempts       int    `json:"schedule_max_attempts"`
	ShutdownGraceMs           int    `json:"shutdown_grace_ms"`
	CephCluster               string `json:"ceph_cluster"`
	CephConf                  string `json:"ceph_conf"`
	CephIdentity              string `json:"ceph_identity"`
	KeyringPath               string `json:"keyring_path"`
	CounterPool               string `json:"counter_pool"`
	SchedulePool              string `json:"schedule_pool"`
	Namespace                 string `json:"namespace"`
	RadosOsdOpTimeoutSeconds  int    `json:"rados_osd_op_timeout_seconds"`
	RadosMonOpTimeoutSeconds  int    `json:"rados_mon_op_timeout_seconds"`

	// Loaded dynamically from IngressIDFile
	IngressID uint32 `json:"-"`
}

func DefaultConfig() Config {
	return Config{
		IngressIDFile:            "/etc/rgw-tiering/ingress-id",
		SocketPath:               "/run/rgw-tiering/access.sock",
		LockPath:                 "/run/rgw-tiering/ingress.lock",
		WorkerShardCnt:           4,
		OmapShardCnt:             1000000,
		MaxIdentityBytes:         4096,
		EventQueueCapacity:       1024,
		FlushQueueCapacity:       1,
		FlushIntervalMs:          5000,
		ActiveMaxKeys:            4096,
		ActiveMaxIdentityBytes:   4194304,
		BatchMaxKeys:             256,
		BatchMaxBytes:            1048576,
		RetryBaseMs:              100,
		RetryMaxMs:               5000,
		ScheduleMaxAttempts:      3,
		ShutdownGraceMs:          10000,
		CephCluster:              "ceph",
		CephConf:                 "/etc/ceph/ceph.conf",
		CephIdentity:             "",
		KeyringPath:              "",
		CounterPool:              "tiering-cnt",
		SchedulePool:             "tiering-schedule",
		Namespace:                "tiering-v1",
		RadosOsdOpTimeoutSeconds: 0,
		RadosMonOpTimeoutSeconds: 5,
	}
}

// ParseID strictly parses a single-line ASCII integer in range 1..4294967295
func ParseID(data []byte) (uint32, error) {
	if len(data) == 0 {
		return 0, errors.New("empty ingress id file")
	}
	if len(data) > 64 {
		return 0, errors.New("ingress id file exceeds 64 bytes limit")
	}

	s := string(data)
	if strings.HasSuffix(s, "\n") {
		s = s[:len(s)-1]
	}
	if strings.ContainsAny(s, "\r\n\t ") {
		return 0, errors.New("ingress id file contains illegal whitespace or multiple lines")
	}
	if len(s) == 0 {
		return 0, errors.New("empty ingress id content")
	}

	// Reject leading zero if length > 1
	if len(s) > 1 && s[0] == '0' {
		return 0, errors.New("ingress id contains leading zeros")
	}

	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return 0, fmt.Errorf("ingress id contains non-digit character: %q", s[i])
		}
	}

	id64, err := strconv.ParseUint(s, 10, 32)
	if err != nil {
		return 0, fmt.Errorf("invalid ingress id: %w", err)
	}
	if id64 < 1 || id64 > 4294967295 {
		return 0, fmt.Errorf("ingress id %d out of bounds (1..4294967295)", id64)
	}

	return uint32(id64), nil
}

func LoadConfig(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read config file: %w", err)
	}

	cfg := DefaultConfig()
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&cfg); err != nil {
		return nil, fmt.Errorf("decode config json: %w", err)
	}

	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("validate config: %w", err)
	}

	return &cfg, nil
}

func (c *Config) Validate() error {
	if c.IngressIDFile == "" || !filepath.IsAbs(c.IngressIDFile) {
		return errors.New("ingress_id_file must be an absolute path")
	}
	if c.SocketPath == "" || !filepath.IsAbs(c.SocketPath) {
		return errors.New("socket_path must be an absolute path")
	}
	if len(c.SocketPath) >= 108 { // Linux sockaddr_un.sun_path limit
		return errors.New("socket_path exceeds Linux AF_UNIX limit (108 bytes)")
	}
	if c.LockPath == "" || !filepath.IsAbs(c.LockPath) {
		return errors.New("lock_path must be an absolute path")
	}
	if c.WorkerShardCnt < 1 || c.WorkerShardCnt > 256 {
		return fmt.Errorf("worker_shard_cnt (%d) must be in range 1..256", c.WorkerShardCnt)
	}
	if c.OmapShardCnt < 1 || c.OmapShardCnt > 4294967296 {
		return fmt.Errorf("omap_shard_cnt (%d) must be in range 1..4294967296", c.OmapShardCnt)
	}
	if c.MaxIdentityBytes < 1 || c.MaxIdentityBytes > 4096 {
		return fmt.Errorf("max_identity_bytes (%d) must be in range 1..4096", c.MaxIdentityBytes)
	}
	if c.EventQueueCapacity <= 0 {
		return errors.New("event_queue_capacity must be positive")
	}
	if c.FlushQueueCapacity <= 0 {
		return errors.New("flush_queue_capacity must be positive")
	}
	if c.FlushIntervalMs <= 0 {
		return errors.New("flush_interval_ms must be positive")
	}
	if c.ActiveMaxKeys <= 0 {
		return errors.New("active_max_keys must be positive")
	}
	if c.ActiveMaxIdentityBytes <= 0 {
		return errors.New("active_max_identity_bytes must be positive")
	}
	if c.ActiveMaxIdentityBytes < c.MaxIdentityBytes {
		return errors.New("active_max_identity_bytes must be at least max_identity_bytes")
	}
	if c.BatchMaxKeys <= 0 {
		return errors.New("batch_max_keys must be positive")
	}
	if c.BatchMaxBytes <= 0 {
		return errors.New("batch_max_bytes must be positive")
	}
	if c.BatchMaxBytes < c.MaxIdentityBytes {
		return errors.New("batch_max_bytes must be at least max_identity_bytes")
	}
	if c.RetryBaseMs <= 0 {
		return errors.New("retry_base_ms must be positive")
	}
	if c.RetryMaxMs < c.RetryBaseMs {
		return errors.New("retry_max_ms must be >= retry_base_ms")
	}
	if c.ScheduleMaxAttempts < 1 {
		return errors.New("schedule_max_attempts must be >= 1")
	}
	if c.ShutdownGraceMs <= 0 {
		return errors.New("shutdown_grace_ms must be positive")
	}
	if c.CephCluster == "" {
		return errors.New("ceph_cluster must not be empty")
	}
	if c.CephConf == "" || !filepath.IsAbs(c.CephConf) {
		return errors.New("ceph_conf must be an absolute path")
	}
	if c.CephIdentity == "CHANGE-ME" {
		return errors.New("ceph_identity cannot be placeholder CHANGE-ME")
	}
	if c.KeyringPath == "CHANGE-ME" {
		return errors.New("keyring_path cannot be placeholder CHANGE-ME")
	}
	if c.CounterPool == "" {
		return errors.New("counter_pool must not be empty")
	}
	if c.SchedulePool == "" {
		return errors.New("schedule_pool must not be empty")
	}
	if c.Namespace == "" {
		return errors.New("namespace must not be empty")
	}
	if c.RadosOsdOpTimeoutSeconds < 0 {
		return errors.New("rados_osd_op_timeout_seconds cannot be negative")
	}
	if c.RadosMonOpTimeoutSeconds < 0 {
		return errors.New("rados_mon_op_timeout_seconds cannot be negative")
	}

	return nil
}

func (c *Config) LoadIngressID() error {
	f, err := os.Open(c.IngressIDFile)
	if err != nil {
		return fmt.Errorf("open ingress_id_file: %w", err)
	}
	defer f.Close()

	buf := make([]byte, 65)
	n, err := f.Read(buf)
	if err != nil && !errors.Is(err, io.EOF) {
		return fmt.Errorf("read ingress_id_file: %w", err)
	}

	id, err := ParseID(buf[:n])
	if err != nil {
		return fmt.Errorf("parse ingress_id: %w", err)
	}

	c.IngressID = id
	return nil
}

func (c *Config) FlushInterval() time.Duration {
	return time.Duration(c.FlushIntervalMs) * time.Millisecond
}

func (c *Config) ShutdownGrace() time.Duration {
	return time.Duration(c.ShutdownGraceMs) * time.Millisecond
}

func (c *Config) RetryBase() time.Duration {
	return time.Duration(c.RetryBaseMs) * time.Millisecond
}

func (c *Config) RetryMax() time.Duration {
	return time.Duration(c.RetryMaxMs) * time.Millisecond
}
