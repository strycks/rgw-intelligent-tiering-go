// SPDX-License-Identifier: LGPL-2.1-or-later

package config

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/strycks/rgw-tiering-ingress/protocol"
)

// Config contains all operational settings for rgw-tiering-ingress per AGENTS_PLAN v3 (section 11.2)
type Config struct {
	IngressIDFile            string `json:"ingress_id_file"`
	SocketPath               string `json:"socket_path"`
	LockPath                 string `json:"lock_path"`
	WorkerShardCnt           int    `json:"worker_shard_cnt"`
	MaxIdentityBytes         int    `json:"max_identity_bytes"`
	EventQueueCapacity       int    `json:"event_queue_capacity"`
	FlushQueueCapacity       int    `json:"flush_queue_capacity"`
	FlushIntervalMs          int    `json:"flush_interval_ms"`
	ActiveMaxKeys            int    `json:"active_max_keys"`
	ActiveMaxIdentityBytes   int    `json:"active_max_identity_bytes"`
	BatchMaxKeys             int    `json:"batch_max_keys"`
	BatchMaxBytes            int    `json:"batch_max_bytes"`
	RetryBaseMs              int    `json:"retry_base_ms"`
	RetryMaxMs               int    `json:"retry_max_ms"`
	HandoffMaxAttempts       int    `json:"handoff_max_attempts"`
	HandoffMaxElapsedMs      int    `json:"handoff_max_elapsed_ms"`
	ControlMaxAttempts       int    `json:"control_max_attempts"`
	ControlMaxElapsedMs      int    `json:"control_max_elapsed_ms"`
	CounterReadMaxAttempts   int    `json:"counter_read_max_attempts"`
	CounterReadMaxElapsedMs  int    `json:"counter_read_max_elapsed_ms"`
	CounterSetMaxAttempts         int    `json:"counter_set_max_attempts"`
	CounterSetMaxElapsedMs        int    `json:"counter_set_max_elapsed_ms"`
	CounterCASConflictMaxAttempts int    `json:"counter_cas_conflict_max_attempts"`
	ScheduleMaxAttempts           int    `json:"schedule_max_attempts"`
	ScheduleMaxElapsedMs     int    `json:"schedule_max_elapsed_ms"`
	ShutdownGraceMs          int    `json:"shutdown_grace_ms"`
	CephCluster              string `json:"ceph_cluster"`
	CephConf                 string `json:"ceph_conf"`
	CephIdentity             string `json:"ceph_identity"`
	KeyringPath              string `json:"keyring_path"`
	StatePool                string `json:"state_pool"`
	ControlPool              string `json:"control_pool"`
	CounterPool              string `json:"counter_pool"`
	SchedulePool             string `json:"schedule_pool"`
	BaseNamespace            string `json:"base_namespace"`
	RadosOsdOpTimeoutSeconds int    `json:"rados_osd_op_timeout_seconds"`
	RadosMonOpTimeoutSeconds int    `json:"rados_mon_op_timeout_seconds"`

	// IngressID is dynamically read from IngressIDFile upon daemon startup
	IngressID uint32 `json:"-"`

	// DaySeconds and Namespace (effective) are discovered from tiering.mode at startup
	DaySeconds int64  `json:"-"`
	Namespace  string `json:"-"`
}

// DefaultConfig returns default configuration suitable for lab/prototype environments
func DefaultConfig() Config {
	return Config{
		IngressIDFile:            "/etc/rgw-tiering/ingress-id",
		SocketPath:               "/run/rgw-tiering/access.sock",
		LockPath:                 "/run/rgw-tiering/ingress.lock",
		WorkerShardCnt:           4,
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
		HandoffMaxAttempts:       5,
		HandoffMaxElapsedMs:      10000,
		ControlMaxAttempts:       5,
		ControlMaxElapsedMs:      10000,
		CounterReadMaxAttempts:   5,
		CounterReadMaxElapsedMs:  10000,
		CounterSetMaxAttempts:         5,
		CounterSetMaxElapsedMs:        10000,
		CounterCASConflictMaxAttempts: 5,
		ScheduleMaxAttempts:           3,
		ScheduleMaxElapsedMs:     10000,
		ShutdownGraceMs:          10000,
		CephCluster:              "ceph",
		CephConf:                 "/etc/ceph/ceph.conf",
		CephIdentity:             "",
		KeyringPath:              "",
		StatePool:                "tiering-state",
		ControlPool:              "tiering-control",
		CounterPool:              "tiering-cnt",
		SchedulePool:             "tiering-schedule",
		BaseNamespace:            "tiering-v1",
		Namespace:                "tiering-v1-d86400",
		DaySeconds:               86400,
		RadosOsdOpTimeoutSeconds: 0,
		RadosMonOpTimeoutSeconds: 5,
	}
}

// ParseID strictly parses a positive integer ID from ingress_id_file (range 1..4294967295)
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

	// Reject leading zeros when length > 1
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

// LoadConfig loads and strictly validates configuration from a JSON file (rejecting unknown fields and trailing garbage)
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

	// Reject trailing garbage or extra JSON documents (section 11.2)
	var extra json.RawMessage
	if err := dec.Decode(&extra); err != io.EOF {
		return nil, errors.New("config json contains unexpected trailing content")
	}

	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("validate config: %w", err)
	}

	return &cfg, nil
}

const (
	// Maximum milliseconds that can safely convert to time.Duration without int64 overflow
	maxSafeMs = math.MaxInt64 / int64(time.Millisecond)
	// Maximum seconds that can safely convert to time.Duration without int64 overflow
	maxSafeSeconds = math.MaxInt64 / int64(time.Second)
)

func validatePositiveMs(field string, ms int) error {
	if ms <= 0 {
		return fmt.Errorf("%s must be positive", field)
	}
	if int64(ms) > maxSafeMs {
		return fmt.Errorf("%s exceeds maximum safe duration (%d ms)", field, maxSafeMs)
	}
	return nil
}

func validateNonNegativeSeconds(field string, sec int) error {
	if sec < 0 {
		return fmt.Errorf("%s cannot be negative", field)
	}
	if int64(sec) > maxSafeSeconds {
		return fmt.Errorf("%s exceeds maximum safe duration in seconds (%d)", field, maxSafeSeconds)
	}
	return nil
}

// Validate verifies all invariant constraints across configuration fields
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
	if c.MaxIdentityBytes < 1 || c.MaxIdentityBytes > 4096 {
		return fmt.Errorf("max_identity_bytes (%d) must be in range 1..4096", c.MaxIdentityBytes)
	}
	if c.EventQueueCapacity <= 0 {
		return errors.New("event_queue_capacity must be positive")
	}
	if c.FlushQueueCapacity <= 0 {
		return errors.New("flush_queue_capacity must be positive")
	}
	if err := validatePositiveMs("flush_interval_ms", c.FlushIntervalMs); err != nil {
		return err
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
	if err := validatePositiveMs("retry_base_ms", c.RetryBaseMs); err != nil {
		return err
	}
	if err := validatePositiveMs("retry_max_ms", c.RetryMaxMs); err != nil {
		return err
	}
	if c.RetryMaxMs < c.RetryBaseMs {
		return errors.New("retry_max_ms must be >= retry_base_ms")
	}
	if c.HandoffMaxAttempts < 1 {
		return errors.New("handoff_max_attempts must be >= 1")
	}
	if err := validatePositiveMs("handoff_max_elapsed_ms", c.HandoffMaxElapsedMs); err != nil {
		return err
	}
	if c.ControlMaxAttempts < 1 {
		return errors.New("control_max_attempts must be >= 1")
	}
	if err := validatePositiveMs("control_max_elapsed_ms", c.ControlMaxElapsedMs); err != nil {
		return err
	}
	if c.CounterReadMaxAttempts < 1 {
		return errors.New("counter_read_max_attempts must be >= 1")
	}
	if err := validatePositiveMs("counter_read_max_elapsed_ms", c.CounterReadMaxElapsedMs); err != nil {
		return err
	}
	if c.CounterSetMaxAttempts < 1 {
		return errors.New("counter_set_max_attempts must be >= 1")
	}
	if err := validatePositiveMs("counter_set_max_elapsed_ms", c.CounterSetMaxElapsedMs); err != nil {
		return err
	}
	if c.CounterCASConflictMaxAttempts < 1 || c.CounterCASConflictMaxAttempts > 100 {
		return fmt.Errorf("counter_cas_conflict_max_attempts (%d) must be in range 1..100", c.CounterCASConflictMaxAttempts)
	}
	if c.ScheduleMaxAttempts < 1 {
		return errors.New("schedule_max_attempts must be >= 1")
	}
	if err := validatePositiveMs("schedule_max_elapsed_ms", c.ScheduleMaxElapsedMs); err != nil {
		return err
	}
	if err := validatePositiveMs("shutdown_grace_ms", c.ShutdownGraceMs); err != nil {
		return err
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
	if c.StatePool == "" {
		return errors.New("state_pool must not be empty")
	}
	if c.CounterPool == "" {
		return errors.New("counter_pool must not be empty")
	}
	if c.SchedulePool == "" {
		return errors.New("schedule_pool must not be empty")
	}
	if c.ControlPool == "" {
		return errors.New("control_pool must not be empty")
	}
	if c.ControlPool == c.StatePool || c.ControlPool == c.CounterPool || c.ControlPool == c.SchedulePool {
		return errors.New("control_pool must differ from state_pool, counter_pool and schedule_pool")
	}
	if err := protocol.ValidateBaseNamespace(c.BaseNamespace); err != nil {
		return err
	}
	if err := validateNonNegativeSeconds("rados_osd_op_timeout_seconds", c.RadosOsdOpTimeoutSeconds); err != nil {
		return err
	}
	if err := validateNonNegativeSeconds("rados_mon_op_timeout_seconds", c.RadosMonOpTimeoutSeconds); err != nil {
		return err
	}

	return nil
}

// LoadIngressID reads and parses the ingress ID from configured IngressIDFile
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

func (c *Config) HandoffMaxElapsed() time.Duration {
	return time.Duration(c.HandoffMaxElapsedMs) * time.Millisecond
}

func (c *Config) ControlMaxElapsed() time.Duration {
	return time.Duration(c.ControlMaxElapsedMs) * time.Millisecond
}

func (c *Config) CounterReadMaxElapsed() time.Duration {
	return time.Duration(c.CounterReadMaxElapsedMs) * time.Millisecond
}

func (c *Config) CounterSetMaxElapsed() time.Duration {
	return time.Duration(c.CounterSetMaxElapsedMs) * time.Millisecond
}

func (c *Config) ScheduleMaxElapsed() time.Duration {
	return time.Duration(c.ScheduleMaxElapsedMs) * time.Millisecond
}
