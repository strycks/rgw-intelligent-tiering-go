// SPDX-License-Identifier: LGPL-2.1-or-later

// Purpose: Agent configuration parsing, validation, and ingress IDs file parsing.
// Spec reference: PLAN_v1.md section 5.4, section 7.2, section 14.1; docs/PLANS/agent/FIX_v3.md §5.4; docs/PLANS/worker-v1/PLAN_v1.md §7.1; docs/PLANS/sched-recon/PLAN_v1.md §4.1; docs/PLANS/agent-backoff/PLAN_v1.md §5.1; docs/PLANS/sched-scale/PLAN_v1.md §5.1.
// Key Invariant: Unknown fields, invalid bounds, non-canonical numbers, or missing files are rejected.
// Boundary: Pure configuration logic; does not establish RADOS or transition RPC connections.

package config

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/strycks/rgw-tiering-agent/internal/policy"
	"github.com/strycks/rgw-tiering-ingress/protocol"
)

var (
	ErrConfigValidation = errors.New("config validation error")
	ErrIngressIDs       = errors.New("ingress IDs error")
)

type Config struct {
	CephCluster                  *string       `json:"ceph_cluster,omitempty"`
	CephConf                     string        `json:"ceph_conf"`
	CephIdentity                 string        `json:"ceph_identity"`
	KeyringPath                  string        `json:"keyring_path"`
	RadosOsdOpTimeoutSeconds     *int          `json:"rados_osd_op_timeout_seconds,omitempty"`
	RadosMonOpTimeoutSeconds     *int          `json:"rados_mon_op_timeout_seconds,omitempty"`
	StatePool                    string        `json:"state_pool"`
	ControlPool                  string        `json:"control_pool"`
	CounterPool                  string        `json:"counter_pool"`
	SchedulePool                 string        `json:"schedule_pool"`
	BaseNamespace                *string       `json:"base_namespace,omitempty"`
	IngressIDsFile               string        `json:"ingress_ids_file"`
	TransitionSocket             string        `json:"transition_socket"`
	TransitionDialTimeoutMs      *int          `json:"transition_dial_timeout_ms,omitempty"`
	DiscoverRpcTimeoutMs         *int          `json:"discover_rpc_timeout_ms,omitempty"`
	TransitionRpcTimeoutMs       *int          `json:"transition_rpc_timeout_ms,omitempty"`
	LeaseMs                      *int          `json:"lease_ms,omitempty"`
	TransitionRequeueDelayMs     *int          `json:"transition_requeue_delay_ms,omitempty"`
	TransitionMaxAttempts        *int          `json:"transition_max_attempts,omitempty"`
	TransitionLaneSize           *int          `json:"transition_lane_size,omitempty"`
	TransitionLaneCapacity       *int          `json:"transition_lane_capacity,omitempty"`
	RetryBaseMs                  *int          `json:"retry_base_ms,omitempty"`
	RetryMaxMs                   *int          `json:"retry_max_ms,omitempty"`
	WorkerCount                  *int          `json:"worker_count,omitempty"`
	QueueCapacity                *int          `json:"queue_capacity,omitempty"`
	SchedulerTickMs              *int          `json:"scheduler_tick_ms,omitempty"`
	SchedulerRelistIntervalMs    *int          `json:"scheduler_relist_interval_ms,omitempty"`
	SchedulePageSize             *int          `json:"schedule_page_size,omitempty"`
	CloseGraceMs                 *int          `json:"close_grace_ms,omitempty"`
	ReconcileOpsPerSec           *int          `json:"reconcile_ops_per_sec,omitempty"`
	MetricsIntervalMs            *int          `json:"metrics_interval_ms,omitempty"`
	ShutdownGraceMs              *int          `json:"shutdown_grace_ms,omitempty"`
	GCAfterDays                  *int          `json:"gc_after_days,omitempty"`
	GCSpreadDays                 *int          `json:"gc_spread_days,omitempty"`
	DispatchRatePerSec           *int          `json:"dispatch_rate_per_sec,omitempty"`
	TransitiondBreakerFailures   *int          `json:"transitiond_breaker_failures,omitempty"`
	TransitiondBreakerOpenBaseMs *int          `json:"transitiond_breaker_open_base_ms,omitempty"`
	TransitiondBreakerOpenMaxMs  *int          `json:"transitiond_breaker_open_max_ms,omitempty"`
	HoldoffBaseMs                *int          `json:"holdoff_base_ms,omitempty"`
	HoldoffMaxMs                 *int          `json:"holdoff_max_ms,omitempty"`
	HoldoffMaxEntries            *int          `json:"holdoff_max_entries,omitempty"`
	DropLogIntervalMs            *int          `json:"drop_log_interval_ms,omitempty"`
	DropLogFullPerInterval       *int          `json:"drop_log_full_per_interval,omitempty"`
	SchedulerScanConcurrency     *int          `json:"scheduler_scan_concurrency,omitempty"`
	ScheduleReapWorkers          *int          `json:"schedule_reap_workers,omitempty"`
	ScheduleReapOpsPerSec        *int          `json:"schedule_reap_ops_per_sec,omitempty"`
	ScheduleReapQueueCapacity    *int          `json:"schedule_reap_queue_capacity,omitempty"`
	AgentShardCount              *int          `json:"agent_shard_count,omitempty"`
	AgentShardIndex              *int          `json:"agent_shard_index,omitempty"`
	Policy                       policy.Policy `json:"policy"`
	hasPolicy                    bool
}

// ResolvedConfig holds the configuration with defaults filled in.
type ResolvedConfig struct {
	CephCluster                  string
	CephConf                     string
	CephIdentity                 string
	KeyringPath                  string
	RadosOsdOpTimeoutSeconds     int
	RadosMonOpTimeoutSeconds     int
	StatePool                    string
	ControlPool                  string
	CounterPool                  string
	SchedulePool                 string
	BaseNamespace                string
	IngressIDsFile               string
	TransitionSocket             string
	TransitionDialTimeoutMs      int
	DiscoverRpcTimeoutMs         int
	TransitionRpcTimeoutMs       int
	LeaseMs                      int
	TransitionRequeueDelayMs     int
	TransitionMaxAttempts        int
	TransitionLaneSize           int
	TransitionLaneCapacity       int
	RetryBaseMs                  int
	RetryMaxMs                   int
	WorkerCount                  int
	QueueCapacity                int
	SchedulerTickMs              int
	SchedulerRelistIntervalMs    int
	SchedulePageSize             int
	CloseGraceMs                 int
	ReconcileOpsPerSec           int
	MetricsIntervalMs            int
	ShutdownGraceMs              int
	GCAfterDays                  int
	GCSpreadDays                 int
	DispatchRatePerSec           int
	TransitiondBreakerFailures   int
	TransitiondBreakerOpenBaseMs int
	TransitiondBreakerOpenMaxMs  int
	HoldoffBaseMs                int
	HoldoffMaxMs                 int
	HoldoffMaxEntries            int
	DropLogIntervalMs            int
	DropLogFullPerInterval       int
	SchedulerScanConcurrency     int
	ScheduleReapWorkers          int
	ScheduleReapOpsPerSec        int
	ScheduleReapQueueCapacity    int
	AgentShardCount              int
	AgentShardIndex              int
	Policy                       policy.Policy
}

func defaultInt(val *int, def int) int {
	if val == nil {
		return def
	}
	return *val
}

func checkNoNulls(v any, path string) error {
	if v == nil {
		if path == "" {
			return fmt.Errorf("%w: null value not allowed", ErrConfigValidation)
		}
		return fmt.Errorf("%w: null value not allowed at %s", ErrConfigValidation, path)
	}
	switch val := v.(type) {
	case map[string]any:
		for k, child := range val {
			fieldPath := k
			if path != "" {
				fieldPath = path + "." + k
			}
			if child == nil {
				return fmt.Errorf("%w: null value not allowed at %s", ErrConfigValidation, fieldPath)
			}
			if err := checkNoNulls(child, fieldPath); err != nil {
				return err
			}
		}
	case []any:
		for i, child := range val {
			fieldPath := fmt.Sprintf("%s[%d]", path, i)
			if child == nil {
				return fmt.Errorf("%w: null value not allowed at %s", ErrConfigValidation, fieldPath)
			}
			if err := checkNoNulls(child, fieldPath); err != nil {
				return err
			}
		}
	}
	return nil
}

func decodeStrict(data []byte) (*Config, error) {
	// 1. Decode whole file into any via json.Decoder + UseNumber; first value must be an object.
	var firstVal any
	dec1 := json.NewDecoder(bytes.NewReader(data))
	dec1.UseNumber()
	if err := dec1.Decode(&firstVal); err != nil {
		return nil, fmt.Errorf("%w: invalid JSON: %v", ErrConfigValidation, err)
	}
	if _, ok := firstVal.(map[string]any); !ok {
		return nil, fmt.Errorf("%w: top-level JSON must be an object", ErrConfigValidation)
	}

	// 2. Call Decode again: only io.EOF is accepted; any other token/value/error -> error
	var extra any
	if err := dec1.Decode(&extra); err != io.EOF {
		return nil, fmt.Errorf("%w: trailing data after JSON", ErrConfigValidation)
	}

	// 3. Walk tree: JSON null anywhere (top-level, in policy, in tiers) -> error with field path.
	if err := checkNoNulls(firstVal, ""); err != nil {
		return nil, err
	}

	// 4. Strict decode into struct (DisallowUnknownFields).
	var raw Config
	dec2 := json.NewDecoder(bytes.NewReader(data))
	dec2.DisallowUnknownFields()
	if err := dec2.Decode(&raw); err != nil {
		return nil, fmt.Errorf("%w: strict JSON decode failed: %v", ErrConfigValidation, err)
	}

	// 5. String fields with defaults (ceph_cluster, base_namespace) use *string: absent -> default; present -> validate constraints
	if raw.CephCluster != nil && *raw.CephCluster == "" {
		return nil, fmt.Errorf("%w: ceph_cluster must not be empty", ErrConfigValidation)
	}
	if raw.BaseNamespace != nil && *raw.BaseNamespace == "" {
		return nil, fmt.Errorf("%w: base_namespace must not be empty", ErrConfigValidation)
	}

	return &raw, nil
}

// Load loads and parses JSON config from a reader with strict unknown-fields checking.
func Load(r io.Reader) (*ResolvedConfig, error) {
	data, err := io.ReadAll(r)
	if err != nil {
		return nil, fmt.Errorf("%w: failed to read config: %v", ErrConfigValidation, err)
	}

	raw, err := decodeStrict(data)
	if err != nil {
		return nil, err
	}

	// First verify "policy" field is present in the JSON keys
	var rawMap map[string]json.RawMessage
	_ = json.Unmarshal(data, &rawMap)
	if _, ok := rawMap["policy"]; !ok {
		return nil, fmt.Errorf("%w: missing required field 'policy'", ErrConfigValidation)
	}

	cephCluster := "ceph"
	if raw.CephCluster != nil {
		cephCluster = *raw.CephCluster
	}
	baseNS := "tiering-v1"
	if raw.BaseNamespace != nil {
		baseNS = *raw.BaseNamespace
	}

	res := &ResolvedConfig{
		CephCluster:                  cephCluster,
		CephConf:                     raw.CephConf,
		CephIdentity:                 raw.CephIdentity,
		KeyringPath:                  raw.KeyringPath,
		RadosOsdOpTimeoutSeconds:     defaultInt(raw.RadosOsdOpTimeoutSeconds, 30),
		RadosMonOpTimeoutSeconds:     defaultInt(raw.RadosMonOpTimeoutSeconds, 5),
		StatePool:                    raw.StatePool,
		ControlPool:                  raw.ControlPool,
		CounterPool:                  raw.CounterPool,
		SchedulePool:                 raw.SchedulePool,
		BaseNamespace:                baseNS,
		IngressIDsFile:               raw.IngressIDsFile,
		TransitionSocket:             raw.TransitionSocket,
		TransitionDialTimeoutMs:      defaultInt(raw.TransitionDialTimeoutMs, 5000),
		DiscoverRpcTimeoutMs:         defaultInt(raw.DiscoverRpcTimeoutMs, 10000),
		TransitionRpcTimeoutMs:       defaultInt(raw.TransitionRpcTimeoutMs, 1800000),
		LeaseMs:                      defaultInt(raw.LeaseMs, 3600000),
		TransitionRequeueDelayMs:     defaultInt(raw.TransitionRequeueDelayMs, 60000),
		TransitionMaxAttempts:        defaultInt(raw.TransitionMaxAttempts, 3),
		TransitionLaneSize:           defaultInt(raw.TransitionLaneSize, 1),
		TransitionLaneCapacity:       defaultInt(raw.TransitionLaneCapacity, 64),
		RetryBaseMs:                  defaultInt(raw.RetryBaseMs, 200),
		RetryMaxMs:                   defaultInt(raw.RetryMaxMs, 5000),
		WorkerCount:                  defaultInt(raw.WorkerCount, 2),
		QueueCapacity:                defaultInt(raw.QueueCapacity, 64),
		SchedulerTickMs:              defaultInt(raw.SchedulerTickMs, 60000),
		SchedulerRelistIntervalMs:    defaultInt(raw.SchedulerRelistIntervalMs, 0),
		SchedulePageSize:             defaultInt(raw.SchedulePageSize, 256),
		CloseGraceMs:                 defaultInt(raw.CloseGraceMs, 600000),
		ReconcileOpsPerSec:           defaultInt(raw.ReconcileOpsPerSec, 100),
		MetricsIntervalMs:            defaultInt(raw.MetricsIntervalMs, 10000),
		ShutdownGraceMs:              defaultInt(raw.ShutdownGraceMs, 30000),
		GCAfterDays:                  defaultInt(raw.GCAfterDays, 1),
		GCSpreadDays:                 defaultInt(raw.GCSpreadDays, 7),
		DispatchRatePerSec:           defaultInt(raw.DispatchRatePerSec, 200),
		TransitiondBreakerFailures:   defaultInt(raw.TransitiondBreakerFailures, 5),
		TransitiondBreakerOpenBaseMs: defaultInt(raw.TransitiondBreakerOpenBaseMs, 1000),
		TransitiondBreakerOpenMaxMs:  defaultInt(raw.TransitiondBreakerOpenMaxMs, 60000),
		HoldoffBaseMs:                defaultInt(raw.HoldoffBaseMs, 10000),
		HoldoffMaxMs:                 defaultInt(raw.HoldoffMaxMs, 600000),
		HoldoffMaxEntries:            defaultInt(raw.HoldoffMaxEntries, 100000),
		DropLogIntervalMs:            defaultInt(raw.DropLogIntervalMs, 60000),
		DropLogFullPerInterval:       defaultInt(raw.DropLogFullPerInterval, 20),
		SchedulerScanConcurrency:     defaultInt(raw.SchedulerScanConcurrency, 8),
		ScheduleReapWorkers:          defaultInt(raw.ScheduleReapWorkers, 4),
		ScheduleReapOpsPerSec:        defaultInt(raw.ScheduleReapOpsPerSec, 100),
		ScheduleReapQueueCapacity:    defaultInt(raw.ScheduleReapQueueCapacity, 262144),
		AgentShardCount:              defaultInt(raw.AgentShardCount, 1),
		AgentShardIndex:              defaultInt(raw.AgentShardIndex, 0),
		Policy:                       raw.Policy,
	}

	if err := res.ValidateStatic(); err != nil {
		return nil, err
	}
	return res, nil
}

// LoadFile reads config from a file path.
func LoadFile(path string) (*ResolvedConfig, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("%w: cannot open config file %q: %v", ErrConfigValidation, path, err)
	}
	defer f.Close()
	return Load(f)
}

// LoadFileForMode reads config from a file path and validates only fields needed for mode commands (PLAN_v1 section 5.1).
func LoadFileForMode(path string) (*ResolvedConfig, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("%w: cannot open config file %q: %v", ErrConfigValidation, path, err)
	}
	defer f.Close()

	data, err := io.ReadAll(f)
	if err != nil {
		return nil, fmt.Errorf("%w: failed to read config: %v", ErrConfigValidation, err)
	}

	raw, err := decodeStrict(data)
	if err != nil {
		return nil, err
	}

	cephCluster := "ceph"
	if raw.CephCluster != nil {
		cephCluster = *raw.CephCluster
	}
	baseNS := "tiering-v1"
	if raw.BaseNamespace != nil {
		baseNS = *raw.BaseNamespace
	}

	res := &ResolvedConfig{
		CephCluster:              cephCluster,
		CephConf:                 raw.CephConf,
		CephIdentity:             raw.CephIdentity,
		KeyringPath:              raw.KeyringPath,
		RadosOsdOpTimeoutSeconds: defaultInt(raw.RadosOsdOpTimeoutSeconds, 30),
		RadosMonOpTimeoutSeconds: defaultInt(raw.RadosMonOpTimeoutSeconds, 5),
		StatePool:                raw.StatePool,
		ControlPool:              raw.ControlPool,
		CounterPool:              raw.CounterPool,
		SchedulePool:             raw.SchedulePool,
		BaseNamespace:            baseNS,
		IngressIDsFile:           raw.IngressIDsFile,
		TransitionSocket:         raw.TransitionSocket,
		Policy:                   raw.Policy,
	}

	if err := res.ValidateForMode(); err != nil {
		return nil, err
	}
	return res, nil
}

// ValidateForMode performs minimal validation required for mode subcommands (PLAN_v1 section 5.1).
func (c *ResolvedConfig) ValidateForMode() error {
	if c.CephCluster == "" {
		return fmt.Errorf("%w: ceph_cluster must not be empty", ErrConfigValidation)
	}
	if c.CephConf == "" {
		return fmt.Errorf("%w: ceph_conf is required", ErrConfigValidation)
	}
	if _, err := os.Stat(c.CephConf); err != nil {
		return fmt.Errorf("%w: ceph_conf file does not exist: %q", ErrConfigValidation, c.CephConf)
	}
	if !strings.HasPrefix(c.CephIdentity, "client.") {
		return fmt.Errorf("%w: ceph_identity must start with 'client.'", ErrConfigValidation)
	}
	if c.KeyringPath == "" {
		return fmt.Errorf("%w: keyring_path is required", ErrConfigValidation)
	}
	if _, err := os.Stat(c.KeyringPath); err != nil {
		return fmt.Errorf("%w: keyring_path file does not exist: %q", ErrConfigValidation, c.KeyringPath)
	}
	if c.RadosOsdOpTimeoutSeconds < 1 || c.RadosOsdOpTimeoutSeconds > 600 {
		return fmt.Errorf("%w: rados_osd_op_timeout_seconds must be between 1 and 600", ErrConfigValidation)
	}
	if c.RadosMonOpTimeoutSeconds < 1 || c.RadosMonOpTimeoutSeconds > 600 {
		return fmt.Errorf("%w: rados_mon_op_timeout_seconds must be between 1 and 600", ErrConfigValidation)
	}
	if c.StatePool == "" {
		return fmt.Errorf("%w: state_pool is required", ErrConfigValidation)
	}
	if err := protocol.ValidateBaseNamespace(c.BaseNamespace); err != nil {
		return fmt.Errorf("%w: invalid base_namespace: %v", ErrConfigValidation, err)
	}
	return nil
}

// ValidateStatic performs validation that does not require day_seconds (mode).
func (c *ResolvedConfig) ValidateStatic() error {
	if c.CephCluster == "" {
		return fmt.Errorf("%w: ceph_cluster must not be empty", ErrConfigValidation)
	}
	if c.CephConf == "" {
		return fmt.Errorf("%w: ceph_conf is required", ErrConfigValidation)
	}
	if _, err := os.Stat(c.CephConf); err != nil {
		return fmt.Errorf("%w: ceph_conf file does not exist: %q", ErrConfigValidation, c.CephConf)
	}
	if !strings.HasPrefix(c.CephIdentity, "client.") {
		return fmt.Errorf("%w: ceph_identity must start with 'client.'", ErrConfigValidation)
	}
	if c.KeyringPath == "" {
		return fmt.Errorf("%w: keyring_path is required", ErrConfigValidation)
	}
	if _, err := os.Stat(c.KeyringPath); err != nil {
		return fmt.Errorf("%w: keyring_path file does not exist: %q", ErrConfigValidation, c.KeyringPath)
	}
	if c.RadosOsdOpTimeoutSeconds < 1 || c.RadosOsdOpTimeoutSeconds > 600 {
		return fmt.Errorf("%w: rados_osd_op_timeout_seconds must be between 1 and 600", ErrConfigValidation)
	}
	if c.RadosMonOpTimeoutSeconds < 1 || c.RadosMonOpTimeoutSeconds > 600 {
		return fmt.Errorf("%w: rados_mon_op_timeout_seconds must be between 1 and 600", ErrConfigValidation)
	}
	if c.StatePool == "" {
		return fmt.Errorf("%w: state_pool is required", ErrConfigValidation)
	}
	if c.CounterPool == "" {
		return fmt.Errorf("%w: counter_pool is required", ErrConfigValidation)
	}
	if c.SchedulePool == "" {
		return fmt.Errorf("%w: schedule_pool is required", ErrConfigValidation)
	}
	if c.ControlPool == "" {
		return fmt.Errorf("%w: control_pool is required", ErrConfigValidation)
	}
	if c.ControlPool == c.StatePool || c.ControlPool == c.CounterPool || c.ControlPool == c.SchedulePool {
		return fmt.Errorf("%w: control_pool must differ from state_pool, counter_pool and schedule_pool", ErrConfigValidation)
	}
	if err := protocol.ValidateBaseNamespace(c.BaseNamespace); err != nil {
		return fmt.Errorf("%w: invalid base_namespace: %v", ErrConfigValidation, err)
	}
	if c.IngressIDsFile == "" {
		return fmt.Errorf("%w: ingress_ids_file is required", ErrConfigValidation)
	}
	if _, err := os.Stat(c.IngressIDsFile); err != nil {
		return fmt.Errorf("%w: ingress_ids_file does not exist: %q", ErrConfigValidation, c.IngressIDsFile)
	}
	if !filepath.IsAbs(c.TransitionSocket) {
		return fmt.Errorf("%w: transition_socket must be an absolute path: %q", ErrConfigValidation, c.TransitionSocket)
	}
	if c.TransitionDialTimeoutMs < 100 || c.TransitionDialTimeoutMs > 60000 {
		return fmt.Errorf("%w: transition_dial_timeout_ms must be 100..60000", ErrConfigValidation)
	}
	if c.DiscoverRpcTimeoutMs < 100 || c.DiscoverRpcTimeoutMs > 600000 {
		return fmt.Errorf("%w: discover_rpc_timeout_ms must be 100..600000", ErrConfigValidation)
	}
	if c.TransitionRpcTimeoutMs < 1000 || c.TransitionRpcTimeoutMs > 86400000 {
		return fmt.Errorf("%w: transition_rpc_timeout_ms must be 1000..86400000", ErrConfigValidation)
	}
	if c.LeaseMs <= c.DiscoverRpcTimeoutMs {
		return fmt.Errorf("%w: lease_ms (%d) must be greater than discover_rpc_timeout_ms (%d)", ErrConfigValidation, c.LeaseMs, c.DiscoverRpcTimeoutMs)
	}
	if c.LeaseMs <= c.TransitionRpcTimeoutMs {
		return fmt.Errorf("%w: lease_ms (%d) must be greater than transition_rpc_timeout_ms (%d)", ErrConfigValidation, c.LeaseMs, c.TransitionRpcTimeoutMs)
	}
	if c.LeaseMs > 86400000 {
		return fmt.Errorf("%w: lease_ms must be <= 86400000", ErrConfigValidation)
	}
	if c.TransitionRequeueDelayMs < 1000 || c.TransitionRequeueDelayMs >= c.LeaseMs {
		return fmt.Errorf("%w: transition_requeue_delay_ms must be 1000..lease_ms-1", ErrConfigValidation)
	}
	if c.TransitionMaxAttempts < 1 || c.TransitionMaxAttempts > 20 {
		return fmt.Errorf("%w: transition_max_attempts must be 1..20", ErrConfigValidation)
	}
	if c.TransitionLaneSize < 1 || c.TransitionLaneSize > 256 {
		return fmt.Errorf("%w: transition_lane_size must be 1..256", ErrConfigValidation)
	}
	if c.TransitionLaneCapacity < 1 || c.TransitionLaneCapacity > 65536 {
		return fmt.Errorf("%w: transition_lane_capacity must be 1..65536", ErrConfigValidation)
	}
	if c.RetryBaseMs < 1 || c.RetryBaseMs > 60000 {
		return fmt.Errorf("%w: retry_base_ms must be 1..60000", ErrConfigValidation)
	}
	if c.RetryMaxMs < c.RetryBaseMs || c.RetryMaxMs > 600000 {
		return fmt.Errorf("%w: retry_max_ms must be %d..600000", ErrConfigValidation, c.RetryBaseMs)
	}
	if c.WorkerCount < 1 || c.WorkerCount > 256 {
		return fmt.Errorf("%w: worker_count must be 1..256", ErrConfigValidation)
	}
	if c.QueueCapacity < 1 || c.QueueCapacity > 65536 {
		return fmt.Errorf("%w: queue_capacity must be 1..65536", ErrConfigValidation)
	}
	if c.SchedulerTickMs < 100 || c.SchedulerTickMs > 86400000 {
		return fmt.Errorf("%w: scheduler_tick_ms must be 100..86400000", ErrConfigValidation)
	}
	if c.SchedulerRelistIntervalMs != 0 && (c.SchedulerRelistIntervalMs < 1000 || c.SchedulerRelistIntervalMs > 86400000) {
		return fmt.Errorf("%w: scheduler_relist_interval_ms must be 0 or 1000..86400000", ErrConfigValidation)
	}
	if c.SchedulePageSize < 1 || c.SchedulePageSize > 10000 {
		return fmt.Errorf("%w: schedule_page_size must be 1..10000", ErrConfigValidation)
	}
	if c.CloseGraceMs < 1000 {
		return fmt.Errorf("%w: close_grace_ms must be >= 1000", ErrConfigValidation)
	}
	if c.ReconcileOpsPerSec < 1 || c.ReconcileOpsPerSec > 100000 {
		return fmt.Errorf("%w: reconcile_ops_per_sec must be 1..100000", ErrConfigValidation)
	}
	if c.MetricsIntervalMs < 100 || c.MetricsIntervalMs > 3600000 {
		return fmt.Errorf("%w: metrics_interval_ms must be 100..3600000", ErrConfigValidation)
	}
	if c.ShutdownGraceMs < 0 || c.ShutdownGraceMs > 600000 {
		return fmt.Errorf("%w: shutdown_grace_ms must be 0..600000", ErrConfigValidation)
	}
	if c.GCAfterDays < 1 || c.GCAfterDays > 3650 {
		return fmt.Errorf("%w: gc_after_days must be 1..3650", ErrConfigValidation)
	}
	if c.GCSpreadDays < 1 || c.GCSpreadDays > 365 {
		return fmt.Errorf("%w: gc_spread_days must be 1..365", ErrConfigValidation)
	}
	if c.DispatchRatePerSec < 0 || c.DispatchRatePerSec > 100000 {
		return fmt.Errorf("%w: dispatch_rate_per_sec must be 0..100000", ErrConfigValidation)
	}
	if c.TransitiondBreakerFailures < 0 || c.TransitiondBreakerFailures > 1000 {
		return fmt.Errorf("%w: transitiond_breaker_failures must be 0..1000", ErrConfigValidation)
	}
	if c.TransitiondBreakerOpenBaseMs < 100 || c.TransitiondBreakerOpenBaseMs > 600000 {
		return fmt.Errorf("%w: transitiond_breaker_open_base_ms must be 100..600000", ErrConfigValidation)
	}
	if c.TransitiondBreakerOpenMaxMs < c.TransitiondBreakerOpenBaseMs || c.TransitiondBreakerOpenMaxMs > 3600000 {
		return fmt.Errorf("%w: transitiond_breaker_open_max_ms must be open_base_ms..3600000", ErrConfigValidation)
	}
	if c.HoldoffBaseMs < 1000 || c.HoldoffBaseMs > 3600000 {
		return fmt.Errorf("%w: holdoff_base_ms must be 1000..3600000", ErrConfigValidation)
	}
	if c.HoldoffMaxMs < c.HoldoffBaseMs || c.HoldoffMaxMs > 86400000 {
		return fmt.Errorf("%w: holdoff_max_ms must be holdoff_base_ms..86400000", ErrConfigValidation)
	}
	if c.HoldoffMaxEntries < 0 || c.HoldoffMaxEntries > 10000000 {
		return fmt.Errorf("%w: holdoff_max_entries must be 0..10000000", ErrConfigValidation)
	}
	if c.DropLogIntervalMs < 1000 || c.DropLogIntervalMs > 3600000 {
		return fmt.Errorf("%w: drop_log_interval_ms must be 1000..3600000", ErrConfigValidation)
	}
	if c.DropLogFullPerInterval < 0 || c.DropLogFullPerInterval > 1000000 {
		return fmt.Errorf("%w: drop_log_full_per_interval must be 0..1000000", ErrConfigValidation)
	}
	if c.SchedulerScanConcurrency < 1 || c.SchedulerScanConcurrency > 256 {
		return fmt.Errorf("%w: scheduler_scan_concurrency must be 1..256", ErrConfigValidation)
	}
	if c.ScheduleReapWorkers < 1 || c.ScheduleReapWorkers > 256 {
		return fmt.Errorf("%w: schedule_reap_workers must be 1..256", ErrConfigValidation)
	}
	if c.ScheduleReapOpsPerSec < 0 || c.ScheduleReapOpsPerSec > 100000 {
		return fmt.Errorf("%w: schedule_reap_ops_per_sec must be 0..100000", ErrConfigValidation)
	}
	if c.ScheduleReapQueueCapacity < 1 || c.ScheduleReapQueueCapacity > 4194304 {
		return fmt.Errorf("%w: schedule_reap_queue_capacity must be 1..4194304", ErrConfigValidation)
	}
	if c.AgentShardCount < 1 || c.AgentShardCount > 65536 {
		return fmt.Errorf("%w: agent_shard_count must be 1..65536", ErrConfigValidation)
	}
	if c.AgentShardIndex < 0 || c.AgentShardIndex >= c.AgentShardCount {
		return fmt.Errorf("%w: agent_shard_index must be 0..agent_shard_count-1", ErrConfigValidation)
	}
	if err := policy.Validate(c.Policy); err != nil {
		return fmt.Errorf("%w: policy validation failed: %v", ErrConfigValidation, err)
	}
	return nil
}

// ValidateWithDS performs validation that depends on day_seconds (PLAN_v1 section 5.4).
func (c *ResolvedConfig) ValidateWithDS(ds int64) error {
	if ds < 1 || ds > 86400 {
		return fmt.Errorf("%w: invalid day_seconds: %d", ErrConfigValidation, ds)
	}
	dsMs := ds * 1000
	if int64(c.CloseGraceMs) < 1000 {
		return fmt.Errorf("%w: close_grace_ms (%d) must be >= 1000", ErrConfigValidation, c.CloseGraceMs)
	}
	if int64(c.CloseGraceMs) >= dsMs {
		return fmt.Errorf("%w: close_grace_ms (%d) must be < ds*1000 (%d)", ErrConfigValidation, c.CloseGraceMs, dsMs)
	}
	if int64(c.SchedulerTickMs) > dsMs {
		return fmt.Errorf("%w: scheduler_tick_ms (%d) must be <= ds*1000 (%d)", ErrConfigValidation, c.SchedulerTickMs, dsMs)
	}
	if c.TransitionRpcTimeoutMs >= c.LeaseMs {
		return fmt.Errorf("%w: transition_rpc_timeout_ms (%d) must be < lease_ms (%d)", ErrConfigValidation, c.TransitionRpcTimeoutMs, c.LeaseMs)
	}
	if c.DiscoverRpcTimeoutMs >= c.LeaseMs {
		return fmt.Errorf("%w: discover_rpc_timeout_ms (%d) must be < lease_ms (%d)", ErrConfigValidation, c.DiscoverRpcTimeoutMs, c.LeaseMs)
	}
	return nil
}

// ParseIngressIDsFile parses the ingress IDs file (PLAN_v1 section 7.2).
// Lines with comments or empty lines are skipped.
// Valid IDs are canonical decimal integers in 1..4294967295.
// Duplicate IDs, malformed lines, or 0 IDs return an error.
func ParseIngressIDsFile(path string) ([]uint32, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("%w: cannot open ingress IDs file: %v", ErrIngressIDs, err)
	}
	defer f.Close()

	var ids []uint32
	seen := make(map[uint32]struct{})

	scanner := bufio.NewScanner(f)
	lineNum := 0
	for scanner.Scan() {
		lineNum++
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		val, err := protocol.ParseCanonicalUint64(line, 1, 4294967295)
		if err != nil {
			return nil, fmt.Errorf("%w: line %d invalid canonical ID %q: %v", ErrIngressIDs, lineNum, line, err)
		}
		u32 := uint32(val)
		if _, ok := seen[u32]; ok {
			return nil, fmt.Errorf("%w: duplicate ingress ID %d at line %d", ErrIngressIDs, u32, lineNum)
		}
		seen[u32] = struct{}{}
		ids = append(ids, u32)
	}
	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("%w: scanner error: %v", ErrIngressIDs, err)
	}
	if len(ids) == 0 {
		return nil, fmt.Errorf("%w: ingress IDs file %q has no valid IDs", ErrIngressIDs, path)
	}
	return ids, nil
}
