// SPDX-License-Identifier: LGPL-2.1-or-later

package config

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"regexp"
	"strconv"
	"strings"
	"time"
)

// Exit codes defined in PLAN_v1 §8.
const (
	ExitOK        = 0
	ExitRuntime   = 1
	ExitUsage     = 2
	ExitCondition = 3
)

// ConfigError represents a usage or configuration error (exit code 2).
type ConfigError struct {
	Err error
}

func (e *ConfigError) Error() string {
	return e.Err.Error()
}

func (e *ConfigError) Unwrap() error {
	return e.Err
}

func (e *ConfigError) ExitCode() int {
	return ExitUsage
}

func NewConfigError(format string, args ...any) *ConfigError {
	return &ConfigError{Err: fmt.Errorf(format, args...)}
}

// SSHConfig holds SSH connection settings for remote hosts.
type SSHConfig struct {
	User    string   `json:"user"`
	Options []string `json:"options"`
}

// HostConfig defines one host in the benchmark topology.
type HostConfig struct {
	Name       string   `json:"name"`
	Address    string   `json:"address"`
	Components []string `json:"components"`
}

// Config represents the parsed and validated bench.json.
type Config struct {
	System                 string       `json:"system"`
	LifecycleConfigFile    string       `json:"lifecycle_config_file,omitempty"`
	RgwDaemons             []string     `json:"rgw_daemons,omitempty"`
	EvidenceRoot           string       `json:"evidence_root"`
	S3Endpoints            []string     `json:"s3_endpoints"`
	S3Region               string       `json:"s3_region"`
	Bucket                 string       `json:"bucket"`
	TargetStorageClass     string       `json:"target_storage_class"`
	StorageClasses         []string     `json:"storage_classes"`
	WarpCmd                []string     `json:"warp_cmd"`
	WarpVersion            string       `json:"warp_version"`
	ObjectSize             string       `json:"object_size"`
	ObjectCount            int64        `json:"object_count"`
	PutConcurrent          int          `json:"put_concurrent"`
	PutTailDuration        string       `json:"put_tail_duration"`
	GetDuration            string       `json:"get_duration"`
	GetConcurrent          int          `json:"get_concurrent"`
	ListIntervalS          int          `json:"list_interval_s"`
	SettleTimeoutS         int          `json:"settle_timeout_s"`
	StallWindowS           int          `json:"stall_window_s"`
	ResettleTimeoutS       int          `json:"resettle_timeout_s"`
	MaxContainerAgeS       int          `json:"max_container_age_s"`
	CephCmd                []string     `json:"ceph_cmd"`
	DockerCmd              []string     `json:"docker_cmd"`
	SSH                    SSHConfig    `json:"ssh"`
	Hosts                  []HostConfig `json:"hosts"`
	AgentConfigInContainer string       `json:"agent_config_in_container"`
	PrometheusURL          string       `json:"prometheus_url"`
	PrometheusStepS        int          `json:"prometheus_step_s"`
	GrafanaURL             string       `json:"grafana_url"`
	ProvenanceFile         string       `json:"provenance_file"`

	// Parsed cached durations and lifecycle
	putTailDur time.Duration
	getDur     time.Duration
	Lifecycle  *LifecycleConfig `json:"-"`
}

func (c *Config) PutTailDurationVal() time.Duration {
	return c.putTailDur
}

func (c *Config) GetDurationVal() time.Duration {
	return c.getDur
}

// AgentHost returns the host configured with the agent component.
func (c *Config) AgentHost() *HostConfig {
	for i := range c.Hosts {
		for _, comp := range c.Hosts[i].Components {
			if comp == "agent" {
				return &c.Hosts[i]
			}
		}
	}
	return nil
}

// AgentHosts returns all hosts configured with the agent component in host order.
func (c *Config) AgentHosts() []*HostConfig {
	var res []*HostConfig
	for i := range c.Hosts {
		for _, comp := range c.Hosts[i].Components {
			if comp == "agent" {
				res = append(res, &c.Hosts[i])
				break
			}
		}
	}
	return res
}

// TransitiondHost returns the host configured with transitiond.
func (c *Config) TransitiondHost() *HostConfig {
	for i := range c.Hosts {
		for _, comp := range c.Hosts[i].Components {
			if comp == "transitiond" {
				return &c.Hosts[i]
			}
		}
	}
	return nil
}

// IngressHosts returns all hosts configured with an ingress component.
func (c *Config) IngressHosts() []*HostConfig {
	var res []*HostConfig
	for i := range c.Hosts {
		for _, comp := range c.Hosts[i].Components {
			if comp == "ingress" {
				res = append(res, &c.Hosts[i])
				break
			}
		}
	}
	return res
}

// LoadConfig reads and parses bench.json from the given file path.
func LoadConfig(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, NewConfigError("failed to read config file %q: %w", path, err)
	}
	return ParseConfig(data)
}

// checkNoNull traverses unmarshaled generic JSON data to detect any explicit null values.
func checkNoNull(v any, path string) error {
	if v == nil {
		if path == "" {
			return errors.New("top-level null value is not allowed")
		}
		return fmt.Errorf("null value is not allowed at %q", path)
	}
	switch val := v.(type) {
	case map[string]any:
		for k, child := range val {
			fieldPath := k
			if path != "" {
				fieldPath = path + "." + k
			}
			if err := checkNoNull(child, fieldPath); err != nil {
				return err
			}
		}
	case []any:
		for i, child := range val {
			elemPath := fmt.Sprintf("%s[%d]", path, i)
			if err := checkNoNull(child, elemPath); err != nil {
				return err
			}
		}
	}
	return nil
}

var warpSizeRegex = regexp.MustCompile(`^[0-9]+(\.[0-9]+)?\s*(B|KiB|MiB|GiB|TiB|KB|MB|GB|TB|b|kib|mib|gib|tib|kb|mb|gb|tb)?$`)

// ParseConfig parses JSON bytes into a Config struct and applies strict validation.
func ParseConfig(data []byte) (*Config, error) {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 {
		return nil, NewConfigError("config data is empty")
	}

	// 1. Check for any explicit null values.
	var rawCheck any
	decCheck := json.NewDecoder(bytes.NewReader(trimmed))
	if err := decCheck.Decode(&rawCheck); err != nil {
		return nil, NewConfigError("invalid JSON syntax: %w", err)
	}
	if err := checkNoNull(rawCheck, ""); err != nil {
		return nil, NewConfigError("null value rejected: %w", err)
	}

	// 2. Strict decoding: DisallowUnknownFields and check trailing tokens.
	var cfg Config
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&cfg); err != nil {
		return nil, NewConfigError("failed to decode config: %w", err)
	}

	// Trailing token check
	var trailing json.RawMessage
	if err := dec.Decode(&trailing); err != io.EOF {
		return nil, NewConfigError("trailing tokens found after config JSON: %s", string(trailing))
	}

	// 3. Validation of fields.
	if err := validateConfig(&cfg); err != nil {
		return nil, err
	}

	return &cfg, nil
}

func validateConfig(cfg *Config) error {
	switch cfg.System {
	case "agent", "lifecycle":
	case "":
		return NewConfigError("missing required field 'system': must be \"agent\" or \"lifecycle\"")
	default:
		return NewConfigError("invalid 'system' %q: must be \"agent\" or \"lifecycle\"", cfg.System)
	}

	if strings.TrimSpace(cfg.EvidenceRoot) == "" {
		return NewConfigError("evidence_root must not be empty")
	}

	if len(cfg.S3Endpoints) == 0 {
		return NewConfigError("s3_endpoints must contain at least one endpoint")
	}
	for i, ep := range cfg.S3Endpoints {
		u, err := url.Parse(ep)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			return NewConfigError("s3_endpoints[%d] %q is invalid; must have http:// or https:// scheme and host", i, ep)
		}
	}

	if strings.TrimSpace(cfg.S3Region) == "" {
		return NewConfigError("s3_region must not be empty")
	}
	if strings.TrimSpace(cfg.Bucket) == "" {
		return NewConfigError("bucket must not be empty")
	}
	if strings.TrimSpace(cfg.TargetStorageClass) == "" {
		return NewConfigError("target_storage_class must not be empty")
	}
	if len(cfg.StorageClasses) == 0 {
		return NewConfigError("storage_classes must not be empty")
	}
	seenSC := make(map[string]bool)
	for _, sc := range cfg.StorageClasses {
		if seenSC[sc] {
			return NewConfigError("storage_classes contains duplicate class %q", sc)
		}
		seenSC[sc] = true
	}

	if len(cfg.WarpCmd) == 0 {
		return NewConfigError("warp_cmd must not be empty")
	}
	if strings.TrimSpace(cfg.WarpVersion) == "" {
		return NewConfigError("warp_version must not be empty")
	}

	if !warpSizeRegex.MatchString(strings.TrimSpace(cfg.ObjectSize)) {
		return NewConfigError("object_size %q is invalid warp size syntax", cfg.ObjectSize)
	}

	if cfg.ObjectCount <= 0 {
		return NewConfigError("object_count must be > 0, got %d", cfg.ObjectCount)
	}
	if cfg.PutConcurrent <= 0 {
		return NewConfigError("put_concurrent must be > 0, got %d", cfg.PutConcurrent)
	}

	putTail, err := time.ParseDuration(cfg.PutTailDuration)
	if err != nil || putTail <= 0 {
		return NewConfigError("put_tail_duration %q is invalid duration or <= 0: %v", cfg.PutTailDuration, err)
	}
	cfg.putTailDur = putTail

	getDur, err := time.ParseDuration(cfg.GetDuration)
	if err != nil || getDur <= 0 {
		return NewConfigError("get_duration %q is invalid duration or <= 0: %v", cfg.GetDuration, err)
	}
	cfg.getDur = getDur

	if cfg.GetConcurrent <= 0 {
		return NewConfigError("get_concurrent must be > 0, got %d", cfg.GetConcurrent)
	}
	if cfg.ListIntervalS <= 0 {
		return NewConfigError("list_interval_s must be > 0, got %d", cfg.ListIntervalS)
	}
	if cfg.SettleTimeoutS <= 0 {
		return NewConfigError("settle_timeout_s must be > 0, got %d", cfg.SettleTimeoutS)
	}
	if cfg.StallWindowS <= 0 {
		return NewConfigError("stall_window_s must be > 0, got %d", cfg.StallWindowS)
	}
	if cfg.ResettleTimeoutS <= 0 {
		return NewConfigError("resettle_timeout_s must be > 0, got %d", cfg.ResettleTimeoutS)
	}
	if cfg.MaxContainerAgeS <= 0 {
		return NewConfigError("max_container_age_s must be > 0, got %d", cfg.MaxContainerAgeS)
	}

	// ceph_cmd can be empty array [] but not nil
	if cfg.CephCmd == nil {
		return NewConfigError("ceph_cmd must be specified as an array")
	}
	if len(cfg.DockerCmd) == 0 {
		return NewConfigError("docker_cmd must not be empty")
	}

	if strings.TrimSpace(cfg.SSH.User) == "" {
		return NewConfigError("ssh.user must not be empty")
	}
	if cfg.SSH.Options == nil {
		cfg.SSH.Options = []string{}
	}

	if len(cfg.Hosts) == 0 {
		return NewConfigError("hosts must contain at least one host")
	}

	if cfg.System == "agent" {
		if strings.TrimSpace(cfg.LifecycleConfigFile) != "" {
			return NewConfigError("lifecycle_config_file must be empty or omitted for system 'agent'")
		}
		if len(cfg.RgwDaemons) > 0 {
			return NewConfigError("rgw_daemons must be empty or omitted for system 'agent'")
		}

		targetFound := false
		for _, sc := range cfg.StorageClasses {
			if sc == cfg.TargetStorageClass {
				targetFound = true
				break
			}
		}
		if !targetFound {
			return NewConfigError("storage_classes must contain target_storage_class %q", cfg.TargetStorageClass)
		}

		agentCount := 0
		transitiondCount := 0
		ingressCount := 0
		allowedComponents := map[string]bool{"ingress": true, "agent": true, "transitiond": true}

		for i, h := range cfg.Hosts {
			if strings.TrimSpace(h.Name) == "" {
				return NewConfigError("hosts[%d].name must not be empty", i)
			}
			if strings.TrimSpace(h.Address) == "" {
				return NewConfigError("hosts[%d].address must not be empty", i)
			}
			if len(h.Components) == 0 {
				return NewConfigError("hosts[%d].components must not be empty", i)
			}
			for _, comp := range h.Components {
				if !allowedComponents[comp] {
					return NewConfigError("hosts[%d] has unknown component %q (allowed: ingress, agent, transitiond)", i, comp)
				}
				switch comp {
				case "agent":
					agentCount++
				case "transitiond":
					transitiondCount++
				case "ingress":
					ingressCount++
				}
			}
		}

		if agentCount < 1 {
			return NewConfigError("at least 1 host must have 'agent' component, found %d", agentCount)
		}
		for i, h := range cfg.Hosts {
			hasAgent := false
			hasTransitiond := false
			for _, comp := range h.Components {
				if comp == "agent" {
					hasAgent = true
				}
				if comp == "transitiond" {
					hasTransitiond = true
				}
			}
			if hasAgent != hasTransitiond {
				return NewConfigError("hosts[%d] must have both 'agent' and 'transitiond' or neither (agent and transitiond run 1:1)", i)
			}
		}
		if ingressCount < 1 {
			return NewConfigError("at least 1 host must have 'ingress' component, found %d", ingressCount)
		}

		if strings.TrimSpace(cfg.AgentConfigInContainer) == "" {
			return NewConfigError("agent_config_in_container must not be empty")
		}
	} else if cfg.System == "lifecycle" {
		if strings.TrimSpace(cfg.LifecycleConfigFile) == "" {
			return NewConfigError("lifecycle_config_file must be specified for system 'lifecycle'")
		}
		if len(cfg.RgwDaemons) == 0 {
			return NewConfigError("rgw_daemons must contain at least one daemon for system 'lifecycle'")
		}
		seenDaemons := make(map[string]bool)
		for i, d := range cfg.RgwDaemons {
			trimmed := strings.TrimSpace(d)
			if trimmed == "" {
				return NewConfigError("rgw_daemons[%d] must not be empty", i)
			}
			if seenDaemons[trimmed] {
				return NewConfigError("rgw_daemons contains duplicate daemon %q", trimmed)
			}
			seenDaemons[trimmed] = true
		}

		if cfg.TargetStorageClass != cfg.StorageClasses[len(cfg.StorageClasses)-1] {
			return NewConfigError("target_storage_class %q must be the last element of storage_classes %v for system 'lifecycle'", cfg.TargetStorageClass, cfg.StorageClasses)
		}

		for i, h := range cfg.Hosts {
			if strings.TrimSpace(h.Name) == "" {
				return NewConfigError("hosts[%d].name must not be empty", i)
			}
			if strings.TrimSpace(h.Address) == "" {
				return NewConfigError("hosts[%d].address must not be empty", i)
			}
			if h.Components == nil {
				return NewConfigError("hosts[%d].components must not be omitted, must be empty array []", i)
			}
			if len(h.Components) > 0 {
				return NewConfigError("hosts[%d].components must be empty array [] for system 'lifecycle', got %v", i, h.Components)
			}
		}

		if strings.TrimSpace(cfg.AgentConfigInContainer) != "" {
			return NewConfigError("agent_config_in_container must be empty or omitted for system 'lifecycle'")
		}

		lcData, err := os.ReadFile(cfg.LifecycleConfigFile)
		if err != nil {
			return NewConfigError("failed to read lifecycle_config_file %q: %w", cfg.LifecycleConfigFile, err)
		}
		lc, err := ParseLifecycleConfig(lcData, cfg.StorageClasses, cfg.TargetStorageClass)
		if err != nil {
			return NewConfigError("invalid lifecycle configuration in %q: %w", cfg.LifecycleConfigFile, err)
		}
		cfg.Lifecycle = lc
	}

	if cfg.PrometheusURL != "" {
		u, err := url.Parse(cfg.PrometheusURL)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			return NewConfigError("prometheus_url %q is invalid; must be empty or have http:// or https:// scheme", cfg.PrometheusURL)
		}
	}
	if cfg.PrometheusStepS <= 0 {
		return NewConfigError("prometheus_step_s must be > 0, got %d", cfg.PrometheusStepS)
	}

	if strings.TrimSpace(cfg.ProvenanceFile) == "" {
		return NewConfigError("provenance_file must not be empty")
	}

	return nil
}

// ParseWarpSizeBytes parses a warp size string (e.g., "4KiB", "20MiB", "1024") into bytes.
func ParseWarpSizeBytes(s string) (int64, error) {
	s = strings.TrimSpace(s)
	if !warpSizeRegex.MatchString(s) {
		return 0, fmt.Errorf("invalid size format: %q", s)
	}
	// Extract number and unit
	numStr := s
	unit := ""
	for i, r := range s {
		if (r < '0' || r > '9') && r != '.' {
			numStr = strings.TrimSpace(s[:i])
			unit = strings.TrimSpace(s[i:])
			break
		}
	}
	val, err := strconv.ParseFloat(numStr, 64)
	if err != nil {
		return 0, err
	}
	var mult float64 = 1
	switch strings.ToLower(unit) {
	case "", "b":
		mult = 1
	case "kib":
		mult = 1024
	case "mib":
		mult = 1024 * 1024
	case "gib":
		mult = 1024 * 1024 * 1024
	case "tib":
		mult = 1024 * 1024 * 1024 * 1024
	case "kb":
		mult = 1000
	case "mb":
		mult = 1000 * 1000
	case "gb":
		mult = 1000 * 1000 * 1000
	case "tb":
		mult = 1000 * 1000 * 1000 * 1000
	default:
		return 0, fmt.Errorf("unknown unit %q", unit)
	}
	return int64(val * mult), nil
}
