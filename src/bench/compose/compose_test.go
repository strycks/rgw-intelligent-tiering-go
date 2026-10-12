package compose

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strconv"
	"regexp"
	"strings"
	"testing"

	"github.com/strycks/rgw-tiering-bench/config"
)

// U-21: compose | Cross constraints of PLAN_v1 U-B-24 (content unchanged);
// added: socket_path of ingress.json = default value of --rgw-socket-path in build-images.sh
// and appears in the README; the README does not contain ingress.sock, verify, report, --until
func TestU21_ComposeConfigsAndMounts(t *testing.T) {
	configDir := filepath.Join(".", "config")

	// 1. Read agent.json
	agentBytes, err := os.ReadFile(filepath.Join(configDir, "agent.json"))
	if err != nil {
		t.Fatalf("failed to read agent.json: %v", err)
	}
	var agentCfg struct {
		WorkerCount      int    `json:"worker_count"`
		TransitionSocket string `json:"transition_socket"`
		CephConf         string `json:"ceph_conf"`
		KeyringPath      string `json:"keyring_path"`
		IngressIDsFile   string `json:"ingress_ids_file"`
		Policy           struct {
			Tiers []struct {
				StorageClass string `json:"storage_class"`
			} `json:"tiers"`
		} `json:"policy"`
	}
	if err := json.Unmarshal(agentBytes, &agentCfg); err != nil {
		t.Fatalf("failed to parse agent.json: %v", err)
	}

	// 2. Read transitiond.json
	transBytes, err := os.ReadFile(filepath.Join(configDir, "transitiond.json"))
	if err != nil {
		t.Fatalf("failed to read transitiond.json: %v", err)
	}
	var transCfg struct {
		WorkerThreads         int      `json:"worker_threads"`
		SocketPath            string   `json:"socket_path"`
		LockPath              string   `json:"lock_path"`
		AdminSocketPath       string   `json:"admin_socket_path"`
		CephConf              string   `json:"ceph_conf"`
		KeyringPath           string   `json:"keyring_path"`
		AllowedStorageClasses []string `json:"allowed_storage_classes"`
	}
	if err := json.Unmarshal(transBytes, &transCfg); err != nil {
		t.Fatalf("failed to parse transitiond.json: %v", err)
	}

	// 3. Read ingress.json
	ingressBytes, err := os.ReadFile(filepath.Join(configDir, "ingress.json"))
	if err != nil {
		t.Fatalf("failed to read ingress.json: %v", err)
	}
	var ingressCfg struct {
		IngressIDFile string `json:"ingress_id_file"`
		SocketPath    string `json:"socket_path"`
		LockPath      string `json:"lock_path"`
		CephConf      string `json:"ceph_conf"`
		KeyringPath   string `json:"keyring_path"`
	}
	if err := json.Unmarshal(ingressBytes, &ingressCfg); err != nil {
		t.Fatalf("failed to parse ingress.json: %v", err)
	}

	// 4. Check transitiond.allowed_storage_classes = set of agent.policy.tiers
	agentTiers := make(map[string]bool)
	for _, tr := range agentCfg.Policy.Tiers {
		agentTiers[tr.StorageClass] = true
	}
	transClasses := make(map[string]bool)
	for _, sc := range transCfg.AllowedStorageClasses {
		transClasses[sc] = true
	}
	if len(agentTiers) != len(transClasses) {
		t.Errorf("tier count mismatch: agent has %d, transitiond has %d", len(agentTiers), len(transClasses))
	}
	for sc := range agentTiers {
		if !transClasses[sc] {
			t.Errorf("storage class %q in agent.policy.tiers but not in transitiond.allowed_storage_classes", sc)
		}
	}

	// 5. Check transitiond.worker_threads >= agent.worker_count
	if transCfg.WorkerThreads < agentCfg.WorkerCount {
		t.Errorf("worker_threads (%d) < agent.worker_count (%d)", transCfg.WorkerThreads, agentCfg.WorkerCount)
	}

	// 6. Check agent.transition_socket = transitiond.socket_path
	if agentCfg.TransitionSocket != transCfg.SocketPath {
		t.Errorf("transition_socket mismatch: agent=%q, transitiond=%q", agentCfg.TransitionSocket, transCfg.SocketPath)
	}

	// 7. Check ingress-ids
	idsBytes, err := os.ReadFile(filepath.Join(configDir, "ingress-ids"))
	if err != nil {
		t.Fatalf("failed to read ingress-ids: %v", err)
	}
	lines := strings.Split(string(idsBytes), "\n")
	foundIDs := 0
	for _, l := range lines {
		l = strings.TrimSpace(l)
		if l == "" {
			continue
		}
		foundIDs++
		// Validate decimal number 1..4294967295 without leading zeros
		if len(l) > 1 && l[0] == '0' {
			t.Errorf("invalid ingress-id %q: leading zeros not allowed", l)
		}
		val, err := strconv.ParseUint(l, 10, 64)
		if err != nil || val < 1 || val > 4294967295 {
			t.Errorf("invalid ingress-id %q: must be decimal 1..4294967295", l)
		}
	}
	if foundIDs == 0 {
		t.Errorf("no ingress-ids found")
	}

	// 8. Check compose.yaml volume mounts cover all in-container config paths
	composeBytes, err := os.ReadFile(filepath.Join(".", "compose.yaml"))
	if err != nil {
		t.Fatalf("failed to read compose.yaml: %v", err)
	}
	composeStr := string(composeBytes)

	// Extract mount targets
	isCovered := func(path string) bool {
		// Checks if path or parent dir of path is mounted in compose.yaml
		for p := path; p != "" && p != "/" && p != "."; p = filepath.Dir(p) {
			if strings.Contains(composeStr, ":"+p) {
				return true
			}
		}
		return false
	}

	agentPaths := []string{
		agentCfg.CephConf,
		agentCfg.KeyringPath,
		agentCfg.IngressIDsFile,
		agentCfg.TransitionSocket,
	}
	for _, p := range agentPaths {
		if !isCovered(p) {
			t.Errorf("agent config path %q is not covered by compose.yaml volume mounts", p)
		}
	}

	transPaths := []string{
		transCfg.CephConf,
		transCfg.KeyringPath,
		transCfg.SocketPath,
		transCfg.LockPath,
		transCfg.AdminSocketPath,
	}
	for _, p := range transPaths {
		if !isCovered(p) {
			t.Errorf("transitiond config path %q is not covered by compose.yaml volume mounts", p)
		}
	}

	ingressPaths := []string{
		ingressCfg.CephConf,
		ingressCfg.KeyringPath,
		ingressCfg.IngressIDFile,
		ingressCfg.SocketPath,
		ingressCfg.LockPath,
	}
	for _, p := range ingressPaths {
		if !isCovered(p) {
			t.Errorf("ingress config path %q is not covered by compose.yaml volume mounts", p)
		}
	}

	// 9. Check socket_path of ingress.json = default --rgw-socket-path in build-images.sh
	buildImgBytes, err := os.ReadFile(filepath.Join("..", "container", "build-images.sh"))
	if err != nil {
		t.Fatalf("failed to read build-images.sh: %v", err)
	}
	var defaultSocketPath string
	for _, line := range strings.Split(string(buildImgBytes), "\n") {
		line = strings.TrimSpace(line)
		if strings.HasPrefix(line, `RGW_SOCKET_PATH="`) && strings.HasSuffix(line, `"`) {
			defaultSocketPath = strings.TrimSuffix(strings.TrimPrefix(line, `RGW_SOCKET_PATH="`), `"`)
			break
		}
	}
	if defaultSocketPath == "" {
		t.Fatalf("failed to find default RGW_SOCKET_PATH in build-images.sh")
	}
	if ingressCfg.SocketPath != defaultSocketPath {
		t.Errorf("ingress.json socket_path %q != default in build-images.sh %q", ingressCfg.SocketPath, defaultSocketPath)
	}

	// 10. Check README.md contains socket_path and does NOT contain forbidden strings
	readmeBytes, err := os.ReadFile(filepath.Join("..", "README.md"))
	if err != nil {
		t.Fatalf("failed to read README.md: %v", err)
	}
	readmeStr := string(readmeBytes)
	if !strings.Contains(readmeStr, ingressCfg.SocketPath) {
		t.Errorf("README.md does not contain ingress socket_path %q", ingressCfg.SocketPath)
	}
	for _, forbidden := range []string{"ingress.sock", "verify", "report", "--until"} {
		if strings.Contains(strings.ToLower(readmeStr), forbidden) {
			t.Errorf("README.md contains forbidden string %q", forbidden)
		}
	}

	// 11. Check image tar naming pattern in README.md matches build-images.sh format
	tarRegex := regexp.MustCompile(`images/rgw-tiering[^\s` + "`" + `"'\)]*\.tar\.gz`)
	matches := tarRegex.FindAllString(readmeStr, -1)
	if len(matches) < 3 {
		t.Errorf("expected at least 3 image tar references in README.md, found %d", len(matches))
	}
	expectedTarPattern := regexp.MustCompile(`^images/rgw-tiering-(agent|ingress|transitiond)-<tag>\.tar\.gz$`)
	for _, m := range matches {
		if !expectedTarPattern.MatchString(m) {
			t.Errorf("image tar path in README %q does not match expected pattern rgw-tiering-(agent|ingress|transitiond)-<tag>.tar.gz", m)
		}
	}

	// Check build-images.sh has matching hyphenated pattern
	if !strings.Contains(string(buildImgBytes), "rgw-tiering-${comp}-${TAG}.tar.gz") {
		t.Errorf("build-images.sh does not use hyphenated pattern rgw-tiering-${comp}-${TAG}.tar.gz")
	}

	// 12. Check --profile agent down and --profile ingress down stand BEFORE mode set in README.md
	idxAgentDown := strings.Index(readmeStr, "--profile agent down")
	idxIngressDown := strings.Index(readmeStr, "--profile ingress down")
	idxModeSet := strings.Index(readmeStr, "mode set")
	if idxAgentDown == -1 {
		t.Errorf("README.md missing --profile agent down")
	}
	if idxIngressDown == -1 {
		t.Errorf("README.md missing --profile ingress down")
	}
	if idxModeSet == -1 {
		t.Errorf("README.md missing mode set")
	}
	if idxAgentDown != -1 && idxModeSet != -1 && idxAgentDown > idxModeSet {
		t.Errorf("--profile agent down appears AFTER mode set in README.md")
	}
	if idxIngressDown != -1 && idxModeSet != -1 && idxIngressDown > idxModeSet {
		t.Errorf("--profile ingress down appears AFTER mode set in README.md")
	}

	// 13. Check README does NOT contain "parsed during export"
	if strings.Contains(readmeStr, "parsed during export") {
		t.Errorf("README.md must not contain 'parsed during export'")
	}
}

// U-L-15: compose | compose/config/lifecycle.json through the §4.3 validator with storage_classes of the README sample config | valid
func TestUL15_LifecycleConfigValidation(t *testing.T) {
	lifecyclePath := filepath.Join(".", "config", "lifecycle.json")
	data, err := os.ReadFile(lifecyclePath)
	if err != nil {
		t.Fatalf("failed to read %s: %v", lifecyclePath, err)
	}

	storageClasses := []string{"STANDARD", "COLD", "GLACIER"}
	targetStorageClass := "GLACIER"

	normalized, err := config.ParseLifecycleConfig(data, storageClasses, targetStorageClass)
	if err != nil {
		t.Fatalf("ParseLifecycleConfig failed on %s: %v", lifecyclePath, err)
	}

	if normalized.ID == "" {
		t.Errorf("normalized ID is empty")
	}
	if len(normalized.Transitions) != 2 {
		t.Errorf("expected 2 transitions, got %d", len(normalized.Transitions))
	}
}


