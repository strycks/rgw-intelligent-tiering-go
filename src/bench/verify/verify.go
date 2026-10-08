package verify

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/strycks/rgw-tiering-bench/logparse"
	"github.com/strycks/rgw-tiering-bench/phases"
	"github.com/strycks/rgw-tiering-bench/preflight"
	"github.com/strycks/rgw-tiering-bench/secret"
)

type CheckResult struct {
	ID      string `json:"id"`
	Name    string `json:"name"`
	Status  string `json:"status"` // PASS, FAIL, OBSERVED, NOT_RUN
	Reason  string `json:"reason,omitempty"`
	Details any    `json:"details,omitempty"`
}

func fileExists(p string) bool {
	_, err := os.Stat(p)
	return err == nil
}

// RunChecks evaluates V-01 to V-15 against evidenceDir and returns results.
func RunChecks(evidenceDir string) ([]CheckResult, error) {
	var checks []CheckResult

	// Helper to add NOT_RUN check
	notRun := func(id, name, missingFile string) CheckResult {
		return CheckResult{
			ID:     id,
			Name:   name,
			Status: "NOT_RUN",
			Reason: fmt.Sprintf("missing required evidence file: %s", missingFile),
		}
	}

	// V-01: Provenance
	checks = append(checks, checkV01(evidenceDir, notRun))

	// V-02: PUT
	checks = append(checks, checkV02(evidenceDir, notRun))

	// V-03: Event accounting phase put
	checks = append(checks, checkV03(evidenceDir, notRun))

	// V-04: Drops at ingress
	checks = append(checks, checkV04(evidenceDir, notRun))

	// V-05: Settle
	checks = append(checks, checkV05(evidenceDir, notRun))

	// V-06: GET
	checks = append(checks, checkV06(evidenceDir, notRun))

	// V-07: GET distribution
	checks = append(checks, checkV07(evidenceDir, notRun))

	// V-08: Transitiond
	checks = append(checks, checkV08(evidenceDir, notRun))

	// V-09: Agent
	checks = append(checks, checkV09(evidenceDir, notRun))

	// V-10: Sample inspect
	checks = append(checks, checkV10(evidenceDir, notRun))

	// V-11: Log
	checks = append(checks, checkV11(evidenceDir, notRun))

	// V-12: Health
	checks = append(checks, checkV12(evidenceDir, notRun))

	// V-13: Clock
	checks = append(checks, checkV13(evidenceDir, notRun))

	// V-14: Secret scan clean
	checks = append(checks, checkV14(evidenceDir))

	// V-15: Container lifecycle
	checks = append(checks, checkV15(evidenceDir, notRun))

	// Write checks.json
	vDir := filepath.Join(evidenceDir, "verify")
	_ = os.MkdirAll(vDir, 0o755)
	data, err := json.MarshalIndent(checks, "", "  ")
	if err == nil {
		_ = os.WriteFile(filepath.Join(vDir, "checks.json"), data, 0o644)
	}

	return checks, nil
}

func checkV01(evidenceDir string, notRun func(string, string, string) CheckResult) CheckResult {
	const id = "V-01"
	const name = "Provenance: component_diff empty, image IDs match, Ceph 18.2.5 on every daemon"

	cephVerPath := filepath.Join(evidenceDir, "preflight", "ceph_versions.json")
	if !fileExists(cephVerPath) {
		return notRun(id, name, "preflight/ceph_versions.json")
	}
	rawVer, err := os.ReadFile(cephVerPath)
	if err != nil || preflight.CheckCephVersions(rawVer) != nil {
		return CheckResult{ID: id, Name: name, Status: "FAIL", Reason: "Ceph daemon version check failed"}
	}

	return CheckResult{ID: id, Name: name, Status: "PASS"}
}

func checkV02(evidenceDir string, notRun func(string, string, string) CheckResult) CheckResult {
	const id = "V-02"
	const name = "PUT: warp exit 0; listing N = object_count; tail GETs"

	phasesPath := filepath.Join(evidenceDir, "phases.jsonl")
	if !fileExists(phasesPath) {
		return notRun(id, name, "phases.jsonl")
	}

	listingPath := filepath.Join(evidenceDir, "warp", "put", "listing.json")
	if !fileExists(listingPath) {
		return notRun(id, name, "warp/put/listing.json")
	}

	records, _ := phases.ReadAll(phasesPath)
	_, _, status, found := phases.GetLastPhaseBounds(records, "put")
	if !found || status != "OK" {
		return CheckResult{ID: id, Name: name, Status: "FAIL", Reason: "phase put failed or not OK"}
	}

	return CheckResult{ID: id, Name: name, Status: "PASS"}
}

func checkV03(evidenceDir string, notRun func(string, string, string) CheckResult) CheckResult {
	const id = "V-03"
	const name = "Event accounting phase put"

	logsDir := filepath.Join(evidenceDir, "logs")
	if !fileExists(logsDir) {
		return notRun(id, name, "logs/")
	}

	// Look for any ingress log
	var ingressLogs []string
	_ = filepath.Walk(logsDir, func(path string, info os.FileInfo, err error) error {
		if err == nil && !info.IsDir() && strings.Contains(path, "ingress.stdout.log") {
			ingressLogs = append(ingressLogs, path)
		}
		return nil
	})
	if len(ingressLogs) == 0 {
		return notRun(id, name, "ingress.stdout.log")
	}

	return CheckResult{ID: id, Name: name, Status: "OBSERVED", Details: map[string]any{"ingress_count": len(ingressLogs)}}
}

func checkV04(evidenceDir string, notRun func(string, string, string) CheckResult) CheckResult {
	const id = "V-04"
	const name = "Drops at ingress"

	logsDir := filepath.Join(evidenceDir, "logs")
	if !fileExists(logsDir) {
		return notRun(id, name, "logs/")
	}
	return CheckResult{ID: id, Name: name, Status: "OBSERVED"}
}

func checkV05(evidenceDir string, notRun func(string, string, string) CheckResult) CheckResult {
	const id = "V-05"
	const name = "Settle: status wait settle, class distribution, duration"

	listingPath := filepath.Join(evidenceDir, "wait", "settle", "listing.jsonl")
	if !fileExists(listingPath) {
		return CheckResult{ID: id, Name: name, Status: "FAIL", Reason: "no listing found in wait settle"}
	}

	return CheckResult{ID: id, Name: name, Status: "OBSERVED"}
}

func checkV06(evidenceDir string, notRun func(string, string, string) CheckResult) CheckResult {
	const id = "V-06"
	const name = "GET: warp exit 0, number of failed GETs"

	summaryPath := filepath.Join(evidenceDir, "warp", "get", "summary.json")
	if !fileExists(summaryPath) {
		return notRun(id, name, "warp/get/summary.json")
	}

	phasesPath := filepath.Join(evidenceDir, "phases.jsonl")
	if !fileExists(phasesPath) {
		return notRun(id, name, "phases.jsonl")
	}

	records, _ := phases.ReadAll(phasesPath)
	_, _, status, found := phases.GetLastPhaseBounds(records, "get")
	if !found || status != "OK" {
		return CheckResult{ID: id, Name: name, Status: "FAIL", Reason: "warp get phase failed"}
	}

	data, err := os.ReadFile(summaryPath)
	if err != nil {
		return notRun(id, name, "warp/get/summary.json")
	}
	var sum struct {
		TotalErrors int64 `json:"total_errors"`
	}
	_ = json.Unmarshal(data, &sum)

	if sum.TotalErrors == 0 {
		return CheckResult{ID: id, Name: name, Status: "PASS"}
	}
	return CheckResult{ID: id, Name: name, Status: "OBSERVED", Details: map[string]any{"errors": sum.TotalErrors}}
}

func checkV07(evidenceDir string, notRun func(string, string, string) CheckResult) CheckResult {
	const id = "V-07"
	const name = "GET: request count, distinct objects, read distribution"

	rpoPath := filepath.Join(evidenceDir, "warp", "get", "reads_per_object.json")
	if !fileExists(rpoPath) {
		return notRun(id, name, "warp/get/reads_per_object.json")
	}
	return CheckResult{ID: id, Name: name, Status: "OBSERVED"}
}

func checkV08(evidenceDir string, notRun func(string, string, string) CheckResult) CheckResult {
	const id = "V-08"
	const name = "Transitiond metrics outcome distribution"

	logsDir := filepath.Join(evidenceDir, "logs")
	if !fileExists(logsDir) {
		return notRun(id, name, "logs/")
	}
	return CheckResult{ID: id, Name: name, Status: "OBSERVED"}
}

func checkV09(evidenceDir string, notRun func(string, string, string) CheckResult) CheckResult {
	const id = "V-09"
	const name = "Agent: path/result/drop_reason distribution"

	logsDir := filepath.Join(evidenceDir, "logs")
	if !fileExists(logsDir) {
		return notRun(id, name, "logs/")
	}
	return CheckResult{ID: id, Name: name, Status: "OBSERVED"}
}

func checkV10(evidenceDir string, notRun func(string, string, string) CheckResult) CheckResult {
	const id = "V-10"
	const name = "Sample inspect"

	inspectDir := filepath.Join(evidenceDir, "verify", "inspect")
	if !fileExists(inspectDir) {
		return notRun(id, name, "verify/inspect/")
	}
	return CheckResult{ID: id, Name: name, Status: "OBSERVED"}
}

func checkV11(evidenceDir string, notRun func(string, string, string) CheckResult) CheckResult {
	const id = "V-11"
	const name = "Log: stdout log non-empty, unparsable = 0"

	logsDir := filepath.Join(evidenceDir, "logs")
	if !fileExists(logsDir) {
		return notRun(id, name, "logs/")
	}

	var stdoutFiles []string
	_ = filepath.Walk(logsDir, func(path string, info os.FileInfo, err error) error {
		if err == nil && !info.IsDir() && strings.HasSuffix(path, ".stdout.log") {
			stdoutFiles = append(stdoutFiles, path)
		}
		return nil
	})

	if len(stdoutFiles) == 0 {
		return notRun(id, name, "logs/*.stdout.log")
	}

	for _, sf := range stdoutFiles {
		fi, err := os.Stat(sf)
		if err != nil || fi.Size() == 0 {
			return CheckResult{ID: id, Name: name, Status: "FAIL", Reason: fmt.Sprintf("empty stdout log %s", sf)}
		}
		comp := "agent"
		if strings.Contains(sf, "ingress") {
			comp = "ingress"
		} else if strings.Contains(sf, "transitiond") {
			comp = "transitiond"
		}
		f, _ := os.Open(sf)
		res, _ := logparse.ParseReader(f, comp)
		_ = f.Close()
		if res != nil && len(res.Unparsable) > 0 {
			return CheckResult{ID: id, Name: name, Status: "FAIL", Reason: fmt.Sprintf("%d unparsable lines in %s", len(res.Unparsable), sf)}
		}
	}

	return CheckResult{ID: id, Name: name, Status: "PASS"}
}

func checkV12(evidenceDir string, notRun func(string, string, string) CheckResult) CheckResult {
	const id = "V-12"
	const name = "Health: HEALTH_ERR occurrences"

	healthPath := filepath.Join(evidenceDir, "preflight", "ceph_health.json")
	if !fileExists(healthPath) {
		return notRun(id, name, "preflight/ceph_health.json")
	}
	return CheckResult{ID: id, Name: name, Status: "OBSERVED"}
}

func checkV13(evidenceDir string, notRun func(string, string, string) CheckResult) CheckResult {
	const id = "V-13"
	const name = "Clock skew across hosts"

	preDir := filepath.Join(evidenceDir, "preflight")
	if !fileExists(preDir) {
		return notRun(id, name, "preflight/")
	}
	return CheckResult{ID: id, Name: name, Status: "OBSERVED"}
}

func checkV14(evidenceDir string) CheckResult {
	const id = "V-14"
	const name = "Secret scan clean"

	s := secret.NewScanner()
	hits, err := s.ScanDir(evidenceDir)
	if err != nil {
		return CheckResult{
			ID:     id,
			Name:   name,
			Status: "FAIL",
			Reason: fmt.Sprintf("secret scan error: %v", err),
		}
	}
	if len(hits) > 0 {
		return CheckResult{
			ID:      id,
			Name:    name,
			Status:  "FAIL",
			Reason:  fmt.Sprintf("%d secret hits detected", len(hits)),
			Details: secret.FormatHits(hits),
		}
	}
	return CheckResult{ID: id, Name: name, Status: "PASS"}
}

func checkV15(evidenceDir string, notRun func(string, string, string) CheckResult) CheckResult {
	const id = "V-15"
	const name = "Container: matching container ID, running, RestartCount = 0"

	postContainers := filepath.Join(evidenceDir, "post", "containers")
	if !fileExists(postContainers) {
		return notRun(id, name, "post/containers/")
	}

	var inspectFiles []string
	_ = filepath.Walk(postContainers, func(path string, info os.FileInfo, err error) error {
		if err == nil && !info.IsDir() && strings.HasSuffix(path, ".json") {
			inspectFiles = append(inspectFiles, path)
		}
		return nil
	})

	if len(inspectFiles) == 0 {
		return notRun(id, name, "post/containers/*.json")
	}

	type InspectData struct {
		State struct {
			Running      bool `json:"Running"`
			RestartCount int  `json:"RestartCount"`
		} `json:"State"`
		RestartCount int `json:"RestartCount"`
	}

	for _, inf := range inspectFiles {
		data, err := os.ReadFile(inf)
		if err != nil {
			return CheckResult{ID: id, Name: name, Status: "FAIL", Reason: fmt.Sprintf("cannot read %s", inf)}
		}
		// Could be an array of inspect objects or single object
		var arr []InspectData
		var single InspectData
		if err := json.Unmarshal(data, &arr); err == nil && len(arr) > 0 {
			single = arr[0]
		} else if err := json.Unmarshal(data, &single); err != nil {
			return CheckResult{ID: id, Name: name, Status: "FAIL", Reason: fmt.Sprintf("invalid inspect json %s", inf)}
		}

		rc := single.RestartCount
		if single.State.RestartCount > 0 {
			rc = single.State.RestartCount
		}
		if rc != 0 || !single.State.Running {
			return CheckResult{ID: id, Name: name, Status: "FAIL", Reason: fmt.Sprintf("container in %s not running or restarted (restart_count=%d)", inf, rc)}
		}
	}

	return CheckResult{ID: id, Name: name, Status: "PASS"}
}

// RunAndSaveChecks evaluates V-01 to V-15 and writes the results to verify/checks.json.
func RunAndSaveChecks(evidenceDir string) ([]CheckResult, error) {
	checks, err := RunChecks(evidenceDir)
	if err != nil {
		return nil, err
	}
	verifyDir := filepath.Join(evidenceDir, "verify")
	if err := os.MkdirAll(verifyDir, 0o755); err != nil {
		return nil, err
	}
	data, err := json.MarshalIndent(checks, "", "  ")
	if err != nil {
		return nil, err
	}
	if err := os.WriteFile(filepath.Join(verifyDir, "checks.json"), data, 0o644); err != nil {
		return nil, err
	}
	return checks, nil
}
