package secret

import (
	"bufio"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
)

type SecretHit struct {
	FilePath  string `json:"file_path"`
	LineNum   int    `json:"line_num"`
	PatternID string `json:"pattern_id"`
}

type PatternDef struct {
	ID    string
	Regex *regexp.Regexp
}

var defaultPatterns = []PatternDef{
	{ID: "AWS_ACCESS_KEY_ID", Regex: regexp.MustCompile(`AKIA[0-9A-Z]{16}`)},
	{ID: "AWS_SECRET_ACCESS_KEY_WORD", Regex: regexp.MustCompile(`(?i)aws_secret_access_key`)},
	{ID: "AWS_SECRET_ACCESS_KEY_ENV", Regex: regexp.MustCompile(`AWS_SECRET_ACCESS_KEY=`)},
	{ID: "CEPHX_KEY", Regex: regexp.MustCompile(`key\s*=\s*[A-Za-z0-9+/]{38,}==`)},
	{ID: "CLIENT_KEYRING_HEADER", Regex: regexp.MustCompile(`\[client\.[^\]]+\]`)},
	{ID: "PRIVATE_KEY", Regex: regexp.MustCompile(`BEGIN [A-Z0-9_\- ]*PRIVATE KEY`)},
}

// Scanner scans files and directories for sensitive credentials without leaking matched content.
type Scanner struct {
	patterns         []PatternDef
	envSecretKeyVal  string
}

func NewScanner() *Scanner {
	sk := os.Getenv("AWS_SECRET_ACCESS_KEY")
	return &Scanner{
		patterns:        defaultPatterns,
		envSecretKeyVal: sk,
	}
}

// ScanFile scans an individual file line by line.
func (s *Scanner) ScanFile(filePath string) ([]SecretHit, error) {
	// Skip scanning secret scanner binaries, git dir, or tar files directly
	base := filepath.Base(filePath)
	if strings.HasSuffix(base, ".tar.gz") || strings.HasSuffix(base, ".zst") {
		return nil, nil
	}

	f, err := os.Open(filePath)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	var hits []SecretHit
	scanner := bufio.NewScanner(f)
	buf := make([]byte, 1024*1024)
	scanner.Buffer(buf, 16*1024*1024)
	lineNum := 0

	isCephLog := strings.Contains(filePath, "ceph") && (strings.HasSuffix(filePath, ".log") || strings.Contains(filePath, "ceph-"))

	for scanner.Scan() {
		lineNum++
		line := scanner.Text()

		// 1. Check exact match for current AWS_SECRET_ACCESS_KEY env value
		if s.envSecretKeyVal != "" && len(s.envSecretKeyVal) >= 16 && strings.Contains(line, s.envSecretKeyVal) {
			hits = append(hits, SecretHit{
				FilePath:  filePath,
				LineNum:   lineNum,
				PatternID: "ENV_SECRET_EXACT_MATCH",
			})
		}

		// 2. Check regex patterns
		for _, pat := range s.patterns {
			// Exception: client. header in Ceph logs is allowed
			if pat.ID == "CLIENT_KEYRING_HEADER" && isCephLog {
				continue
			}
			if pat.Regex.MatchString(line) {
				hits = append(hits, SecretHit{
					FilePath:  filePath,
					LineNum:   lineNum,
					PatternID: pat.ID,
				})
			}
		}
	}

	if err := scanner.Err(); err != nil {
		return hits, err
	}
	return hits, nil
}

// ScanDir walks the directory and scans every file.
func (s *Scanner) ScanDir(dirPath string) ([]SecretHit, error) {
	var allHits []SecretHit
	err := filepath.WalkDir(dirPath, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if d.Name() == ".git" {
				return filepath.SkipDir
			}
			return nil
		}
		hits, scanErr := s.ScanFile(path)
		if scanErr != nil {
			return scanErr
		}
		allHits = append(allHits, hits...)
		return nil
	})
	return allHits, err
}

// FormatHits formats hits into `<file>:<line>:<pattern id>` without printing secret content.
func FormatHits(hits []SecretHit) []string {
	var res []string
	for _, h := range hits {
		res = append(res, fmt.Sprintf("%s:%d:%s", h.FilePath, h.LineNum, h.PatternID))
	}
	return res
}
