package secret

import (
	"bufio"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"

	"github.com/klauspost/compress/zstd"
)

type SecretHit struct {
	FilePath  string `json:"file_path"`
	LineNum   int    `json:"line_num"`
	PatternID string `json:"pattern_id"`
}

type UnscannableFile struct {
	FilePath string `json:"file_path"`
	Reason   string `json:"reason"`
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
	patterns   []PatternDef
	envSecrets []string
}

func NewScanner() *Scanner {
	var secrets []string
	if sk := os.Getenv("AWS_SECRET_ACCESS_KEY"); sk != "" {
		secrets = append(secrets, sk)
	}
	for _, env := range os.Environ() {
		parts := strings.SplitN(env, "=", 2)
		if len(parts) == 2 {
			k := parts[0]
			v := parts[1]
			if v == "" {
				continue
			}
			upper := strings.ToUpper(k)
			if upper == "AWS_SECRET_ACCESS_KEY" {
				continue
			}
			if strings.Contains(upper, "SECRET") || strings.Contains(upper, "PASSWORD") || strings.Contains(upper, "KEYRING") {
				secrets = append(secrets, v)
			}
		}
	}
	return &Scanner{
		patterns:   defaultPatterns,
		envSecrets: secrets,
	}
}

func (s *Scanner) AddEnvSecret(val string) {
	if val != "" {
		s.envSecrets = append(s.envSecrets, val)
	}
}

// ScanFile scans an individual file, decompressing zstd if needed.
func (s *Scanner) ScanFile(filePath string) ([]SecretHit, []UnscannableFile, error) {
	base := filepath.Base(filePath)

	// Other compressed formats are unscannable per §4.10
	if strings.HasSuffix(base, ".tar.gz") || strings.HasSuffix(base, ".gz") || strings.HasSuffix(base, ".zip") || strings.HasSuffix(base, ".bz2") {
		return nil, []UnscannableFile{{FilePath: filePath, Reason: "unsupported archive format"}}, nil
	}

	if strings.HasSuffix(base, ".zst") {
		f, err := os.Open(filePath)
		if err != nil {
			return nil, []UnscannableFile{{FilePath: filePath, Reason: err.Error()}}, nil
		}
		defer f.Close()

		zr, err := zstd.NewReader(f)
		if err != nil {
			return nil, []UnscannableFile{{FilePath: filePath, Reason: fmt.Sprintf("zstd reader creation failed: %v", err)}}, nil
		}
		defer zr.Close()

		limitedReader := io.LimitReader(zr, 64*1024*1024)
		hits, scanErr := s.scanReader(limitedReader, filePath)
		if scanErr != nil {
			return nil, []UnscannableFile{{FilePath: filePath, Reason: fmt.Sprintf("zstd decompression failed: %v", scanErr)}}, nil
		}
		return hits, nil, nil
	}

	// Regular file
	f, err := os.Open(filePath)
	if err != nil {
		return nil, []UnscannableFile{{FilePath: filePath, Reason: err.Error()}}, nil
	}
	defer f.Close()

	hits, scanErr := s.scanReader(f, filePath)
	if scanErr != nil {
		return nil, []UnscannableFile{{FilePath: filePath, Reason: fmt.Sprintf("read error: %v", scanErr)}}, nil
	}
	return hits, nil, nil
}

func (s *Scanner) scanReader(r io.Reader, filePath string) ([]SecretHit, error) {
	var hits []SecretHit
	scanner := bufio.NewScanner(r)
	buf := make([]byte, 64*1024)
	scanner.Buffer(buf, 16*1024*1024)
	lineNum := 0

	isCephLog := strings.Contains(filePath, "ceph") && (strings.HasSuffix(filePath, ".log") || strings.Contains(filePath, "ceph-"))

	for scanner.Scan() {
		lineNum++
		line := scanner.Text()

		// 1. Check exact match for env secrets (any length > 0)
		for _, sec := range s.envSecrets {
			if sec != "" && strings.Contains(line, sec) {
				hits = append(hits, SecretHit{
					FilePath:  filePath,
					LineNum:   lineNum,
					PatternID: "ENV_SECRET_EXACT_MATCH",
				})
			}
		}

		// 2. Check regex patterns
		for _, pat := range s.patterns {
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
func (s *Scanner) ScanDir(dirPath string) ([]SecretHit, []UnscannableFile, error) {
	var allHits []SecretHit
	var allUnscannable []UnscannableFile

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
		hits, unscannable, scanErr := s.ScanFile(path)
		if scanErr != nil {
			return scanErr
		}
		allHits = append(allHits, hits...)
		allUnscannable = append(allUnscannable, unscannable...)
		return nil
	})
	return allHits, allUnscannable, err
}

// FormatHits formats hits into `<file>:<line>:<pattern id>` without printing secret content.
func FormatHits(hits []SecretHit) []string {
	var res []string
	for _, h := range hits {
		res = append(res, fmt.Sprintf("%s:%d:%s", h.FilePath, h.LineNum, h.PatternID))
	}
	return res
}

// FormatViolations formats hits and unscannable files without printing secret content.
func FormatViolations(hits []SecretHit, unscannables []UnscannableFile) []string {
	var res []string
	for _, h := range hits {
		res = append(res, fmt.Sprintf("%s:%d:%s", h.FilePath, h.LineNum, h.PatternID))
	}
	for _, u := range unscannables {
		res = append(res, fmt.Sprintf("%s:unscannable:%s", u.FilePath, u.Reason))
	}
	return res
}
