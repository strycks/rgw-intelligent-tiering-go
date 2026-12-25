// SPDX-License-Identifier: LGPL-2.1-or-later

package runner

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

const maxInlineStdoutBytes = 1024 * 1024 // 1 MiB

var secretPatterns = []*regexp.Regexp{
	regexp.MustCompile(`(?i)(aws_secret_access_key|warp_secret_key)=([^\s]+)`),
	regexp.MustCompile(`(?i)(secret_key|secret)=([^\s]+)`),
	regexp.MustCompile(`(?i)--secret-key(=|\s+)([^\s]+)`),
	regexp.MustCompile(`(?i)--access-key(=|\s+)([^\s]+)`),
}

// RedactArgv replaces sensitive credential values in argv with [REDACTED].
func RedactArgv(argv []string) []string {
	redacted := make([]string, len(argv))
	for i, arg := range argv {
		res := arg
		for _, pat := range secretPatterns {
			res = pat.ReplaceAllString(res, "$1=[REDACTED]")
		}
		redacted[i] = res
	}
	return redacted
}

type CommandTranscript struct {
	Seq        int64     `json:"seq"`
	Name       string    `json:"name"`
	Argv       []string  `json:"argv"`
	Start      time.Time `json:"start"`
	End        time.Time `json:"end"`
	ExitCode   int       `json:"exit_code"`
	Stdout     string    `json:"stdout,omitempty"`
	StdoutFile string    `json:"stdout_file,omitempty"`
	Stderr     string    `json:"stderr"`
}

type Runner struct {
	evidenceDir string
	seq         atomic.Int64
}

// NewRunner initializes a Runner and scans commands/ for the maximum existing sequence number.
func NewRunner(evidenceDir string) *Runner {
	r := &Runner{
		evidenceDir: evidenceDir,
	}
	cmdsDir := filepath.Join(evidenceDir, "commands")
	entries, err := os.ReadDir(cmdsDir)
	if err == nil {
		var maxSeq int64 = 0
		for _, e := range entries {
			name := e.Name()
			parts := strings.SplitN(name, "-", 2)
			if len(parts) == 2 {
				if s, err := strconv.ParseInt(parts[0], 10, 64); err == nil {
					if s > maxSeq {
						maxSeq = s
					}
				}
			}
		}
		r.seq.Store(maxSeq)
	}
	return r
}

type RunResult struct {
	Seq            int64
	TranscriptFile string
	ExitCode       int
	Stdout         []byte
	Stderr         []byte
}

type RunOpts struct {
	Env            []string
	Cwd            string
	CaptureStdout  io.Writer // also mirror stdout
	CaptureStderr  io.Writer // also mirror stderr
	Timeout        time.Duration
	AllowExitCodes []int
}

func (r *Runner) Run(ctx context.Context, name string, argv []string, opts ...RunOpts) (*RunResult, error) {
	if len(argv) == 0 {
		return nil, fmt.Errorf("empty command argv")
	}

	var opt RunOpts
	if len(opts) > 0 {
		opt = opts[0]
	}

	start := time.Now().UTC()

	var cmdCtx context.Context = ctx
	var cancel context.CancelFunc
	if opt.Timeout > 0 {
		cmdCtx, cancel = context.WithTimeout(ctx, opt.Timeout)
		defer cancel()
	}

	cmd := exec.CommandContext(cmdCtx, argv[0], argv[1:]...)
	if opt.Cwd != "" {
		cmd.Dir = opt.Cwd
	}
	if len(opt.Env) > 0 {
		var baseEnv []string
		for _, e := range os.Environ() {
			if !strings.HasPrefix(e, "WARP_ACCESS_KEY=") && !strings.HasPrefix(e, "WARP_SECRET_KEY=") {
				baseEnv = append(baseEnv, e)
			}
		}
		cmd.Env = append(baseEnv, opt.Env...)
	}

	var stdoutBuf, stderrBuf bytes.Buffer
	var stdoutWriter io.Writer = &stdoutBuf
	var stderrWriter io.Writer = &stderrBuf

	if opt.CaptureStdout != nil {
		stdoutWriter = io.MultiWriter(stdoutWriter, opt.CaptureStdout)
	}
	if opt.CaptureStderr != nil {
		stderrWriter = io.MultiWriter(stderrWriter, opt.CaptureStderr)
	}

	cmd.Stdout = stdoutWriter
	cmd.Stderr = stderrWriter

	err := cmd.Run()
	end := time.Now().UTC()

	exitCode := 0
	if err != nil {
		if exitErr, ok := err.(*exec.ExitError); ok {
			exitCode = exitErr.ExitCode()
		} else {
			exitCode = -1
		}
	}

	stdoutBytes := stdoutBuf.Bytes()
	stderrBytes := stderrBuf.Bytes()

	transcript := CommandTranscript{
		Name:     name,
		Argv:     RedactArgv(argv),
		Start:    start,
		End:      end,
		ExitCode: exitCode,
		Stderr:   string(stderrBytes),
	}

	cmdsDir := filepath.Join(r.evidenceDir, "commands")
	if err := os.MkdirAll(cmdsDir, 0o755); err != nil {
		return nil, fmt.Errorf("failed to create commands directory: %w", err)
	}

	var finalSeq int64
	for {
		seq := r.seq.Add(1)
		baseName := fmt.Sprintf("%04d-%s", seq, name)
		transcriptPath := filepath.Join(cmdsDir, baseName+".json")
		var outPath string
		var outFile string

		if len(stdoutBytes) > maxInlineStdoutBytes {
			outFile = baseName + ".out"
			outPath = filepath.Join(cmdsDir, outFile)
			fOut, err := os.OpenFile(outPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o644)
			if err != nil {
				if os.IsExist(err) {
					continue
				}
				return nil, fmt.Errorf("failed to create stdout file %s: %w", outPath, err)
			}
			if _, err := fOut.Write(stdoutBytes); err != nil {
				_ = fOut.Close()
				return nil, fmt.Errorf("failed to write stdout file %s: %w", outPath, err)
			}
			if err := fOut.Close(); err != nil {
				return nil, fmt.Errorf("failed to close stdout file %s: %w", outPath, err)
			}
		}

		fJson, err := os.OpenFile(transcriptPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o644)
		if err != nil {
			if os.IsExist(err) {
				if outPath != "" {
					if rmErr := os.Remove(outPath); rmErr != nil && !errors.Is(rmErr, fs.ErrNotExist) {
						return nil, fmt.Errorf("remove leftover output file %s on collision: %w", outPath, rmErr)
					}
				}
				continue
			}
			if outPath != "" {
				if rmErr := os.Remove(outPath); rmErr != nil && !errors.Is(rmErr, fs.ErrNotExist) {
					return nil, errors.Join(fmt.Errorf("failed to create transcript %s: %w", transcriptPath, err), fmt.Errorf("remove %s: %w", outPath, rmErr))
				}
			}
			return nil, fmt.Errorf("failed to create transcript %s: %w", transcriptPath, err)
		}

		transcript.Seq = seq
		if outFile != "" {
			transcript.StdoutFile = outFile
			transcript.Stdout = ""
		} else {
			transcript.Stdout = string(stdoutBytes)
			transcript.StdoutFile = ""
		}

		data, errMarshal := json.MarshalIndent(transcript, "", "  ")
		if errMarshal != nil {
			_ = fJson.Close()
			return nil, fmt.Errorf("failed to marshal command transcript: %w", errMarshal)
		}

		if _, err := fJson.Write(data); err != nil {
			_ = fJson.Close()
			return nil, fmt.Errorf("failed to write transcript %s: %w", transcriptPath, err)
		}
		if err := fJson.Close(); err != nil {
			return nil, fmt.Errorf("failed to close transcript %s: %w", transcriptPath, err)
		}

		finalSeq = seq
		break
	}

	res := &RunResult{
		Seq:            finalSeq,
		TranscriptFile: filepath.Join("commands", fmt.Sprintf("%04d-%s.json", finalSeq, name)),
		ExitCode:       exitCode,
		Stdout:         stdoutBytes,
		Stderr:         stderrBytes,
	}

	if exitCode != 0 {
		isAllowed := false
		for _, allowed := range opt.AllowExitCodes {
			if exitCode == allowed {
				isAllowed = true
				break
			}
		}
		if !isAllowed {
			return res, fmt.Errorf("command %s (seq %d) exited with code %d: %s", name, finalSeq, exitCode, string(stderrBytes))
		}
	}

	return res, nil
}
