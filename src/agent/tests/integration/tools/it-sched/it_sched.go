// SPDX-License-Identifier: LGPL-2.1-or-later

// Purpose: Schedule inspection and manipulation tool for integration tests (it-sched).
// Spec reference: docs/PLANS/sched-scale/PLAN_v1.md §9.1; docs/PLANS/sched-scale/FIX_v1.md §3.6.
// Key Invariant: Output single-line JSON with sorted keys; error to stderr with exit code 1.
// Boundary: Uses store.LibradosConn and store.ScheduleStore; requires librados build tag.

//go:build librados

package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/strycks/rgw-tiering-agent/internal/config"
	"github.com/strycks/rgw-tiering-agent/internal/store"
)

func formatRemoveResult(err error) string {
	if err == nil {
		return "nil"
	}
	if errors.Is(err, store.ErrVersionMismatch) {
		return "mismatch"
	}
	return "error: " + err.Error()
}

func sanitizeKeys(keys []string) []string {
	if keys == nil {
		return []string{}
	}
	return keys
}

func runVersionGuard(args []string) error {
	fs := flag.NewFlagSet("version-guard", flag.ContinueOnError)
	cfgPath := fs.String("config", "", "path to agent config file")
	ns := fs.String("ns", "", "effective namespace")
	oid := fs.String("oid", "", "schedule OID")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *cfgPath == "" || *ns == "" || *oid == "" {
		return errors.New("version-guard requires --config, --ns, and --oid")
	}

	cfg, err := config.LoadFile(*cfgPath)
	if err != nil {
		return fmt.Errorf("load config: %w", err)
	}

	conn, err := store.NewLibradosConn(cfg)
	if err != nil {
		return fmt.Errorf("connect librados: %w", err)
	}
	defer conn.Close()

	s1, err := conn.NewSchedulerStores(*ns)
	if err != nil {
		return fmt.Errorf("create s1 scheduler store: %w", err)
	}
	s2, err := conn.NewSchedulerStores(*ns)
	if err != nil {
		return fmt.Errorf("create s2 scheduler store: %w", err)
	}

	ctx := context.Background()

	// (1) s1.Insert(oid, "k1")
	if err := s1.Insert(ctx, *oid, "k1"); err != nil {
		return fmt.Errorf("step 1 Insert failed: %w", err)
	}

	// (2) s1.ReadPageVersioned -> v1, keys1
	keys1, _, v1, err := s1.ReadPageVersioned(ctx, *oid, "", 1000)
	if err != nil {
		return fmt.Errorf("step 2 ReadPageVersioned failed: %w", err)
	}

	// (3) s1.DeleteKey(oid, "k1")
	if err := s1.DeleteKey(ctx, *oid, "k1"); err != nil {
		return fmt.Errorf("step 3 DeleteKey failed: %w", err)
	}

	// (4) s1.ReadPageVersioned -> v2, keys2
	keys2, _, v2, err := s1.ReadPageVersioned(ctx, *oid, "", 1000)
	if err != nil {
		return fmt.Errorf("step 4 ReadPageVersioned failed: %w", err)
	}

	// (5) s2.Insert(oid, "k2")
	if err := s2.Insert(ctx, *oid, "k2"); err != nil {
		return fmt.Errorf("step 5 Insert failed: %w", err)
	}

	// (6) s1.RemoveOIDIfVersion(oid, v2) -> r6
	err6 := s1.RemoveOIDIfVersion(ctx, *oid, v2)
	r6 := formatRemoveResult(err6)

	// (7) s1.ReadPageVersioned -> keys7, v7
	keys7, _, v7, err := s1.ReadPageVersioned(ctx, *oid, "", 1000)
	if err != nil {
		return fmt.Errorf("step 7 ReadPageVersioned failed: %w", err)
	}

	// (8) s1.DeleteKey(oid, "k2")
	if err := s1.DeleteKey(ctx, *oid, "k2"); err != nil {
		return fmt.Errorf("step 8 DeleteKey failed: %w", err)
	}

	// (9) s1.ReadPageVersioned -> v9, keys9
	keys9, _, v9, err := s1.ReadPageVersioned(ctx, *oid, "", 1000)
	if err != nil {
		return fmt.Errorf("step 9 ReadPageVersioned failed: %w", err)
	}

	// (10) s1.RemoveOIDIfVersion(oid, v9) -> r10
	err10 := s1.RemoveOIDIfVersion(ctx, *oid, v9)
	r10 := formatRemoveResult(err10)

	// (11) s1.ReadPageVersioned -> keys11, v11
	keys11, _, v11, err := s1.ReadPageVersioned(ctx, *oid, "", 1000)
	if err != nil {
		return fmt.Errorf("step 11 ReadPageVersioned failed: %w", err)
	}

	// (12) s1.RemoveOIDIfVersion(oid, v9) -> r12
	err12 := s1.RemoveOIDIfVersion(ctx, *oid, v9)
	r12 := formatRemoveResult(err12)

	out := map[string]any{
		"keys1":  sanitizeKeys(keys1),
		"keys2":  sanitizeKeys(keys2),
		"keys7":  sanitizeKeys(keys7),
		"keys9":  sanitizeKeys(keys9),
		"keys11": sanitizeKeys(keys11),
		"r10":    r10,
		"r12":    r12,
		"r6":     r6,
		"v1":     v1,
		"v11":    v11,
		"v2":     v2,
		"v7":     v7,
		"v9":     v9,
	}

	data, err := json.Marshal(out)
	if err != nil {
		return fmt.Errorf("marshal output: %w", err)
	}
	fmt.Println(string(data))
	return nil
}

func runMkEmpty(args []string) error {
	fs := flag.NewFlagSet("mk-empty", flag.ContinueOnError)
	cfgPath := fs.String("config", "", "path to agent config file")
	ns := fs.String("ns", "", "effective namespace")
	day := fs.Int64("day", 0, "day number")
	bucket := fs.String("bucket", "", "bucket name")
	count := fs.Int("count", 0, "number of empty OIDs to create")
	concurrency := fs.Int("concurrency", 1, "concurrency")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *cfgPath == "" || *ns == "" || *bucket == "" {
		return errors.New("mk-empty requires --config, --ns, and --bucket")
	}
	if *concurrency <= 0 {
		*concurrency = 1
	}

	cfg, err := config.LoadFile(*cfgPath)
	if err != nil {
		return fmt.Errorf("load config: %w", err)
	}

	conn, err := store.NewLibradosConn(cfg)
	if err != nil {
		return fmt.Errorf("connect librados: %w", err)
	}
	defer conn.Close()

	if *count <= 0 {
		out := map[string]any{"created": 0}
		data, _ := json.Marshal(out)
		fmt.Println(string(data))
		return nil
	}

	type task struct {
		i int
	}
	taskCh := make(chan task, *count)
	for i := 0; i < *count; i++ {
		taskCh <- task{i: i}
	}
	close(taskCh)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var created atomic.Int64
	var firstErr atomic.Pointer[error]
	var wg sync.WaitGroup

	stores := make([]store.ScheduleStore, 0, *concurrency)
	for w := 0; w < *concurrency; w++ {
		s, err := conn.NewSchedulerStores(*ns)
		if err != nil {
			return fmt.Errorf("create scheduler store: %w", err)
		}
		stores = append(stores, s)
	}
	// All stores are open before any worker starts, so an open error never leaves a worker
	// running while the deferred conn.Close destroys the ioctxs.
	for _, s := range stores {
		wg.Add(1)
		go func(st store.ScheduleStore) {
			defer wg.Done()
			for t := range taskCh {
				if ctx.Err() != nil {
					return
				}
				oid := fmt.Sprintf("%d..%s.0.%d", *day, *bucket, t.i)
				if err := st.Insert(ctx, oid, "x"); err != nil {
					firstErr.CompareAndSwap(nil, &err)
					cancel()
					return
				}
				if err := st.DeleteKey(ctx, oid, "x"); err != nil {
					firstErr.CompareAndSwap(nil, &err)
					cancel()
					return
				}
				created.Add(1)
			}
		}(s)
	}

	wg.Wait()

	if pErr := firstErr.Load(); pErr != nil {
		return fmt.Errorf("worker error: %w", *pErr)
	}

	out := map[string]any{"created": created.Load()}
	data, err := json.Marshal(out)
	if err != nil {
		return fmt.Errorf("marshal output: %w", err)
	}
	fmt.Println(string(data))
	return nil
}

func runCountPrefix(args []string) error {
	fs := flag.NewFlagSet("count-prefix", flag.ContinueOnError)
	cfgPath := fs.String("config", "", "path to agent config file")
	ns := fs.String("ns", "", "effective namespace")
	prefix := fs.String("prefix", "", "OID prefix to match")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *cfgPath == "" || *ns == "" {
		return errors.New("count-prefix requires --config and --ns")
	}

	cfg, err := config.LoadFile(*cfgPath)
	if err != nil {
		return fmt.Errorf("load config: %w", err)
	}

	conn, err := store.NewLibradosConn(cfg)
	if err != nil {
		return fmt.Errorf("connect librados: %w", err)
	}
	defer conn.Close()

	s, err := conn.NewSchedulerStores(*ns)
	if err != nil {
		return fmt.Errorf("create scheduler store: %w", err)
	}

	ctx := context.Background()
	var count int
	err = s.ListOIDs(ctx, func(oid string) error {
		if strings.HasPrefix(oid, *prefix) {
			count++
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("list OIDs: %w", err)
	}

	out := map[string]any{"count": count}
	data, err := json.Marshal(out)
	if err != nil {
		return fmt.Errorf("marshal output: %w", err)
	}
	fmt.Println(string(data))
	return nil
}

func runRmPrefix(args []string) error {
	fs := flag.NewFlagSet("rm-prefix", flag.ContinueOnError)
	cfgPath := fs.String("config", "", "path to agent config file")
	ns := fs.String("ns", "", "effective namespace")
	prefix := fs.String("prefix", "", "OID prefix to match and remove")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *cfgPath == "" || *ns == "" {
		return errors.New("rm-prefix requires --config and --ns")
	}

	cfg, err := config.LoadFile(*cfgPath)
	if err != nil {
		return fmt.Errorf("load config: %w", err)
	}

	conn, err := store.NewLibradosConn(cfg)
	if err != nil {
		return fmt.Errorf("connect librados: %w", err)
	}
	defer conn.Close()

	s, err := conn.NewSchedulerStores(*ns)
	if err != nil {
		return fmt.Errorf("create scheduler store: %w", err)
	}

	ctx := context.Background()
	var toRemove []string
	err = s.ListOIDs(ctx, func(oid string) error {
		if strings.HasPrefix(oid, *prefix) {
			toRemove = append(toRemove, oid)
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("list OIDs: %w", err)
	}

	var removed int
	for _, oid := range toRemove {
		if err := s.RemoveOID(ctx, oid); err != nil {
			return fmt.Errorf("remove OID %s: %w", oid, err)
		}
		removed++
	}

	out := map[string]any{"removed": removed}
	data, err := json.Marshal(out)
	if err != nil {
		return fmt.Errorf("marshal output: %w", err)
	}
	fmt.Println(string(data))
	return nil
}

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: it-sched <version-guard|mk-empty|count-prefix|rm-prefix> [args...]")
		os.Exit(1)
	}

	cmd := os.Args[1]
	args := os.Args[2:]

	var err error
	switch cmd {
	case "version-guard":
		err = runVersionGuard(args)
	case "mk-empty":
		err = runMkEmpty(args)
	case "count-prefix":
		err = runCountPrefix(args)
	case "rm-prefix":
		err = runRmPrefix(args)
	default:
		err = fmt.Errorf("unknown subcommand %q", cmd)
	}

	if err != nil {
		fmt.Fprintf(os.Stderr, "error: %v\n", err)
		os.Exit(1)
	}
}
