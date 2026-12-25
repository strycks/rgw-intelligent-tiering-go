// SPDX-License-Identifier: LGPL-2.1-or-later

// Purpose: RADOS inspection tool for integration tests (it-omap).
// Spec reference: docs/PLANS/agent/FIX_v1.md §8.3.
// Key Invariant: Read-only CLI outputting single-line JSON with strictly sorted keys and error exits.
// Boundary: Direct librados connection; requires librados build tag.

//go:build librados

package main

import (
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"sort"
	"strings"
	"syscall"

	"github.com/ceph/go-ceph/rados"
)

type DumpEntry struct {
	KeyHex   string `json:"key_hex"`
	ValueHex string `json:"value_hex"`
}

type DumpObject struct {
	Oid  string      `json:"oid"`
	Omap []DumpEntry `json:"omap"`
}

type DumpOutput struct {
	Objects []DumpObject `json:"objects"`
}

type GetOutput struct {
	ObjectExists bool   `json:"object_exists"`
	KeyPresent   bool   `json:"key_present"`
	ValueHex     string `json:"value_hex"`
}

type LSOutput struct {
	Oids []string `json:"oids"`
}

func connectRados(cluster, id, conf, keyring string) (*rados.Conn, error) {
	user := id
	if user == "" {
		user = "client.admin"
	} else if !strings.HasPrefix(user, "client.") {
		user = "client." + user
	}
	if cluster == "" {
		cluster = "ceph"
	}

	conn, err := rados.NewConnWithClusterAndUser(cluster, user)
	if err != nil {
		return nil, fmt.Errorf("rados.NewConnWithClusterAndUser error: %w", err)
	}

	if conf != "" {
		if err := conn.ReadConfigFile(conf); err != nil {
			conn.Shutdown()
			return nil, fmt.Errorf("ReadConfigFile error: %w", err)
		}
	}
	if keyring != "" {
		if err := conn.SetConfigOption("keyring", keyring); err != nil {
			conn.Shutdown()
			return nil, fmt.Errorf("SetConfigOption(keyring) error: %w", err)
		}
	}

	if err := conn.Connect(); err != nil {
		conn.Shutdown()
		return nil, fmt.Errorf("Connect error: %w", err)
	}
	return conn, nil
}

func runLS(conn *rados.Conn, pool, ns string) error {
	ioctx, err := conn.OpenIOContext(pool)
	if err != nil {
		return fmt.Errorf("open pool %q: %w", pool, err)
	}
	defer ioctx.Destroy()
	ioctx.SetNamespace(ns)

	iter, err := ioctx.Iter()
	if err != nil {
		return fmt.Errorf("iter pool %q ns %q: %w", pool, ns, err)
	}
	defer iter.Close()

	var oids []string
	for iter.Next() {
		oids = append(oids, iter.Value())
	}
	if err := iter.Err(); err != nil {
		return fmt.Errorf("list pool %q ns %q: %w", pool, ns, err)
	}
	if oids == nil {
		oids = []string{}
	}
	sort.Strings(oids)

	data, err := json.Marshal(LSOutput{Oids: oids})
	if err != nil {
		return err
	}
	fmt.Println(string(data))
	return nil
}

func runGet(conn *rados.Conn, pool, ns, oid, keyHex string) error {
	keyBytes, err := hex.DecodeString(keyHex)
	if err != nil {
		return fmt.Errorf("invalid key-hex %q: %w", keyHex, err)
	}

	ioctx, err := conn.OpenIOContext(pool)
	if err != nil {
		return fmt.Errorf("open pool %q: %w", pool, err)
	}
	defer ioctx.Destroy()
	ioctx.SetNamespace(ns)

	_, statErr := ioctx.Stat(oid)
	if statErr != nil {
		if errors.Is(statErr, rados.ErrNotFound) || errors.Is(statErr, syscall.ENOENT) {
			data, _ := json.Marshal(GetOutput{ObjectExists: false, KeyPresent: false, ValueHex: ""})
			fmt.Println(string(data))
			return nil
		}
		return fmt.Errorf("stat oid %q: %w", oid, statErr)
	}

	op := rados.CreateReadOp()
	defer op.Release()
	it := op.GetOmapValuesByKeys([]string{string(keyBytes)})
	opErr := op.Operate(ioctx, oid, rados.OperationNoFlag)
	if opErr != nil {
		if errors.Is(opErr, rados.ErrNotFound) || errors.Is(opErr, syscall.ENOENT) {
			data, _ := json.Marshal(GetOutput{ObjectExists: false, KeyPresent: false, ValueHex: ""})
			fmt.Println(string(data))
			return nil
		}
		return fmt.Errorf("read omap oid %q: %w", oid, opErr)
	}

	entry, itErr := it.Next()
	if itErr != nil {
		return fmt.Errorf("it.Next oid %q: %w", oid, itErr)
	}
	if entry == nil {
		data, _ := json.Marshal(GetOutput{ObjectExists: true, KeyPresent: false, ValueHex: ""})
		fmt.Println(string(data))
		return nil
	}

	valHex := hex.EncodeToString(entry.Value)
	data, _ := json.Marshal(GetOutput{ObjectExists: true, KeyPresent: true, ValueHex: valHex})
	fmt.Println(string(data))
	return nil
}

func runDump(conn *rados.Conn, pool, ns string) error {
	ioctx, err := conn.OpenIOContext(pool)
	if err != nil {
		return fmt.Errorf("open pool %q: %w", pool, err)
	}
	defer ioctx.Destroy()
	ioctx.SetNamespace(ns)

	iter, err := ioctx.Iter()
	if err != nil {
		return fmt.Errorf("iter pool %q ns %q: %w", pool, ns, err)
	}
	defer iter.Close()

	var oids []string
	for iter.Next() {
		oids = append(oids, iter.Value())
	}
	if err := iter.Err(); err != nil {
		return fmt.Errorf("iter pool %q ns %q: %w", pool, ns, err)
	}
	sort.Strings(oids)

	objects := make([]DumpObject, 0, len(oids))
	for _, oid := range oids {
		var omapEntries []DumpEntry
		startAfter := ""
		for {
			op := rados.CreateReadOp()
			step := op.GetOmapValues(startAfter, "", 1000)
			opErr := op.Operate(ioctx, oid, rados.OperationNoFlag)
			if opErr != nil {
				op.Release()
				if errors.Is(opErr, rados.ErrNotFound) || errors.Is(opErr, syscall.ENOENT) {
					break
				}
				return fmt.Errorf("read omap page oid %q: %w", oid, opErr)
			}
			count := 0
			for {
				entry, err := step.Next()
				if err != nil {
					op.Release()
					return fmt.Errorf("step.Next oid %q: %w", oid, err)
				}
				if entry == nil {
					break
				}
				omapEntries = append(omapEntries, DumpEntry{
					KeyHex:   hex.EncodeToString([]byte(entry.Key)),
					ValueHex: hex.EncodeToString(entry.Value),
				})
				startAfter = entry.Key
				count++
			}
			more := step.More()
			op.Release()
			if !more || count == 0 {
				break
			}
		}

		if omapEntries == nil {
			omapEntries = []DumpEntry{}
		} else {
			sort.Slice(omapEntries, func(i, j int) bool {
				return omapEntries[i].KeyHex < omapEntries[j].KeyHex
			})
		}
		objects = append(objects, DumpObject{
			Oid:  oid,
			Omap: omapEntries,
		})
	}

	data, err := json.Marshal(DumpOutput{Objects: objects})
	if err != nil {
		return err
	}
	fmt.Println(string(data))
	return nil
}

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "Usage: it-omap <ls|get|dump> [flags]")
		os.Exit(1)
	}

	cmd := os.Args[1]
	args := os.Args[2:]

	fs := flag.NewFlagSet(cmd, flag.ContinueOnError)
	conf := fs.String("conf", "", "path to ceph.conf")
	id := fs.String("id", "admin", "ceph user ID")
	keyring := fs.String("keyring", "", "path to ceph keyring")
	cluster := fs.String("cluster", "ceph", "ceph cluster name")
	pool := fs.String("pool", "", "target pool name")
	ns := fs.String("ns", "", "target pool namespace")
	oid := fs.String("oid", "", "target object ID")
	keyHex := fs.String("key-hex", "", "key hex string")

	if err := fs.Parse(args); err != nil {
		os.Exit(1)
	}

	if *pool == "" {
		fmt.Fprintln(os.Stderr, "Error: --pool is required")
		os.Exit(1)
	}

	conn, err := connectRados(*cluster, *id, *conf, *keyring)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error connecting to RADOS: %v\n", err)
		os.Exit(1)
	}
	defer conn.Shutdown()

	switch cmd {
	case "ls":
		if err := runLS(conn, *pool, *ns); err != nil {
			fmt.Fprintf(os.Stderr, "Error: %v\n", err)
			os.Exit(1)
		}
	case "get":
		if *oid == "" || *keyHex == "" {
			fmt.Fprintln(os.Stderr, "Error: --oid and --key-hex are required for get")
			os.Exit(1)
		}
		if err := runGet(conn, *pool, *ns, *oid, *keyHex); err != nil {
			fmt.Fprintf(os.Stderr, "Error: %v\n", err)
			os.Exit(1)
		}
	case "dump":
		if err := runDump(conn, *pool, *ns); err != nil {
			fmt.Fprintf(os.Stderr, "Error: %v\n", err)
			os.Exit(1)
		}
	default:
		fmt.Fprintf(os.Stderr, "Unknown command: %q\n", cmd)
		os.Exit(1)
	}
}
