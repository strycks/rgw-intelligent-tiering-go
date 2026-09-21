# RGW Tiering Access Ingress Service (v2)

The Ingress service is a standalone daemon running on each RGW node.
It receives non-blocking `AF_UNIX` datagram access events from the Lua/C sender module inside RGW,
aggregates access counts in-memory per object identity via worker-owned hash partitions, and flushes
cumulative absolute counters and daily schedule hints into dedicated replicated RADOS OMAP pools.

---

## 1. Architecture

```text
RGW Process (Lua postrequest -> C sender)
   |
   | non-blocking AF_UNIX datagram
   v
[ Ingress Receiver ]
   |
   | DJB32(canonical) % worker_shard_cnt
   v
[ Worker i: Counter Goroutine ]
   - Owns active_delta[omap_key]
   - Swaps and transfers ownership to flushQueue[i] without locking
   v
[ Worker i: Flush Goroutine ]
   - Reads batch from flushQueue[i]
   - Groups keys by omap_id = DJB32(canonical) % omap_shard_cnt
   - Chunks by batch_max_keys and batch_max_bytes
   - Reads existing totals from Ceph OMAP (absent -> 0)
   - Prepares new totals = existing + delta
   - Retries SET with exact same prepared totals (no read/add replay)
   - Upserts daily schedule hint into day.YYYY-MM-DD.shard.<omap_id>
```

---

## 2. Building and Testing

### 2.1. Pure Unit Tests (Runs without Ceph cluster or librados)

```sh
cd src/ingress/service
go test ./...
go test -race ./...
go vet ./...
```

### 2.2. Production Build (Requires Ceph librados C headers and library)

To produce the production binary connecting to Ceph RADOS:

```sh
go build -tags librados -o /tmp/rgw-tiering-ingress ./cmd/rgw-tiering-ingress
```

---

## 3. Configuration and Running

Run the service with strict JSON configuration:

```sh
/tmp/rgw-tiering-ingress --config /etc/rgw-tiering/config.json
```

See `config.example.json` for all available parameters.
The daemon requires an exclusive non-blocking process lock on `lock_path` and reads a persistent node ID (1..4294967295) from `ingress_id_file`.
