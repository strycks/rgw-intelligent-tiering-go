# RGW Intelligent Tiering (original Go version)

Automatic storage tiering for Ceph Object Gateway (RGW). It counts object accesses, keeps a
decaying score per object, and moves each object between storage classes through RGW's own
native transition path.

> **Archived.** This is the original prototype, written in August–October 2026 for Ceph Reef
> v18.2.5. It is kept as a reference and is not production-ready.

Not affiliated with or endorsed by the Ceph project.

## How it works

```mermaid
flowchart TD
    client[S3 client] --> rgw[RGW]
    rgw -- "Lua postrequest + C sender<br/>Unix datagram" --> ingress
    ingress -- "access counts, schedule" --> omap[("RADOS OMAP<br/>counters, state, schedule")]
    agent <-- "read, compare-and-swap" --> omap
    agent -- "Unix socket RPC" --> transitiond
    transitiond -- "SAL Object::transition" --> data[("RGW data pools<br/>hot, cold, glacier")]
    rgw --> data
```

| Directory | Role |
|---|---|
| [`src/ingress`](src/ingress) | Captures successful accesses in RGW without blocking the request, and flushes totals to RADOS |
| [`src/agent`](src/agent) | Finds due objects, updates the EWMA score, picks a tier, and repairs lost schedule entries |
| [`src/transition`](src/transition) | Daemon linked with RGW internals that runs fenced native transitions |
| [`src/algo`](src/algo) | Offline simulator and parameter search for the tiering policy |
| [`src/bench`](src/bench) | Benchmark scripts |

## Main design points

- **Score:** `S_n = alpha * Y_n + (1 - alpha) * S_(n-1)` over UTC day buckets, updated only when an
  object is due rather than every day.
- **State and schedule are separate RADOS objects.** No transaction covers both, so state changes
  use compare-and-swap, workers are idempotent, and a reconciler repairs missing schedule entries.
- **Overwrites during a transition are detected.** The final write is fenced by RGW's internal ID
  tag. Reef hides a lost race behind a success code; the two patches in
  [`src/transition/ceph-patches`](src/transition/ceph-patches) report it as `-ECANCELED`.
- **Access capture fails open:** if ingress is down, S3 requests continue and access events are lost.

## Measured results

10,000 objects of 4 KiB on a small shared development cluster, with a "day" shortened to 60
seconds. Settle time runs from the last PUT until 99% of objects have reached the coldest tier.

| Build | 99% settled (min) | Transitions per object | Transitions/s (whole run) |
|---|---|---|---|
| First agent | 73.2 | 1.87 | 4.25 |
| Final, 1 agent × 3 lanes | 26.1 | 1.06 | 6.18 |
| Final, 3 agents × 3 lanes | 11.6 | 1.24 | 13.75 |
| RGW lifecycle, 3 workers | 18.0 | 1.14 | 10.45 |
| RGW lifecycle, 9 workers | 11.8 | 1.54 | 21.1 |

The table uses 99% because `warp` ends its upload with a few GETs. The agent counts them as accesses
and keeps those objects warm longer, while lifecycle ignores accesses. Reaching 100% took 15.1
minutes with 3 agents and 12.1 minutes with 9 lifecycle workers.

Much of the drop from 73.2 to 26.1 minutes comes from a behavior fix (objects evaluated late now go
straight to the right tier), not only from faster code. These are single runs on one cluster, so
treat them as indicative.

## Building and testing

Unit tests need neither Ceph nor librados:

```sh
for m in src/agent src/algo src/bench src/ingress/service src/transition/client; do
  (cd "$m" && go test ./...)
done
cmake -S src/transition -B /tmp/transition-build && cmake --build /tmp/transition-build
ctest --test-dir /tmp/transition-build
```

Real builds need librados, and transitiond also needs a patched Ceph v18.2.5 tree; see the README in
each directory.

## License

LGPL-2.1-or-later, see [LICENSE](LICENSE). Parts derived from Ceph are listed in [NOTICE](NOTICE).
