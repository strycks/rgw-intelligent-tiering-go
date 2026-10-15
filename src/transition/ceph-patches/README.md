# Ceph patches for experimental transitiond builds

Spec: `docs/PLANS/transition-cancel/PLAN_v1.md`, `FIX_v1.md`, `docs/PLANS/transition-nopostcheck/PLAN_v1.md §3`,
`docs/PLANS/transition-nopostcheck/FIX_v2.md §3.3, §4.3`. Background:
`docs/notes/2026-10-11_transition-postcheck-patch.md`.

These patches are **experimental**. Never apply them to a shared Ceph checkout or build tree. Copy the Ceph source to
a separate directory and build there with the procedure of the Ceph README (`install-deps.sh` → `do_cmake.sh` →
`ninja`). The first option line is `scripts/rgw-tier-helper/docs/02-BUILD.md` §6; the other two lines are options the
original build-host tree also has OFF (its `CMakeCache.txt`), so the binaries match it (FIX_v1 §2.3):

```sh
rsync -a "$CEPH_SOURCE/" "$PATCHED_SRC/"
cd "$PATCHED_SRC"
DEBIAN_FRONTEND=noninteractive NEEDRESTART_MODE=l NO_BOOST_PKGS=1 ./install-deps.sh
./do_cmake.sh -DCMAKE_BUILD_TYPE=Debug \
  -DCMAKE_PROJECT_INCLUDE="$TRANSITION_SRC/cmake/InjectIntoCeph.cmake" \
  -DWITH_TESTS=OFF -DWITH_MGR=OFF -DWITH_CEPHFS=OFF -DWITH_RADOSGW=ON -DWITH_RDMA=OFF -DWITH_SYSTEM_BOOST=OFF \
  -DWITH_BABELTRACE=OFF -DWITH_DOC=OFF -DWITH_JAEGER=OFF -DWITH_KRBD=OFF -DWITH_LTTNG=OFF -DWITH_MANPAGE=OFF \
  -DWITH_RADOSGW_AMQP_ENDPOINT=OFF -DWITH_RADOSGW_KAFKA_ENDPOINT=OFF -DWITH_SYSTEMD=OFF
sha256sum src/rgw/driver/rados/rgw_rados.cc   # must match the hash below (ebe8ea77...)
git apply --check "$TRANSITION_SRC/ceph-patches/0001-transition-obj-report-canceled.patch"
git apply "$TRANSITION_SRC/ceph-patches/0001-transition-obj-report-canceled.patch"
git apply --check "$TRANSITION_SRC/ceph-patches/0002-transition-obj-cancel-marker.patch"
git apply "$TRANSITION_SRC/ceph-patches/0002-transition-obj-cancel-marker.patch"
(cd build && ninja rgw-tier-transitiond rgw-tier-transitiond-testhooks)    # first build: both patches applied
```

Apply both patches before the first ninja run: the current daemon source does not link without patch 0002, so a vanilla build of rgw-tier-transitiond in this tree fails by design.

rgw-tier-transitiond requires both patches; linking against an unpatched Ceph fails with an undefined reference to `rgw_tier_transition_obj_reports_canceled`.

`install-deps.sh` installs the build dependencies through the `ceph-build-deps` metapackage and removes it right away,
so every dependency is marked automatically installed: a later `apt-get autoremove` deletes them (`gperf`,
`libcap-ng-dev`, `python3-sphinx`, …) and a fresh configure then fails.

The patched code only runs inside transitiond (`transition_obj()` executes in the daemon process, which links
`rgw_a`/`rgw_common` statically). `radosgw` of the cluster stays unpatched.

## `0001-transition-obj-report-canceled.patch`

Base: Ceph Reef v18.2.5, commit `a5b0e13f9c96f3b45f596a95ad098f51ca0ccce1`,
`src/rgw/driver/rados/rgw_rados.cc` sha256 `ebe8ea77c7dd823174b2d27fb8743fa8da598a08eea7a7140246354686a01c76`.
Check the hash before applying.

Problem: when the final head write of a native transition loses a race (the `RGW_ATTR_ID_TAG` compare fails because
the object was overwritten, or the head was removed), `_do_write_meta()` maps `-ECANCELED`/`-ENOENT`/`-EEXIST` to
success because `copy_obj_data()` passes no `if_match`/`if_nomatch`. `transition_obj()` then returns `0` although
nothing was published (`SUCCESS_OR_LATE_STALE`).

Change: the body of `RGWRados::copy_obj_data()` moves into a file-local `copy_obj_data_impl()` that forwards a
`bool *pcanceled` to `AtomicObjectProcessor::complete()`. `copy_obj_data()` keeps its signature and passes `nullptr`,
so its other callers do not change. `transition_obj()` passes `&canceled` and returns `-ECANCELED` when it is set.
`rgw_rados.h` is not changed, so no other translation unit needs to be rebuilt.

Invariant (Reef v18.2.5; re-check on any Ceph upgrade): `meta.canceled` with a `0` return only comes from a failed
head `operate`, i.e. the head was not published. The other path into `done_cancel`, a failed
`UpdateIndex::complete()`, cannot return the three swallowed codes: `get_bucket_shard()` returns the shard cached by
`prepare()`, and `aio_operate()` only fails synchronously with `-EROFS` on a snapshot io context.

## `0002-transition-obj-cancel-marker.patch`

Base: after `0001-transition-obj-report-canceled.patch`,
`src/rgw/driver/rados/rgw_rados.cc` sha256 `11c86633e265af786073469d82c92c45b2c2a381305f0af7b7ae37bb3577032b`.
After applying: sha256 `033985225212a7379b2c8bc53a9e11a20f3e39d044303c40938a37123cec2c37`.
Apply order: `0001` → `0002`.

Purpose: defines the link-time marker symbol `rgw_tier_transition_obj_reports_canceled` at global scope in
`rgw_rados.cc`. `rgw-tier-transitiond` references this symbol so it cannot be linked against an unpatched Ceph build.
