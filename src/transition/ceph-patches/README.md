# Ceph patches for experimental transitiond builds

Spec: `docs/PLANS/transition-cancel/PLAN_v1.md`. Background: `docs/notes/2026-10-11_transition-postcheck-patch.md`.

These patches are **experimental**. Never apply them to a shared Ceph checkout or build tree. Copy the Ceph source to
a separate directory, apply the patch there and build transitiond in a separate build directory:

```sh
rsync -a "$CEPH_SOURCE/" "$PATCHED_SRC/"
sha256sum "$PATCHED_SRC/src/rgw/driver/rados/rgw_rados.cc"   # must match the hash below
patch -d "$PATCHED_SRC" -p1 --forward < 0001-transition-obj-report-canceled.patch
```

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
