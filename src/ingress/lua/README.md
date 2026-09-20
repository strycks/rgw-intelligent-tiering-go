# Lua ingress prototype

`postrequest.lua` is the only runtime file. It is written for the pinned Ceph
Reef v18.2.5 lab path and deliberately keeps the access counter prototype
small:

    successful get_obj (200/206)
      -> served Request.Object.Instance identity ('2.' + Base64url key)
      -> getomapval counter
      -> if shard missing (ENOENT): rados create empty shard -> re-read getomapval
      -> exact canonical nonnegative decimal int64 increment
      -> setomapval counter
      -> setomapval UTC-day schedule marker

Edit the trusted `cfg` table at the top of the script before installation.
Paths, binaries, pools, namespace, shard count, and `deployment_scope` are not
request configuration. Add the bucket's stable RGW identity to `bucket_modes`
with value `"unversioned"` only when an empty instance is known to mean an
unversioned object. A non-empty, non-`"null"` `Object.Instance` is used as the
served version identity, including a latest GET without a `versionId` query
parameter.

Identity keys use the compact format `2.` + unpadded Base64url (RFC 4648 §5)
directly on the canonical identity bytes. The routing hash remains a 32-bit
DJB hash calculated on canonical bytes. This prototype uses only this codec;
no backward compatibility or migration for old `i1h.` hex keys is provided.

The design ceiling is 10,000,000,000 shards, but this script deliberately
accepts only 1..4,294,967,296 because its persisted routing hash has 32-bit
output. With the current hash, shard IDs above 4,294,967,295 are unreachable;
using the full ceiling needs a separately versioned hash and migration. A shard
contains many identity records, so the ceiling is not an object-count promise.
Counter shards are lazy-created on first access via `rados create <oid>` upon
detecting exact ENOENT (`error getting omap value ...: (2) No such file or directory`).
The object is created empty (without OMAP data) and re-read before incrementing.

The script is disabled by default. Install it only in an explicitly chosen
test RGW after placing the configured binaries, Ceph configuration, keyring,
and private temporary root inside the RGW runtime environment:

    radosgw-admin script put \
      --infile=/path/postrequest.lua \
      --context=postrequest

Run the local fake-I/O checks from the repository root. They use Vim's Lua
runtime and do not contact Ceph:

    FAKE_RADOS_ROOT=/tmp/rgw-tiering-lua-test \
      vim --clean -Nu NONE -n --not-a-term \
      "+lua dofile('src/ingress/lua/tests/run.lua')" '+qa!'

This is not a production ingress adapter. Known limitations:
- Blind read-modify-write can lose increments or regress a counter; prototype only.
- Shell/CLI creates a separate process and connection per invocation; throughput
  differs substantially from a native adapter.
- Timeout (124) or killed (137) counter outcomes are not retried, which can drop accesses.
- Counter and schedule writes are not transactional; background repair belongs to
  the future Scheduler/Reconciler contract.
- Served version for normal RADOS GET has source-level evidence via `Request.Object.Instance`;
  null-overwrite, delete-marker cleanup, and reshard lifecycle correctness are not
  solved solely by reading `Instance`.
- Pending GET requests still in progress are not visible until postrequest.
- The counter requires Lua 5.3+ with native signed 64-bit integers, rejects values
  above `INT64_MAX` instead of wrapping or resetting, and does not fall back to float
  or bigint arithmetic.
- A timeout may have committed its write on the cluster, so the runtime reports an
  unknown outcome and leaves recovery to the reconciler contract.
