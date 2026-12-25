#!/usr/bin/env python3
# SPDX-License-Identifier: LGPL-2.1-or-later
# Purpose: Unit tests for itlib.py (FIX_v1 section 8.5, FIX_v2 section 8.2).
# Spec reference: docs/PLANS/agent/FIX_v1.md section 8.5, FIX_v2 section 8.2.
# Key Invariant: Verifies decimal parsing, boundary checks, exact OID parsing, and golden hash vectors.
# Boundary: Pure Python tests without requiring a running Ceph cluster.

import io
import json
import os
import sys
import tempfile
import unittest
from unittest.mock import MagicMock, patch

# Ensure itlib can be imported from current directory or relative to this script
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import itlib


class TestItlib(unittest.TestCase):

    def setUp(self):
        self.tmpdir = tempfile.TemporaryDirectory()
        self.orig_raw_dir = os.environ.get("ITLIB_RAW_DIR")
        os.environ["ITLIB_RAW_DIR"] = self.tmpdir.name
        itlib.RAW_SEQ = 0

    def tearDown(self):
        if self.orig_raw_dir is not None:
            os.environ["ITLIB_RAW_DIR"] = self.orig_raw_dir
        else:
            os.environ.pop("ITLIB_RAW_DIR", None)
        self.tmpdir.cleanup()

    def test_parse_canonical_int64_valid(self):
        self.assertEqual(itlib.parse_canonical_int64("0"), 0)
        self.assertEqual(itlib.parse_canonical_int64("1"), 1)
        self.assertEqual(itlib.parse_canonical_int64("10000000"), 10000000)
        self.assertEqual(itlib.parse_canonical_int64("9223372036854775807"), 9223372036854775807)

    def test_parse_canonical_int64_invalid(self):
        invalid_cases = [
            "",
            "-1",
            "01",
            "00",
            "+5",
            " 10",
            "10 ",
            "10\n",
            "0x10",
            "1e5",
            "abc",
            "1.5",
        ]
        for s in invalid_cases:
            with self.subTest(s=s), self.assertRaises(ValueError):
                itlib.parse_canonical_int64(s)

    def test_parse_canonical_int64_overflow(self):
        overflow_cases = [
            "9223372036854775808",
            "9223372036854775809",
            "18446744073709551615",
            "99999999999999999999999999999",
        ]
        for s in overflow_cases:
            with self.subTest(s=s), self.assertRaises(OverflowError):
                itlib.parse_canonical_int64(s)

    def test_parse_canonical_uint64(self):
        self.assertEqual(itlib.parse_canonical_uint64("0"), 0)
        self.assertEqual(itlib.parse_canonical_uint64("18446744073709551615"), 18446744073709551615)
        with self.assertRaises(ValueError):
            itlib.parse_canonical_uint64("01")
        with self.assertRaises(ValueError):
            itlib.parse_canonical_uint64("18446744073709551616")
        with self.assertRaises(ValueError):
            itlib.parse_canonical_uint64("0", min_val=1)
        with self.assertRaises(ValueError):
            itlib.parse_canonical_uint64("10\n")

    def test_canonical_trailing_newline(self):
        for s in ["10\n", "10 ", " 10", "010", "+1"]:
            with self.subTest(s=s):
                with self.assertRaises(ValueError):
                    itlib.parse_canonical_int64(s)
                with self.assertRaises(ValueError):
                    itlib.parse_canonical_uint64(s)

    def test_djb32_and_shard_golden_vectors(self):
        # Golden vector 1: "report"
        k1 = b"report"
        h1 = itlib.djb32(k1)
        self.assertEqual(h1, 422451489)
        s1 = itlib.object_shard_id(h1, 65536)
        self.assertEqual(s1, 6433)

        # Golden vector 2: "report\xff123"
        k2 = b"report\xff123"
        h2 = itlib.djb32(k2)
        self.assertEqual(h2, 3346296150)
        s2 = itlib.object_shard_id(h2, 65536)
        self.assertEqual(s2, 27990)

        # Golden vector 3: "tai-lieu\xffV1"
        k3 = "tài-liệu".encode() + b"\xffV1"
        h3 = itlib.djb32(k3)
        self.assertEqual(h3, 3444832101)
        s3 = itlib.object_shard_id(h3, 65536)
        self.assertEqual(s3, 63333)

    def test_parse_schedule_oid_exact(self):
        # Empty tenant, bucket with dots
        oid1 = "5..a.b.c.0.7"
        res1 = itlib.parse_schedule_oid(oid1)
        self.assertIsNotNone(res1)
        assert res1 is not None
        self.assertEqual(res1["day"], 5)
        self.assertEqual(res1["tenant"], "")
        self.assertEqual(res1["bucket_instance"], "a.b.c")
        self.assertEqual(res1["shard_version"], 0)
        self.assertEqual(res1["shard"], 7)

        # Non-empty tenant
        oid2 = "10.tenant1.mybucket.2.15"
        res2 = itlib.parse_schedule_oid(oid2)
        self.assertIsNotNone(res2)
        assert res2 is not None
        self.assertEqual(res2["day"], 10)
        self.assertEqual(res2["tenant"], "tenant1")
        self.assertEqual(res2["bucket_instance"], "mybucket")
        self.assertEqual(res2["shard_version"], 2)
        self.assertEqual(res2["shard"], 15)

    def test_parse_schedule_oid_invalid(self):
        invalid_oids = [
            "1.2.3.4",              # 4 tokens (< 5)
            "05..b.0.7",             # leading zero in day
            "-1..b.0.7",             # negative day
            "5..b.-1.7",             # negative shard_ver
            "5..b.0.x",              # non-digit shard
            "5....0.7",              # empty bucket_instance
            "",                      # empty
        ]
        for oid in invalid_oids:
            with self.subTest(oid=oid):
                self.assertIsNone(itlib.parse_schedule_oid(oid))

    def test_bucket_matching_exact(self):
        all_schedule_oids = [
            "5..abc.0.7",
            "5..abc.1.0.7",
            "5..xabc.0.7",
            "6..abc.0.7",
        ]
        matched_abc = []
        for oid in all_schedule_oids:
            info = itlib.parse_schedule_oid(oid)
            if info and info["tenant"] == "" and info["bucket_instance"] == "abc":
                matched_abc.append(oid)
        self.assertEqual(matched_abc, ["5..abc.0.7", "6..abc.0.7"])

    @patch("itlib.it_omap_get")
    def test_cnt_total_behavior(self, mock_get):
        import tempfile
        with tempfile.TemporaryDirectory() as tmpdir:
            ids_file = os.path.join(tmpdir, "ingress-ids")
            with open(ids_file, "w") as f:
                f.write("1\n2\n")

            with patch.dict(os.environ, {"WS": tmpdir}), patch("itlib.read_control") as mock_ctrl:
                mock_ctrl.return_value = ("ok", {
                    "tenant": "",
                    "bucket_instance": "b1",
                    "shard_version": 0,
                    "num_shards": 64,
                })

                # Case 1: Both absent -> total = 0, present_any = False
                mock_get.return_value = ({"object_exists": False, "key_present": False}, None)
                with patch("sys.stdout") as mock_stdout:
                    mock_stdout.write = lambda x: None
                    ret = itlib.cmd_cnt_total("tiering-v1-d60", "b1", "7265706f7274")
                    self.assertEqual(ret, 0)

                # Case 2: Ingress 1 has "10", Ingress 2 has "20"
                def get_side_effect(pool, ns, oid, key_hex, flags=None):
                    if ".1." in oid:
                        return ({"object_exists": True, "key_present": True, "value_hex": b"10".hex()}, None)
                    if ".2." in oid:
                        return ({"object_exists": True, "key_present": True, "value_hex": b"20".hex()}, None)
                    return ({"object_exists": False, "key_present": False}, None)

                mock_get.side_effect = get_side_effect
                with patch("json.dumps") as mock_json_dumps:
                    mock_json_dumps.side_effect = lambda obj: str(obj)
                    itlib.cmd_cnt_total("tiering-v1-d60", "b1", "7265706f7274")
                    res = mock_json_dumps.call_args[0][0]
                    self.assertEqual(res["total"], 30)
                    self.assertEqual(res["per_ingress"], {"1": 10, "2": 20})
                    self.assertTrue(res["present_any"])
                    self.assertEqual(res["control"], "present")
                    self.assertEqual(len(res["oids"]), 2)

                # Case 3: Non-canonical value -> exit 1
                mock_get.side_effect = None
                mock_get.return_value = ({"object_exists": True, "key_present": True, "value_hex": b"010".hex()}, None)
                with self.assertRaises(SystemExit) as cm:
                    itlib.cmd_cnt_total("tiering-v1-d60", "b1", "7265706f7274")
                self.assertEqual(cm.exception.code, 1)

                # Case 4: Overflow -> exit 1
                mock_get.side_effect = lambda pool, ns, oid, key_hex, flags=None: (
                    {"object_exists": True, "key_present": True, "value_hex": str(itlib.MAX_INT64).encode().hex()},
                    None
                )
                with self.assertRaises(SystemExit) as cm:
                    itlib.cmd_cnt_total("tiering-v1-d60", "b1", "7265706f7274")
                self.assertEqual(cm.exception.code, 1)

                # Case 5: it-omap read error -> exit 1
                mock_get.side_effect = None
                mock_get.return_value = (None, "RADOS EIO")
                with self.assertRaises(SystemExit) as cm:
                    itlib.cmd_cnt_total("tiering-v1-d60", "b1", "7265706f7274")
                self.assertEqual(cm.exception.code, 1)

    def test_cmd_state_raw(self):
        with patch("itlib.read_control") as mock_ctrl:
            mock_ctrl.return_value = ("ok", {
                "tenant": "",
                "bucket_instance": "b1",
                "shard_version": 0,
                "num_shards": 64,
            })
            with patch("itlib.it_omap_get") as mock_get:
                # Present
                mock_get.return_value = ({"object_exists": True, "key_present": True, "value_hex": "aabb"}, None)
                with patch("json.dumps") as mock_json_dumps:
                    mock_json_dumps.side_effect = lambda obj: str(obj)
                    itlib.cmd_state_raw("tiering-v1-d60", "b1", "7265706f7274")
                    res = mock_json_dumps.call_args[0][0]
                    self.assertTrue(res["object_exists"])
                    self.assertTrue(res["key_present"])
                    self.assertEqual(res["value_hex"], "aabb")

                # Absent
                mock_get.return_value = ({"object_exists": False, "key_present": False, "value_hex": ""}, None)
                with patch("json.dumps") as mock_json_dumps:
                    mock_json_dumps.side_effect = lambda obj: str(obj)
                    itlib.cmd_state_raw("tiering-v1-d60", "b1", "7265706f7274")
                    res = mock_json_dumps.call_args[0][0]
                    self.assertFalse(res["object_exists"])
                    self.assertFalse(res["key_present"])

                # Error -> exit 1
                mock_get.return_value = (None, "RADOS error")
                with self.assertRaises(SystemExit) as cm:
                    itlib.cmd_state_raw("tiering-v1-d60", "b1", "7265706f7274")
                self.assertEqual(cm.exception.code, 1)

    def test_cmd_cnt_raw(self):
        with patch("itlib.read_control") as mock_ctrl:
            mock_ctrl.return_value = ("ok", {
                "tenant": "",
                "bucket_instance": "b1",
                "shard_version": 0,
                "num_shards": 64,
            })
            with patch("itlib.it_omap_get") as mock_get:
                # Present
                mock_get.return_value = ({"object_exists": True, "key_present": True, "value_hex": "35"}, None)
                with patch("json.dumps") as mock_json_dumps:
                    mock_json_dumps.side_effect = lambda obj: str(obj)
                    itlib.cmd_cnt_raw("tiering-v1-d60", "b1", "7265706f7274", "1")
                    res = mock_json_dumps.call_args[0][0]
                    self.assertTrue(res["object_exists"])
                    self.assertTrue(res["key_present"])
                    self.assertEqual(res["value_hex"], "35")

                # Error -> exit 1
                mock_get.return_value = (None, "RADOS error")
                with self.assertRaises(SystemExit) as cm:
                    itlib.cmd_cnt_raw("tiering-v1-d60", "b1", "7265706f7274", "1")
                self.assertEqual(cm.exception.code, 1)

    def test_cmd_control_fields(self):
        with patch("itlib.it_omap_get") as mock_get:
            # Control object present with fields
            def get_side_effect(pool, ns, oid, key_hex, flags=None):
                field = bytes.fromhex(key_hex).decode("utf-8")
                if field == "reshard_status":
                    return ({"object_exists": True, "key_present": True, "value_hex": b"DELETED".hex()}, None)
                if field == "deleted_day":
                    return ({"object_exists": True, "key_present": True, "value_hex": b"123".hex()}, None)
                return ({"object_exists": True, "key_present": False, "value_hex": ""}, None)

            mock_get.side_effect = get_side_effect
            with patch("json.dumps") as mock_json_dumps:
                mock_json_dumps.side_effect = lambda obj: str(obj)
                itlib.cmd_control_fields("tiering-v1-d60", "b1")
                res = mock_json_dumps.call_args[0][0]
                self.assertEqual(res["reshard_status"], "DELETED")
                self.assertEqual(res["deleted_day"], 123)

            # Control object absent -> {}
            mock_get.side_effect = None
            mock_get.return_value = ({"object_exists": False, "key_present": False, "value_hex": ""}, None)
            with patch("json.dumps") as mock_json_dumps:
                mock_json_dumps.side_effect = lambda obj: str(obj)
                itlib.cmd_control_fields("tiering-v1-d60", "b1")
                res = mock_json_dumps.call_args[0][0]
                self.assertEqual(res, {})

            # Backend error -> exit 1
            mock_get.return_value = (None, "RADOS error")
            with self.assertRaises(SystemExit) as cm:
                itlib.cmd_control_fields("tiering-v1-d60", "b1")
            self.assertEqual(cm.exception.code, 1)

    @patch("itlib.it_omap_get")
    def test_read_control_active_ok(self, mock_get):
        def get_side_effect(pool, ns, oid, key_hex, flags=None):
            f = bytes.fromhex(key_hex).decode("utf-8")
            vals = {
                "bucket_name": "mybucket",
                "shard_version": "0",
                "num_shards": "64",
                "reshard_status": "ACTIVE",
                "target_num_shards": "64",
            }
            if f in vals:
                return {"object_exists": True, "key_present": True, "value_hex": vals[f].encode().hex()}, None
            return {"object_exists": True, "key_present": False, "value_hex": ""}, None
        mock_get.side_effect = get_side_effect
        status, res = itlib.read_control("ns", "b1")
        self.assertEqual(status, "ok")
        assert res is not None
        self.assertEqual(res["deleted_day"], -1)
        self.assertEqual(res["reshard_status"], "ACTIVE")

    @patch("itlib.it_omap_get")
    def test_read_control_deleted_ok(self, mock_get):
        def get_side_effect(pool, ns, oid, key_hex, flags=None):
            f = bytes.fromhex(key_hex).decode("utf-8")
            vals = {
                "bucket_name": "mybucket",
                "shard_version": "0",
                "num_shards": "64",
                "reshard_status": "DELETED",
                "target_num_shards": "64",
                "deleted_day": "7",
            }
            if f in vals:
                return {"object_exists": True, "key_present": True, "value_hex": vals[f].encode().hex()}, None
            return {"object_exists": True, "key_present": False, "value_hex": ""}, None
        mock_get.side_effect = get_side_effect
        status, res = itlib.read_control("ns", "b1")
        self.assertEqual(status, "ok")
        assert res is not None
        self.assertEqual(res["deleted_day"], 7)
        self.assertEqual(res["reshard_status"], "DELETED")

    @patch("itlib.it_omap_get")
    def test_read_control_deleted_missing_day(self, mock_get):
        def get_side_effect(pool, ns, oid, key_hex, flags=None):
            f = bytes.fromhex(key_hex).decode("utf-8")
            vals = {
                "bucket_name": "mybucket",
                "shard_version": "0",
                "num_shards": "64",
                "reshard_status": "DELETED",
                "target_num_shards": "64",
            }
            if f in vals:
                return {"object_exists": True, "key_present": True, "value_hex": vals[f].encode().hex()}, None
            return {"object_exists": True, "key_present": False, "value_hex": ""}, None
        mock_get.side_effect = get_side_effect
        with self.assertRaises(itlib.ControlError):
            itlib.read_control("ns", "b1")

    @patch("itlib.it_omap_get")
    def test_read_control_deleted_bad_day(self, mock_get):
        for bad_val in ["01", "-1", "x"]:
            with self.subTest(bad_val=bad_val):
                def get_side_effect(pool, ns, oid, key_hex, flags=None, v=bad_val):
                    f = bytes.fromhex(key_hex).decode("utf-8")
                    vals = {
                        "bucket_name": "mybucket",
                        "shard_version": "0",
                        "num_shards": "64",
                        "reshard_status": "DELETED",
                        "target_num_shards": "64",
                        "deleted_day": v,
                    }
                    if f in vals:
                        return {"object_exists": True, "key_present": True, "value_hex": vals[f].encode().hex()}, None
                    return {"object_exists": True, "key_present": False, "value_hex": ""}, None
                mock_get.side_effect = get_side_effect
                with self.assertRaises(itlib.ControlError):
                    itlib.read_control("ns", "b1")

    @patch("itlib.it_omap_get")
    def test_read_control_active_with_day(self, mock_get):
        def get_side_effect(pool, ns, oid, key_hex, flags=None):
            f = bytes.fromhex(key_hex).decode("utf-8")
            vals = {
                "bucket_name": "mybucket",
                "shard_version": "0",
                "num_shards": "64",
                "reshard_status": "ACTIVE",
                "target_num_shards": "64",
                "deleted_day": "3",
            }
            if f in vals:
                return {"object_exists": True, "key_present": True, "value_hex": vals[f].encode().hex()}, None
            return {"object_exists": True, "key_present": False, "value_hex": ""}, None
        mock_get.side_effect = get_side_effect
        with self.assertRaises(itlib.ControlError):
            itlib.read_control("ns", "b1")

    @patch("itlib.it_omap_get")
    def test_read_control_backend_error(self, mock_get):
        def get_side_effect(pool, ns, oid, key_hex, flags=None):
            f = bytes.fromhex(key_hex).decode("utf-8")
            if f == "num_shards":
                return None, "rados EIO"
            vals = {
                "bucket_name": "mybucket",
                "shard_version": "0",
                "reshard_status": "ACTIVE",
                "target_num_shards": "64",
            }
            if f in vals:
                return {"object_exists": True, "key_present": True, "value_hex": vals[f].encode().hex()}, None
            return {"object_exists": True, "key_present": False, "value_hex": ""}, None
        mock_get.side_effect = get_side_effect
        with self.assertRaises(itlib.ControlError):
            itlib.read_control("ns", "b1")

    @patch("itlib.it_omap_get")
    def test_control_backend_error(self, mock_get):
        mock_get.return_value = (None, "rados error")
        with self.assertRaises(SystemExit) as cm:
            itlib.cmd_cnt_total("ns", "b1", "6b31", allow_absent_control=False)
        self.assertEqual(cm.exception.code, 1)

        with self.assertRaises(SystemExit) as cm:
            itlib.cmd_cnt_total("ns", "b1", "6b31", allow_absent_control=True)
        self.assertEqual(cm.exception.code, 1)

    @patch("itlib.it_omap_get")
    def test_control_inconsistent(self, mock_get):
        calls = 0
        def side_effect(*args, **kwargs):
            nonlocal calls
            calls += 1
            if calls == 1:
                return ({"object_exists": False, "key_present": False}, None)
            return ({"object_exists": True, "key_present": True, "value_hex": b"b".hex()}, None)
        mock_get.side_effect = side_effect
        with self.assertRaises(SystemExit) as cm:
            itlib.cmd_cnt_total("ns", "b1", "6b31")
        self.assertEqual(cm.exception.code, 1)

    @patch("itlib.it_omap_get")
    def test_control_absent_default(self, mock_get):
        mock_get.return_value = ({"object_exists": False, "key_present": False}, None)
        captured_err = io.StringIO()
        with patch("sys.stderr", captured_err):
            with self.assertRaises(SystemExit) as cm:
                itlib.cmd_cnt_total("ns", "b1", "6b31")
            self.assertEqual(cm.exception.code, 1)
            self.assertIn("control object .b1 absent", captured_err.getvalue())

    @patch("itlib.it_omap_get")
    def test_control_absent_allowed(self, mock_get):
        mock_get.return_value = ({"object_exists": False, "key_present": False}, None)
        captured_out = io.StringIO()
        with patch("sys.stdout", captured_out):
            ret = itlib.cmd_cnt_total("ns", "b1", "6b31", allow_absent_control=True)
            self.assertEqual(ret, 0)
            data = json.loads(captured_out.getvalue())
            self.assertEqual(data["control"], "absent")
            self.assertEqual(data["total"], 0)
            self.assertEqual(data["oids"], [])
            self.assertFalse(data["present_any"])

    @patch("itlib.it_omap_get")
    def test_control_corrupt(self, mock_get):
        for bad_shards in ["0", "1\n"]:
            with self.subTest(bad_shards=bad_shards):
                def side_effect(pool, ns, oid, key_hex, flags=None, s=bad_shards):
                    f = bytes.fromhex(key_hex).decode("utf-8")
                    vals = {
                        "bucket_name": "b",
                        "shard_version": "0",
                        "num_shards": s,
                        "reshard_status": "ACTIVE",
                        "target_num_shards": "1",
                    }
                    if f in vals:
                        return {"object_exists": True, "key_present": True, "value_hex": vals[f].encode().hex()}, None
                    return {"object_exists": True, "key_present": False, "value_hex": ""}, None
                mock_get.side_effect = side_effect
                with self.assertRaises(SystemExit) as cm:
                    itlib.cmd_cnt_total("ns", "b1", "6b31")
                self.assertEqual(cm.exception.code, 1)

    @patch("itlib.read_control")
    @patch("itlib.it_omap_get")
    def test_schedule_has_json(self, mock_get, mock_ctrl):
        mock_ctrl.return_value = ("ok", {
            "tenant": "",
            "bucket_instance": "b1",
            "shard_version": 0,
            "num_shards": 64,
        })
        # Key present -> stdout JSON key_present=True, rc=0
        mock_get.return_value = ({"object_exists": True, "key_present": True}, None)
        captured = io.StringIO()
        with patch("sys.stdout", captured):
            ret = itlib.cmd_schedule_has("ns", "5", "b1", "6b31")
            self.assertEqual(ret, 0)
            data = json.loads(captured.getvalue())
            self.assertTrue(data["key_present"])
            self.assertTrue(data["object_exists"])

        # Key absent -> stdout JSON key_present=False, rc=0
        mock_get.return_value = ({"object_exists": True, "key_present": False}, None)
        captured = io.StringIO()
        with patch("sys.stdout", captured):
            ret = itlib.cmd_schedule_has("ns", "5", "b1", "6b31")
            self.assertEqual(ret, 0)
            data = json.loads(captured.getvalue())
            self.assertFalse(data["key_present"])
            self.assertTrue(data["object_exists"])

        # Error -> exit 1
        mock_get.return_value = (None, "rados error")
        with self.assertRaises(SystemExit) as cm:
            itlib.cmd_schedule_has("ns", "5", "b1", "6b31")
        self.assertEqual(cm.exception.code, 1)

    @patch("itlib.read_control")
    @patch("itlib.it_omap_get")
    def test_schedule_get_json(self, mock_get, mock_ctrl):
        mock_ctrl.return_value = ("ok", {
            "tenant": "",
            "bucket_instance": "b1",
            "shard_version": 0,
            "num_shards": 64,
        })
        # Key absent -> exit 0, key_present is False
        mock_get.return_value = ({"object_exists": True, "key_present": False}, None)
        captured = io.StringIO()
        with patch("sys.stdout", captured):
            ret = itlib.cmd_schedule_get("ns", "5", "b1", "6b31")
            self.assertEqual(ret, 0)
            out = json.loads(captured.getvalue())
            self.assertFalse(out["key_present"])
            self.assertTrue(out["object_exists"])

        # Key present -> exit 0, key_present is True
        mock_get.return_value = ({"object_exists": True, "key_present": True}, None)
        captured = io.StringIO()
        with patch("sys.stdout", captured):
            ret = itlib.cmd_schedule_get("ns", "5", "b1", "6b31")
            self.assertEqual(ret, 0)
            out = json.loads(captured.getvalue())
            self.assertTrue(out["key_present"])

        # Error -> exit 1
        mock_get.return_value = (None, "rados error")
        with self.assertRaises(SystemExit) as cm:
            itlib.cmd_schedule_get("ns", "5", "b1", "6b31")
        self.assertEqual(cm.exception.code, 1)

    @patch("itlib.read_control")
    @patch("itlib.it_omap_ls")
    @patch("itlib.it_omap_get")
    def test_schedule_days_get_error(self, mock_get, mock_ls, mock_ctrl):
        mock_ctrl.return_value = ("ok", {
            "tenant": "",
            "bucket_instance": "b1",
            "shard_version": 0,
            "num_shards": 1,
        })
        mock_ls.return_value = (["5..b1.0.0"], None)
        mock_get.return_value = (None, "rados EIO")
        with self.assertRaises(SystemExit) as cm:
            itlib.cmd_schedule_days("ns", "b1", "6b31")
        self.assertEqual(cm.exception.code, 1)

    @patch("subprocess.run")
    def test_bucket_id_errors(self, mock_run):
        # 1. radosgw-admin rc 2
        mock_proc = MagicMock()
        mock_proc.returncode = 2
        mock_proc.stdout = ""
        mock_proc.stderr = "error: bucket not found\n"
        mock_run.return_value = mock_proc

        captured_out = io.StringIO()
        captured_err = io.StringIO()
        with patch("sys.stdout", captured_out), patch("sys.stderr", captured_err):
            with self.assertRaises(SystemExit) as cm:
                itlib.cmd_bucket_id("b1")
            self.assertEqual(cm.exception.code, 1)
            self.assertNotIn("b1", captured_out.getvalue())
            self.assertIn("error: bucket not found", captured_err.getvalue())

        # 2. JSON missing id
        mock_proc.returncode = 0
        mock_proc.stdout = '{"bucket": "b1"}'
        mock_proc.stderr = ""
        captured_out = io.StringIO()
        with patch("sys.stdout", captured_out):
            with self.assertRaises(SystemExit) as cm:
                itlib.cmd_bucket_id("b1")
            self.assertEqual(cm.exception.code, 1)
            self.assertNotIn("b1", captured_out.getvalue())

        # 3. id empty
        mock_proc.returncode = 0
        mock_proc.stdout = '{"id": ""}'
        mock_proc.stderr = ""
        captured_out = io.StringIO()
        with patch("sys.stdout", captured_out):
            with self.assertRaises(SystemExit) as cm:
                itlib.cmd_bucket_id("b1")
            self.assertEqual(cm.exception.code, 1)
            self.assertNotIn("b1", captured_out.getvalue())

    def test_agent_json_bad_override(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            tmpl = os.path.join(tmpdir, "tmpl.json")
            out = os.path.join(tmpdir, "out.json")
            with open(tmpl, "w") as f:
                json.dump({"a": 1}, f)
            with self.assertRaises(SystemExit) as cm:
                itlib.cmd_agent_json(tmpl, out, "foo")
            self.assertEqual(cm.exception.code, 1)

    def test_schema_empty_object(self):
        mock_proc = MagicMock(returncode=0, stdout="{}", stderr="")
        with patch("subprocess.run", return_value=mock_proc):
            with self.assertRaises(SystemExit) as cm:
                itlib.cmd_cnt_total("ns", "b1", "6b31", allow_absent_control=True)
            self.assertEqual(cm.exception.code, 1)
            with self.assertRaises(SystemExit) as cm:
                itlib.cmd_cnt_total("ns", "b1", "6b31", allow_absent_control=False)
            self.assertEqual(cm.exception.code, 1)

    def test_schema_missing_field(self):
        mock_proc = MagicMock(returncode=0, stdout=json.dumps({"object_exists": False, "key_present": False}), stderr="")
        with patch("subprocess.run", return_value=mock_proc):
            with self.assertRaises(SystemExit) as cm:
                itlib.cmd_cnt_total("ns", "b1", "6b31")
            self.assertEqual(cm.exception.code, 1)

    def test_schema_wrong_type(self):
        for bad in [
            {"object_exists": "false", "key_present": False, "value_hex": ""},
            {"object_exists": True, "key_present": 0, "value_hex": ""},
            {"object_exists": True, "key_present": True, "value_hex": 123},
        ]:
            mock_proc = MagicMock(returncode=0, stdout=json.dumps(bad), stderr="")
            with patch("subprocess.run", return_value=mock_proc):
                with self.assertRaises(SystemExit) as cm:
                    itlib.cmd_cnt_total("ns", "b1", "6b31")
                self.assertEqual(cm.exception.code, 1)

    def test_schema_extra_field(self):
        bad = {"object_exists": False, "key_present": False, "value_hex": "", "x": 1}
        mock_proc = MagicMock(returncode=0, stdout=json.dumps(bad), stderr="")
        with patch("subprocess.run", return_value=mock_proc):
            with self.assertRaises(SystemExit) as cm:
                itlib.cmd_cnt_total("ns", "b1", "6b31")
            self.assertEqual(cm.exception.code, 1)

    def test_schema_inconsistent(self):
        for bad in [
            {"object_exists": False, "key_present": True, "value_hex": ""},
            {"object_exists": True, "key_present": False, "value_hex": "31"},
            {"object_exists": False, "key_present": False, "value_hex": "31"},
        ]:
            mock_proc = MagicMock(returncode=0, stdout=json.dumps(bad), stderr="")
            with patch("subprocess.run", return_value=mock_proc):
                with self.assertRaises(SystemExit) as cm:
                    itlib.cmd_cnt_total("ns", "b1", "6b31")
                self.assertEqual(cm.exception.code, 1)

    def test_schema_bad_hex(self):
        for bad_hex in ["3", "ZZ", "3A"]:
            bad = {"object_exists": True, "key_present": True, "value_hex": bad_hex}
            mock_proc = MagicMock(returncode=0, stdout=json.dumps(bad), stderr="")
            with patch("subprocess.run", return_value=mock_proc):
                with self.assertRaises(SystemExit) as cm:
                    itlib.cmd_cnt_total("ns", "b1", "6b31")
                self.assertEqual(cm.exception.code, 1)

    def test_schema_root_list(self):
        mock_proc = MagicMock(returncode=0, stdout="[]", stderr="")
        with patch("subprocess.run", return_value=mock_proc):
            with self.assertRaises(SystemExit) as cm:
                itlib.cmd_cnt_total("ns", "b1", "6b31")
            self.assertEqual(cm.exception.code, 1)

    def test_ls_schema(self):
        for bad in [{}, {"oids": "a"}, {"oids": [1]}, {"oids": ["a", "a"]}]:
            mock_proc = MagicMock(returncode=0, stdout=json.dumps(bad), stderr="")
            with patch("subprocess.run", return_value=mock_proc):
                with self.assertRaises(SystemExit) as cm:
                    itlib.cmd_bucket_oids("tiering-schedule", "ns", "b1")
                self.assertEqual(cm.exception.code, 1)

    def test_raw_baseline_absent(self):
        valid_absent = json.dumps({"object_exists": False, "key_present": False, "value_hex": ""})
        mock_proc = MagicMock(returncode=0, stdout=valid_absent, stderr="")
        with patch("subprocess.run", return_value=mock_proc), patch("sys.stdout"):
            ret = itlib.cmd_cnt_total("ns", "b1", "6b31", allow_absent_control=True)
            self.assertEqual(ret, 0)
        raw_dir = os.environ["ITLIB_RAW_DIR"]
        for i in range(1, 7):
            prefix = f"{i:02d}-it-omap-get"
            for ext in (".cmd", ".out", ".err", ".rc"):
                fpath = os.path.join(raw_dir, f"{prefix}{ext}")
                self.assertTrue(os.path.exists(fpath), f"missing {fpath}")
            with open(os.path.join(raw_dir, f"{prefix}.out")) as f:
                self.assertEqual(f.read(), valid_absent)

    def test_raw_control_error(self):
        mock_proc = MagicMock(returncode=1, stdout="", stderr="rados error")
        with patch("subprocess.run", return_value=mock_proc):
            with self.assertRaises(SystemExit) as cm:
                itlib.cmd_cnt_total("ns", "b1", "6b31")
            self.assertEqual(cm.exception.code, 1)
        rc_file = os.path.join(os.environ["ITLIB_RAW_DIR"], "01-it-omap-get.rc")
        self.assertTrue(os.path.exists(rc_file))
        with open(rc_file) as f:
            self.assertEqual(f.read().strip(), "1")

    def test_raw_counter_reads(self):
        ctrl_fields = {
            "bucket_name": "b1",
            "shard_version": "0",
            "num_shards": "1",
            "reshard_status": "ACTIVE",
            "target_num_shards": "1",
            "deleted_day": "",
        }
        ws = self.tmpdir.name
        orig_ws = os.environ.get("WS")
        os.environ["WS"] = ws
        try:
            with open(os.path.join(ws, "ingress-ids"), "w") as f:
                f.write("1\n2\n")

            def mock_run_call(argv, **kwargs):
                if "--oid" in argv:
                    oid_idx = argv.index("--oid") + 1
                    oid = argv[oid_idx]
                    key_idx = argv.index("--key-hex") + 1
                    key_hex = argv[key_idx]
                    key_name = bytes.fromhex(key_hex).decode("utf-8", errors="ignore")
                    if key_name in ctrl_fields:
                        val = ctrl_fields[key_name]
                        if val != "":
                            return MagicMock(returncode=0, stdout=json.dumps({"object_exists": True, "key_present": True, "value_hex": val.encode().hex()}), stderr="")
                        else:
                            return MagicMock(returncode=0, stdout=json.dumps({"object_exists": True, "key_present": False, "value_hex": ""}), stderr="")
                    if ".1." in oid:
                        return MagicMock(returncode=0, stdout=json.dumps({"object_exists": False, "key_present": False, "value_hex": ""}), stderr="")
                    if ".2." in oid:
                        return MagicMock(returncode=0, stdout=json.dumps({"object_exists": True, "key_present": True, "value_hex": b"10".hex()}), stderr="")
                return MagicMock(returncode=0, stdout=json.dumps({"object_exists": False, "key_present": False, "value_hex": ""}), stderr="")

            with patch("subprocess.run", side_effect=mock_run_call), patch("sys.stdout"):
                ret = itlib.cmd_cnt_total("ns", "b1", "6b31")
                self.assertEqual(ret, 0)
            raw_dir = os.environ["ITLIB_RAW_DIR"]
            for i in range(1, 9):
                self.assertTrue(os.path.exists(os.path.join(raw_dir, f"{i:02d}-it-omap-get.cmd")))
        finally:
            if orig_ws is not None:
                os.environ["WS"] = orig_ws
            else:
                os.environ.pop("WS", None)

    def test_raw_dir_required(self):
        saved = os.environ.pop("ITLIB_RAW_DIR", None)
        try:
            with self.assertRaises(SystemExit) as cm:
                itlib.run_recorded("test", ["echo"])
            self.assertEqual(cm.exception.code, 2)
        finally:
            if saved:
                os.environ["ITLIB_RAW_DIR"] = saved

    def test_raw_no_overwrite(self):
        raw_dir = os.environ["ITLIB_RAW_DIR"]
        itlib.RAW_SEQ = 0
        existing = os.path.join(raw_dir, "01-it-omap-get.cmd")
        with open(existing, "w") as f:
            f.write("echo\n")
        with self.assertRaises(SystemExit) as cm:
            itlib.run_recorded("it-omap-get", ["echo"])
        self.assertEqual(cm.exception.code, 2)

    def test_hold_unix_conns(self):
        import contextlib
        import signal
        import socket
        import subprocess
        import threading
        import time

        sock_path = os.path.join(self.tmpdir.name, "test_hold.sock")
        try:
            server = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        except PermissionError:
            self.skipTest("AF_UNIX sockets not permitted in this environment")
        server.bind(sock_path)
        server.listen(10)

        accepted_conns = []
        stop_server = threading.Event()

        def accept_loop():
            server.settimeout(0.2)
            while not stop_server.is_set():
                try:
                    conn, _ = server.accept()
                    accepted_conns.append(conn)
                except TimeoutError:
                    continue
                except OSError:
                    break

        t = threading.Thread(target=accept_loop)
        t.start()

        try:
            cmd = [sys.executable, itlib.__file__, "hold_unix_conns", sock_path, "3", "30"]
            proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
            assert proc.stdout is not None
            line = proc.stdout.readline()
            self.assertEqual(line.strip(), "held 3")

            # Wait briefly for server accept thread to finish accepting all 3
            for _ in range(50):
                if len(accepted_conns) == 3:
                    break
                time.sleep(0.02)
            self.assertEqual(len(accepted_conns), 3)

            for conn in accepted_conns:
                conn.setblocking(False)
                try:
                    data = conn.recv(1024)
                    self.assertEqual(len(data), 0)
                except OSError:
                    pass

            proc.send_signal(signal.SIGTERM)
            proc.wait(timeout=5)
            self.assertEqual(proc.returncode, 0)
            if proc.stdout:
                proc.stdout.close()
            if proc.stderr:
                proc.stderr.close()
        finally:
            stop_server.set()
            t.join(timeout=2)
            for conn in accepted_conns:
                with contextlib.suppress(OSError):
                    conn.close()
            server.close()

    def test_rados_rmomapkey_absent_ok(self):
        rados_script = os.path.join(self.tmpdir.name, "fake_rados.py")
        script_content = '''#!/usr/bin/env python3
import os
import sys

mode = os.environ.get("FAKE_RADOS_MODE", "1")
subcmd = None
for arg in ("rmomapkey", "stat", "listomapkeys"):
    if arg in sys.argv:
        subcmd = arg
        break

if mode == "1":
    if subcmd == "rmomapkey":
        sys.exit(0)
    sys.exit(1)
elif mode == "2":
    if subcmd == "rmomapkey":
        sys.stderr.write("error: (2) No such file or directory\\n")
        sys.exit(2)
    elif subcmd == "stat":
        sys.stderr.write("error stat-ing object: (2) No such file or directory\\n")
        sys.exit(2)
    sys.exit(1)
elif mode == "3":
    if subcmd == "rmomapkey":
        sys.stderr.write("error removing omap key\\n")
        sys.exit(1)
    elif subcmd == "stat":
        print("2026-10-10 12:00:00.000000 123456")
        sys.exit(0)
    elif subcmd == "listomapkeys":
        print("other_key_1\\nother_key_2")
        sys.exit(0)
    sys.exit(1)
elif mode == "4":
    if subcmd == "rmomapkey":
        sys.stderr.write("error: (13) Permission denied\\n")
        sys.exit(13)
    elif subcmd == "stat":
        print("2026-10-10 12:00:00.000000 123456")
        sys.exit(0)
    elif subcmd == "listomapkeys":
        print("other_key_1\\ntarget_key\\nother_key_2")
        sys.exit(0)
    sys.exit(1)
elif mode == "5":
    if subcmd == "rmomapkey":
        sys.stderr.write("error: (5) Input/output error\\n")
        sys.exit(5)
    elif subcmd == "stat":
        sys.stderr.write("error: (5) Input/output error\\n")
        sys.exit(5)
    sys.exit(1)
sys.exit(1)
'''
        with open(rados_script, "w") as f:
            f.write(script_content)
        os.chmod(rados_script, 0o700)

        # (1) rmomapkey rc 0 -> exit 0
        os.environ["FAKE_RADOS_MODE"] = "1"
        out = io.StringIO()
        with patch("sys.stdout", out):
            rc = itlib.cmd_rados_rmomapkey_absent_ok(rados_script, "conf", "pool", "ns", "oid", "target_key")
        self.assertEqual(rc, 0)
        self.assertEqual(out.getvalue().strip(), "removed")

        # (2) rmomapkey error, stat ENOENT -> exit 0
        os.environ["FAKE_RADOS_MODE"] = "2"
        out = io.StringIO()
        with patch("sys.stdout", out):
            rc = itlib.cmd_rados_rmomapkey_absent_ok(rados_script, "conf", "pool", "ns", "oid", "target_key")
        self.assertEqual(rc, 0)
        self.assertEqual(out.getvalue().strip(), "absent object")

        # (2-bis) Calling twice consecutively on absent state also exit 0
        out = io.StringIO()
        with patch("sys.stdout", out):
            rc = itlib.cmd_rados_rmomapkey_absent_ok(rados_script, "conf", "pool", "ns", "oid", "target_key")
        self.assertEqual(rc, 0)
        self.assertEqual(out.getvalue().strip(), "absent object")

        # (3) rmomapkey error, stat OK, listomapkeys without key -> exit 0
        os.environ["FAKE_RADOS_MODE"] = "3"
        out = io.StringIO()
        with patch("sys.stdout", out):
            rc = itlib.cmd_rados_rmomapkey_absent_ok(rados_script, "conf", "pool", "ns", "oid", "target_key")
        self.assertEqual(rc, 0)
        self.assertEqual(out.getvalue().strip(), "absent key")

        # (3-bis) Calling twice consecutively on absent key state also exit 0
        out = io.StringIO()
        with patch("sys.stdout", out):
            rc = itlib.cmd_rados_rmomapkey_absent_ok(rados_script, "conf", "pool", "ns", "oid", "target_key")
        self.assertEqual(rc, 0)
        self.assertEqual(out.getvalue().strip(), "absent key")

        # (4) rmomapkey error EACCES, stat OK, key present -> exit != 0 (13)
        os.environ["FAKE_RADOS_MODE"] = "4"
        err = io.StringIO()
        with patch("sys.stderr", err):
            rc = itlib.cmd_rados_rmomapkey_absent_ok(rados_script, "conf", "pool", "ns", "oid", "target_key")
        self.assertEqual(rc, 13)
        self.assertIn("Permission denied", err.getvalue())

        # (5) rmomapkey error, stat error other than ENOENT -> exit != 0 (5)
        os.environ["FAKE_RADOS_MODE"] = "5"
        err = io.StringIO()
        with patch("sys.stderr", err):
            rc = itlib.cmd_rados_rmomapkey_absent_ok(rados_script, "conf", "pool", "ns", "oid", "target_key")
        self.assertEqual(rc, 5)
        self.assertIn("Input/output error", err.getvalue())


if __name__ == "__main__":
    unittest.main()
