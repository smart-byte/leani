#!/usr/bin/env python3
"""Rehearse a frozen release with disposable owners, signers and mirror copies."""
from __future__ import annotations

import json
import os
from pathlib import Path
import secrets
import shutil
import sys
import tempfile
import time
import unittest
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent))
import control
import rotate

BIN = os.environ["LEANI_TEST_BIN"]
DIGEST = os.environ["LEANI_TEST_DIGEST"]
FIXTURE = os.getenv("LEANI_TEST_RELEASE")


def fixture():
    if FIXTURE:
        return control.decode(control.read(Path(FIXTURE)))
    # BLAKE3 of {}. Rotation authenticates manifest bytes, not their schema.
    digest = "6e46dd10defc9b56c29a6ec56b508c21f54c08192194e4df25bf36f0c9c3c279"

    def part(prefix):
        return dict(name=f"{prefix}-{digest}.json", bytes=2, digest="0x" + digest)

    return dict(format="leani.archive.release.v1", chain_id=1,
                genesis_hash="0xd4e56740f876aef8c010b86a40d5f56745a118d0906a34e69aec8c0db1cb8fa3",
                sequence=1, head=dict(block=8191, hash="0x" + "7" * 64),
                corpus=part("manifest"), packs=part("packs/packs"), logs=part("logs/manifest"),
                locator=part("locator/manifest"), periods=part("periods/periods"))



def encode(value):
    return json.dumps(value, sort_keys=True).encode()


class Rotation(unittest.TestCase):
    def sign(self, raw, *roles):
        with tempfile.TemporaryDirectory(dir=self.work) as temp:
            path = Path(temp, "message")
            path.write_bytes(raw)
            for role in roles:
                control.run([BIN, "archive", "sign", "--key-file", self.keys[role], path])
            return control.load_pair(path)

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.work = Path(tmp.name)
        self.keys, self.addr = {}, {}
        for role in ("owner1", "owner2", "old", "new", "other"):
            key = self.work / role
            with key.open("x") as f:
                os.fchmod(f.fileno(), 0o600)
                f.write(secrets.token_hex(32))
            self.keys[role] = key
            self.addr[role] = self.sign(b"test role", role)[1].split()[0].decode()
        doc = fixture()
        self.network = next(k for k, v in control.NETWORKS.items() if v == doc["chain_id"])
        self.raw = encode(dict(doc, sequence=doc["sequence"] + 100, created=int(time.time())))
        self.pair = self.sign(self.raw, "old")
        if FIXTURE:
            control.verify(BIN, *self.pair, [self.addr["old"]], 1, self.network)
        self.snapshot, self.origin, self.mirror = [self.work / n for n in ("writer", "origin", "mirror")]
        self.snapshot.mkdir()
        for kind in ("corpus", "packs", "logs", "periods", "locator", "open"):
            if part := doc.get(kind):
                dst = self.snapshot / part["name"]
                dst.parent.mkdir(exist_ok=True)
                data = rotate.content(Path(FIXTURE).parent, part) if FIXTURE else b"{}"
                dst.write_bytes(data)
        for folder in (self.origin, self.mirror):
            shutil.copytree(self.snapshot, folder)
        self.install_pair(self.pair)
        self.guard = control.Control(BIN, self.work, self.work / "state", self.network)
        self.guard.state.mkdir()
        roots = dict(format=control.ROOT_FORMAT, network=self.network, minimum_serial=2, threshold=2,
                     authority=f"https://ops.example.org/ethereum-{self.network}/policy.bundle",
                     mirror=f"https://mirror.example.org/ethereum-{self.network}/",
                     signers=[self.addr["owner1"], self.addr["owner2"]])
        (self.work / "roots.json").write_bytes(encode(roots))
        now = int(time.time())
        self.policy = dict(format=control.POLICY_FORMAT, network=self.network, serial=2,
                           valid_from=now - 10, expires=now + 3600, status="active", recovery=False,
                           signers=[self.addr["new"], self.addr["old"]], threshold=1,
                           checkpoint=control.checkpoint(self.raw), writer="0" * 64)
        self.authorize(self.policy)

    def authorize(self, policy):
        signed = self.sign(encode(policy), "owner1", "owner2")
        (self.work / "policy.bundle").write_bytes(control.envelope(*signed))

    def install_pair(self, pair):
        for folder in (self.snapshot, self.origin, self.mirror):
            (folder / "release.json").write_bytes(pair[0])
            (folder / "release.json.sig").write_bytes(pair[1])
        (self.snapshot / ".uploaded-release.json").write_bytes(pair[0])

    def prepare(self):
        return rotate.prepare(self.guard, DIGEST, self.snapshot, self.origin, self.mirror,
                              self.keys["new"])

    def rejected_before_key_use(self):
        with mock.patch.object(control, "run", wraps=control.run) as called:
            with self.assertRaises(control.Refused):
                self.prepare()
            self.assertFalse(any("sign" in call.args[0] for call in called.call_args_list))

    def test_only_the_approved_bytes_receive_a_second_signature(self):
        raw, sig, _ = self.prepare()
        self.assertEqual(self.raw, raw)
        control.verify(BIN, raw, sig, self.policy["signers"], 2, self.network)
        self.assertEqual(self.pair, control.load_pair(self.snapshot / "release.json"))

    def test_even_a_valid_old_signature_cannot_choose_another_release(self):
        doc = control.decode(self.raw)
        for delta in (-1, 0, 1):
            changed = dict(doc, sequence=doc["sequence"] + delta, created=doc["created"] - 1)
            self.install_pair(self.sign(encode(changed), "old"))
            self.rejected_before_key_use()

    def test_origin_mirror_receipt_and_pending_switch(self):
        for file in (self.origin / "release.json", self.mirror / "release.json.sig",
                     self.snapshot / ".uploaded-release.json"):
            original = file.read_bytes()
            file.write_bytes(original + b" ")
            self.rejected_before_key_use()
            file.write_bytes(original)
        (self.snapshot / ".publishing-release.json").write_bytes(b"{}")
        self.rejected_before_key_use()

    def test_manifest_corruption_even_if_all_three_copies_agree(self):
        document = control.decode(self.raw)
        for kind in ("corpus", "packs", "periods", "logs", "locator", "open"):
            if not (part := document.get(kind)):
                continue
            with self.subTest(kind=kind):
                original = (self.mirror / part["name"]).read_bytes()
                changed = bytes([original[0] ^ 1]) + original[1:]
                for folder in (self.mirror, self.origin, self.snapshot):
                    (folder / part["name"]).write_bytes(changed)
                    self.rejected_before_key_use()
                for folder in (self.mirror, self.origin, self.snapshot):
                    (folder / part["name"]).write_bytes(original)

    def test_untrusted_signature_or_an_explicit_pause(self):
        self.install_pair(self.sign(self.raw, "other"))
        self.rejected_before_key_use()
        self.install_pair(self.pair)
        self.authorize(dict(self.policy, serial=3, status="paused", signers=[], threshold=0, writer=None))
        self.rejected_before_key_use()

    def test_paused_or_expired_authorization_cannot_be_rolled_back(self):
        for serial, changes in (
            (3, dict(status="paused", signers=[], threshold=0, writer=None)),
            (4, dict(valid_from=1, expires=2)),
        ):
            self.authorize(dict(self.policy, serial=serial, **changes))
            self.rejected_before_key_use()
            self.authorize(self.policy)
            self.rejected_before_key_use()
            self.authorize(dict(self.policy, serial=serial))
            self.rejected_before_key_use()

    def test_a_single_operator_cannot_grant_or_withdraw(self):
        for status in ("active", "paused"):
            changed = dict(self.policy, serial=3, status=status)
            if status == "paused":
                changed.update(signers=[], threshold=0, writer=None)
            raw, signature = self.sign(encode(changed), "owner1")
            (self.work / "policy.bundle").write_bytes(control.envelope(raw, signature * 2))
            self.rejected_before_key_use()
        self.assertFalse((self.guard.state / "policy-seen.json").exists())

    def test_online_and_offline_roles_must_differ(self):
        for role in ("owner1", "old"):
            self.authorize(dict(self.policy, signers=[self.addr[role], self.addr["old"]]))
            self.rejected_before_key_use()

    def test_an_approved_release_still_needs_the_expected_genesis(self):
        doc = dict(control.decode(self.raw), genesis_hash="0x" + "0" * 64)
        raw = encode(doc)
        self.install_pair(self.sign(raw, "old"))
        self.authorize(dict(self.policy, checkpoint=control.checkpoint(raw)))
        self.rejected_before_key_use()

    def test_no_signing_with_a_future_policy_or_a_recovery_grant(self):
        start = int(time.time()) + 600
        self.authorize(dict(self.policy, valid_from=start, expires=start + 3600))
        self.rejected_before_key_use()
        self.authorize(dict(self.policy, recovery=True, signers=[self.addr["new"]]))
        self.rejected_before_key_use()

    def test_an_adjacent_manifest_cannot_point_to_the_writer(self):
        if logs := control.decode(self.raw).get("logs"):
            directory = (self.mirror / logs["name"]).parent
            directory.rename(self.work / "original")
            directory.symlink_to(self.snapshot / "logs")
            self.rejected_before_key_use()

    def test_a_higher_local_floor_blocks_a_valid_but_stale_grant(self):
        later = control.decode(self.raw)
        later["sequence"] += 1
        self.guard.authenticate(self.sign(encode(later), "old"), self.guard.policy())
        self.rejected_before_key_use()

    def test_packing_a_grant_cannot_overwrite_existing_files(self):
        source = self.work / "proposal.json"
        source.write_bytes(encode(self.policy))
        control.run([BIN, "archive", "sign", "--key-file", self.keys["owner1"], source])
        target = self.work / "policy.bundle"
        previous = target.read_bytes()
        with self.assertRaises(control.Refused):
            control.run([sys.executable, "-IB", control.__file__, source, target])
        self.assertEqual(target.read_bytes(), previous)
        fresh = self.work / "draft.bundle"
        control.run([sys.executable, "-IB", control.__file__, source, fresh])
        self.assertEqual(control.unwrap(fresh.read_bytes()), control.load_pair(source))

    def test_key_must_match_the_authorized_replacement(self):
        self.keys["new"] = self.keys["other"]
        with self.assertRaises(control.Refused):
            self.prepare()

    def test_checking_the_key_does_not_reopen_the_input_for_signing(self):
        def changed(key, policy):
            (self.snapshot / "release.json").write_bytes(b"changed")

        with mock.patch.object(self.guard, "check_key", side_effect=changed):
            raw, sig, _ = self.prepare()
        self.assertEqual(raw, self.raw)
        control.verify(BIN, raw, sig, self.policy["signers"], 2, self.network)

    def test_a_withdrawal_during_preparation_stops_the_signature(self):
        def pause(key, policy):
            (self.work / "policy.bundle").write_bytes(signed_stop)

        stop = dict(self.policy, serial=3, status="paused", signers=[], threshold=0, writer=None)
        signed_stop = control.envelope(*self.sign(encode(stop), "owner1", "owner2"))
        with mock.patch.object(self.guard, "check_key", side_effect=pause):
            self.rejected_before_key_use()

    def test_a_pause_during_manifest_checks_stops_even_the_key_challenge(self):
        stop = dict(self.policy, serial=3, status="paused", signers=[], threshold=0, writer=None)
        signed_stop = control.envelope(*self.sign(encode(stop), "owner1", "owner2"))

        def pause(*args):
            (self.work / "policy.bundle").write_bytes(signed_stop)

        with mock.patch.object(rotate, "check_manifests", side_effect=pause):
            self.rejected_before_key_use()

    def test_a_pause_during_final_verification_withholds_the_output(self):
        authenticate = self.guard.authenticate

        def verify(pair, policy, remember=True):
            authenticate(pair, policy, remember)
            if remember:
                self.authorize(dict(self.policy, serial=3, status="paused",
                                    signers=[], threshold=0, writer=None))

        with mock.patch.object(self.guard, "authenticate", side_effect=verify):
            with self.assertRaises(control.Refused):
                self.prepare()

    def test_cli_writes_a_separate_pair_and_refuses_to_replace_it(self):
        output = self.work / "approved"
        args = [sys.executable, "-IB", rotate.__file__, self.network, self.work, self.guard.state,
                self.snapshot, self.origin, self.mirror, output, "--binary", BIN,
                "--digest-tool", DIGEST, "--key-file", self.keys["new"]]
        with control.locked(self.guard.state):
            with self.assertRaises(control.Refused):
                control.run(args)
        self.assertFalse(output.exists())
        control.run(args)
        raw, sig = control.load_pair(output / "release.json")
        self.assertEqual(raw, self.raw)
        control.verify(BIN, raw, sig, self.policy["signers"], 2, self.network)
        alone = control.load_pair(output / "replacement" / "release.json")
        self.assertEqual(alone[0], raw)
        control.verify(BIN, *alone, [self.addr["new"]], 1, self.network)
        with self.assertRaises(control.Refused):
            control.verify(BIN, *alone, [self.addr["old"]], 1, self.network)
        with self.assertRaises(control.Refused):
            control.run(args)
        self.assertEqual((raw, sig), control.load_pair(output / "release.json"))


if __name__ == "__main__":
    unittest.main()
