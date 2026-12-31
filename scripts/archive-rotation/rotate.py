#!/usr/bin/env python3
"""Co-sign one independently approved, frozen release offline. No upload or recovery."""
from __future__ import annotations

import argparse
import os
from pathlib import Path
import subprocess
import sys
import tempfile

sys.path.insert(0, str(Path(__file__).resolve().parent))
import control
from control import Refused, load_pair, read, require


def content(folder, part):
    path = folder / part["name"]
    # The network-specific signature check has already validated each part name.
    require(path.parent.resolve() == folder.resolve() / Path(part["name"]).parent,
            "redirected manifest directory")
    length = control.number(part["bytes"], 1)
    require(length <= 64 << 20, "oversized manifest")
    raw = read(path, length)
    require(len(raw) == length, "truncated manifest")
    return raw


def check_manifests(document, snapshot, origin, mirror, digest_tool):
    for kind in ("corpus", "packs", "periods", "logs", "locator", "open"):
        part = document.get(kind)
        if part is None:
            continue
        expected = content(snapshot, part)
        result = subprocess.check_output([digest_tool], input=expected,
                                         stderr=subprocess.DEVNULL, timeout=20)
        require(b"0x" + result.strip() == part["digest"].encode("ascii"),
                "manifest digest differs from release")
        for folder in (origin, mirror):
            require(content(folder, part) == expected, "different manifest copies")


def prepare(guard, digest_tool, snapshot, origin, mirror, key):
    require(len({p.resolve() for p in (snapshot, origin, mirror)}) == 3,
            "supply three separate metadata snapshots")
    policy = guard.policy()
    require(not policy["recovery"] and len(policy["signers"]) == 2
            and policy["threshold"] == 1, "expected a local planned rotation grant")
    new, old = policy["signers"]
    require(not os.path.lexists(snapshot / ".publishing-release.json"), "pending release switch")
    pair = load_pair(snapshot / "release.json")
    raw, sig = pair
    require(control.checkpoint(raw) == policy["checkpoint"], "not the exact approved checkpoint")
    require(raw == read(snapshot / ".uploaded-release.json"), "different publication receipt")
    for folder in (origin, mirror):
        require(load_pair(folder / "release.json") == pair, "different served release or signature")
    require(len(sig.strip().splitlines()) == 1, "expected the current signature alone")
    guard.authenticate(pair, dict(policy, signers=[old]), remember=False)
    check_manifests(control.decode(raw), snapshot, origin, mirror, digest_tool)
    require(guard.policy() == policy, "authorization changed")
    guard.check_key(key, policy)
    # Never reopen the original file for signing, even on an offline host.
    with tempfile.TemporaryDirectory() as temp:
        release = Path(temp, "release.json")
        release.write_bytes(raw)
        require(guard.policy() == policy, "authorization changed")
        control.run([guard.binary, "archive", "sign", "--key-file", key, release])
        payload, replacement = load_pair(release)
    require(payload == raw, "release changed during signing")
    control.verify(guard.binary, raw, replacement, [new], 1, guard.network)
    overlap = sig.strip() + b"\n" + replacement
    guard.authenticate((raw, overlap), dict(policy, signers=[old, new], threshold=2))
    require(guard.policy() == policy, "authorization changed")
    return raw, overlap, replacement


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("network", choices=control.NETWORKS)
    for name in ("config", "state", "snapshot", "origin", "mirror", "output"):
        parser.add_argument(name, type=Path)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--digest-tool", type=Path, required=True)
    parser.add_argument("--key-file", type=Path, required=True)
    args = parser.parse_args()
    require(not os.path.lexists(args.output), "use a fresh output directory")
    guard = control.Control(args.binary.resolve(strict=True), args.config, args.state, args.network)
    with control.locked(guard.state):
        raw, overlap, replacement = prepare(guard, args.digest_tool.resolve(strict=True),
                                            args.snapshot, args.origin, args.mirror, args.key_file)
        for folder, sig in ((args.output, overlap), (args.output / "replacement", replacement)):
            folder.mkdir(mode=0o700)
            control.write_synced(folder / "release.json", raw)
            control.write_synced(folder / "release.json.sig", sig)
    print(f"Verified both signatures for {args.network} sha256={control.digest(raw)}")


if __name__ == "__main__":
    try:
        main()
    except Refused as error:
        sys.exit(f"Rotation refused ({error})")
    except (OSError, KeyError, TypeError, ValueError, subprocess.SubprocessError) as error:
        sys.exit(f"Cannot prepare rotation ({type(error).__name__})")
