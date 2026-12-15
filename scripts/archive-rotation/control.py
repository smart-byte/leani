#!/usr/bin/env python3
"""Verify offline operator instructions and archive releases with Leani."""
from __future__ import annotations

import argparse
import base64
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import stat
import subprocess
import sys
import tempfile
import time
from contextlib import contextmanager

LIMIT = 65536
SIG_LIMIT = 4096
NETWORKS = {"mainnet": 1, "sepolia": 11155111}
BUNDLE_LIMIT = 2 * LIMIT
MAX_POLICY_AGE = 7 * 86400
ROOT_FORMAT = "leani/operator-roots/1"
POLICY_FORMAT = "leani/publisher-policy/1"


class Refused(Exception):
    """Report a fixed diagnostic without copying inputs or subprocess output."""


def require(condition, reason):
    if not condition:
        raise Refused(reason)


def read(path, limit=LIMIT):
    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), "rb") as file:
        require(stat.S_ISREG(os.fstat(file.fileno()).st_mode), "expected a regular file")
        data = file.read(limit + 1)
    require(0 < len(data) <= limit, "empty or oversized file")
    return data


def write_synced(path, data):
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as file:
        name = Path(file.name)
        try:
            file.write(data)
            file.flush()
            os.fsync(file.fileno())
            os.replace(name, path)
            directory = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
            try:
                os.fsync(directory)
            finally:
                os.close(directory)
        finally:
            name.unlink(missing_ok=True)


def decode(raw):
    def unique(pairs):
        values = {}
        for key, value in pairs:
            require(key not in values, "duplicate JSON key")
            values[key] = value
        return values
    try:
        value = json.loads(raw.decode("utf-8"), object_pairs_hook=unique)
    except (ValueError, RecursionError):
        raise Refused("invalid JSON") from None
    require(type(value) is dict, "expected a JSON object")
    return value


def fields(obj, names):
    require(type(obj) is dict and set(obj) == set(names.split()), "unexpected or missing fields")


def number(value, lower=0):
    require(type(value) is int and lower <= value < 2**64, "invalid integer")
    return value


def addresses(values):
    require(type(values) is list and 1 <= len(values) <= 16, "invalid signer count")
    result = []
    for value in values:
        require(type(value) is str and re.fullmatch(r"0x[0-9a-fA-F]{40}", value), "invalid address")
        require(int(value, 16) and value.lower() not in result, "zero or duplicate signer")
        result.append(value.lower())
    return result


def digest(data):
    return hashlib.sha256(data).hexdigest()


def checkpoint(release):
    value = decode(release)
    head = value.get("head")
    fields(head, "block hash")
    point = dict(sequence=value["sequence"], block=head["block"], hash=head["hash"], sha256=digest(release))
    validate_point(point)
    return point


def validate_point(point):
    fields(point, "sequence block hash sha256")
    number(point["sequence"], 1)
    require((number(point["block"]) + 1) % 8192 == 0, "incomplete era")
    require(re.fullmatch(r"0x[0-9a-f]{64}", point["hash"]), "invalid head hash")
    require(re.fullmatch(r"[0-9a-f]{64}", point["sha256"]), "invalid checkpoint digest")


def advance(previous, candidate):
    validate_point(previous)
    validate_point(candidate)
    require(candidate["sequence"] > previous["sequence"] or previous == candidate,
            "release sequence regressed or was reused")
    require(candidate["block"] > previous["block"] or
            (candidate["block"] == previous["block"] and candidate["hash"] == previous["hash"]),
            "head regressed or changed hash")


def run(argv):
    result = subprocess.run(argv, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                            stderr=subprocess.DEVNULL, timeout=20, check=False)
    require(result.returncode == 0, "signature or command check failed")


def verify(binary, raw, sig, signers, threshold, network=None):
    require(0 < len(raw) <= LIMIT and 0 < len(sig) <= SIG_LIMIT, "invalid metadata size")
    require(1 <= number(threshold) <= len(signers), "invalid signer threshold")
    with tempfile.TemporaryDirectory() as temp:
        file = Path(temp, "message")
        file.write_bytes(raw)
        file.with_suffix(".sig").write_bytes(sig)
        args = [binary, "archive", "verify-signatures", "--threshold", str(threshold)]
        if network:
            args.extend(["--network", network])
        for signer in signers:
            args.extend(["--signer", signer])
        run([*args, file])


def load_pair(path):
    return read(path), read(path.with_name(path.name + ".sig"), SIG_LIMIT)


def envelope(raw, signatures):
    require(0 < len(raw) <= LIMIT and 0 < len(signatures) <= SIG_LIMIT, "invalid signed size")
    return json.dumps({"payload": base64.b64encode(raw).decode("ascii"),
                       "signatures": base64.b64encode(signatures).decode("ascii")},
                      separators=(",", ":"), sort_keys=True).encode("ascii") + b"\n"


def unwrap(bundle):
    fields(value := decode(bundle), "payload signatures")
    require(all(type(item) is str for item in value.values()), "invalid policy envelope")
    try:
        return (base64.b64decode(value["payload"], validate=True),
                base64.b64decode(value["signatures"], validate=True))
    except ValueError:
        raise Refused("invalid policy encoding") from None


@contextmanager
def locked(directory):
    directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    with (directory / "control.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        yield


class Control:
    """Hold the state lock throughout the authorization and signing operation."""

    def __init__(self, binary, config, state, network):
        require(network in NETWORKS, "unsupported network")
        self.network = network
        self.binary = binary
        self.config = Path(config)
        self.state = Path(state)

    def _verify_grant(self, bundle, roots, owners, minimum):
        raw, sig = unwrap(bundle)
        verify(self.binary, raw, sig, owners, roots["threshold"])
        request = decode(raw)
        fields(request, "format network serial valid_from expires status signers threshold checkpoint writer recovery")
        require(request["format"] == POLICY_FORMAT and request["network"] == self.network,
                "wrong policy type or network")
        number(request["serial"], minimum)
        start = number(request["valid_from"])
        expiry = number(request["expires"], start + 1)
        require(expiry - start <= MAX_POLICY_AGE, "invalid policy validity period")
        require(request["status"] in ("paused", "active"), "unknown publisher state")
        point = request["checkpoint"]
        validate_point(point)
        require(type(request["recovery"]) is bool, "invalid recovery mode")
        if request["status"] == "active":
            require(type(request["writer"]) is str and
                    re.fullmatch(r"[a-f0-9]{64}", request["writer"]), "invalid writer binding")
            online = addresses(request["signers"])
            require(not set(owners).intersection(online), "offline and online keys must differ")
            require(number(request["threshold"], 1) <= len(online), "impossible online threshold")
            require(not request["recovery"] or len(online) == 1, "recovery requires a single replacement")
            request["signers"] = online
        else:
            require(request["signers"] == [] and number(request["threshold"]) == 0
                    and request["writer"] is None and not request["recovery"],
                    "paused policy must withdraw every signer")

        return dict(request, _digest=digest(raw))

    def policy(self):
        metadata = read(self.config / "roots.json")
        roots_digest = digest(metadata)
        roots = decode(metadata)
        fields(roots, "format network signers threshold minimum_serial authority mirror")
        require(roots["format"] == ROOT_FORMAT and roots["network"] == self.network,
                "wrong root configuration")
        owners = addresses(roots["signers"])
        minimum = number(roots["minimum_serial"], 1)
        url, mirror = roots["authority"], roots["mirror"]
        prefix = r"https://[a-z0-9][a-z0-9.-]*/(?:[a-zA-Z0-9_-]+/)*ethereum-" + self.network + "/"
        require(type(url) is str and re.fullmatch(prefix + r"policy\.bundle", url),
                "invalid operator policy URL")
        require(type(mirror) is str and re.fullmatch(prefix, mirror), "invalid reader mirror")
        require(".r2.cloudflarestorage.com/" not in url and
                url.split("/")[2] != mirror.split("/")[2], "use a separate operator authority")
        bundle = read(self.config / "policy.bundle", BUNDLE_LIMIT)
        request = self._verify_grant(bundle, roots, owners, minimum)
        record = {"network": self.network, "serial": request["serial"], "sha256": request["_digest"]}
        path = self.state / "policy-seen.json"
        prior = decode(read(path)) if os.path.lexists(path) else None
        if prior is not None:
            fields(prior, "network serial sha256")
            require(prior["network"] == self.network, "policy store on wrong network")
            require(record["serial"] > number(prior["serial"], 1) or prior == record,
                    "older or conflicting policy")
        now = int(time.time())
        if request["status"] == "active":
            require(request["valid_from"] <= now, "policy not yet valid")
        # A signed pause or expired higher serial must survive a restart.
        if prior != record:
            write_synced(path, json.dumps(record).encode())
        require(request["status"] == "active", "publication suspended")
        require(now < request["expires"], "policy expired")
        return dict(request, _roots=roots_digest)

    def authenticate(self, pair, policy, remember=True):
        now = int(time.time())
        require(policy["valid_from"] <= now < policy["expires"], "policy outside validity window")
        release, sig = pair
        verify(self.binary, release, sig, policy["signers"], policy["threshold"], self.network)
        data = decode(release)
        require(number(data["chain_id"]) == NETWORKS[self.network], "release on wrong chain")
        require(number(data["created"]) <= now + 300, "future release timestamp")
        point = checkpoint(release)
        advance(policy["checkpoint"], point)
        path = self.state / "release-seen.json"
        if os.path.lexists(path):
            advance(decode(read(path)), point)
        if remember:
            write_synced(path, json.dumps(point).encode())

    def check_key(self, keyfile, policy):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp, "challenge")
            raw = b"leani publisher readiness check v1\n" + os.urandom(32)
            path.write_bytes(raw)
            run([self.binary, "archive", "sign", "--key-file", keyfile, path])
            verify(self.binary, raw, read(path.with_suffix(".sig"), SIG_LIMIT), policy["signers"][:1], 1)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Pack one signed offline policy into a new file.")
    parser.add_argument("policy", type=Path)
    parser.add_argument("bundle", type=Path)
    args = parser.parse_args()
    try:
        bundle = envelope(*load_pair(args.policy))
        with args.bundle.open("xb") as file:
            file.write(bundle)
    except (Refused, OSError) as error:
        sys.exit(f"Cannot pack policy ({type(error).__name__})")
