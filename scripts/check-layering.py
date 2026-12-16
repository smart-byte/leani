#!/usr/bin/env python3
"""Check that the archive's reading crates stay free of the indexer.

A node that only reads an archive needs the format, the reader and their
shared types. This fails when one of those crates gains a dependency on the
indexer's runtime, stores, processors or dataset sources, or on a library
only those use, so the boundary holds by a check instead of by review.

Run it after changing a crate's dependencies. `--self-test` exercises the
matching without calling cargo.
"""

from pathlib import Path
import subprocess
import sys

ROOT = Path(__file__).resolve().parent.parent

# Workspace crates the reading side must not link. A trailing `*` matches a
# prefix.
INDEXER = [
    "leani",
    "leani-api",
    "leani-runtime",
    "leani-processor-*",
    "leani-store-*",
    "leani-source-archive",
    "leani-source-erae",
    "leani-source-xatu",
    "leani-source-aws",
    "leani-source-p2p",
    "leani-source-rpc",
    "leani-state-replay",
    "leani-testkit",
]
# Libraries only the indexer and the publisher use.
HEAVY = ["sqlx*", "parquet", "arrow*", "object_store", "wasmi*", "revm*", "reth-*", "libp2p*", "discv5"]

RULES = {
    # The format: files, indexes and the logs corpus.
    "leani-retro-bal": INDEXER + HEAVY + ["leani-archive", "reqwest"],
    # The reader, locally or over the network.
    "leani-archive": INDEXER + HEAVY,
    # Replay shares types with the archive, not code with the indexer.
    "leani-state-replay": [name for name in INDEXER if name != "leani-state-replay"]
    + ["leani-archive", "sqlx*", "parquet", "arrow*", "object_store", "wasmi*", "libp2p*", "discv5"],
}


def denied(names, patterns):
    """The names a pattern of `patterns` matches, in order."""
    def matches(name, pattern):
        return name.startswith(pattern[:-1]) if pattern.endswith("*") else name == pattern
    return sorted(name for name in set(names) if any(matches(name, pattern) for pattern in patterns))


def closure(package):
    """The names of every crate `package` links outside tests and builds."""
    tree = subprocess.run(
        ["cargo", "tree", "--locked", "-p", package, "-e", "normal", "--prefix", "none"],
        cwd=ROOT, capture_output=True, text=True, check=True,
    ).stdout
    names = {line.split()[0] for line in tree.splitlines() if line.strip()}
    return names - {package}


def self_test():
    names = ["leani-primitives", "leani-processor-api", "leani-store-sqlite", "sqlx-core", "reqwest", "leaning"]
    assert denied(names, INDEXER + HEAVY) == ["leani-processor-api", "leani-store-sqlite", "sqlx-core"]
    assert denied(["leani-archive"], ["leani"]) == []
    assert denied(["reth-era", "revm"], HEAVY) == ["reth-era", "revm"]
    for package, patterns in RULES.items():
        assert package not in denied([package], patterns), package
    print("layering self-test passed")


def main():
    if sys.argv[1:] == ["--self-test"]:
        return self_test()
    if sys.argv[1:]:
        sys.exit("usage: check-layering.py [--self-test]")
    failures = []
    for package, patterns in RULES.items():
        found = denied(closure(package), patterns)
        if found:
            failures.append(f"{package} links {', '.join(found)}")
    if failures:
        sys.exit("layering broken:\n  " + "\n  ".join(failures))
    print(f"layering holds for {', '.join(RULES)}")


if __name__ == "__main__":
    main()
