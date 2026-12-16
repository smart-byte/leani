#!/usr/bin/env python3
"""Check that a leani node answers wallet calls the way a reference RPC does.

Both endpoints are queried at sampled blocks up to a head that is 64 blocks behind
the lower of their two heads. Compared per call: balances, nonces, code, storage,
block headers, transactions, receipts, ERC-20 name() calls and logs over the last
1000 blocks. Latency is recorded per method on both sides.

Exit status: 0 every call matched (an error on both sides counts as a match and is listed as both-err), 1 some mismatched, 2 the endpoints are on
different chains or one cannot report its chain id or head.

Example:
    scripts/wallet-parity.py --node http://127.0.0.1:8545 \\
        --reference https://ethereum-sepolia-rpc.publicnode.com \\
        --address 0x7b79995e5f793A07Bc00c21412e50Ecae098E7f9 --blocks 4 --json report.json
"""

import argparse
import http.client
import json
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

QUANTITY_FIELDS = {"balance", "nonce", "gasUsed", "cumulativeGasUsed", "timestamp", "number", "blockNumber", "value", "status",
                   "effectiveGasPrice", "blobGasPrice"}
BLOCK_FIELDS = ["hash", "parentHash", "stateRoot", "receiptsRoot", "transactionsRoot", "timestamp", "gasUsed", "number"]
TX_FIELDS = ["hash", "blockHash", "blockNumber", "from", "to", "nonce", "value", "input"]
RECEIPT_FIELDS = ["status", "gasUsed", "cumulativeGasUsed", "effectiveGasPrice", "blobGasPrice", "logs"]
ERC20_NAME_CALL = "0x06fdde03"
CONFIRMATIONS = 64
LOG_RANGE = 1000
TX_SAMPLES = 3


def redact(url):
    """The endpoint's scheme, host and port: a path, query or userinfo may hold an API key."""
    try:
        parts = urllib.parse.urlsplit(url)
        host = parts.hostname or "?"
        port = f":{parts.port}" if parts.port else ""
    except ValueError:
        return "<endpoint>"
    if ":" in host:
        host = f"[{host}]"
    rest = "/…" if parts.path not in ("", "/") or parts.query else ""
    return f"{parts.scheme}://{host}{port}{rest}"


class Unusable(Exception):
    pass


class Endpoint:
    def __init__(self, url, timeout):
        self.url, self.timeout, self.next_id = url, timeout, 1

    def call(self, method, params):
        """Return (result, error message or None, latency in ms)."""
        body = json.dumps({"jsonrpc": "2.0", "id": self.next_id, "method": method, "params": params}).encode()
        self.next_id += 1
        request = urllib.request.Request(self.url, data=body, headers={"Content-Type": "application/json", "User-Agent": "leani-wallet-parity"})
        started = time.perf_counter()
        try:
            with urllib.request.urlopen(request, timeout=self.timeout) as response:
                reply = json.loads(response.read())
        except urllib.error.HTTPError as error:
            reply = {"error": f"HTTP {error.code}: {error.read()[:200].decode(errors='replace')}"}
        except (OSError, ValueError, http.client.HTTPException) as error:
            reply = {"error": str(error) or type(error).__name__}
        elapsed = (time.perf_counter() - started) * 1000
        error = reply.get("error") if isinstance(reply, dict) else "non-object reply"
        if error is not None:
            return None, str(error.get("message", error) if isinstance(error, dict) else error), elapsed
        return reply.get("result"), None, elapsed


def scalar(value, quantity):
    """Quantities become ints; other hex strings are lowercased."""
    if not (isinstance(value, str) and value.startswith("0x")):
        return value
    if quantity:
        try:
            return int(value, 16)
        except ValueError:
            pass
    return value.lower()


def quantity_shape(value):
    return scalar(value, True)


def text_shape(value):
    return scalar(value, False)


def pick(fields):
    def shape(value):
        if not isinstance(value, dict):
            return scalar(value, False)
        out = {}
        for field in fields:
            item = value.get(field)
            if field == "logs" and isinstance(item, list):
                item = [(scalar(log.get("address"), False), [scalar(topic, False) for topic in log.get("topics", [])], scalar(log.get("data"), False)) for log in item]
            out[field] = scalar(item, field in QUANTITY_FIELDS)
        return out
    return shape


def logs_shape(value):
    if not isinstance(value, list):
        return scalar(value, False)
    rows = [[scalar(log.get("blockNumber"), True), scalar(log.get("logIndex"), True), scalar(log.get("transactionHash"), False)] for log in value]
    return sorted(rows, key=str)


class Report:
    def __init__(self):
        self.methods = {}
        self.mismatches = []

    def add(self, method, params, matched, node_view, reference_view, node_ms, reference_ms, both_errored=False):
        row = self.methods.setdefault(method, {"calls": 0, "matches": 0, "both_errors": 0, "node_ms": [], "reference_ms": []})
        row["calls"] += 1
        if matched:
            row["matches"] += 1
        if both_errored:
            row["both_errors"] += 1
        row["node_ms"].append(round(node_ms, 1))
        row["reference_ms"].append(round(reference_ms, 1))
        if not matched:
            self.mismatches.append({"method": method, "params": params, "node": node_view, "reference": reference_view})


def compare(report, node, reference, method, params, shape=text_shape):
    """Call both endpoints, record the outcome, and return the reference's raw result."""
    node_result, node_error, node_ms = node.call(method, params)
    ref_result, ref_error, ref_ms = reference.call(method, params)
    node_view = f"error: {node_error}" if node_error is not None else shape(node_result)
    ref_view = f"error: {ref_error}" if ref_error is not None else shape(ref_result)
    if node_error is not None or ref_error is not None:
        matched = node_error is not None and ref_error is not None
    else:
        matched = node_view == ref_view
    report.add(method, params, matched, node_view, ref_view, node_ms, ref_ms, node_error is not None and ref_error is not None)
    return ref_result


def probe(endpoint, method):
    result, error, _ = endpoint.call(method, [])
    try:
        return int(result, 16)
    except (TypeError, ValueError):
        raise Unusable(f"{redact(endpoint.url)} {method} failed: {error or result!r}") from None


def sample_blocks(first, head, count):
    return sorted({head} | {first + (head - first) * i // (count + 1) for i in range(1, count + 1)})


def percentile(values, fraction):
    ordered = sorted(values)
    return ordered[min(len(ordered) - 1, int(fraction * len(ordered)))]


def clip(value):
    text = json.dumps(value, sort_keys=True)
    return text if len(text) <= 200 else text[:200] + "..."


def main(argv=None):
    parser = argparse.ArgumentParser(description="Compare a leani node with a reference RPC on wallet calls.")
    parser.add_argument("--node", required=True, help="endpoint under test")
    parser.add_argument("--reference", required=True, help="reference RPC endpoint")
    parser.add_argument("--address", action="append", required=True, help="address to check (repeatable)")
    parser.add_argument("--blocks", type=int, default=4, help="historical blocks to sample besides latest (default 4)")
    parser.add_argument("--from-block", type=int, default=1, help="first block to sample, such as an archive window's (default 1)")
    parser.add_argument("--json", metavar="PATH", help="write the full report as JSON")
    parser.add_argument("--timeout", type=float, default=30, help="per-request timeout in seconds (default 30)")
    args = parser.parse_args(argv)
    node, reference = Endpoint(args.node, args.timeout), Endpoint(args.reference, args.timeout)

    try:
        chain_node, chain_ref = probe(node, "eth_chainId"), probe(reference, "eth_chainId")
        if chain_node != chain_ref:
            raise Unusable(f"chain id {chain_node} on node, {chain_ref} on reference")
        head = min(probe(node, "eth_blockNumber"), probe(reference, "eth_blockNumber")) - CONFIRMATIONS
        if head < args.from_block:
            raise Unusable(f"common head {head} is too low to sample")
    except Unusable as error:
        print(f"wallet-parity: {error}", file=sys.stderr)
        return 2

    report = Report()
    heights = [hex(height) for height in sample_blocks(args.from_block, head, args.blocks)]
    addresses = args.address
    for height in heights:
        for address in addresses:
            compare(report, node, reference, "eth_getBalance", [address, height], quantity_shape)
            compare(report, node, reference, "eth_getTransactionCount", [address, height], quantity_shape)
            compare(report, node, reference, "eth_getCode", [address, height])
            compare(report, node, reference, "eth_getStorageAt", [address, "0x0", height])
        block = compare(report, node, reference, "eth_getBlockByNumber", [height, False], pick(BLOCK_FIELDS))
        transactions = block.get("transactions", []) if isinstance(block, dict) else []
        for tx in [tx for tx in transactions if isinstance(tx, str)][:TX_SAMPLES]:
            compare(report, node, reference, "eth_getTransactionByHash", [tx], pick(TX_FIELDS))
            compare(report, node, reference, "eth_getTransactionReceipt", [tx], pick(RECEIPT_FIELDS))
    for address in addresses:
        log_filter = {"address": address, "fromBlock": hex(max(0, head - LOG_RANGE)), "toBlock": hex(head)}
        compare(report, node, reference, "eth_getLogs", [log_filter], logs_shape)
        compare(report, node, reference, "eth_call", [{"to": address, "data": ERC20_NAME_CALL}, hex(head)])

    print(f"chain {chain_node}, head {head}, {len(heights)} blocks x {len(addresses)} addresses")
    print(f"{'method':<28}{'calls':>7}{'matches':>9}{'both-err':>10}{'mismatch':>10}{'node p50/p95 ms':>18}{'ref p50/p95 ms':>18}")
    for method, row in report.methods.items():
        node_ms = f"{percentile(row['node_ms'], 0.5):.0f}/{percentile(row['node_ms'], 0.95):.0f}"
        ref_ms = f"{percentile(row['reference_ms'], 0.5):.0f}/{percentile(row['reference_ms'], 0.95):.0f}"
        print(f"{method:<28}{row['calls']:>7}{row['matches']:>9}{row['both_errors']:>10}{row['calls'] - row['matches']:>10}{node_ms:>18}{ref_ms:>18}")
    both = sum(row["both_errors"] for row in report.methods.values())
    if both:
        print(f"\n{both} matches are errors on both sides: those calls compare nothing, so use an archive reference for history.")
    for item in report.mismatches:
        print(f"\nMISMATCH {item['method']} {clip(item['params'])}")
        print(f"  node:      {clip(item['node'])}")
        print(f"  reference: {clip(item['reference'])}")

    if args.json:
        with open(args.json, "w") as handle:
            json.dump({"node": redact(args.node), "reference": redact(args.reference), "head": head, "addresses": addresses, "blocks": heights,
                       "methods": report.methods, "mismatches": report.mismatches}, handle, indent=2)
    return 1 if report.mismatches else 0


if __name__ == "__main__":
    sys.exit(main())
