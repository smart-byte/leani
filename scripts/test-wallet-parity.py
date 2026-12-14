#!/usr/bin/env python3
"""Exercise wallet-parity.py against canned JSON-RPC servers on 127.0.0.1."""

from contextlib import redirect_stdout
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import importlib.util
import io
import json
from pathlib import Path
import threading
import unittest

SCRIPTS = Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location("wallet_parity", SCRIPTS / "wallet-parity.py")
parity = importlib.util.module_from_spec(spec)
spec.loader.exec_module(parity)

ADDRESS = "0x7b79995e5f793A07Bc00c21412e50Ecae098E7f9"
HEAD = hex(0x100 - parity.CONFIRMATIONS)
BLOCK_HASH = "0x" + "11" * 32
TX_HASH = "0x" + "22" * 32
CANNED = {
    "eth_chainId": "0xaa36a7",
    "eth_blockNumber": "0x100",
    "eth_getBalance": "0x10",
    "eth_getTransactionCount": "0x2",
    "eth_getCode": "0x",
    "eth_getStorageAt": "0x" + "00" * 32,
    "eth_getBlockByNumber": {"hash": BLOCK_HASH, "parentHash": "0x" + "33" * 32, "stateRoot": "0x" + "44" * 32,
                             "receiptsRoot": "0x" + "55" * 32, "transactionsRoot": "0x" + "66" * 32, "timestamp": "0x64",
                             "gasUsed": "0x5208", "number": "0x1", "transactions": [TX_HASH]},
    "eth_getTransactionByHash": {"hash": TX_HASH, "blockHash": BLOCK_HASH, "blockNumber": "0x1", "from": ADDRESS,
                                 "to": None, "nonce": "0x0", "value": "0x0", "input": "0x"},
    "eth_getTransactionReceipt": {"status": "0x1", "gasUsed": "0x5208", "cumulativeGasUsed": "0x5208", "logs": []},
    "eth_getLogs": [],
    "eth_call": "0x" + "00" * 31 + "20",
}


def agree(method, params):
    return CANNED[method]


def disagree_balance_at_head(method, params):
    if method == "eth_getBalance" and params[1] == HEAD:
        return "0x11"
    return CANNED[method]


def wrong_chain(method, params):
    return "0x1" if method == "eth_chainId" else CANNED[method]


class Rpc(BaseHTTPRequestHandler):
    def do_POST(self):
        request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        body = json.dumps({"jsonrpc": "2.0", "id": request["id"], "result": self.server.answer(request["method"], request["params"])}).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args):
        pass


class WalletParity(unittest.TestCase):
    def serve(self, answer):
        server = ThreadingHTTPServer(("127.0.0.1", 0), Rpc)
        server.answer = answer
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        return f"http://127.0.0.1:{server.server_address[1]}"

    def run_tool(self, node_answer, reference_answer):
        node, reference = self.serve(node_answer), self.serve(reference_answer)
        output = io.StringIO()
        with redirect_stdout(output):
            code = parity.main(["--node", node, "--reference", reference, "--address", ADDRESS, "--blocks", "2"])
        return code, output.getvalue()

    def test_agreeing_endpoints_exit_zero(self):
        code, output = self.run_tool(agree, agree)
        self.assertEqual(code, 0, output)
        self.assertNotIn("MISMATCH", output)

    def test_differing_balance_is_listed_and_exits_one(self):
        code, output = self.run_tool(agree, disagree_balance_at_head)
        self.assertEqual(code, 1)
        mismatch = [line for line in output.splitlines() if line.startswith("MISMATCH")]
        self.assertEqual(len(mismatch), 1, output)
        self.assertIn("eth_getBalance", mismatch[0])
        self.assertIn(HEAD, mismatch[0])
        self.assertIn("reference: 17", output)

    def test_chain_id_difference_exits_two(self):
        code, _ = self.run_tool(agree, wrong_chain)
        self.assertEqual(code, 2)


if __name__ == "__main__":
    unittest.main()
