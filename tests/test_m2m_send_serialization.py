"""Deterministic no-network regression for Dataplicity outbound serialization.

Run with installed dataplicity/lomond:
    python test_m2m_send_serialization.py /path/to/custom_components/dataplicity/utils.py

The hook is extracted with AST, so this test never imports Home Assistant or
executes the integration's registration/authentication code. --utils-stdin
accepts that source on stdin for a disposable container subprocess.
"""
import ast
import logging
from pathlib import Path
import sys
import threading
from types import SimpleNamespace
import unittest
import zlib

from dataplicity import client as dp_client
from dataplicity.m2m import wsclient
from lomond import WebSocket
from lomond.compression import Deflate
from lomond.errors import WebSocketUnavailable
from lomond.session import WebsocketSession

UTILS_SOURCE = None
UTILS_PATH = Path(__file__).resolve().parents[1] / "custom_components/dataplicity/utils.py"


def load_hook(source):
    tree = ast.parse(source, filename=str(UTILS_PATH))
    node = next(
        n for n in tree.body
        if isinstance(n, ast.FunctionDef) and n.name == "fix_m2m_lifecycle"
    )
    isolated = ast.Module(body=[node], type_ignores=[])
    namespace = {
        "threading": threading,
        "M2M_PING_TIMEOUT": 90,
        "_LOGGER": logging.getLogger("isolated-dataplicity-test"),
    }
    exec(compile(isolated, str(UTILS_PATH), "exec"), namespace)
    return namespace["fix_m2m_lifecycle"]


def frame_payload(raw):
    length = raw[1] & 127
    pos = 2
    if length == 126:
        length = int.from_bytes(raw[pos:pos + 2], "big")
        pos += 2
    elif length == 127:
        length = int.from_bytes(raw[pos:pos + 8], "big")
        pos += 8
    if raw[1] & 128:
        mask = raw[pos:pos + 4]
        pos += 4
        return bytes(v ^ mask[i % 4] for i, v in enumerate(raw[pos:pos + length]))
    return raw[pos:pos + length]


class SendSerializationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        source = UTILS_SOURCE if UTILS_SOURCE is not None else UTILS_PATH.read_text()
        cls.hook = staticmethod(load_hook(source))
        cls.original_send = staticmethod(wsclient.WSClient.send_bytes)
        cls.lifecycle_methods = (
            wsclient.WSClient.__init__,
            wsclient.WSClient.run,
            wsclient.WSClient.close,
            dp_client.Client.close,
        )
        cls.original_flags = {
            name: (hasattr(wsclient, name), getattr(wsclient, name, None))
            for name in ("_lifecycle_fix_applied", "_serialized_send_fix_applied")
        }
        # A real integration reload already has the old lifecycle guard set.
        wsclient._lifecycle_fix_applied = True
        if hasattr(wsclient, "_serialized_send_fix_applied"):
            delattr(wsclient, "_serialized_send_fix_applied")
        cls.hook()

    @classmethod
    def tearDownClass(cls):
        wsclient.WSClient.send_bytes = cls.original_send
        for name, (existed, value) in cls.original_flags.items():
            if existed:
                setattr(wsclient, name, value)
            elif hasattr(wsclient, name):
                delattr(wsclient, name)

    def test_existing_lifecycle_guard_is_preserved(self):
        self.assertTrue(wsclient._lifecycle_fix_applied)
        self.assertEqual(
            (
                wsclient.WSClient.__init__,
                wsclient.WSClient.run,
                wsclient.WSClient.close,
                dp_client.Client.close,
            ),
            self.lifecycle_methods,
        )

    def test_hook_is_idempotent(self):
        installed = wsclient.WSClient.send_bytes
        self.hook()
        self.assertIs(wsclient.WSClient.send_bytes, installed)

    def test_send_return_and_exception_semantics_are_preserved(self):
        lock = threading.Lock()
        calls = []

        class FakeWebSocket:
            outcome = "ok"

            def send_binary(self, data):
                calls.append(data)
                if self.outcome == "unavailable":
                    raise WebSocketUnavailable("fixture unavailable")
                if self.outcome == "unexpected":
                    raise ValueError("fixture unexpected")

        websocket = FakeWebSocket()
        client = SimpleNamespace(websocket=websocket, write_lock=lock)
        self.assertIs(wsclient.WSClient.send_bytes(client, b"fixture"), True)
        websocket.outcome = "unavailable"
        self.assertIs(wsclient.WSClient.send_bytes(client, b"fixture"), False)
        websocket.outcome = "unexpected"
        with self.assertRaisesRegex(ValueError, "fixture unexpected"):
            wsclient.WSClient.send_bytes(client, b"fixture")
        self.assertEqual(len(calls), 3)
        self.assertFalse(lock.locked())

    def test_compression_order_matches_wire_order_between_channels(self):
        first_compressed = threading.Event()
        second_reached_lock_or_compression = threading.Event()
        second_waiting_for_lock = threading.Event()
        second_written = threading.Event()
        wire = []
        errors = []
        base = b"home-assistant-response-header-and-body-" * 200
        payloads = {"sender-a": base + b"A", "sender-b": base + b"B"}
        compressor = Deflate(15, 15, False, False)

        class ObservedWriteLock:
            def __init__(self):
                self.lock = threading.Lock()

            def __enter__(self):
                if threading.current_thread().name == "sender-b":
                    second_waiting_for_lock.set()
                    second_reached_lock_or_compression.set()
                self.lock.acquire()
                return self

            def __exit__(self, *_):
                self.lock.release()

        class GatedCompression:
            def compress(self, payload):
                name = threading.current_thread().name
                if name == "sender-b":
                    second_reached_lock_or_compression.set()
                encoded = compressor.compress(payload)
                if name == "sender-a":
                    first_compressed.set()
                    if not second_reached_lock_or_compression.wait(0.2):
                        raise AssertionError("second sender did not reach the boundary")
                    # With serialization, B is waiting outside compression.
                    # Without it, let B write before A: a legal thread schedule
                    # in the installed send_binary -> session.write pipeline.
                    if not second_waiting_for_lock.is_set():
                        if not second_written.wait(0.2):
                            raise AssertionError("unserialized second sender did not write")
                return encoded

        class FakeSocket:
            def sendall(self, data):
                wire.append((threading.current_thread().name, bytes(data)))

        websocket = WebSocket("ws://unused.invalid", proxies={})
        websocket.state.compression = GatedCompression()
        session = WebsocketSession(websocket)
        session._sock = FakeSocket()
        websocket.state.session = session
        client = SimpleNamespace(websocket=websocket, write_lock=ObservedWriteLock())

        def sender():
            name = threading.current_thread().name
            try:
                if name == "sender-b" and not first_compressed.wait(0.2):
                    raise AssertionError("first sender did not compress")
                result = wsclient.WSClient.send_bytes(client, payloads[name])
                if result is not True:
                    raise AssertionError("send_bytes did not accept the frame")
            except Exception as error:
                errors.append(type(error).__name__ + ": " + str(error))
            finally:
                if name == "sender-b":
                    second_written.set()

        threads = [
            threading.Thread(target=sender, name=name, daemon=True)
            for name in payloads
        ]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(0.3)
        self.assertFalse(any(thread.is_alive() for thread in threads))
        self.assertEqual(errors, [])
        decoder = zlib.decompressobj(-15)
        decoded = []
        decode_error = None
        try:
            for name, raw in wire:
                decoded.append(
                    (name, decoder.decompress(frame_payload(raw) + bytes.fromhex("0000ffff")))
                )
        except zlib.error as error:
            decode_error = str(error)
        self.assertEqual(
            [name for name, _ in wire],
            ["sender-a", "sender-b"],
            "compression and send order diverged; decoder error: " + str(decode_error),
        )
        self.assertIsNone(decode_error)
        self.assertEqual(decoded, list(payloads.items()))


if __name__ == "__main__":
    if len(sys.argv) == 2 and sys.argv[1] == "--utils-stdin":
        UTILS_SOURCE = sys.stdin.read()
    elif len(sys.argv) == 2:
        UTILS_PATH = Path(sys.argv[1])
    elif len(sys.argv) > 2:
        raise SystemExit("usage: test_m2m_send_serialization.py [utils.py | --utils-stdin]")
    unittest.main(argv=[sys.argv[0]], verbosity=2)
