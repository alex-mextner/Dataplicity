"""Dataplicity forwarded socket hang-up must not stop the shared service."""
import ast
import importlib
import importlib.util
import os
import logging
from pathlib import Path
import select
import sys
import threading
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
UTILS = Path(os.environ.get(
    "DATAPLICITY_UTILS", ROOT / "custom_components/dataplicity/utils.py"))


def load_runtime(test_case):
    """Load a fresh installed dependency, then this fork's real patch."""
    package = importlib.import_module("dataplicity")
    spec = importlib.util.find_spec("dataplicity.portforward")
    if spec is None or spec.loader is None:
        raise RuntimeError("Install the pinned dataplicity dependency first")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    missing = object()
    old_module = sys.modules.get(spec.name, missing)
    old_attribute = getattr(package, "portforward", missing)

    def restore():
        if old_module is missing:
            sys.modules.pop(spec.name, None)
        else:
            sys.modules[spec.name] = old_module
        if old_attribute is missing:
            package.__dict__.pop("portforward", None)
        else:
            package.portforward = old_attribute

    test_case.addCleanup(restore)
    sys.modules[spec.name] = module
    package.portforward = module
    tree = ast.parse(UTILS.read_text())
    wanted = {"_ConnectionEOF", "_EOFAwareSocket", "_ConnectionCloseEvent",
              "fix_portforward_eof"}
    definitions = [node for node in tree.body
                   if isinstance(node, (ast.ClassDef, ast.FunctionDef))
                   and node.name in wanted]
    namespace = {"_LOGGER": logging.getLogger("dataplicity-regression"),
                 "threading": threading}
    exec(compile(ast.Module(body=definitions, type_ignores=[]),
                 str(UTILS), "exec"), namespace)
    namespace["fix_portforward_eof"]()
    return module


class Channel:
    is_closed = False

    def __init__(self):
        self.written = []
        self.close_requests = 0

    def set_callbacks(self, on_data, on_close, on_control):
        self.on_data, self.on_close, self.on_control = on_data, on_close, on_control

    def write(self, payload):
        self.written.append(payload)

    def close(self):
        # Production close requests a close; no server notification is simulated.
        self.close_requests += 1


class Limiter:
    def decrement(self):
        pass


class FakeSocket:
    def __init__(self, payloads):
        self.payloads = iter(payloads)

    def setsockopt(self, *args):
        pass

    def settimeout(self, value):
        pass

    def connect(self, address):
        pass

    def fileno(self):
        return 99

    def recv(self, size):
        return next(self.payloads)

    def sendall(self, data):
        pass

    def shutdown(self, how):
        pass


class Watchdog(BaseException):
    pass


class Poll:
    def __init__(self, masks):
        self.masks = iter(masks)

    def register(self, fd, events):
        pass

    def poll(self, milliseconds):
        try:
            mask = next(self.masks)
        except StopIteration:
            raise Watchdog("Unexpected extra poll: connection did not exit")
        return [(99, mask)]


def run_connection(module, connection, masks, payloads=()):
    with patch.object(module.socket, "socket", return_value=FakeSocket(payloads)), \
         patch.object(module.select, "poll", return_value=Poll(masks)):
        connection.run()


class ForwardingCloseTests(unittest.TestCase):
    def setUp(self):
        self.module = load_runtime(self)
        self.shared_stop = threading.Event()

    def connection(self):
        channel = Channel()
        connection = self.module.Connection(
            Limiter(), self.shared_stop, channel, ("127.0.0.1", 8123))
        return connection, channel

    def test_hup_does_not_stop_shared_service(self):
        connection, channel = self.connection()
        run_connection(self.module, connection, [select.POLLHUP])
        self.assertFalse(self.shared_stop.is_set(),
                         "One local POLLHUP stopped the entire tunnel service")
        self.assertEqual(channel.close_requests, 1)

    def test_existing_other_connection_can_still_forward_after_hup(self):
        bad, _ = self.connection()
        other, channel = self.connection()
        run_connection(self.module, bad, [select.POLLHUP])
        run_connection(self.module, other, [select.POLLIN, select.POLLIN],
                       [b"HTTP/1.1 200 OK\r\n\r\nlive", b""])
        self.assertEqual(channel.written, [b"HTTP/1.1 200 OK\r\n\r\nlive"],
                         "A peer connection lost forwarding after another HUP")

    def test_next_connection_can_forward_after_hup(self):
        bad, _ = self.connection()
        run_connection(self.module, bad, [select.POLLHUP])
        following, channel = self.connection()
        run_connection(self.module, following, [select.POLLIN, select.POLLIN],
                       [b"HTTP/1.1 200 OK\r\n\r\nnext", b""])
        self.assertEqual(channel.written, [b"HTTP/1.1 200 OK\r\n\r\nnext"],
                         "A subsequent connection lost forwarding after HUP")

    def test_pollerr_does_not_stop_shared_service(self):
        connection, _ = self.connection()
        run_connection(self.module, connection, [select.POLLERR])
        self.assertFalse(self.shared_stop.is_set(),
                         "One local POLLERR stopped the entire tunnel service")

    def test_explicit_manager_shutdown_still_stops_all_connections(self):
        first, first_channel = self.connection()
        self.shared_stop.set()
        second, second_channel = self.connection()
        run_connection(self.module, first, [])
        run_connection(self.module, second, [])
        self.assertEqual(first_channel.written, [])
        self.assertEqual(second_channel.written, [])
        self.assertEqual(first_channel.close_requests, 1)
        self.assertEqual(second_channel.close_requests, 1)

    def test_eof_fix_remains_connection_local(self):
        connection, channel = self.connection()
        run_connection(self.module, connection, [select.POLLIN], [b""])
        self.assertFalse(self.shared_stop.is_set())
        self.assertEqual(channel.close_requests, 1)


if __name__ == "__main__":
    unittest.main(verbosity=2)
