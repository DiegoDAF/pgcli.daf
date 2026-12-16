"""
Steps for cancelling a query with two quick Ctrl-C.

Since psycopg 3.3.9 a second interrupt that lands while psycopg is sending the
cancel closes the connection, and the query keeps running on the server. The
cancel takes well under a millisecond against a local server, so no two
key presses land inside it. pgcli runs here through a TCP proxy that can hold
new connections for a while: the cancel request travels on a new connection,
so holding it keeps the cancel running long enough for the second Ctrl-C.
"""

import socket
import threading
import time

from behave import when

import wrappers


class _DelayingProxy:
    """Forward 127.0.0.1:<port> to the test server, holding new connections for `delay` seconds."""

    def __init__(self, host, port):
        self.target = (host, int(port))
        self.delay = 0.0
        self.listener = socket.create_server(("127.0.0.1", 0))
        self.port = self.listener.getsockname()[1]
        threading.Thread(target=self._accept, daemon=True).start()

    def _accept(self):
        while True:
            try:
                client, _ = self.listener.accept()
            except OSError:
                return
            threading.Thread(target=self._handle, args=(client, self.delay), daemon=True).start()

    def _handle(self, client, delay):
        time.sleep(delay)
        try:
            upstream = socket.create_connection(self.target)
        except OSError:
            client.close()
            return
        threading.Thread(target=self._pump, args=(client, upstream), daemon=True).start()
        self._pump(upstream, client)

    @staticmethod
    def _pump(src, dst):
        try:
            while data := src.recv(65536):
                dst.sendall(data)
        except OSError:
            pass
        finally:
            for s in (src, dst):
                try:
                    s.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass

    def close(self):
        self.listener.close()


@when("we run dbcli through a proxy that can hold new connections")
def step_run_cli_through_proxy(context):
    # Leave the session that before_scenario started.
    context.cli.sendcontrol("d")
    context.proxy = _DelayingProxy(context.conf["host"], context.conf["port"])
    wrappers.run_cli(context, run_args=["-h", "127.0.0.1", "-p", str(context.proxy.port)])


@when("we press ctrl + c twice while the cancel is held")
def step_ctrl_c_twice_during_cancel(context):
    time.sleep(1)
    context.proxy.delay = 2.0
    context.cli.sendcontrol("c")
    # The first cancel is now waiting on the proxy: this one lands inside it.
    time.sleep(0.5)
    context.cli.sendcontrol("c")
    # Let both cancels through, then serve new connections at once again.
    time.sleep(3)
    context.proxy.delay = 0.0


@when("we stop the proxy")
def step_stop_proxy(context):
    context.proxy.close()
