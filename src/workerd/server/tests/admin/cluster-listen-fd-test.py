"""--cluster-listen-fd: the cluster listener from an inherited listening socket.

A parent that keeps the listening socket of a cluster seat across process generations hands
the descriptor to each workerd it starts instead of having the process bind the address again.
The listener serves the cluster port (`GET /ready` answers 200), and a second process takes the
same inherited descriptor after the first exits, with nothing binding the address in between.
"""

import os
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time
import unittest
import urllib.error
import urllib.request

WORKERD_BINARY = sys.argv[1]
del sys.argv[1]

CONFIG = """
using Workerd = import "/workerd/workerd.capnp";

const config :Workerd.Config = (
  services = [
    ( name = "local", disk = ( writable = true ) ),
  ],
  sockets = [
    ( name = "http", address = "*:0", http = (), service = "local" ),
  ],
  cluster = (
    bucket = "file://{bucket}",
    address = "127.0.0.1:0",
    key = "test-cluster-shared-secret-of-32-bytes",
    stopTimeoutMs = 10000,
  ),
);
"""


def free_port():
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


def cluster_ready(port, timeout=1.0):
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            with urllib.request.urlopen(
                f"http://127.0.0.1:{port}/ready", timeout=0.5
            ) as res:
                if res.status == 200:
                    return True
        except (OSError, urllib.error.URLError):
            time.sleep(0.05)
    return False


def read(path):
    with open(path) as f:
        return f.read()[-4000:]


class ClusterListenFdTest(unittest.TestCase):
    def setUp(self):
        self.root = tempfile.mkdtemp(prefix="cluster-listen-fd-")
        self.addCleanup(shutil.rmtree, self.root, True)
        self.bucket = os.path.join(self.root, "bucket")
        os.makedirs(self.bucket)
        self.config = os.path.join(self.root, "config.wd-test")
        with open(self.config, "w") as f:
            f.write(CONFIG.format(bucket=self.bucket))

    def start(self, listener, name):
        port = free_port()
        disk = os.path.join(self.root, name)
        os.makedirs(disk, exist_ok=True)
        stderr = os.path.join(self.root, f"{name}.stderr")
        process = subprocess.Popen(
            [
                WORKERD_BINARY,
                "serve",
                self.config,
                "config",
                "--experimental",
                f"--socket-addr=http=127.0.0.1:{port}",
                f"--directory-path=local={disk}",
                f"--cluster-listen-fd={listener.fileno()}",
            ],
            pass_fds=(listener.fileno(),),
            stdout=subprocess.DEVNULL,
            stderr=open(stderr, "w"),
            text=True,
        )
        self.addCleanup(self.stop, process)
        return process, port, stderr

    def stop(self, process):
        if process.poll() is None:
            process.send_signal(signal.SIGTERM)
            try:
                process.wait(timeout=15)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=5)
        if process.stderr is not None:
            process.stderr.close()

    def test_inherited_listener_serves_the_cluster_port_for_successive_processes(self):
        listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.addCleanup(listener.close)
        listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        listener.bind(("127.0.0.1", 0))
        listener.listen(16)
        port = listener.getsockname()[1]

        first, _, first_stderr = self.start(listener, "first")
        self.assertTrue(
            cluster_ready(port),
            f"first process did not serve the inherited cluster port:\n{read(first_stderr)}",
        )
        self.stop(first)
        # The inherited listener is still open here, and nothing binds the address between the
        # processes: the second process accepts on the same socket.
        self.assertNotEqual(listener.getsockname()[1], 0)

        second, _, second_stderr = self.start(listener, "second")
        self.assertTrue(
            cluster_ready(port),
            f"second process did not serve the inherited cluster port:\n{read(second_stderr)}",
        )

    def test_rejects_invalid_descriptors(self):
        def rejected(fd, expected, pass_fds=()):
            result = subprocess.run(
                [
                    WORKERD_BINARY,
                    "serve",
                    self.config,
                    "config",
                    "--experimental",
                    "--socket-addr=http=127.0.0.1:0",
                    f"--cluster-listen-fd={fd}",
                ],
                pass_fds=pass_fds,
                capture_output=True,
                text=True,
                timeout=30,
            )
            self.assertNotEqual(result.returncode, 0)
            self.assertIn(expected, result.stderr)

        rejected(9999, "File descriptor is not open")
        with socket.socket() as stream:
            stream.bind(("127.0.0.1", 0))
            stream.listen()
            peer = socket.create_connection(stream.getsockname())
            with peer:
                rejected(peer.fileno(), "not listening", (peer.fileno(),))
        with open(os.devnull, "rb") as file:
            rejected(file.fileno(), "not a socket", (file.fileno(),))

        without_cluster = os.path.join(self.root, "no-cluster.wd-test")
        with open(without_cluster, "w") as f:
            f.write(
                """
using Workerd = import "/workerd/workerd.capnp";

const config :Workerd.Config = (
  services = [ ( name = "local", disk = ( writable = true ) ) ],
  sockets = [ ( name = "http", address = "*:0", http = (), service = "local" ) ],
);
"""
            )
        listener = socket.socket()
        self.addCleanup(listener.close)
        listener.bind(("127.0.0.1", 0))
        listener.listen()
        result = subprocess.run(
            [
                WORKERD_BINARY,
                "serve",
                without_cluster,
                "config",
                "--experimental",
                "--socket-addr=http=127.0.0.1:0",
                f"--cluster-listen-fd={listener.fileno()}",
            ],
            pass_fds=(listener.fileno(),),
            capture_output=True,
            text=True,
            timeout=30,
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("the config has no cluster", result.stderr)


if __name__ == "__main__":
    unittest.main()
