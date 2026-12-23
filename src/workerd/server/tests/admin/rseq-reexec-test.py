"""The tcmalloc rseq re-exec works for a binary started from an unlinked path.

workerd re-executes itself with GLIBC_TUNABLES=glibc.pthread.rseq=0 so that glibc skips its rseq
registration and tcmalloc can register its own per-CPU caches. wrkstd starts the release runtime
from a memfd (an unlinked /proc/self/fd path), where the executable's path cannot be looked up;
the re-exec must go through /proc/self/exe's descriptor instead, leaving the tunable in the
re-executed image's initial environment.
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
import urllib.request

WORKERD_BINARY = sys.argv[1]
del sys.argv[1]

CONFIG = """
using Workerd = import "/workerd/workerd.capnp";

const config :Workerd.Config = (
  services = [
    ( name = "main", worker = (
        modules = [ ( name = "worker.js", esModule = embed "worker.js" ) ],
        compatibilityDate = "2026-01-01",
      )
    ),
  ],
  sockets = [ ( name = "http", address = "*:0", http = (), service = "main" ) ],
);
"""


def free_port():
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


class RseqReexecTest(unittest.TestCase):
    def setUp(self):
        self.root = tempfile.mkdtemp(prefix="rseq-")
        self.addCleanup(shutil.rmtree, self.root, True)
        with open(os.path.join(self.root, "worker.js"), "w") as f:
            f.write('export default { fetch() { return new Response("ok"); } };')
        self.config = os.path.join(self.root, "config.wd-test")
        with open(self.config, "w") as f:
            f.write(CONFIG)

    def start(self, unlinked):
        port = free_port()
        stderr = os.path.join(self.root, f"stderr-{unlinked}.txt")
        env = {k: v for k, v in os.environ.items() if k != "GLIBC_TUNABLES"}
        pass_fds = ()
        program = os.path.realpath(WORKERD_BINARY)
        if unlinked:
            # The binary unlinked, reached through its open descriptor as wrkstd's memfd runtime
            # is.
            link = os.path.join(os.path.dirname(program), f".rseq-{os.getpid()}-{unlinked}")
            fd = None
            try:
                os.link(program, link)
            except OSError:
                fd = os.memfd_create("workerd")
                with open(program, "rb") as reader:
                    while chunk := reader.read(1 << 20):
                        os.write(fd, chunk)
                os.lseek(fd, 0, os.SEEK_SET)
            else:
                fd = os.open(link, os.O_RDONLY)
                os.unlink(link)
            self.addCleanup(os.close, fd)
            program = f"/proc/self/fd/{fd}"
            pass_fds = (fd,)
        process = subprocess.Popen(
            [
                program,
                "serve",
                self.config,
                "config",
                f"--socket-addr=http=127.0.0.1:{port}",
            ],
            pass_fds=pass_fds,
            env=env,
            stdout=subprocess.DEVNULL,
            stderr=open(stderr, "w"),
        )
        self.addCleanup(self.stop, process)
        deadline = time.time() + 30
        while time.time() < deadline:
            if process.poll() is not None:
                self.fail(f"exited before serving:\n{self.errors(stderr)}")
            try:
                with urllib.request.urlopen(
                    f"http://127.0.0.1:{port}/", timeout=1
                ) as res:
                    res.read()
                break
            except OSError:
                time.sleep(0.05)
        else:
            self.fail(f"did not answer:\n{self.errors(stderr)}")
        return process, stderr

    def errors(self, path):
        with open(path) as f:
            return f.read()[-4000:]

    def stop(self, process):
        if process.poll() is None:
            process.send_signal(signal.SIGTERM)
            try:
                process.wait(timeout=15)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=5)

    def assert_reexecuted(self, unlinked):
        process, stderr = self.start(unlinked)
        # The re-executed image's initial environment, as the kernel passed it to the exec.
        with open(f"/proc/{process.pid}/environ", "rb") as f:
            environ = f.read().split(b"\0")
        self.assertIn(
            b"GLIBC_TUNABLES=glibc.pthread.rseq=0", environ, self.errors(stderr)
        )
        self.assertNotIn("could not re-execute", self.errors(stderr))

    def test_reexecutes_from_an_unlinked_binary(self):
        self.assert_reexecuted(True)

    def test_reexecutes_from_a_named_binary(self):
        self.assert_reexecuted(False)


if __name__ == "__main__":
    unittest.main()
