"""SIGPIPE is ignored before any socket I/O in every workerd command.

workerd started from an unlinked executable path (a memfd, as wrkstd embeds its runtime) cannot
re-exec itself to set the tcmalloc tunable: Rust's `Command::exec` resets SIGPIPE to SIG_DFL
before `execve`, the failed exec leaves it there, and Rust's runtime has already run. The
server must still ignore SIGPIPE before any socket I/O: the process reports SIGPIPE ignored in
/proc/self/status, and an HTTP client that aborts streaming responses leaves it alive and
serving.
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

WORKER = r"""
export default {
  async fetch(request) {
    const url = new URL(request.url);
    if (url.pathname === "/stream") {
      let sent = 0;
      const stream = new ReadableStream({
        async pull(controller) {
          if (sent >= 256) {
            controller.close();
            return;
          }
          sent++;
          await scheduler.wait(5);
          controller.enqueue(new Uint8Array(64 * 1024).fill(65));
        },
      });
      return new Response(stream, {
        headers: { "content-type": "application/octet-stream" },
      });
    }
    if (url.pathname === "/log") {
      console.log("x".repeat(4096));
    }
    return new Response("alive");
  },
};
"""

CONFIG = """
using Workerd = import "/workerd/workerd.capnp";

const config :Workerd.Config = (
  services = [
    ( name = "local", disk = ( writable = true ) ),
    ( name = "main",
      worker = (
        modules = [ ( name = "worker.js", esModule = embed "worker.js" ) ],
        compatibilityDate = "2026-01-01",
      )
    ),
  ],
  sockets = [
    ( name = "http", address = "*:0", http = (), service = "main" ),
  ],
);
"""


def free_port():
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


def reset_sigpipe():
    signal.signal(signal.SIGPIPE, signal.SIG_DFL)


def ignored_signals(pid):
    with open(f"/proc/{pid}/status") as status:
        for line in status:
            if line.startswith("SigIgn:"):
                return int(line.split()[1], 16)
    raise AssertionError("no SigIgn line in /proc/status")


class SigpipeTest(unittest.TestCase):
    def setUp(self):
        self.root = tempfile.mkdtemp(prefix="sigpipe-")
        self.addCleanup(shutil.rmtree, self.root, True)
        with open(os.path.join(self.root, "worker.js"), "w") as f:
            f.write(WORKER)
        self.config = os.path.join(self.root, "config.wd-test")
        with open(self.config, "w") as f:
            f.write(CONFIG)
        self.port = free_port()
        self.stderr = os.path.join(self.root, "stderr.txt")
        disk = os.path.join(self.root, "disk")
        os.makedirs(disk)
        # The binary unlinked, reached through its open descriptor as wrkstd's memfd runtime
        # is: its path cannot be looked up, so the tcmalloc re-exec fails after Command::exec
        # has set SIGPIPE to SIG_DFL.
        # A hard link beside the binary (same filesystem, if writable), else a memfd copy.
        source = os.path.realpath(WORKERD_BINARY)
        binary = os.path.join(os.path.dirname(source), f".sigpipe-{os.getpid()}")
        try:
            os.link(source, binary)
        except OSError:
            fd = os.memfd_create("workerd")
            with open(source, "rb") as reader:
                while chunk := reader.read(1 << 20):
                    os.write(fd, chunk)
            os.lseek(fd, 0, os.SEEK_SET)
        else:
            fd = os.open(binary, os.O_RDONLY)
            os.unlink(binary)
        self.addCleanup(os.close, fd)
        self.process = subprocess.Popen(
            [
                f"/proc/self/fd/{fd}",
                "serve",
                self.config,
                "config",
                "--socket-addr=http=127.0.0.1:%d" % self.port,
                f"--directory-path=local={disk}",
            ],
            pass_fds=(fd,),
            preexec_fn=reset_sigpipe,
            stdout=subprocess.PIPE,
            stderr=open(self.stderr, "w"),
        )
        self.addCleanup(self.stop)
        deadline = time.time() + 30
        while time.time() < deadline:
            if self.process.poll() is not None:
                self.fail(f"exited before serving:\n{self.errors()}")
            try:
                with urllib.request.urlopen(
                    f"http://127.0.0.1:{self.port}/health", timeout=1
                ) as res:
                    res.read()
                return
            except OSError:
                time.sleep(0.05)
        self.fail("did not answer")

    def errors(self):
        with open(self.stderr) as f:
            return f.read()[-4000:]

    def stop(self):
        if self.process.poll() is None:
            self.process.send_signal(signal.SIGTERM)
            try:
                self.process.wait(timeout=15)
            except subprocess.TimeoutExpired:
                self.process.kill()
                self.process.wait(timeout=5)

    def test_serve_ignores_sigpipe_started_with_the_default_disposition(self):
        mask = ignored_signals(self.process.pid)
        bit = 1 << (signal.SIGPIPE - 1)
        self.assertTrue(
            mask & bit,
            f"SIGPIPE is not ignored: SigIgn={mask:016x}\n{self.errors()}",
        )

    def test_server_survives_a_write_to_a_closed_pipe(self):
        # Its log pipe's reader goes away: the worker's next log write meets a closed peer,
        # which raises SIGPIPE unless the process ignores it.
        self.process.stdout.close()
        time.sleep(0.1)
        with urllib.request.urlopen(
            f"http://127.0.0.1:{self.port}/log", timeout=5
        ) as res:
            self.assertEqual(res.read(), b"alive")
        time.sleep(0.1)
        self.assertIsNone(
            self.process.poll(),
            f"server died on a write to a closed pipe: {self.process.returncode}",
        )
        with urllib.request.urlopen(
            f"http://127.0.0.1:{self.port}/health", timeout=5
        ) as res:
            self.assertEqual(res.status, 200)
            self.assertEqual(res.read(), b"alive")

    def test_server_survives_clients_aborting_streaming_responses(self):
        for _ in range(20):
            sock = socket.create_connection(("127.0.0.1", self.port), timeout=5)
            sock.sendall(
                f"GET /stream HTTP/1.1\r\nHost: 127.0.0.1:{self.port}\r\n\r\n".encode()
            )
            # Read the head and some of the body, then abort with RST so the server's next
            # write meets a closed peer.
            received = b""
            while len(received) < 4096:
                chunk = sock.recv(4096)
                if not chunk:
                    break
                received += chunk
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, b"\x01\x00\x00\x00\x00\x00\x00\x00")
            sock.close()
            time.sleep(0.02)
        self.assertIsNone(self.process.poll(), f"server died:\n{self.errors()}")
        with urllib.request.urlopen(
            f"http://127.0.0.1:{self.port}/health", timeout=5
        ) as res:
            self.assertEqual(res.status, 200)
            self.assertEqual(res.read(), b"alive")


if __name__ == "__main__":
    unittest.main()
