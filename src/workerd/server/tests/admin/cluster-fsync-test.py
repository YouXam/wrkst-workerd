"""Cluster-mode Durable Objects do not sync their local SQLite files.

In cluster mode a commit is durable once the bucket holds it: the object's local databases and
the log copies beside them are a cache of the bucket, and a restarted node restores from the
bucket (it never trusts local files its previous process left behind). So SQLite's syncs of
those files are skipped, and a crash of the process, even with the local files damaged, leaves
the acknowledged data intact in the bucket.
"""

import os
import select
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

WORKERD_BINARY, ADMIN_CLI = sys.argv[1:3]
del sys.argv[1:3]

CONFIG = """
using Workerd = import "/workerd/workerd.capnp";

const config :Workerd.Config = (
  services = [
    ( name = "local", disk = ( writable = true ) ),
    ( name = "ingress",
      workerRouter = ( header = "X-Worker-Route", servicePrefix = "tenant/" )
    ),
  ],
  sockets = [
    ( name = "http", address = "*:0", http = (), service = "ingress" ),
  ],
  cluster = (
    bucket = "file://{bucket}",
    address = "127.0.0.1:0",
    key = "test-cluster-shared-secret-of-32-bytes",
    stopTimeoutMs = 10000,
    unsafeTimeDivisor = 4,
  ),
);
"""

WORKER = """
export class Counter {
  constructor(state) { this.state = state; }
  async fetch(request) {
    const url = new URL(request.url);
    const id = url.searchParams.get("id") || "one";
    if (url.pathname === "/put") {
      await this.state.storage.put("v:" + id, url.searchParams.get("v") || "");
      return new Response("ok");
    }
    return new Response((await this.state.storage.get("v:" + id)) ?? "missing");
  }
}
export default {
  fetch(request, env) {
    const id = new URL(request.url).searchParams.get("id") || "one";
    return env.COUNTER.get(env.COUNTER.idFromName(id)).fetch(request);
  }
};
"""


def free_port():
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


def request(port, route, path="/", timeout=15):
    url = f"http://127.0.0.1:{port}{path}"
    outgoing = urllib.request.Request(url, headers={"X-Worker-Route": route})
    try:
        with urllib.request.urlopen(outgoing, timeout=timeout) as res:
            return res.status, res.read().decode()
    except urllib.error.HTTPError as error:
        return error.code, error.read().decode()


class Node:
    def __init__(self, root, bucket, trace=None):
        self.root = root
        self.port = free_port()
        self.cluster_port = free_port()
        self.disk = os.path.join(root, "disk")
        os.makedirs(self.disk, exist_ok=True)
        config = os.path.join(root, "node.wd-test")
        with open(config, "w") as f:
            f.write(CONFIG.format(bucket=bucket))
        self.stderr = open(os.path.join(root, "node.stderr"), "w")
        ours, theirs = socket.socketpair()
        self.admin = subprocess.Popen(
            [ADMIN_CLI, str(ours.fileno())],
            pass_fds=(ours.fileno(),),
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            text=True,
        )
        ours.close()
        args = [
            WORKERD_BINARY,
            "serve",
            config,
            "config",
            "--experimental",
            f"--socket-addr=http=127.0.0.1:{self.port}",
            f"--cluster-addr=127.0.0.1:{self.cluster_port}",
            f"--directory-path=local={self.disk}",
            f"--admin-fd={theirs.fileno()}",
        ]
        if trace:
            args = ["strace", "-f", "-yy", "-e", "trace=fsync,fdatasync", "-o", trace] + args
        self.theirs = theirs
        self.process = subprocess.Popen(
            args,
            pass_fds=(theirs.fileno(),),
            start_new_session=True,
            stdout=subprocess.DEVNULL,
            stderr=self.stderr,
        )
        self.theirs.close()

    def ready(self):
        deadline = time.time() + 30
        while time.time() < deadline:
            if self.process.poll() is not None:
                self.fail("exited before answering")
            try:
                request(self.port, "none", timeout=2)
                return
            except OSError:
                time.sleep(0.05)
        self.fail("does not answer")

    def add_counter(self, source):
        self.admin.stdin.write(f"do Counter fsync-ns tenant/Counter {source}\n")
        self.admin.stdin.flush()
        readable, _, _ = select.select([self.admin.stdout], [], [], 20)
        if not readable:
            self.fail("admin add did not answer")
        answer = self.admin.stdout.readline().strip()
        if answer != "added":
            self.fail(f"admin add: {answer!r}")

    def fail(self, message):
        self.stderr.flush()
        with open(self.stderr.name) as f:
            raise AssertionError(f"{message}\n{f.read()[-4000:]}")

    def kill(self):
        # SIGKILL the whole group: strace and workerd.
        try:
            os.killpg(self.process.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        self.process.wait()
        if self.admin.poll() is None:
            self.admin.kill()
        self.admin.wait()
        self.stderr.close()


class ClusterFsyncTest(unittest.TestCase):
    def setUp(self):
        self.root = tempfile.mkdtemp(prefix="cluster-fsync-")
        self.addCleanup(shutil.rmtree, self.root, True)
        self.bucket = os.path.join(self.root, "bucket")
        os.makedirs(self.bucket)
        self.source = os.path.join(self.root, "counter.js")
        with open(self.source, "w") as f:
            f.write(WORKER)

    def test_local_sqlite_files_are_not_synced_and_survive_a_crash_and_damage(self):
        trace = os.path.join(self.root, "strace.txt")
        node = Node(self.root, self.bucket, trace)
        self.addCleanup(node.kill)
        node.ready()
        node.add_counter(self.source)
        self.assertEqual(
            request(node.port, "Counter", "/put?id=x&v=before"), (200, "ok")
        )
        self.assertEqual(request(node.port, "Counter", "/?id=x"), (200, "before"))
        time.sleep(0.5)
        node.kill()
        lines = open(trace).read().splitlines()
        bucket_syncs = [l for l in lines if self.bucket in l]
        disk_syncs = [
            l for l in lines
            if node.disk in l and (".sqlite" in l or ".sqlite.log" in l)
        ]
        self.assertTrue(bucket_syncs, "the bucket was never synced; strace saw nothing")
        self.assertEqual(
            disk_syncs,
            [],
            "cluster mode synced local SQLite files:\n" + "\n".join(disk_syncs[:10]),
        )
        # The process died with SIGKILL and its local files are now damaged: a truncated
        # database and garbled WAL, log copies and alarms. The bucket still has the committed
        # state, which the restarted node restores.
        for dirpath, _, files in os.walk(node.disk):
            for name in files:
                path = os.path.join(dirpath, name)
                if name.endswith(".sqlite"):
                    with open(path, "r+b") as f:
                        f.truncate(0)
                elif name.endswith((".sqlite-wal", ".sqlite-shm", ".sqlite-journal")):
                    with open(path, "wb") as f:
                        f.write(b"\xff" * 4096)
                elif ".sqlite.log" in dirpath:
                    with open(path, "wb") as f:
                        f.write(b"garbage")
        node2 = Node(self.root, self.bucket)
        self.addCleanup(node2.kill)
        node2.ready()
        node2.add_counter(self.source)
        self.assertEqual(
            request(node2.port, "Counter", "/?id=x"), (200, "before"),
            "committed data lost after a crash with damaged local files",
        )


if __name__ == "__main__":
    unittest.main()
