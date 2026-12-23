"""Direct-to-leader routing for remote Durable Object bindings.

A cluster member binding another member's Durable Object namespace routes each object to
where it leads: the node its leader record names while that is a live holder of the namespace,
and for an object no live holder leads, a holder the object hashes to, so unclaimed objects
spread over the holders. A request must not need the bound member's event loop.

Three multi-member nodes share a file:// bucket and a workerRouter: `first` and `second` hold
the Worker with the Durable Object class, and `caller` binds the namespace at an address.
"""

import json
import os
import select
import signal
import shutil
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


def free_port():
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


def select_readable(files, timeout):
    try:
        return select.select(files, [], [], timeout)
    except InterruptedError:
        return [], [], []


def request(port, route, path="/", timeout=15):
    url = f"http://127.0.0.1:{port}{path}"
    outgoing = urllib.request.Request(url, headers={"X-Worker-Route": route})
    try:
        with urllib.request.urlopen(outgoing, timeout=timeout) as res:
            return res.status, res.read().decode()
    except urllib.error.HTTPError as error:
        return error.code, error.read().decode()


class Node:
    def __init__(self, root, name, bucket):
        self.name = name
        self.port = free_port()
        self.cluster_port = free_port()
        self.address = f"127.0.0.1:{self.cluster_port}"
        self.disk = os.path.join(root, name)
        os.makedirs(self.disk)
        config = os.path.join(root, f"{name}.wd-test")
        with open(config, "w") as f:
            f.write(CONFIG.format(bucket=bucket))
        self.stderr = open(os.path.join(root, f"{name}.stderr"), "w")
        ours, theirs = socket.socketpair()
        self.admin = subprocess.Popen(
            [ADMIN_CLI, str(ours.fileno())],
            pass_fds=(ours.fileno(),),
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            text=True,
        )
        ours.close()
        self.args = [
            WORKERD_BINARY,
            "serve",
            config,
            "config",
            "--experimental",
            f"--socket-addr=http=127.0.0.1:{self.port}",
            f"--cluster-addr={self.address}",
            f"--directory-path=local={self.disk}",
            f"--admin-fd={theirs.fileno()}",
        ]
        self.pass_fds = (theirs.fileno(),)
        self.theirs = theirs
        self.process = subprocess.Popen(
            self.args,
            pass_fds=self.pass_fds,
            stdout=subprocess.DEVNULL,
            stderr=self.stderr,
            text=True,
        )
        self.theirs.close()

    def admin_call(self, command, timeout=20):
        self.admin.stdin.write(command + "\n")
        self.admin.stdin.flush()
        readable, _, _ = select_readable([self.admin.stdout], timeout)
        if not readable:
            self.fail(f"admin command {command!r} did not answer in {timeout} s")
        answer = self.admin.stdout.readline()
        if not answer:
            self.fail(f"admin channel ended on {command!r}: {self.errors()}")
        return answer.strip()

    def fail(self, message):
        raise AssertionError(f"{self.name}: {message}\n{self.errors()}")

    def errors(self):
        self.stderr.flush()
        with open(self.stderr.name) as f:
            return f.read()[-4000:]

    def ready(self):
        deadline = time.time() + 30
        while time.time() < deadline:
            if self.process.poll() is not None:
                self.fail("exited before answering")
            try:
                request(self.port, "none")
                return
            except OSError:
                time.sleep(0.05)
        self.fail("does not answer")

    def stop(self):
        if self.process.poll() is None:
            self.process.send_signal(signal.SIGCONT)
            self.process.kill()
        self.process.wait()
        for process in (self.admin,):
            if process.poll() is None:
                process.kill()
            process.wait()
        self.stderr.close()


class RemoteRoutingTest(unittest.TestCase):
    def cluster(self):
        root = tempfile.mkdtemp(prefix="remote-routing-")
        self.addCleanup(shutil.rmtree, root, True)
        bucket = os.path.join(root, "bucket")
        os.makedirs(bucket)
        nodes = [Node(root, f"node{index}", bucket) for index in range(3)]
        for node in nodes:
            self.addCleanup(node.stop)
        for node in nodes:
            node.ready()
        return root, nodes

    def write_source(self, root, name, source):
        path = os.path.join(root, name)
        with open(path, "w") as f:
            f.write(source)
        return path

    def add(self, node, command):
        answer = node.admin_call(command)
        self.assertEqual(answer, "added", f"{command}: {node.errors()}")

    def counter_source(self, label):
        return f"""
export class Counter {{
  constructor(state) {{ this.state = state; }}
  async fetch(request) {{
    const n = ((await this.state.storage.get("n")) ?? 0) + 1;
    await this.state.storage.put("n", n);
    return new Response("{label}:" + n);
  }}
}}
export default {{
  fetch(request, env) {{
    const id = new URL(request.url).searchParams.get("id") || "one";
    return env.COUNTER.get(env.COUNTER.idFromName(id)).fetch(request);
  }}
}};
"""

    def caller_source(self):
        return """
export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname === "/spread") {
      const count = Number(url.searchParams.get("count") || 8);
      const jobs = [];
      for (let i = 0; i < count; i++) {
        jobs.push(
          env.DO.get(env.DO.idFromName("obj" + i))
            .fetch("http://do/")
            .then((r) => r.text())
        );
      }
      return Response.json(await Promise.all(jobs));
    }
    const id = url.searchParams.get("id") || "one";
    const stub = env.DO.get(env.DO.idFromName(id));
    const response = await stub.fetch("http://do/inc");
    return new Response(await response.text());
  }
};
"""

    def setup_cluster(self):
        root, nodes = self.cluster()
        first, second, caller = nodes
        a_source = self.write_source(root, "counter-a.js", self.counter_source("A"))
        b_source = self.write_source(root, "counter-b.js", self.counter_source("B"))
        caller_source = self.write_source(root, "caller.js", self.caller_source())
        self.add(first, f"do Counter route-ns tenant/Route {a_source}")
        self.add(second, f"do Counter route-ns tenant/Route {b_source}")
        self.add(
            caller,
            f"dobind tenant/RouteCaller {caller_source} DO tenant/Route Counter {first.address}",
        )
        return root, first, second, caller

    def timed_request(self, port, route, path, timeout=2.0):
        started = time.time()
        try:
            status, body = request(port, route, path, timeout=timeout)
        except Exception as error:  # noqa: BLE001
            return time.time() - started, None, f"{type(error).__name__}: {error}"
        return time.time() - started, status, body

    def test_remote_binding_reaches_leader_when_bound_member_is_stopped(self):
        _, first, second, caller = self.setup_cluster()
        # Object x is led by `second`, primed directly there.
        self.assertEqual(request(second.port, "Route", "/?id=x"), (200, "B:1"))
        # Resolve the binding once while the bound member (first) is up: the request reaches x
        # on `second` through the binding.
        self.assertEqual(request(caller.port, "RouteCaller", "/?id=x"), (200, "B:2"))
        first.process.send_signal(signal.SIGSTOP)
        try:
            elapsed, status, body = self.timed_request(caller.port, "RouteCaller", "/?id=x")
            self.assertEqual(
                (status, body),
                (200, "B:3"),
                f"request through the binding with the bound member stopped ({elapsed:.3f}s)",
            )
            self.assertLess(elapsed, 2.0, f"the request took {elapsed:.3f}s")
        finally:
            first.process.send_signal(signal.SIGCONT)

    def test_stale_route_is_corrected_after_move_without_a_failed_request(self):
        _, first, second, caller = self.setup_cluster()
        # x is led by `first`, primed there directly; then reached through the binding.
        self.assertEqual(request(first.port, "Route", "/?id=x"), (200, "A:1"))
        self.assertEqual(request(caller.port, "RouteCaller", "/?id=x"), (200, "A:2"))
        self.assertEqual(
            first.admin_call(f"move tenant/Route 1.0 {second.address}"), "moved 1"
        )
        # The binding's route to x now names the former leader; the request must still succeed
        # with no failed attempt, served where x leads now.
        elapsed, status, body = self.timed_request(caller.port, "RouteCaller", "/?id=x", 10)
        self.assertEqual((status, body), (200, "B:3"), f"after move ({elapsed:.3f}s)")
        # And the corrected route reaches `second` directly: stopping the former leader does not
        # delay the next request.
        first.process.send_signal(signal.SIGSTOP)
        try:
            elapsed, status, body = self.timed_request(caller.port, "RouteCaller", "/?id=x")
            self.assertEqual(
                (status, body),
                (200, "B:4"),
                f"after the former leader stopped ({elapsed:.3f}s)",
            )
            self.assertLess(elapsed, 2.0, f"the request took {elapsed:.3f}s")
        finally:
            first.process.send_signal(signal.SIGCONT)

    def test_stale_listing_reaches_leader_that_joined_after_the_listing(self):
        root = tempfile.mkdtemp(prefix="remote-routing-")
        self.addCleanup(shutil.rmtree, root, True)
        bucket = os.path.join(root, "bucket")
        os.makedirs(bucket)
        first = Node(root, "first", bucket)
        caller = Node(root, "caller", bucket)
        for node in (first, caller):
            self.addCleanup(node.stop)
        a_source = self.write_source(root, "counter-a.js", self.counter_source("A"))
        b_source = self.write_source(root, "counter-b.js", self.counter_source("B"))
        caller_source = self.write_source(root, "caller.js", self.caller_source())
        for node in (first, caller):
            node.ready()
        self.add(first, f"do Counter stale-ns tenant/Route {a_source}")
        self.add(
            caller,
            f"dobind tenant/RouteCaller {caller_source} DO tenant/Route Counter {first.address}",
        )
        # The caller resolves its binding and lists its peers with `first` advertising the
        # namespace; its listing interval is 3000 ms / 4 = 750 ms.
        self.assertEqual(request(first.port, "Route", "/?id=warm"), (200, "A:1"))
        self.assertEqual(request(caller.port, "RouteCaller", "/?id=warm"), (200, "A:2"))
        time.sleep(1.5)
        # Freeze the caller's listing where it stands: a directory named `m` in the key tree
        # makes every listing of `nodes/` fail, and a failed listing keeps the last one. The
        # caller's snapshot has `first` and nobody else from here on.
        poisoned = os.path.join(
            bucket, "tree", "7631", "6e6f646573", "7a7a7a7a7a7a7a7a", "m"
        )
        os.makedirs(poisoned)
        # A replica joins after the caller's listing: it holds the Worker and leads object x.
        second = Node(root, "second", bucket)
        self.addCleanup(second.stop)
        second.ready()
        self.add(second, f"do Counter stale-ns tenant/Route {b_source}")
        self.assertEqual(request(second.port, "Route", "/?id=x"), (200, "B:1"))
        # The caller has never listed `second`. With the bound member stopped, the request must
        # still reach the leader its record names: `second`'s own record says it is live and
        # holds the namespace.
        first.process.send_signal(signal.SIGSTOP)
        try:
            elapsed, status, body = self.timed_request(caller.port, "RouteCaller", "/?id=x")
            self.assertEqual(
                (status, body),
                (200, "B:2"),
                f"request through the binding with a stale listing ({elapsed:.3f}s)",
            )
            self.assertLess(elapsed, 2.0, f"the request took {elapsed:.3f}s")
        finally:
            first.process.send_signal(signal.SIGCONT)

    def test_unclaimed_objects_through_binding_spread_over_holders(self):
        _, first, second, caller = self.setup_cluster()
        # Let the caller's membership listing see both holders of the namespace.
        time.sleep(1.5)
        status, body = request(caller.port, "RouteCaller", "/spread?count=8", timeout=15)
        self.assertEqual(status, 200, body)
        values = json.loads(body)
        self.assertEqual(len(values), 8, values)
        labels = {value.split(":")[0] for value in values}
        self.assertEqual(len(labels), 2, f"objects did not spread over the holders: {values}")
        self.assertTrue(all(value.endswith(":1") for value in values), values)


if __name__ == "__main__":
    unittest.main()
