"""moveActors by heat and the move guard.

`moveActors` with `byHeat` hands off the hottest objects until their summed heat reaches `share`
of the member's total heat, rather than `share` of the object count. An object moved by
`moveActors` is not selected by `moveActors` again for 60 s, on the member that sent it or the
member that received it.

Two cluster members share a file:// bucket; each serves the same Durable Object class with a
label of its own, so a request's answer says which member leads the object.
"""

import json
import os
import select
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import threading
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
        self.bg_answers = []

    def admin_read_line(self, timeout):
        readable, _, _ = select_readable([self.admin.stdout], timeout)
        if not readable:
            return None
        answer = self.admin.stdout.readline()
        if not answer:
            self.fail(f"admin channel ended: {self.errors()}")
        return answer.strip()

    def admin_call(self, command, timeout=20):
        deadline = time.time() + timeout
        self.admin.stdin.write(command + "\n")
        self.admin.stdin.flush()
        while True:
            remaining = deadline - time.time()
            if remaining <= 0:
                self.fail(f"admin command {command!r} did not answer in {timeout} s")
            line = self.admin_read_line(remaining)
            if line is None:
                continue
            if line.startswith("bg "):
                self.bg_answers.append(line[3:])
                continue
            return line

    def admin_bg_move(self, service, share, address, mode=""):
        command = f"bg move {service} {share} {address}"
        if mode:
            command += f" {mode}"
        self.admin.stdin.write(command + "\n")
        self.admin.stdin.flush()
        deadline = time.time() + 10
        while True:
            remaining = deadline - time.time()
            if remaining <= 0:
                self.fail("background move was not accepted")
            line = self.admin_read_line(remaining)
            if line == "started":
                return
            if line is not None:
                self.fail(f"unexpected answer to background move: {line!r}")

    def wait_bg_answer(self, timeout=60):
        if self.bg_answers:
            return self.bg_answers.pop(0)
        deadline = time.time() + timeout
        while time.time() < deadline:
            line = self.admin_read_line(min(deadline - time.time(), 0.5))
            if line is None:
                continue
            if line.startswith("bg "):
                return line[3:]
            # A stray synchronous answer cannot occur here; keep it visible.
            self.fail(f"unexpected admin line while waiting for a move: {line!r}")
        self.fail("background move did not answer")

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
            self.process.kill()
        self.process.wait()
        if self.admin.poll() is None:
            self.admin.kill()
        self.admin.wait()
        self.stderr.close()


class MoveActorsTest(unittest.TestCase):
    def setUp(self):
        self.root = tempfile.mkdtemp(prefix="move-actors-")
        self.addCleanup(shutil.rmtree, self.root, True)
        self.bucket = os.path.join(self.root, "bucket")
        os.makedirs(self.bucket)
        self.nodes = [Node(self.root, f"node{index}", self.bucket) for index in range(2)]
        for node in self.nodes:
            self.addCleanup(node.stop)
        for node in self.nodes:
            node.ready()

    def write_source(self, name, source):
        path = os.path.join(self.root, name)
        with open(path, "w") as f:
            f.write(source)
        return path

    def counter_source(self, label):
        return f"""
export class Counter {{
  constructor(state) {{ this.state = state; }}
  async fetch(request) {{
    const ms = Number(new URL(request.url).searchParams.get("ms") || 0);
    if (ms) await scheduler.wait(ms);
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

    def setup_worker(self, namespace):
        first, second = self.nodes
        a_source = self.write_source("counter-a.js", self.counter_source("A"))
        b_source = self.write_source("counter-b.js", self.counter_source("B"))
        first.admin_call(f"do Counter {namespace} tenant/Counter {a_source}")
        second.admin_call(f"do Counter {namespace} tenant/Counter {b_source}")
        return first, second

    def test_move_actors_by_heat_moves_the_hot_objects_not_half_the_count(self):
        first, second = self.setup_worker("heat-ns")
        objects = [f"obj{i}" for i in range(16)]
        # Every object is created and led on first, with one request each.
        for obj in objects:
            self.assertEqual(request(first.port, "Counter", f"/?id={obj}"), (200, "A:1"))
        # obj0 and obj1 are far hotter: 20 requests each against 1 for every other object.
        for obj in objects[:2]:
            for _ in range(20):
                status, body = request(first.port, "Counter", f"/?id={obj}")
                self.assertTrue(body.startswith("A:"), body)
        # Heat: 20+20 for the hot pair, about 1 each for the 14 cold ones: half the total
        # heat is reached by the two hot objects and no more.
        self.assertEqual(
            first.admin_call(f"move tenant/Counter 0.5 {second.address} heat"), "moved 2"
        )
        labels = {}
        for obj in objects:
            status, body = request(first.port, "Counter", f"/?id={obj}")
            labels[obj] = body.split(":")[0]
        moved = sorted(obj for obj, label in labels.items() if label == "B")
        self.assertEqual(moved, objects[:2], labels)

    def test_just_moved_object_is_not_moved_back_within_the_window(self):
        first, second = self.setup_worker("guard-ns")
        self.assertEqual(request(first.port, "Counter", "/?id=x"), (200, "A:1"))
        self.assertEqual(
            first.admin_call(f"move tenant/Counter 1.0 {second.address}"), "moved 1"
        )
        # Reach the object so the new leader opens and serves it.
        status, body = request(second.port, "Counter", "/?id=x")
        self.assertEqual(status, 200)
        self.assertTrue(body.startswith("B:"), body)
        # Asked at once to move it back, the new leader does not select it.
        self.assertEqual(
            second.admin_call(f"move tenant/Counter 1.0 {first.address}"), "moved 0"
        )
        status, body = request(first.port, "Counter", "/?id=x")
        self.assertEqual(status, 200)
        self.assertTrue(body.startswith("B:"), body)

    def test_move_actors_under_load_does_not_hold_the_admin_queue(self):
        first, second = self.setup_worker("queue-ns")
        loader_path = self.write_source(
            "loader.js",
            """
export default {
  async fetch(request, env) {
    const ms = new URL(request.url).searchParams.get("ms") || "0";
    const jobs = [];
    for (let i = 0; i < 8; i++) {
      jobs.push(
        env.DO.get(env.DO.idFromName("hot" + i))
          .fetch("http://do/?ms=" + ms)
          .then((r) => r.text())
      );
    }
    return Response.json(await Promise.all(jobs));
  }
};
""",
        )
        first.admin_call(
            f"dobind tenant/QueueLoader {loader_path} DO tenant/Counter Counter {first.address}"
        )
        # Prime all 8 objects on first so the move selects from objects first leads.
        for i in range(8):
            self.assertEqual(
                request(first.port, "Counter", f"/?id=hot{i}"), (200, "A:1")
            )
        status, body = request(first.port, "QueueLoader", timeout=30)
        self.assertEqual(status, 200, body)
        self.assertEqual(json.loads(body), ["A:2"] * 8, body)
        stop = threading.Event()
        errors = []

        def load():
            while not stop.is_set():
                try:
                    status, _ = request(first.port, "QueueLoader", "/?ms=1500", timeout=30)
                    if status != 200:
                        errors.append(f"HTTP {status}")
                except Exception as error:  # noqa: BLE001
                    errors.append(repr(error))

        threads = [threading.Thread(target=load, daemon=True) for _ in range(2)]
        for thread in threads:
            thread.start()
        # The objects have requests in flight, which the move's handoffs wait for.
        time.sleep(0.3)
        first.admin_bg_move("tenant/Counter", 0.5, second.address)
        move_started = time.time()
        time.sleep(0.3)
        unrelated_path = self.write_source(
            "unrelated.js", """export default { fetch() { return new Response("u"); } };"""
        )
        add_started = time.time()
        answer = first.admin_call(f"add tenant/Unrelated {unrelated_path}", timeout=10)
        add_elapsed = time.time() - add_started
        self.assertEqual(answer, "added", first.errors())
        self.assertLess(
            add_elapsed,
            1.0,
            f"addWorker waited {add_elapsed:.3f}s behind the move",
        )
        move_answer = first.wait_bg_answer(timeout=30)
        move_elapsed = time.time() - move_started
        self.assertEqual(move_answer, "moved 4")
        self.assertGreater(move_elapsed, 1.0)
        print(f"add during move: {add_elapsed:.3f}s, move: {move_elapsed:.3f}s", flush=True)
        stop.set()
        for thread in threads:
            thread.join(timeout=30)
        self.assertEqual(errors, [])

    def test_remove_worker_mid_move_returns_promptly_and_keeps_acknowledged_writes(self):
        first, second = self.setup_worker("mid-ns")
        objects = [f"obj{i}" for i in range(4)]
        for obj in objects:
            self.assertEqual(request(first.port, "Counter", f"/?id={obj}"), (200, "A:1"))
        held = {}

        def hold():
            held["answer"] = request(first.port, "Counter", "/?id=obj0&ms=3000", timeout=15)

        thread = threading.Thread(target=hold)
        thread.start()
        time.sleep(0.2)
        first.admin_bg_move("tenant/Counter", 1.0, second.address)
        time.sleep(0.2)
        started = time.time()
        answer = first.admin_call("remove tenant/Counter", timeout=10)
        elapsed = time.time() - started
        self.assertEqual(answer, "removed", first.errors())
        print(f"remove during move: {elapsed:.3f}s", flush=True)
        self.assertLess(elapsed, 1.0, f"removeWorker waited {elapsed:.3f}s for the move")
        # The move finishes as it started: every selected object moved once, the one held by
        # the in-flight request included.
        move_answer = first.wait_bg_answer(timeout=30)
        self.assertEqual(move_answer, "moved 4")
        thread.join(timeout=15)
        # The held request's acknowledged write is kept: the moved object continues from it on
        # the target.
        self.assertEqual(held.get("answer"), (200, "A:2"))
        source = self.write_source("counter-again.js", self.counter_source("C"))
        self.assertEqual(
            first.admin_call(f"do Counter mid-ns tenant/Counter {source}", timeout=15), "added"
        )
        for index, obj in enumerate(objects):
            status, body = request(first.port, "Counter", f"/?id={obj}")
            self.assertEqual(status, 200, body)
            expected = 3 if index == 0 else 2
            self.assertEqual(body, f"B:{expected}", f"{obj}: {body}")


if __name__ == "__main__":
    unittest.main()
