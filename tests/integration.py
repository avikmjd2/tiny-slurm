#!/usr/bin/env python3
"""Black-box acceptance tests against real scheduler, worker and client processes.

Only Python's standard library is used. Every cluster gets private ports,
directories, and executable caches; no installed service or root access is needed.
"""
import hashlib
import os
from pathlib import Path
import re
import select
import signal
import socket
import struct
import subprocess
import tempfile
import time
import unittest

ROOT = Path(__file__).resolve().parents[1]
LOGIN, REGISTER, WELCOME, COMMAND, RESPONSE, EVENT, LOG, FOLLOW_END, UNFOLLOW = range(1, 10)


def u32(n):
    return struct.pack("!I", n)


def blob(data):
    if isinstance(data, str):
        data = data.encode()
    return u32(len(data)) + data


def free_port(udp=False):
    with socket.socket(type=socket.SOCK_DGRAM if udp else socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


class WireClient:
    def __init__(self, port, user="alice"):
        self.sock = socket.create_connection(("127.0.0.1", port), timeout=3)
        self.events = []
        self.send(LOGIN, blob(user))
        self.wait(lambda kind, text: kind == WELCOME)

    def close(self):
        self.sock.close()

    def send(self, kind, payload=b""):
        self.sock.sendall(u32(len(payload)) + u32(kind) + payload)

    def exact(self, count):
        data = b""
        while len(data) < count:
            part = self.sock.recv(count - len(data))
            if not part:
                raise AssertionError("Scheduler unexpectedly disconnected")
            data += part
        return data

    def receive(self, timeout=5):
        self.sock.settimeout(timeout)
        size, kind = struct.unpack("!II", self.exact(8))
        payload = self.exact(size)
        if kind == LOG:
            payload = payload[4:]
        length = struct.unpack("!I", payload[:4])[0]
        text = payload[4:4+length].decode(errors="replace")
        if kind == EVENT:
            self.events.append(text)
        return kind, text

    def wait(self, predicate, timeout=8):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            kind, text = self.receive(max(.01, deadline-time.monotonic()))
            if predicate(kind, text):
                return text
        raise AssertionError("Expected response not received")

    def command(self, line):
        self.send(COMMAND, blob(line))

    def response(self, line, contains=None):
        # Some human-readable commands deliberately return several response frames.
        # Finish consuming the previous command before issuing the next one.
        while select.select([self.sock], [], [], .01)[0]:
            self.receive()
        self.command(line)
        return self.wait(lambda kind, text: kind == RESPONSE and (contains is None or contains in text))

    def submit(self, path, flags="", cores=1, ram=64, seconds=20, priority=2):
        text = self.response(f"submit {path} -cores {cores} -ram {ram} -time {seconds} -prio {priority} {flags}")
        match = re.search(r"Job ID assigned: (\d+)", text)
        if not match:
            raise AssertionError(text)
        return int(match[1])

    def status(self, job):
        return self.response(f"status {job}", f"Job {job} [")

    def state(self, job):
        return re.search(r"\[([A-Z_]+)\]", self.status(job))[1]

    def wait_state(self, job, state, timeout=15):
        deadline = time.monotonic()+timeout
        last = ""
        while time.monotonic() < deadline:
            last = self.status(job)
            if f"[{state}]" in last:
                return last
            time.sleep(.1)
        raise AssertionError(f"Job {job} did not become {state}: {last}")

    def logs(self, job):
        self.command(f"logs {job}")
        return self.wait(lambda kind, text: kind == LOG)


class Cluster:
    def __init__(self, algorithm="PRIORITY"):
        self.temp = tempfile.TemporaryDirectory(prefix="osn_test_")
        self.directory = Path(self.temp.name)
        self.port, self.discovery = free_port(), free_port(udp=True)
        self.processes, self.files, self.clients = [], [], []
        self.workers = []
        self.scheduler = self.start("scheduler", str(self.port), algorithm, "-discovery-port", str(self.discovery))
        deadline = time.monotonic()+5
        while time.monotonic() < deadline:
            try:
                self.client = self.new_client()
                break
            except (ConnectionRefusedError, OSError):
                if self.scheduler.poll() is not None:
                    raise AssertionError(self.log(self.scheduler))
                time.sleep(.05)
        else:
            raise AssertionError("Scheduler failed to start")

    def start(self, name, *args, env=None):
        log = open(self.directory / f"{name}_{len(self.processes)}.log", "w+")
        self.files.append(log)
        process = subprocess.Popen([str(ROOT/name), *args], cwd=self.directory, env=env,
                                   stdin=subprocess.PIPE, stdout=log, stderr=subprocess.STDOUT)
        process.log_file = log
        self.processes.append(process)
        return process

    def log(self, process):
        process.log_file.flush()
        return Path(process.log_file.name).read_text(errors="replace")

    def new_client(self, user="alice"):
        client = WireClient(self.port, user)
        self.clients.append(client)
        return client

    def worker(self, cores=2, ram=512, gpu=0, cache_mb=512, cache_dir=None, **extra_env):
        env = os.environ.copy()
        directory = cache_dir or self.directory/f"cache_{len(self.workers)}"
        env.update(OSN_CACHE_DIR=str(directory), OSN_CACHE_SIZE_MB=str(cache_mb))
        env.update({key: str(value) for key, value in extra_env.items()})
        worker = self.start("worker", "127.0.0.1", str(self.port), "-cores", str(cores), "-ram", str(ram), "-gpu", str(gpu),
                            "-discovery-port", str(self.discovery), env=env)
        self.workers.append(worker)
        deadline = time.monotonic()+8
        while time.monotonic() < deadline:
            text = self.log(worker)
            match = re.search(r"Registered successfully. ID: (\d+)", text)
            if match:
                worker.worker_id = int(match[1])
                worker.cache_dir = Path(directory)
                return worker
            if worker.poll() is not None:
                raise AssertionError(text)
            time.sleep(.05)
        raise AssertionError(self.log(worker))

    def script(self, name, body, padding=0):
        path = self.directory/name
        path.write_text("#!/bin/sh\n"+body+"\n"+("#"+"x"*padding+"\n" if padding else ""))
        path.chmod(0o755)
        return path

    def close(self):
        for client in self.clients:
            client.close()
        for process in reversed(self.processes):
            if process.poll() is None:
                process.terminate()
        for process in reversed(self.processes):
            try:
                process.wait(timeout=4)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=3)
            if process.stdin:
                process.stdin.close()
        for file in self.files:
            file.close()
        self.temp.cleanup()


class AcceptanceTests(unittest.TestCase):
    def cluster(self, algorithm="PRIORITY"):
        cluster = Cluster(algorithm)
        self.addCleanup(cluster.close)
        return cluster

    def test_pipeline_logs_cache_and_invalid_commands(self):
        c = self.cluster()
        w = c.worker()
        path = c.script("hello", "echo hello; echo error >&2")
        first = c.client.submit(path)
        c.client.wait_state(first, "COMPLETED")
        self.assertIn("hello\nerror\n", c.client.logs(first))
        second = c.client.submit(path)
        c.client.wait_state(second, "COMPLETED")
        self.assertIn("already cached", c.log(c.scheduler))
        self.assertEqual(len(list(w.cache_dir.iterdir())), 1)
        next(w.cache_dir.iterdir()).unlink()
        third = c.client.submit(path)
        c.client.wait_state(third, "COMPLETED")
        self.assertIn("cache missing", c.log(c.scheduler))
        self.assertIn("Attempt: 1/3", c.client.status(third))
        expected_hash = hashlib.sha256(path.read_bytes()).hexdigest()
        self.assertIn(expected_hash, next(w.cache_dir.iterdir()).name)
        path.write_text("#!/bin/sh\necho changed\n")
        fourth = c.client.submit(path)
        c.client.wait_state(fourth, "COMPLETED")
        self.assertIn("changed", c.client.logs(fourth))
        self.assertEqual(len(list(w.cache_dir.iterdir())), 2)
        self.assertIn("ERROR", c.client.response("submit ls -cores 0 -ram 4 -time 1 -prio 2"))
        self.assertIn("ERROR", c.client.response("submit ls -cores 1 -ram 4 -time 1 -prio 4"))
        self.assertIn("ERROR", c.client.response("status 999999"))
        bare = c.client.submit("ls")
        c.client.wait_state(bare, "COMPLETED")
        self.assertIn("run by path ls", c.log(c.scheduler))













if __name__ == "__main__":
    try:
        free_port()
        free_port(udp=True)
    except PermissionError as error:
        raise SystemExit(f"TCP/UDP integration tests unavailable: {error}. Run make test-network on a host that permits network sockets.")
    unittest.main(verbosity=2)
