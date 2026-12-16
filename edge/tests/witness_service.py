"""Loopback-only service tests. Credentials and ledgers live in a private fixture."""
import contextlib
from pathlib import Path
import selectors
import socket
import ssl
import struct
import subprocess
import sys
import tempfile

SERVICE, CLIENT, OPENSSL = sys.argv[1:4]
HOST = "127.0.0.1"
OLD = "12123123-4567-489a-bcde-f0123456789a"
NEW = "93a73265-d491-43ea-af6b-335c61f33fe1"
WITNESS_BOOT = "cfd3a411-3545-43cf-a6d4-51d977bad436"


def run(*args, refuse=False, error=b"Witness unavailable"):
    result = subprocess.run(args, cwd=root, capture_output=True, timeout=25)
    if result.returncode != (1 if refuse else 0) or (refuse and error not in result.stderr):
        raise RuntimeError((args, result.returncode, result.stdout, result.stderr))
    if result.stdout:
        print(result.stdout.decode().strip())
    return result.stdout.decode().strip()


def certificates():
    def key(name):
        return ["-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:P-256", "-nodes",
                "-keyout", name+".key", "-subj", "/CN="+name]

    run(OPENSSL, "req", "-x509", "-days", "1", "-addext", "basicConstraints=critical,CA:true",
        "-addext", "keyUsage=critical,keyCertSign,cRLSign",
        *key("ca"), "-out", "ca.crt")
    for name in ("client", "server", "other"):
        run(OPENSSL, "req", "-new", *key(name), "-out", name+".csr")
        role = "serverAuth" if name == "server" else "clientAuth"
        (root/"extensions").write_text("extendedKeyUsage="+role+"\nsubjectAltName=IP:"+HOST+"\n")
        run(OPENSSL, "x509", "-req", "-in", name+".csr", "-CA", "ca.crt", "-CAkey", "ca.key",
            "-CAcreateserial", "-days", "1", "-extfile", "extensions", "-out", name+".crt")


def read_line(process):
    with selectors.DefaultSelector() as selector:
        selector.register(process.stdout, selectors.EVENT_READ)
        if not selector.select(5):
            raise RuntimeError("process handshake timed out")
    return process.stdout.readline().decode().strip()


@contextlib.contextmanager
def serve(boot, minimum, port="0"):
    args = [SERVICE, "serve", "ledger", "scope", boot, str(minimum), HOST, port, "600",
            "ca.crt", "server.crt", "server.key", "client.crt"]
    with subprocess.Popen(args, cwd=root, stdout=subprocess.PIPE) as daemon:
        try:
            ready = read_line(daemon).split()
            if len(ready) != 2 or ready[0] != "ready":
                raise RuntimeError("service failed to start")
            yield ready[1]
            if daemon.poll() is not None:
                raise RuntimeError("service exited unexpectedly")
        finally:
            daemon.kill()
            daemon.wait(timeout=3)


def send(port, payload, authenticated=True):
    ctx = ssl.create_default_context(cafile=str(root/"ca.crt"))
    if authenticated:
        ctx.load_cert_chain(root/"client.crt", root/"client.key")
    with socket.create_connection((HOST, int(port)), timeout=2) as tcp:
        with ctx.wrap_socket(tcp, server_hostname=HOST) as peer:
            peer.sendall(struct.pack("!H", len(payload))+payload)
            # Drop the response. An acknowledged revision must still survive.


def query(port, authorized, revision, digest, last):
    args = (SERVICE, "query", "scope", HOST, port, "2000", "ca.crt", "client.crt", "client.key")
    run(*args, "other.crt", refuse=True)
    result = run(*args, "server.crt")
    expected = f"authorized_boot={authorized} revision={revision} image_digest={digest} boot={last}"
    if result != expected:
        raise RuntimeError((result, expected))


def exercise():
    (root/"scope").write_text("1 11 5 3 1 2 99 0 gpu\n")
    run(SERVICE, "provision", "ledger", "scope", OLD)
    run(SERVICE, "provision", "ledger", "scope", OLD, refuse=True)
    with serve(OLD, 0) as port:
        query(port, OLD, 0, 0, OLD)
        run(CLIENT, "first", port)
        run(SERVICE, "authorize", "ledger", "scope", OLD, "1", "888", NEW, refuse=True)
        # GWP v1. Independently encode a receipt, including 16 nonce bytes.
        second = struct.pack("!IB16s6QH3sQH36sQQ", 0x47575001, 2, b"fixture", 1, 11, 5, 3,
                             1, 2, 3, b"gpu", 99, 36, OLD.encode(), 2, 889)
        with contextlib.suppress(ssl.SSLError, ConnectionError):
            send(port, second, authenticated=False)
        for invalid in (second+b"x", second[:-1], b"x"*1025, b"bad"+second[3:]):
            send(port, invalid)
        # If any invalid frame advanced the floor, retrying revision one fails.
        # An idle peer must also relinquish the serialized listener in time.
        with socket.create_connection((HOST, int(port)), timeout=2) as idle:
            run(CLIENT, "duplicate", port)
            if idle.recv(1):
                raise RuntimeError("unexpected data on an idle connection")
        send(port, second)
        run(CLIENT, "retry", port)
    run(CLIENT, "down", port)
    with serve(OLD, 2, port):
        run(CLIENT, "retry", port)
    run(SERVICE, "authorize", "ledger", "scope", OLD, "2", "888", NEW, refuse=True)
    run(SERVICE, "authorize", "ledger", "scope", OLD, "2", "889", NEW)
    with serve(NEW, 2) as port:
        query(port, NEW, 2, 889, OLD)
    run(CLIENT, "reboot", WITNESS_BOOT)
    rebind = (SERVICE, "rebind", "ledger", "scope", NEW, "2")
    run(*rebind, "889", OLD, OLD, refuse=True)
    run(*rebind, "888", OLD, WITNESS_BOOT, refuse=True)
    run(*rebind, "889", OLD, WITNESS_BOOT)
    run(*rebind, "889", OLD, WITNESS_BOOT, refuse=True)
    with serve(NEW, 2) as port:
        query(port, NEW, 2, 889, OLD)
        run(CLIENT, "migrate", port)
        query(port, NEW, 3, 889, NEW)
    with socket.socket() as stalled:
        stalled.bind((HOST, 0))
        stalled.listen()
        run(CLIENT, "timeout", str(stalled.getsockname()[1]))


def recovery():
    run(CLIENT, "manifest")
    run(SERVICE, "provision", "ledger", "scope", OLD)
    # Stop the actual service after acceptance and before submission intent.
    with contextlib.ExitStack() as cleanup:
        with serve(OLD, 0) as port:
            writer = cleanup.enter_context(subprocess.Popen(
                [CLIENT, port], cwd=root, stdin=subprocess.PIPE, stdout=subprocess.PIPE))
            cleanup.callback(writer.kill)
            if read_line(writer) != "stop":
                raise RuntimeError("no accepted ticket")
        writer.stdin.write(b"continue\n")
        writer.stdin.flush()
        if read_line(writer) != "restart":
            raise RuntimeError("writer did not quarantine the submission")
        with serve(OLD, 3, port):
            writer.stdin.write(b"continue\n")
            writer.stdin.flush()
            approval = read_line(writer).split()
            if len(approval) != 2 or approval[0] != "authorize":
                raise RuntimeError("missing historical receipt")
        run(SERVICE, "authorize", "ledger", "scope", OLD, "4", approval[1], NEW)
        with serve(NEW, 4, port):
            writer.stdin.write(b"continue\n")
            writer.stdin.flush()
            if read_line(writer) != "replace":
                raise RuntimeError("wrong boot reached device verification")
        pending = (SERVICE, "replace-pending", "ledger", "scope", NEW, "4", approval[1], OLD)
        run(*pending, OLD, refuse=True)
        run(*pending, boot)
        run(*pending, boot, refuse=True)
        with serve(boot, 4, port):
            query(port, boot, 4, int(approval[1]), OLD)
            writer.stdin.write(b"continue\n")
            writer.stdin.flush()
            if writer.wait(timeout=5):
                raise RuntimeError("witnessed migration failed")


def cuda(revoke=False):
    run(CLIENT, "manifest")
    run(SERVICE, "provision", "ledger", "scope", boot)
    with serve(boot, 0) as port:
        run(CLIENT, ("--witness-revoke=" if revoke else "--witness=")+port)


def profile():
    run(CLIENT, "manifest")
    run(SERVICE, "provision", "ledger", "scope", boot)
    with serve(boot, 0) as port:
        run(CLIENT, "run", port)
    with serve(boot, 65) as port:
        run(CLIENT, "reopen", port)


def trial():
    # CLIENT is the storage probe in this mode.
    probe = subprocess.run([CLIENT, "inspect", "."], cwd=root, capture_output=True, timeout=5)
    if probe.returncode not in (0, 1) or b"profile=ext4-pcie-nvme" not in probe.stdout:
        raise RuntimeError((probe.returncode, probe.stdout, probe.stderr))
    volume = probe.stdout.decode().split("volume=")[1].strip() if not probe.returncode else "0"
    count, period = 8, "500000"
    run(SERVICE, "trial-manifest", "42", "0", period, volume, refuse=True)
    run(SERVICE, "trial-manifest", "42", "4097", period, volume, refuse=True)
    run(SERVICE, "trial-manifest", "42", "1", "0", volume, refuse=True)
    scope = run(SERVICE, "trial-manifest", "42", str(count), period, volume)
    (root/"scope").write_text(scope+"\n")
    (root/"journal").mkdir(mode=0o700)
    run(SERVICE, "provision", "ledger", "scope", boot)
    with serve(boot, 0) as port:
        args = (HOST, port, "2000", "ca.crt", "client.crt", "client.key", "server.crt")
        job = (SERVICE, "trial", "journal", "42", str(count), period)
        run(*job, volume, "1", *args, refuse=True, error=b"status=over_budget operation=query")
        run(*job, str(int(volume)+1), "0", *args, refuse=True, error=b"operation=provision")
        run(SERVICE, "trial", "journal", "43", str(count), period, volume, "0", *args, refuse=True)
        run(SERVICE, "trial", "journal", "42", str(count), "100000", volume, "0", *args, refuse=True)
        if list((root/"journal").iterdir()):
            raise RuntimeError("rejected trial created a journal")
        query(port, boot, 0, 0, boot)
        output = run(*job, volume, "5000000", *args)
        lines = output.splitlines()
        expected = {"query", "provision", "acquire", "accept", "submit", "complete", "release",
                    "cycle", "readback"}
        if {line.split()[0].split("=")[1] for line in lines[:-1]} != expected:
            raise RuntimeError(output)
        summary = dict(field.split("=") for field in lines[-1].split())
        if (summary["status"] != "within_budget" or summary["local_volume"] != volume or
                summary["backend"] != "scripted" or int(summary["revision"]) != 1+6*count):
            raise RuntimeError(output)
        (root/"fresh").mkdir(mode=0o700)
        run(SERVICE, "trial", "fresh", "42", str(count), period, volume, "0", *args, refuse=True)
        if list((root/"fresh").iterdir()):
            raise RuntimeError("reused witness scope")
    with serve(boot, 1+6*count) as port:
        query(port, boot, 1+6*count, int(summary["image_digest"]), boot)
    # A two-microsecond period expires during acquire and acceptance even in
    # measurement mode. No submitted or completed receipt may be recorded.
    (root/"ledger").rename(root/"completed")
    (root/"ledger").mkdir(mode=0o700)
    scope = run(SERVICE, "trial-manifest", "43", "1", "2", volume)
    (root/"scope").write_text(scope+"\n")
    run(SERVICE, "provision", "ledger", "scope", boot)
    with serve(boot, 0) as port:
        run(SERVICE, "trial", "fresh", "43", "1", "2", volume, "0", HOST, port, "2000",
            "ca.crt", "client.crt", "client.key", "server.crt", refuse=True, error=b"operation=submit")
        result = run(SERVICE, "query", "scope", HOST, port, "2000", "ca.crt", "client.crt",
                     "client.key", "server.crt")
        if " revision=4 " not in result:
            raise RuntimeError(result)


mode = sys.argv[4]
parent = Path.cwd() if mode in ("profile", "trial") else None
with tempfile.TemporaryDirectory(prefix="edge-witness-", dir=parent) as tmp:
    root = Path(tmp)
    (root/"ledger").mkdir(mode=0o700)
    boot = Path("/proc/sys/kernel/random/boot_id").read_text().strip()
    certificates()
    {"tls": exercise, "recovery": recovery, "cuda": cuda, "cuda_revoke": lambda: cuda(True),
     "profile": profile, "trial": trial}[mode]()
