"""Loopback-only service tests. Credentials and ledgers live in a private fixture."""
import contextlib
from concurrent.futures import ThreadPoolExecutor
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
    command = ["witness-serve", "ledger", "scope"] if mode=="storage" else ["serve", "ledger", "scope", boot]
    args = [SERVICE, *command, str(minimum), HOST, port, "600",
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


def inspected_volume():
    probe = subprocess.run([CLIENT, "inspect", "."], cwd=root, capture_output=True, timeout=5)
    if probe.returncode not in (0, 1) or b"profile=ext4-pcie-nvme" not in probe.stdout:
        raise RuntimeError((probe.returncode, probe.stdout, probe.stderr))
    return probe.stdout.decode().split("volume=")[1].strip() if not probe.returncode else "0"


def storage_frame(scope, generation, challenge=b"fixture"):
    target, witness, *fields = scope.split()
    identity = struct.pack("!H36sH36s3Q2I", 36, target.encode(), 36, witness.encode(), *map(int, fields))
    return struct.pack("!I16sQ", 0x53575401, challenge, len(identity))+identity+struct.pack("!I", generation)


def storage_target(volume, lose):
    # Script the other role on loopback. The production ledger refuses to
    # act as both machines on the same kernel or volume.
    scope = f"{boot} {OLD} {volume} 17 99 2 4096"
    (root/"target").write_text(scope+"\n")
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.verify_mode = ssl.CERT_REQUIRED
    context.load_verify_locations(root/"ca.crt")
    context.load_cert_chain(root/"server.crt", root/"server.key")

    def answer(listener):
        floor = 0
        for generation in ([0, 1] if lose else [0, 1, 2, 0]):
            tcp, _ = listener.accept()
            tcp.settimeout(3)
            with context.wrap_socket(tcp, server_side=True) as peer:
                with peer.makefile("rb") as stream:
                    size, = struct.unpack("!H", stream.read(2))
                    packet = stream.read(size)
                    if packet != storage_frame(scope, generation, packet[4:20]):
                        raise RuntimeError("unexpected storage request")
                    if lose and generation:
                        return
                    floor = max(floor, generation)
                    reply = struct.pack("!Q", size)+packet+struct.pack("!I", floor)
                    peer.sendall(struct.pack("!H", len(reply))+reply)

    with socket.socket() as listener, ThreadPoolExecutor(max_workers=1) as executor:
        listener.bind((HOST, 0))
        listener.settimeout(4)
        listener.listen()
        job = executor.submit(answer, listener)
        output = run(CLIENT, "witness-arm", "lost" if lose else "completed", "target", "0",
                     HOST, str(listener.getsockname()[1]), "2000", "ca.crt", "client.crt",
                     "client.key", "server.crt", refuse=lose)
        job.result(timeout=5)
        expected = "external receipt not confirmed checked=1" if lose else "status=ok checked=2"
        if expected not in output or "max_cycle_us=" not in output:
            raise RuntimeError(output)


def storage():
    volume = inspected_volume()
    if volume=="0":
        print("Storage TLS test requires a qualified witness volume")
        sys.exit(77)
    init = (SERVICE, "witness-init", "ledger")
    run(*init, boot, "17", "3", "4096", volume, refuse=True)
    run(*init, OLD, volume, "3", "4096", volume, refuse=True)
    scope = run(*init, OLD, "17", "3", "4096", volume)
    (root/"scope").write_text(scope+"\n")
    nonce = scope.split()[4]
    expected = f"ack {OLD} 17 {nonce} 2 3 4096"
    offline = (SERVICE, "witness-floor", "ledger", "scope")
    run(*offline, "1", refuse=True)
    with serve(boot, 0) as port:
        args = (HOST, port, "2000", "ca.crt", "client.crt", "client.key", "server.crt")
        check = (CLIENT, "witness-query", "scope")
        run(*check, *args[:-1], "other.crt", refuse=True)
        run(CLIENT, "witness-arm", "wrong", "scope", "0", *args, refuse=True)
        first = storage_frame(scope, 1)
        for bad in (first+b"x", first[:-1], b"GWP"+first[3:], storage_frame(scope, 2),
                    storage_frame(scope.replace(OLD, NEW), 1)):
            send(port, bad)
        if run(*check, *args)!="empty" or (root/"wrong").exists():
            raise RuntimeError("invalid storage trial advanced")
        for n in [1, 1, 3, 2, 1]:
            send(port, storage_frame(scope, n))
        if run(*check, *args)!=expected:
            raise RuntimeError("incorrect live storage floor")
        run(*offline, "1", refuse=True)
    with serve(boot, 2) as port:
        if run(*check, HOST, port, *args[2:])!=expected:
            raise RuntimeError("storage floor changed after restart")
    run(*offline, "3", refuse=True)
    if run(*offline, "2")!=expected:
        raise RuntimeError("incorrect offline receipt")
    storage_target(volume, True)
    storage_target(volume, False)


def trial():
    volume = inspected_volume()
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
parent = Path.cwd() if mode in ("profile", "trial", "storage") else None
with tempfile.TemporaryDirectory(prefix="edge-witness-", dir=parent) as tmp:
    root = Path(tmp)
    (root/"ledger").mkdir(mode=0o700)
    boot = Path("/proc/sys/kernel/random/boot_id").read_text().strip()
    certificates()
    {"tls": exercise, "recovery": recovery, "cuda": cuda, "cuda_revoke": lambda: cuda(True),
     "profile": profile, "trial": trial, "storage": storage}[mode]()
