"""Build, inspect and switch local Linux Edge Mock candidates."""
import argparse
import hashlib
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import tarfile
import tempfile
import xml.etree.ElementTree as ET

ROOT = Path(__file__).resolve().parents[1]
CONFIG = ["applications/autodrive/" + f + ".yaml" for f in ("dag", "deployment", "mock", "processes")]
FILES = ["bin/edge_dag", "tools/service.py", "RUN.md", *CONFIG]
LIMIT = 64 * 1024 * 1024


def sha(data):
    return hashlib.sha256(data).hexdigest()


def pack(files):
    if set(files) != set(FILES) or any(not content for content in files.values()):
        raise ValueError("missing or unexpected package content")
    manifest = {"schema": 1, "profile": "linux-cpu-mock",
                "sha256": {k: sha(v) for k, v in files.items()}}
    content = dict(files, **{"manifest.json": (json.dumps(manifest, sort_keys=True) + "\n").encode()})
    stream = io.BytesIO()
    with tarfile.open(fileobj=stream, mode="w", format=tarfile.USTAR_FORMAT) as tar:
        for name in sorted(content):
            entry = tarfile.TarInfo(name)
            entry.size = len(content[name])
            entry.mode = 0o755 if name == "bin/edge_dag" else 0o644
            tar.addfile(entry, io.BytesIO(content[name]))
    return stream.getvalue()


def verify(data, expected):
    if len(data) > LIMIT or sha(data) != expected:
        raise ValueError("candidate size or SHA-256 mismatch")
    files = {}
    with tarfile.open(fileobj=io.BytesIO(data), mode="r:") as tar:
        for part in tar:
            if (not part.isfile() or part.name not in [*FILES, "manifest.json"] or
                    part.name in files or part.size <= 0 or part.size > len(data)):
                raise ValueError("illegal archive entry")
            files[part.name] = tar.extractfile(part).read()
    # Recreate all labels, hashes, modes, ordering and padding from scratch.
    if not files.pop("manifest.json", None) or pack(files) != data:
        raise ValueError("manifest or canonical archive mismatch")
    return files


def stage(files, target):
    for name, body in files.items():
        path = target / name
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("xb") as f:
            f.write(body)
        path.chmod(0o755 if name == "bin/edge_dag" else 0o644)


def smoke(path):
    binary = path / "bin/edge_dag"
    # Keep activation compatible with the v1 service supervisor. Loading
    # the DAG alone does not prove that the service handshake is usable.
    result = subprocess.run([binary, "--service-probe"], capture_output=True, timeout=5)
    if result.returncode or result.stdout != b"andormu-edge-service-v1\n":
        reason = result.stderr[:512].decode(errors="replace").strip() or "unexpected protocol"
        raise ValueError(f"candidate probe failed (exit {result.returncode}): {reason}")
    subprocess.run([binary, "check", *[path / item for item in CONFIG[:2]]],
                   check=True, timeout=15, stdout=subprocess.DEVNULL)


def checked_stage(files, path, check):
    stage(files, path)
    check(path)
    if any((path / k).read_bytes() != v for k, v in files.items()):
        raise ValueError("candidate changed during startup")


def probe_mock(files, root, expected):
    # Use the target filesystem and loader environment, without creating
    # a deployment or modifying the active symlink.
    with tempfile.TemporaryDirectory(dir=root) as tmp:
        checked_stage(files, Path(tmp), smoke)
    return {"sha256": expected, "service_protocol": 1, "dag_checked": True,
            "activated": False, "profile": "linux-cpu-mock"}


def switch(files, root, expected, check=smoke):
    # Always unpack a fresh version. The prior target stays active until the
    # candidate passes its own startup check. Never extract tar paths directly.
    root.mkdir(mode=0o700, parents=True, exist_ok=True)
    current = root / "current"
    if current.exists() and not current.is_symlink():
        raise ValueError("current is not a deployment symlink")
    previous = os.readlink(current) if current.is_symlink() else None
    with tempfile.TemporaryDirectory(dir=root) as pending:
        src = Path(pending) / "candidate"
        checked_stage(files, src, check)
        name = expected + "-" + Path(pending).name
        src.rename(root / name)
        link = Path(pending) / "current"
        link.symlink_to(name)
        os.replace(link, current)
    return {"active": name, "previous": previous, "profile": "linux-cpu-mock"}


def candidate(a, b, output):
    if a.resolve() == b.resolve() or (a / "edge_dag").samefile(b / "edge_dag"):
        raise ValueError("two independent builds required")
    for build in (a, b):
        cache = (build / "CMakeCache.txt").read_text().splitlines()
        required = ["CMAKE_BUILD_TYPE:STRING=Release", "CMAKE_SKIP_RPATH:BOOL=ON",
                    "ANDORMU_EDGE_YAML:BOOL=ON", "ANDORMU_EDGE_CUDA:BOOL=OFF",
                    "CMAKE_HOME_DIRECTORY:INTERNAL=" + str(ROOT)]
        if not all(line in cache for line in required):
            raise ValueError("unexpected build configuration")
    files = {k: (ROOT / k).read_bytes() for k in FILES if k not in ("bin/edge_dag", "RUN.md")}
    files["RUN.md"] = (ROOT / "docs/CANDIDATE.md").read_bytes()
    files["bin/edge_dag"] = (a / "edge_dag").read_bytes()
    first = pack(files)
    second = pack(dict(files, **{"bin/edge_dag": (b / "edge_dag").read_bytes()}))
    if first != second:
        raise ValueError("independent builds differ")
    expected = sha(first)
    verify(first, expected)
    inventory = json.loads(subprocess.check_output(
        ["ctest", "--test-dir", a, "--show-only=json-v1"], text=True))
    tests = {t["name"] for t in inventory["tests"]}
    mandatory = {"rolling", "dag_rolling", "operators", "deployment", "exchange", "service",
                 "release", "dag_deploy", "deployment_launch_report", "stream", "dag_stream", "stream_cut",
                 "runtime", "runtime_timing", "fault_campaign", "stream_coverage", "stream_restore_reply",
                 "stream_dispatch_boundary", "stream_planner_exit",
                 "stream_takeover_check"}
    if not mandatory <= tests:
        raise ValueError("incomplete test inventory")
    with tempfile.TemporaryDirectory() as tmp:
        junit = Path(tmp).resolve() / "results.xml"
        subprocess.run(["ctest", "--test-dir", a, "--no-tests=error", "--output-on-failure",
                        "--output-junit", junit], check=True, stdout=sys.stderr)
        results = ET.parse(junit).findall(".//testcase")
        if (len(results) != len(tests) or {r.get("name") for r in results} != tests or
                any(r.get("status") != "run" or r.find("skipped") is not None or
                    r.find("failure") is not None or r.find("error") is not None for r in results)):
            raise ValueError("missing, skipped or failed tests")
    if any((d / "edge_dag").read_bytes() != files["bin/edge_dag"] for d in (a, b)):
        raise ValueError("binary changed during verification")
    with tempfile.TemporaryDirectory() as tmp:
        checked_stage(files, Path(tmp), smoke)
    with output.open("xb") as f:
        f.write(first)
    return {"archive": str(output), "sha256": expected, "binary": sha(files["bin/edge_dag"]),
            "profile": "linux-cpu-mock", "tests": len(tests)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="action", required=True)
    create = commands.add_parser("candidate")
    for k in ("first", "second", "output"):
        create.add_argument(k, type=Path)
    for name in ("verify", "probe-mock", "activate-mock", "production-check"):
        sub = commands.add_parser(name)
        sub.add_argument("archive", type=Path)
        sub.add_argument("sha256", help="SHA-256 obtained from the trusted build result")
        if name in ("probe-mock", "activate-mock"):
            sub.add_argument("root", type=Path)
    args = parser.parse_args()
    if args.action == "candidate":
        print(json.dumps(candidate(args.first, args.second, args.output)))
        return 0
    with args.archive.open("rb") as f:
        files = verify(f.read(LIMIT + 1), args.sha256)
    if args.action == "probe-mock":
        result = probe_mock(files, args.root, args.sha256)
    elif args.action == "activate-mock":
        result = switch(files, args.root, args.sha256)
    elif args.action == "production-check":
        # This is the only recognized profile. No bypass or positive
        # production decision is defined for a Mock candidate.
        print(json.dumps({"sha256": args.sha256, "production": False,
                          "reason": "linux-cpu-mock is restricted to host validation"}))
        return 3
    else:
        result = {"verified": True, "sha256": args.sha256, "profile": "linux-cpu-mock"}
    print(json.dumps(result))
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (OSError, ValueError, KeyError, tarfile.TarError, subprocess.SubprocessError) as e:
        sys.exit(f"Release blocked: {e}")
