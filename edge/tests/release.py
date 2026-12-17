"""Canonical package, negative gate and atomic staging tests. No payload runs."""
import json
from pathlib import Path
import runpy
import subprocess
import sys
from tempfile import TemporaryDirectory

tool = sys.argv[1]
module = runpy.run_path(tool)
pack, verify, sha, switch = (module[k] for k in ("pack", "verify", "sha", "switch"))
files = {k: k.encode() for k in module["FILES"]}
archive = pack(files)
expected = sha(archive)
assert archive == pack(dict(reversed(list(files.items()))))
assert verify(archive, expected) == files
changed = archive.replace(b"linux-cpu-mock", b"fictional-mode")
assert changed != archive
for data, digest in ((archive, "f" * 64), (changed, sha(changed)), (archive + archive, sha(archive + archive))):
    try:
        verify(data, digest)
    except ValueError:
        pass
    else:
        raise AssertionError("accepted invalid candidate")

with TemporaryDirectory() as tmp:
    root = Path(tmp)
    path = root / "mock.tar"
    path.write_bytes(archive)
    for name, code in (("verify", 0), ("production-check", 3)):
        p = subprocess.run([sys.executable, tool, name, path, expected], capture_output=True, timeout=5)
        assert p.returncode == code, p
        if code:
            assert json.loads(p.stdout)["production"] is False
    first = switch(files, root, expected, lambda path: None)
    current = root / "current"
    assert current.resolve().name == first["active"]

    def tamper(candidate):
        (candidate / "bin/edge_dag").write_bytes(b"changed")

    try:
        switch(files, root, expected, tamper)
    except ValueError:
        pass
    else:
        raise AssertionError("activated a modified candidate")
    assert current.resolve().name == first["active"]
    new = dict(files, **{"bin/edge_dag": b"v2"})
    second = switch(new, root, sha(pack(new)), lambda path: None)
    assert second["previous"] == first["active"]
    previous = switch(files, root, expected, lambda path: None)
    assert previous["previous"] == second["active"]
    assert (current / "bin/edge_dag").read_bytes() == files["bin/edge_dag"]
