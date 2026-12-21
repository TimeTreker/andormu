"""Exercise Linux process ownership using the CLI."""
import copy
import json
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory


with TemporaryDirectory() as tmp:
    def save(kind, spec):
        path = Path(tmp) / (kind + ".yaml")
        path.write_text("apiVersion: andormu.edge/v1\nkind: " + kind +
                        "\nname: probe\nrevision: 1\nspec:\n" + spec)
        return path

    dag = save("DAG", """  nodes:
    x: {operator: measure, source: true, period: 100000, budget: 50000, deadline: 90000, output: Count}
    y: {operator: measure, source: true, period: 100000, budget: 50000, deadline: 90000, output: Count}
""")
    deployment = save("Deployment", """  clock_epoch: 1
  calibration: 1
  window_us: 100000
  lanes: {x: first, y: second}
""")
    mock = save("Mock", "  operators: {measure: {number: tick}}")
    layout = save("Processes", "  processes: {alpha: [first], beta: [second]}")
    cmd = [sys.argv[1], "deploy", dag, deployment, mock, layout, "--windows", "3"]
    p = subprocess.run(cmd, capture_output=True, text=True, timeout=8)
    assert p.returncode == 0, (p.stderr, p.stdout)
    a, b, total = map(json.loads, p.stdout.splitlines())
    assert a["session"] == b["session"] and a["activation_us"] == b["activation_us"] > 0
    assert a["stopped"] and b["stopped"] and a["pid"] != b["pid"]
    assert a["name"] == "alpha" and b["name"] == "beta"
    assert total["timing_pass"] and total["completed"] == total["tasks"] == 6
    assert "launch_us" not in total
    for mode in ("--service-events", "--startup"):
        p = subprocess.run([*cmd, mode], capture_output=True, text=True, timeout=8)
        assert p.returncode == 0, (p.stderr, p.stdout)
        a, b, total = map(json.loads, p.stdout.splitlines())
        assert json.loads(p.stderr)["session"] == a["session"] == b["session"]
        assert ("launch_us" in total) == (mode == "--startup")
        if mode == "--startup":
            fields = ("entered", "expanding", "expanded", "planned", "partitioned", "spawning", "spawned", "inspected", "ready")
            marks = [total["launch_us"][k] for k in fields]
            assert 0 < marks[0] and marks == sorted(marks)
            for worker in (a, b):
                assert marks[5] <= worker["registered_us"] <= worker["ready_sent_us"]
                assert marks[7] <= worker["ready_sent_us"] <= marks[-1]
            assert marks[-1] + 50000 == a["activation_us"] == b["activation_us"]
    save("Processes", "  processes: {alpha: [first], beta: [second]}\n  finite_activation_lead_ms: 3")
    p = subprocess.run([*cmd, "--startup"], capture_output=True, timeout=8)
    assert p.returncode in (0, 3), p.stderr
    a, b, total = map(json.loads, p.stdout.splitlines())
    assert a["activation_us"] == b["activation_us"] == total["launch_us"]["ready"] + 3000
    assert max(a["ready_sent_us"], b["ready_sent_us"]) <= total["launch_us"]["ready"]
    for bad in ("{foo: [first]}", "{foo: [first, second], bar: [first]}"):
        save("Processes", "  processes: " + bad)
        p = subprocess.run(cmd, capture_output=True, timeout=5)
        assert p.returncode == 1 and not p.stdout and p.stderr
    dag.write_text(dag.read_text().replace(
        "y: {operator: measure, source: true,",
        "y: {operator: relay, inputs: {p: {from: x, type: Count, max_age: 90000}},").replace(
            "budget: 50000", "budget: 35000"))
    save("Mock", "  operators: {measure: {number: tick}, relay: {out: p.number}}")
    for size, status in ((2, 1), (3, 0), (100001, 1)):
        save("Processes", "  processes: {alpha: [first], beta: [second]}\n"
             "  pool: {slots: " + str(size) + ", slot_bytes: 64}")
        p = subprocess.run(cmd, capture_output=True, text=True, timeout=8)
        assert p.returncode == status, (p.stderr, p.stdout)
        if not status:
            assert json.loads(p.stdout.splitlines()[-1])["completed"] == 6
        else:
            assert not p.stdout and p.stderr


# Exercise both launch probe modes against the full one-window DAG.
root = Path(__file__).resolve().parents[1]
sys.dont_write_bytecode = True
sys.path.insert(0, str(root / "benchmarks"))
import deployment_launch as launch

with TemporaryDirectory() as tmp:
    fixture = Path(tmp)
    (fixture / "bin").mkdir()
    (fixture / "bin/edge_dag").symlink_to(Path(sys.argv[1]).resolve())
    (fixture / "applications").symlink_to(root / "applications")
    sessions = set()
    for traced in (False, True):
        row = launch.run(fixture, 1, traced)
        launch.validate(row, 1, traced, sessions)
        for change in ("session", "worker", "count", "code", "mode", "lead", "order"):
            if not traced and change in ("lead", "order"):
                continue
            bad = copy.deepcopy(row)
            if change == "worker":
                bad["workers"][-1]["activation_us"] += 1
            elif change == "count":
                bad["summary"]["tasks"] -= 1
            elif change == "code":
                bad["code"] = 3 - row["code"]
            elif change == "lead":
                bad["summary"]["launch_us"]["ready"] += 1
            elif change == "order":
                bad["summary"]["launch_us"]["expanded"] = bad["before_us"] - 1
            try:
                launch.validate(bad, 1, traced ^ (change == "mode"), sessions if change == "session" else set())
            except ValueError:
                continue
            raise AssertionError(f"accepted inconsistent launch record: {change}")
