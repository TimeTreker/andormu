"""Exercise the actual Edge CLI, including cross-window port values and JSONL."""

from collections import Counter
import json
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory


exe, app = sys.argv[1], Path(sys.argv[2])


def demo(folder, profile, windows=3, *, expect_error=None, extra=()):
    command = [exe, "demo", folder / "dag.yaml", folder / "deployment.yaml",
               profile, "--windows", str(windows), *extra]
    result = subprocess.run(command, text=True, capture_output=True, timeout=10)
    if expect_error is not None:
        assert result.returncode != 0 and not result.stdout, result
        assert expect_error in result.stderr, result.stderr
        return
    assert result.returncode == 0, result.stderr
    rows = {}
    for line in result.stdout.splitlines():
        r = json.loads(line)
        assert r["mock"] is True and r["output"] and r["type"]
        assert r["task"] not in rows
        parents = [rows[key] for key in r["inputs"].values()]
        assert all(p["planned_us"] < r["planned_us"] for p in parents)
        assert r["oldest_sample_us"] == min(
            (p["oldest_sample_us"] for p in parents), default=r["planned_us"])
        rows[r["task"]] = r
    return rows


profile = app / "mock.yaml"
rows = demo(app, profile)
assert len(rows) == 232
counts = Counter(key.split("/")[0] for key in rows)
assert counts == {"imu": 60, "gnss": 3, "vehicle_status": 30, "localization": 60,
                  "camera": 6, "lidar": 6, "image_preprocess": 6, "point_cloud_preprocess": 6,
                  "object_detection": 6, "lane_detection": 6, "detection_3d": 6,
                  "sensor_fusion": 6, "prediction": 6, "planning": 3, "control": 22}
for k in range(60):
    pose = rows[f"localization/{k}"]["output"]
    assert pose["yaw_rate_mrad_s"] == rows[f"imu/{k}"]["output"]["yaw_rate_mrad_s"]
    assert pose["lon_e7"] == rows[f"gnss/{k//20}"]["output"]["lon_e7"]
    assert pose["speed_mm_s"] == rows[f"vehicle_status/{k//2}"]["output"]["speed_mm_s"]
for k in range(8, 30):
    row = rows[f"control/{k}"]
    plan = (k-8)//10
    assert row["inputs"] == {"chassis": f"vehicle_status/{k-1}", "ego": f"localization/{2*k-1}",
                             "trajectory": f"planning/{plan}"}
    data = row["output"]
    assert data["test_only"] == 1 and data["request_id"] == k and data["plan_id"] == plan
    assert data["speed_mm_s"] == rows[f"vehicle_status/{k-1}"]["output"]["speed_mm_s"]
    assert data["target_speed_mm_s"] == rows[f"planning/{plan}"]["output"]["target_speed_mm_s"]
    assert data["yaw_rate_mrad_s"] == rows[f"imu/{2*k-1}"]["output"]["yaw_rate_mrad_s"]
    assert rows[f"planning/{plan}"]["output"]["tracks"] == rows[f"detection_3d/{plan*2}"]["output"]["obstacles"]

with TemporaryDirectory() as directory:
    folder = Path(directory)
    mock = folder / "mock.yaml"
    base = profile.read_text()
    mock.write_text(base.replace("[2, 3, 2, 1]", "[-9]"))
    altered = demo(app, mock, 1, extra=("--slowdown", "2"))
    assert altered["control/8"]["output"]["yaw_rate_mrad_s"] == -9
    assert rows["control/8"]["output"]["yaw_rate_mrad_s"] == 1
    for before, after, error in (
            ("revision: 1", "revision: 2", "revision mismatch"),
            ("imu.measure:", "absent:", "missing mock"),
            ("inertial.yaw_rate_mrad_s", "inertial.missing", "unknown mock input"),
            ("inertial.yaw_rate_mrad_s", "0", "unused mock input"),
            ("[2, 3, 2, 1]", "[]", "empty mock cycle"),
            ("test_only: 1", "test_only: 1.2", "unknown mock input")):
        mock.write_text(base.replace(before, after))
        demo(app, mock, expect_error=error)
    demo(app, profile, 0, expect_error="positive integer")

    # No driving-specific names, modules, task counts or rates are required.
    header = "apiVersion: andormu.edge/v1\nname: meter\nrevision: 5\n"
    (folder / "dag.yaml").write_text(header + """kind: DAG
spec:
  nodes:
    sense: {operator: measure, source: true, output: Value, period: 2000, budget: 100, deadline: 200}
    read:
      operator: display
      output: Text
      period: 2000
      phase: 500
      budget: 100
      deadline: 200
      inputs: {raw: {from: sense, type: Value, max_age: 500}}
""")
    (folder / "deployment.yaml").write_text(header + """kind: Deployment
spec:
  clock_epoch: 3
  calibration: 4
  window_us: 4000
  lanes: {sense: cpu, read: cpu}
""")
    mock.write_text(header + """kind: Mock
spec:
  operators:
    measure: {sequence: tick, reading: [-3, 10, 4]}
    display: {displayed: raw.reading, id: raw.sequence}
""")
    readings = demo(folder, mock, 2)
    assert readings["read/3"]["output"] == {"displayed": -3, "id": 3}
