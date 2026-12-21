# 同刻源通道定时等待与车辆状态发布

**严格计时通过 16/72，满载 0/24。** 满载完整审计中，IMU 省略了 525 次独立通知。车辆状态回执与发布的 P99 在两批中方向相反。只采回执时，满载控制缺输入从 129 增至 230。保留原策略，新选项默认关闭。

## 负载与对照

Release `8a67f35`，普通调度，本机 CPU 12–19。运行 100 ms [DAG](../applications/autodrive/dag.yaml)、[部署](../applications/autodrive/deployment.yaml)和 [Mock](../applications/autodrive/mock.yaml)。每批在 0、4、8 个竞争进程下各跑 ABBA，第二批交换进程配置。与编译、磁盘接管和主机回归分开，期间有离线校验和文档操作，未固定背景负载。

- [timer-brief](../applications/autodrive/processes-receipt-timer-brief.yaml) 对车辆状态使用定时等待，保留 GNSS 窗内提前 40 微秒的派发策略。[timer-coincident](../applications/autodrive/processes-receipt-timer-coincident.yaml) 只增加 `stream_peer_timer_lane: imu_io`。两个通道独立监督和授权。只有到期且持邮箱锁复核时正等待该命令，才允许省略通知。
- 完整审计（locks）每次 20 窗，只采回执（receipts）每次 40 窗，关闭额外采样（plain）每次 20 窗。每组每侧 12 次。基线三组分别通过 3、3、5 次，实验组分别通过 1、1、3 次。零竞争合计 14/24，半载 2/24，满载 0/24。56 次失败保留退出码 3。
- 对[六批摘要](stream-coincident-trials.json)核验原始回执、探针和输入哈希。全量重算时按窗口、域和窗内相对预约核对每一条 IMU 交接，窗首排除。实验组符合条件的派发在零竞争、半载、满载分别为 795、794、793 次，其中 51、81、525 次省略通知。其余同刻交接正常通知。所有不匹配的已派发 IMU 均保留通知，基线没有省略 IMU 通知。摘要中的 `imu_signals` 分开记录预约、实际信号、定时等待、未派发和错槽。已派发也可能错过领取时限。

## 回执和发布

每行 4 次运行。完整审计每行有 800 个车辆状态绑定，只采回执每行 1,600 个。未发、迟交、错槽对应车辆状态，迟交对最早消费时限去重。IMU 和 GNSS 两列均为错槽。斜线为正序与反序，回执和发布列为已发布实例完成至回执处理、完成至发布的 P99，单位微秒。未采集用“—”表示。

| 采样 | 布局 | 竞争 | 未发 | 迟交 | 错槽 | IMU | GNSS | 控制缺输入 | 合计 | 回执 | 发布 |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| locks | timer-brief | 0 | 2 | 0 | 2 | 2 | 2 | 17/17 | 34 | 44/49 | 48/56 |
| locks | timer-coincident | 0 | 2 | 0 | 2 | 11 | 1 | 17/10 | 27 | 55/76 | 60/94 |
| locks | timer-brief | 4 | 0 | 0 | 0 | 8 | 0 | 11/11 | 22 | 98/71 | 106/75 |
| locks | timer-coincident | 4 | 4 | 0 | 3 | 8 | 2 | 19/31 | 50 | 117/103 | 121/106 |
| locks | timer-brief | 8 | 8 | 4 | 7 | 14 | 1 | 108/42 | 150 | 26/662 | 28/663 |
| locks | timer-coincident | 8 | 5 | 4 | 4 | 16 | 0 | 25/59 | 84 | 935/33 | 935/33 |
| receipts | timer-brief | 0 | 3 | 0 | 3 | 0 | 0 | 0/3 | 3 | 50/72 | 57/76 |
| receipts | timer-coincident | 0 | 2 | 0 | 2 | 8 | 1 | 11/18 | 29 | 51/73 | 73/78 |
| receipts | timer-brief | 4 | 5 | 1 | 5 | 9 | 2 | 36/20 | 56 | 92/85 | 99/88 |
| receipts | timer-coincident | 4 | 2 | 0 | 2 | 8 | 0 | 24/3 | 27 | 112/94 | 117/103 |
| receipts | timer-brief | 8 | 9 | 3 | 6 | 16 | 2 | 62/67 | 129 | 30/22 | 33/23 |
| receipts | timer-coincident | 8 | 11 | 6 | 8 | 23 | 1 | 128/102 | 230 | 27/26 | 29/27 |
| plain | timer-brief | 0 | — | — | 0 | 0 | 0 | 0/0 | 0 | — | — |
| plain | timer-coincident | 0 | — | — | 1 | 1 | 0 | 0/1 | 1 | — | — |
| plain | timer-brief | 4 | — | — | 8 | 11 | 0 | 35/43 | 78 | — | — |
| plain | timer-coincident | 4 | — | — | 2 | 2 | 1 | 1/18 | 19 | — | — |
| plain | timer-brief | 8 | — | — | 1 | 4 | 0 | 15/19 | 34 | — | — |
| plain | timer-coincident | 8 | — | — | 1 | 4 | 0 | 29/17 | 46 | — | — |

完整审计满载时，未发从 8 降至 5，迟交均为 4。只采回执时，未发从 9 增至 11，迟交从 3 增至 6。关闭额外采样后，半载控制缺输入从 78 降至 19，满载从 34 增至 46。只采回执的满载发布 P99 分别为 33/23 和 29/27，已发样本的分位数不能覆盖未发和错槽。

## 通知与缺失输入

本轮满载完整审计的四个批次与布局组合中，已发布车辆状态回执排队和同进程派发通知重叠的最大值均为 0 微秒。未复现[上一轮](STREAM_PEER_RELEASE.zh-CN.md)的通知重叠。两侧各有 6 次排队达到 50 微秒。实验侧 2 次在观察回调期间入队、3 次在计时等待期间入队、1 次在监督检查期间入队。正序实验组排队最大 2,716 微秒，其中 2,714 微秒与解锁区间重叠。反序实验组最大 732 微秒，观察回调返回前占 726 微秒。这些是重叠区间，不能由此推断锁本身耗时。后续应区分派发线程被抢占、回调耗时与实际锁等待。

完整审计共 96 个独立根实例，涉及 367 次控制缺输入。每格为独立根实例 / 受影响的控制实例，只追溯首个缺失输入。同刻按相对车辆状态的绝对预约判断。

| 采样 | 布局 | 竞争 | 车辆状态 | 同刻 IMU | 其他 IMU | GNSS | 定位 | 其他 | 控制合计 |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| locks | timer-brief | 0 | 2/2 | 0/0 | 0/0 | 2/32 | 0/0 | 0/0 | 34 |
| locks | timer-coincident | 0 | 1/1 | 1/10 | 0/0 | 1/16 | 0/0 | 0/0 | 27 |
| locks | timer-brief | 4 | 0/0 | 1/10 | 2/2 | 0/0 | 0/0 | 1/10 | 22 |
| locks | timer-coincident | 4 | 3/13 | 0/0 | 5/5 | 2/32 | 0/0 | 0/0 | 50 |
| locks | timer-brief | 8 | 9/26 | 0/0 | 13/13 | 2/32 | 15/59 | 2/20 | 150 |
| locks | timer-coincident | 8 | 5/23 | 0/0 | 14/14 | 1/16 | 13/21 | 1/10 | 84 |

## 第二批对原始排队记录的复查

使用相同的两批完整审计记录重新核对 24 次运行。去掉新增的 `dispatcher_intervals` 后，车辆状态、IMU、GNSS 的全部发布统计与先前归档逐项相等。本次只追加[满载车辆状态长排队的 12 条明细](stream-queue-intervals.json)。每条明细以原批次、运行编号、回执文件 SHA-256 和生产者实例定位，排队下限沿用 50 微秒。

| 派发器阶段 | 实例数 | 队列等待范围（微秒） | 整段线程 CPU 范围（纳秒） | 观察到主动切换的区间 | 观察到被动切换的区间 |
|---|---:|---:|---:|---:|---:|
| 计时等待 | 6 | 61–2,684 | 1,658–2,401 | 6 | 0 |
| 解锁 | 4 | 662–2,716 | 2,140–2,359 | 0 | 4 |
| 观察回调 | 2 | 726–932 | 3,958–7,129 | 0 | 2 |

4 次解锁至返回与排队分别重叠 2,088、2,714、660、1,883 微秒。每段解锁只消耗约 2 微秒线程 CPU，且均有被动切换。2 次观察回调对应的测量段也均有被动切换。6 次计时等待的主动切换可能来自正常阻塞。计数器覆盖整个测量段，无法定位切换相对于入队的时刻。应进一步核对工作线程发通知、派发线程从等待返回以及重新取得调度锁的先后顺序，再选择调度优化。

在 Edge 根目录复核归档关联和裁剪结果。输出按阶段、主动和被动切换次数分组。

```sh
python3 -B - <<'PY'
import json
from collections import Counter
from pathlib import Path

original = json.loads(Path("review/stream-coincident-trials.json").read_text())
rows = json.loads(Path("review/stream-queue-intervals.json").read_text())
seen = set()
totals = Counter()
for row in rows:
    batch = original[row["batch"]]
    attempt = batch["runs"][row["run"]]
    key = row["batch"], row["run"], row["producer"]
    assert key not in seen and row["producer"].split("/")[0] == "vehicle_status"
    seen.add(key)
    assert attempt["sha256"] == row["run_sha256"] and attempt["load"] == 8
    assert batch["profiles"][attempt["deployment"]] == row["layout"]
    assert row["queue_us"] == row["acquired_us"] - row["queued_us"] >= 50
    assert row["span_us"] == row["end_us"] - row["begin_us"]
    assert row["overlap_us"] == max(0, row["end_us"] - row["queued_us"])
    assert 0 <= row["until_return_us"] <= row["overlap_us"] <= row["queue_us"]
    activity = row["activity"]
    assert 0 <= activity["cpu_ns"] < (row["span_us"] + 1) * 1000
    totals[row["phase"], activity["voluntary"], activity["involuntary"]] += 1
print(totals)
PY
```

## 复核

以下为完整审计正序。反序交换两个进程配置。只采回执改用 `--audit-receipts --windows 40`。关闭额外采样时去掉审计开关，保留 20 窗。每次使用新的输出目录。

```sh
p=applications/autodrive
out=$(mktemp -d build/coincident-review-XXXXXXXX)
python3 -B benchmarks/stream_pressure.py build/edge_process_receipts \
  "$p/dag.yaml" "$p/deployment.yaml" "$p/deployment.yaml" "$p/mock.yaml" \
  "$p/processes-receipt-timer-brief.yaml" "$out/a" \
  --processes-b "$p/processes-receipt-timer-coincident.yaml" \
  --cpus 12,13,14,15,16,17,18,19 --windows 20 --audit-locks
python3 -B benchmarks/stream_publication.py "$out/a" vehicle_status --queue-threshold-us 50
python3 -B benchmarks/stream_impact.py "$out/a" control --peer vehicle_status
```

完整审计后按原始派发日志复核 IMU 唤醒。第二个参数是实验侧，正序为 `b`，反序为 `a`。输出依次为竞争进程数、布局、通知方式和数量。两批合计 525 次满载定时等待，另有 268 次满载同刻普通通知。

```sh
python3 -B - "$out/a" b <<'PY'
import json
import sys
from collections import Counter
from pathlib import Path
sys.path.insert(0, "benchmarks")
from stream_pressure import summarize

root = Path(sys.argv[1])
experiment = sys.argv[2]
batch = json.loads((root / "results.json").read_text())
assert batch["audit_locks"]
observed = Counter()

def check(index, log):
    run = batch["runs"][index]
    status = {(c["window"], c["domain"], offset)
              for task, offset, _, c in log if task.rsplit("/", 1)[0] == "vehicle_status"}
    for task, offset, _, command in log:
        if task.rsplit("/", 1)[0] != "imu":
            continue
        same = offset > 0 and (command["window"], command["domain"], offset) in status
        if command.get("timer_wake"):
            assert same and run["deployment"] == experiment and command["dispatched_us"] >= 0
        if same and command["dispatched_us"] >= 0:
            kind = "timer" if command.get("timer_wake") else "signal"
            observed[run["load"], run["deployment"], kind] += 1

assert summarize(root, batch, on_dispatch=check) == batch["groups"]
for key, count in sorted(observed.items()):
    print(*key, count)
PY
```
