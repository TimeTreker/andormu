# 车辆状态回执等待和 GNSS 激活

**严格计时通过 2/72，半载和满载均为 0/24。保持默认关闭等待前短轮询。** 完整审计、只采回执、关闭额外采样三组的满载控制缺输入都增加。车辆状态发布 P99 在正序和反序中变化方向相反。

## 对照条件

Release `91b085a`，普通调度，本机 CPU 12–19。在 [100 毫秒 DAG](../applications/autodrive/dag.yaml)、[部署](../applications/autodrive/deployment.yaml)和 [CPU Mock](../applications/autodrive/mock.yaml) 上比较两种配置。

- [timer-brief](../applications/autodrive/processes-receipt-timer-brief.yaml) 对车辆状态使用工作线程定时等待，保留 GNSS 窗内提前 40 微秒的派发策略。
- [park](../applications/autodrive/processes-receipt-park.yaml) 只新增 `receipt_park_spin_us: 8`。派发器首次准备定时等待后续预约、且车辆状态仍在途时，释放调度锁后先短轮询。首条回执和停止均能打断。需要阻塞时使用独立条件变量，记录准备重取调度锁和取得锁的时刻。预算按原等待决定计，不能超过命令槽尾和原定唤醒目标。未改变监督、授权或输入时限。
- 每种采样跑两批，第二批交换布局。每批按 0、4、8 个竞争进程各跑 ABBA。完整审计（locks）和关闭额外采样（plain）每次 20 窗，只采回执（receipts）每次 40 窗。六批串行，与编译和全量回归分开。期间有离线分析和 Git 操作，未固定背景负载。
- 两次通过都在 plain 正序零竞争组，两种配置各一次。其余 70 次都保留退出码 3。反序零竞争的 park 组有一次全图 172 次错槽，该次仍计入分母。每组时长和采样各异，只比较同一采样、负载下的两种布局。

## 错槽、缺输入与发布

每行 4 次运行。未发、迟交按跨进程绑定的车辆状态实例去重，迟交以最早消费时限为准。每行完整审计有 800 个绑定实例，只采回执有 1600 个。错槽依次列车辆状态、IMU、GNSS。控制缺输入按控制实例数计。回执和发布两列按已发布车辆状态的完成至处理、完成至发布耗时计算 P99，单位微秒，斜线前后是正序与反序。没有采样的列记为“—”。

| 采样 | 竞争 | 布局 | 未发 | 迟交 | 车辆错槽 | IMU | GNSS | 控制缺输入 | 回执 | 发布 |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| locks | 0 | timer-brief | 4 | 0 | 4 | 7 | 1 | 34 | 70/77 | 86/90 |
| locks | 0 | park | 4 | 0 | 4 | 6 | 2 | 58 | 73/58 | 88/80 |
| locks | 4 | timer-brief | 8 | 1 | 8 | 19 | 4 | 98 | 189/133 | 209/137 |
| locks | 4 | park | 7 | 0 | 7 | 13 | 2 | 53 | 167/146 | 177/148 |
| locks | 8 | timer-brief | 26 | 7 | 18 | 53 | 10 | 339 | 1181/51 | 1196/54 |
| locks | 8 | park | 27 | 8 | 17 | 82 | 13 | 447 | 837/1450 | 838/1451 |
| receipts | 0 | timer-brief | 1 | 0 | 1 | 4 | 0 | 13 | 99/61 | 112/72 |
| receipts | 0 | park | 4 | 0 | 4 | 1 | 0 | 4 | 79/52 | 88/66 |
| receipts | 4 | timer-brief | 21 | 1 | 21 | 56 | 1 | 218 | 125/117 | 130/122 |
| receipts | 4 | park | 25 | 0 | 25 | 74 | 3 | 264 | 141/121 | 148/129 |
| receipts | 8 | timer-brief | 23 | 5 | 12 | 109 | 5 | 439 | 83/63 | 84/64 |
| receipts | 8 | park | 21 | 9 | 15 | 73 | 4 | 461 | 67/721 | 77/723 |
| plain | 0 | timer-brief | — | — | 2 | 8 | 0 | 59 | — | — |
| plain | 0 | park | — | — | 15 | 148 | 4 | 151 | — | — |
| plain | 4 | timer-brief | — | — | 9 | 41 | 0 | 92 | — | — |
| plain | 4 | park | — | — | 9 | 29 | 2 | 98 | — | — |
| plain | 8 | timer-brief | — | — | 9 | 59 | 2 | 196 | — | — |
| plain | 8 | park | — | — | 11 | 56 | 3 | 265 | — | — |

只采回执时，满载未发 23 → 21，迟交 5 → 9，反序发布 P99 从 64 增至 723 微秒。完整审计的满载控制缺输入从 339 增至 447，只采回执从 439 增至 461，关闭额外采样从 196 增至 265。没有充分证据支持启用新配置。

## 重取调度锁

只统计实验侧具有分段读数、已发布的车辆状态回执。一次实际等待可以覆盖多个通道。这里按车辆状态实例计数。长排队沿用 50 微秒下限，三段分别是入队后到尝试取锁、等待调度锁、取锁后到进入派发循环的排队交集。若开始取锁早于入队，只计算入队后的部分。各段最大值可能来自不同回执。

| 竞争 | 有分段 | 调用条件等待 | 等待返回超时 | 长排队 | 取锁前最大 | 取锁中最大 | 取锁后最大 |
|---|---:|---:|---:|---:|---:|---:|---:|
| 0 | 441 | 317 | 2 | 9 | 186 | 1 | 10 |
| 4 | 459 | 342 | 3 | 59 | 288 | 1 | 109 |
| 8 | 223 | 220 | 4 | 5 | 1573 | 1 | 3 |

满载 park 有 8 次在定时等待中入队的长排队，其中 5 次具有分段读数。5 次均已调用条件等待，工作线程分别在入队后 2、2、7、1、2 微秒完成通知，派发器在入队后 830、148、1573、360、1443 微秒才开始重取调度锁。4 次条件等待返回超时。这里的返回状态可能包括线程重新获得运行机会之前的等待，不能据此断言通知丢失。普通定时等待仍只记录含重取锁的总时间。完整审计本身也会改变时序。

## 控制缺输入和跨域激活

满载完整审计中，两侧共 786 次控制缺输入，其中 332 次的首个缺失根实例为 GNSS。GNSS 每 100 毫秒才产生一个新样本，多个控制实例可能依赖同一根实例。以下按运行和根实例去重。每格为根实例数 / 受影响控制实例数。

| 布局 | 三域均晚 | 采集域已晚且至少一域及时 | 采集域接受时尚有余量，首次监督结束已晚 | 工作线程错槽 | 其他未发 |
|---|---:|---:|---:|---:|---:|
| timer-brief | 7/99 | 0/0 | 2/30 | 1/9 | 1/8 |
| park | 8/112 | 3/38 | 2/28 | 0/0 | 1/8 |

22 次派发错槽均为该域第一个决策，GNSS 预约相对提前交接的窗口起点为 3000 微秒。以原图的 500 微秒槽长、最少执行 1 微秒计算，接受激活偏差达到 500 微秒时已无合法启动机会。15 次在三个域最早记录接受激活时都已到达这一界限，共影响 211 次控制。其余 7 次中，3 次采集域在接受激活时也已到达界限，另 4 次在首次监督检查结束时已到达界限。

接受时刻在工作进程完成激活检查并重新持有调度锁后记录。本批无法从接收时间区分旧窗收尾、Ready 汇合、Master 发许可和接收调度的耗时。上一批同刻源两组完整审计的 24 次运行中，只有 1 个满载 GNSS 派发错槽根实例影响了控制，涉及 16 次缺输入。背景差异很大。下一轮优先分段采集三域交接，并复核不额外采样时的控制缺输入。

## 复核

在 Edge 根目录运行。下面演示完整审计正序。反序调换两个进程配置，其他采样分别改用 `--windows 40 --audit-receipts` 和 `--windows 20`。每次使用新目录。探针、配置与每次运行的 SHA-256、统计、长排队明细和首个缺失根实例的激活偏差保存在[六批摘要](stream-park-trials.json)。摘要不含完整逐实例日志。使用 `1e056a6` 的分析工具可从原始日志复算。

```sh
p=applications/autodrive
out=$(mktemp -d build/receipt-park-XXXXXXXX)
python3 -B benchmarks/stream_pressure.py build/edge_process_receipts \
  "$p/dag.yaml" "$p/deployment.yaml" "$p/deployment.yaml" "$p/mock.yaml" \
  "$p/processes-receipt-timer-brief.yaml" "$out/a" \
  --processes-b "$p/processes-receipt-park.yaml" \
  --cpus 12,13,14,15,16,17,18,19 --windows 20 --audit-locks
python3 -B benchmarks/stream_publication.py "$out/a" vehicle_status --queue-threshold-us 50
python3 -B benchmarks/stream_impact.py "$out/a" control --peer vehicle_status
```

直接复核摘要中的通过次数、分段和 GNSS 错槽归属。

```sh
python3 -B - <<'PY'
import json
from collections import Counter
from pathlib import Path
data=json.loads(Path("review/stream-park-trials.json").read_text())
passed=Counter()
for b in data.values():
    assert len(b["runs"])==12
    for r in b["runs"]:
        assert r["exit"] in (0,3)
        passed[r["load"]]+=int(r["exit"]==0)
print(passed)
for load in (0,4,8):
    c=Counter()
    detail=[]
    for name in ("locksa","locksb"):
        b=data[name]
        for g in b["publication"]:
            if g["load"]==load and g["node"]=="vehicle_status" and b["profiles"][g["deployment"]]=="park":
                c.update(g["counts"])
                detail.extend(v for v in g["slow_queue"]["dispatcher_intervals"] if "park" in v)
    print(load,c["park_observed"],c["park_wait_called"],c["park_timeout"],len(detail))
    for k in ("before","during","after"):
        times=[v["park"][k+"_relock_us"] for v in detail]
        print(k,max(times),sum(t>=50 for t in times))
    for v in detail:
        p=v["park"]
        assert p["parking_us"] is not None
        assert sum(p[k+"_relock_us"] for k in ("before","during","after"))==v["queue_us"]
        if load==8:
            print(v["queue_us"],v["worker_signal"]["end_us"]-v["queued_us"],p["timeout"])
counts=Counter()
for name in ("locksa","locksb"):
    b=data[name]
    for row in b["impact"]["missed_openings"]:
        run=b["runs"][row["run"]]
        if run["load"]!=8 or not row["root"].startswith("gnss/"):
            continue
        assert row["observed_domains"]==3 and row["rank"]==0 and row["offset_us"]==3000
        profile=b["profiles"][run["deployment"]]
        if row["outcome"]=="worker_miss":
            stage="worker"
        elif row["first_accepted_us"]>=500:
            stage="all_domains"
        elif row["accepted_us"]>=500:
            stage="owner"
        elif row["checked_us"]>=500:
            stage="through_check"
        else:
            stage="later"
        counts[profile,stage,"roots"]+=1
        counts[profile,stage,"consumers"]+=row["consumers"]
for key,total in sorted(counts.items()):
    print(*key,total)
PY
```
