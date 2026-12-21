# 连续两个在途标记的独立预写

## 试验设计

上一批在第 4 窗观察到正文同步尖峰，部分同时发生在下一窗标记预写也较慢的尝试中。本轮只移动匿名标记的写入和同步，检查省掉第 4 窗一次预写对正文与授权的影响，也检查前一窗支付双份预写后是否发生退化。

- 对照采用[单次预写](../applications/autodrive/processes-page-hint-seal.yaml)。实验采用[双标记预写](../applications/autodrive/processes-page-paired-intent.yaml)。本机支持匿名文件。实验侧主组在奇数窗为两个后继版本各自写入并同步一个 4 KiB 标记，在偶数窗复用第二个文件。第 4 窗提交所用的当前标记已在第 3 窗预写，并在第 4 窗获准执行前持久化发布。第 4 窗省略的是为第 5 窗重新预写的工作。
- 主组在同一租约下准备文件，所有者变更后丢弃未发布的匿名标记。备组仍然独立准备其目标版本。正文和封存字节各自同步，目录同步、对账、退出回收、原时钟和逐域许可保持不变。
- Release `b888752`，普通调度，本机 ext4 私有目录。[100 毫秒 DAG](../applications/autodrive/dag.yaml)、[部署](../applications/autodrive/deployment-startup.yaml)和 [Mock](../applications/autodrive/mock.yaml)。预写偏移 72.5 毫秒，规划提示和首次启动偏差上限均为 1,000 微秒。只退出测试进程。与编译、压力试验和全量回归分开，期间有少量离线读数和文档操作。背景负载未固定。
- 两批各 192 次，目标为第 3 至 6 窗。同目标相邻配对，轮换先后，第二批交换布局。时长均为微秒，P99 按最近秩计算，中位数取中间值或中间两项的均值。慢同步按至少 2,000 微秒统计，长排队按至少 100 微秒统计，两者只作诊断。

## 按时接管 23/384，未通过

110 次因计时未到达目标提交。其余 274 次中，251 次拒绝，23 次按时接管。下表为按时接管 / 到达目标提交。每侧每个目标分配 48 次，所有失败保留在验收分母内。

| 预写 | 正序 | 反序 | 第 3 窗 | 第 4 窗 | 第 5 窗 | 第 6 窗 | 合计 |
|---|---:|---:|---:|---:|---:|---:|---:|
| 单次 | 9/73 | 3/60 | 4/36 | 5/34 | 1/34 | 2/29 | 12/133 |
| 双标记 | 8/76 | 3/65 | 8/36 | 1/37 | 0/34 | 2/34 | 11/141 |

同一目标的 192 对中，1 对均通过，11 对仅单次通过，10 对仅双标记通过，170 对都未通过。**保持默认单次预写**。实验侧更多尝试到达目标，但接管成功数和第 4 窗正文尾时延均未稳定改善。

## 预写工作与第 4 窗

按已提交的窗口统计。实验侧记录 387 次双标记预写和 300 次复用。预写阶段合计耗时只计两次匿名文件同步之和，第二次同步是其中一部分。复用窗没有新匿名文件同步，原有标记核验和目录同步照常执行。部分额外标记在测试主进程退出或后继未成功提交时没有对应的复用记录，不能从两者差值推断泄漏。

| 预写 | 提交窗数 | 含新预写 | 新预写同步中位 / P99 | 合计至少 2 ms | 排空后请求准备到收集最大值 |
|---|---:|---:|---:|---:|---:|
| 单次 | 639 | 639 | 1,261 / 2,260 | 15 | 32 |
| 双标记 | 687 | 387 | 1,984 / 4,300 | 192 | 38 |

实验侧第二次同步的中位为 719，P99 为 1,433，最大 1,786。相同目标、相同保存版本且两侧均有记录的 526 对中，预写同步合计至少 2 ms 的次数从 13 增至 157。更多工作集中在奇数窗。两侧均未发现收集前等待达到 2 ms。

下表只取第 4 窗。“间隔”从规划线程完成本窗准备与核验起，至本窗正文开始同步为止。复用时，原文件在更早的窗口已经完成同步，该间隔不代表文件存续时长。

| 预写 | 提交 | 第 4 窗新预写 | 间隔中位 | 正文同步中位 / P99 / 最大 | 正文至少 2 ms |
|---|---:|---:|---:|---:|---:|
| 单次 | 100 | 100 | 22,414 | 500 / 800 / 5,238 | 1 |
| 双标记 | 110 | 0 | 23,907 | 508 / 1,431 / 3,141 | 1 |

- 第 4 窗在两侧都提交的 81 对里，慢正文各 1 次，分属不同尝试。单次预写侧的慢正文是退出目标。双标记侧的慢正文发生在复用窗，提交时已无余量继续授权。两次的同步线程 CPU 分别为 143.933 和 96.161，均观察到主动切换。
- [前一批](STREAM_RETIRING_HINT.zh-CN.md)的 169/223 次慢正文在本轮对照侧也未重现。背景负载、文件系统和设备状态未固定，不能把跨批次变化算作这次代码改动的收益。

## 主组规划与目录

| 预写 | 交接 | 规划排队中位 / P99 | 至少 100 微秒 | 目录中位 / P99 / 最大 | 目录至少 2 ms | 授权检查时无余量 |
|---|---:|---:|---:|---:|---:|---:|
| 单次 | 506 | 2 / 11 | 0 | 838 / 1,783 / 4,803 | 4 | 17 |
| 双标记 | 546 | 2 / 30 | 2 | 836.5 / 1,635 / 2,049 | 1 | 16 |

按同一目标和交接版本得到 426 对。主组慢目录从 3 次降到 1 次，授权时无余量从 9 次增到 11 次。未达到同版本的样本仍纳入总体验收。

## 备组剩余时间

只取记录了备组意图目录同步的 195 次。下表前五个时刻都是距原定激活时刻的余量中位数，耗时与余量分别统计。

| 预写 | 次数 | 主组提交后 | 回收工作进程后 | 核验后 | 恢复后 | 进入目录同步时 | 目录同步耗时中位 / P99 | 同步期间越界 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 单次 | 98 | 2,621.5 | 886 | 490.5 | 404.5 | 316.5 | 559.5 / 1,267 | 78 |
| 双标记 | 97 | 2,629 | 901 | 517 | 429 | 344 | 553 / 3,589 | 78 |

9 次进入同步前已超时，156 次在同步期间越界，7 次在同步结束时还有余量但后续失败，23 次通过。仅 2 次备组目录同步达到 2 ms。全部到达目标的 274 次中，旧主退出中位为 1,213 和 1,223，工作进程回收中位为 411 和 431。后续应同时检查进入目录前已用掉的余量和同步本身的耗时。所有旧进程退出、独占和恢复屏障仍须满足。

## 从主组提交余量复查退出和目录同步

第二轮用原始 384 条记录重算，未增加磁盘试验。按主组完成目标提交时剩余的微秒数分组，保留进入备组恢复之前失败的尝试。110 次没有完成目标提交，不给它们推算提交余量。表中“无目录记录”均为此次试验中未到达该屏障的尝试。工具对旧版本缺失的读数也作缺测处理。

| 提交后余量 | 提交 | 无目录记录 | 进入时已过期 | 同步期间越界 | 随后拒绝 | 通过 | 主组提交至回收完成中位 | 目录同步中位 | 同步结束余量不足的差额中位 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| ≤0 | 1 | 1 | 0 | 0 | 0 | 0 | 1599 | — | — |
| 1–2000 | 30 | 30 | 0 | 0 | 0 | 0 | 1685 | — | — |
| 2001–2500 | 82 | 37 | 8 | 37 | 0 | 0 | 1748 | 536 | 418 |
| 2501–2750 | 124 | 11 | 1 | 100 | 5 | 7 | 1725.5 | 560 | 287 |
| 2751–3000 | 34 | 0 | 0 | 18 | 2 | 14 | 1690.5 | 552 | 192.5 |
| >3000 | 3 | 0 | 0 | 1 | 0 | 2 | 1806 | 564 | 91 |

回收完成耗时统计全部已提交的尝试，包含观察、旧主退出和子进程回收。目录同步列只统计到达屏障的尝试。最后一列只取同步结束余量 ≤0 的记录，差额为 1 减去有符号余量。这个差额只够让该检查点有正余量，后续逐域授权和首次启动仍需时间。

在 2501–2750 微秒组中，100 次同步期间越界的记录与 7 次通过的记录分别有以下中位数。各列独立计算，不能相加还原某一条记录。

| 结果 | 提交后余量 | 观察 | 旧主退出 | 工作进程回收 | 回收后至目录开始 | 进入同步余量 | 同步耗时 | 结束余量 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 同步期间越界 | 2623.5 | 86 | 1201 | 468.5 | 579.5 | 313.5 | 563.5 | −284.5 |
| 通过 | 2708 | 75 | 1110 | 241 | 578 | 668 | 497 | 111 |

本批进入目录前就已有明显差异。再对[退出采样](STREAM_RETIRING_HINT.zh-CN.md)、[提前链接](STREAM_PRELINK.zh-CN.md)、[规划等待](STREAM_PLANNER_PARK.zh-CN.md)三份旧记录复算，相同余量组中越界与通过的旧主退出中位数分别为 1233/967、1356.5/1137、1212/1044 微秒。通过样本仅 5、1、12 条。工作进程回收的差异方向在批次间并不一致。下一步先检查旧主提交至退出通知、通知至回收的分段，区分进程退出与工作进程回收。不能据上述分组推断提早释放租约可以安全接管。

在 Edge 根目录复查。`stream_boundary.py --slack` 的 `commit_margin_us` 在每个版本下输出同样分组。下列脚本合并两种布局和所有版本后再算中位数。

```sh
python3 -B - <<'PY'
import json
import sys
from collections import Counter, defaultdict
from pathlib import Path
from statistics import median
sys.path.insert(0, "benchmarks")
from stream_boundary import summarize, slack_path, commit_margins
lines = Path("review/stream-paired-intent-trials.jsonl").read_text().splitlines()
reports = list(summarize(lines, trace_slack=True, exits=True))
source = iter(map(json.loads, lines))
rows, cuts = [], Counter()
samples = defaultdict(list)
for report in reports:
    header = next(source)
    assert header["max_first_start_us"] == 1000
    for _ in range(header["rounds"]):
        trial = next(source)
        path = slack_path(trial)
        if not path:
            cuts["no_cut"] += 1
            continue
        marker = None
        if "standby_intent" in trial:
            marker = {k: path["restore"]-trial["standby_intent"][k+"_us"]
                      for k in ("directory_begin", "directory_end")}
            key = ("expired" if marker["directory_begin"] <= 0 else
                   "crossed" if marker["directory_end"] <= 0 else
                   "passed" if trial["passed"] else "after")
            if 2500 < path["save"] <= 2750:
                samples[key].append([path["save"], trial["observer_us"], trial["master_exit_us"],
                                     trial["worker_reap_us"], path["worker_reap"]-marker["directory_begin"],
                                     marker["directory_begin"], marker["directory_begin"]-marker["directory_end"],
                                     marker["directory_end"]])
        else:
            key = "untraced"
        cuts[key] += 1
        rows.append((path, trial["passed"], marker))
    next(source)
assert next(source, None) is None
assert sum(cuts.values()) == 384
print(cuts)
for label, group in commit_margins(rows).items():
    elapsed = group["elapsed"]
    print(label, group["observed"], group["outcomes"],
          [elapsed[k]["median_us"] if k in elapsed else None
           for k in ("observer", "master_exit", "worker_reap", "commit_to_reap", "directory", "shortfall")])
for key, values in sorted(samples.items()):
    print(key, len(values), list(map(median, zip(*values))))
PY
```

## 复核方法

在 Edge 根目录运行。第二批使用新目录并交换两个进程配置。每批都保留退出码 3。本轮[两批记录](stream-paired-intent-trials.jsonl)保留所有尝试和失败，批头补充运行顺序和布局名称。

```sh
p=applications/autodrive
out=$(mktemp -d build/paired-intent-review-XXXXXXXX)
python3 -B benchmarks/stream_takeover.py build/test_stream_takeover \
  "$p/dag.yaml" "$p/deployment-startup.yaml" "$p/mock.yaml" \
  "$p/processes-page-hint-seal.yaml" \
  --alternate-processes "$p/processes-page-paired-intent.yaml" \
  --directory "$out" --mode paired-layout --rounds 192 --max-first-start-us 1000 \
  > "$out/a.jsonl" 2> "$out/a.err"
python3 -B benchmarks/stream_boundary.py review/stream-paired-intent-trials.jsonl \
  --timing --slack --exits --sync-threshold-us 2000
```

下面的脚本重算第 4 窗的慢正文、备组进入目录同步时的中位余量和同步期间越界次数。

```sh
python3 -B - <<'PY'
import json
import sys
from collections import Counter, defaultdict
from pathlib import Path
from statistics import median
sys.path.insert(0, "benchmarks")
from stream_boundary import slack_path, summarize

lines = Path("review/stream-paired-intent-trials.jsonl").read_text().splitlines()
reports = list(summarize(lines, sync_threshold_us=2000))
source = iter(map(json.loads, lines))
fourth, margins, crossings = Counter(), defaultdict(list), Counter()
for report in reports:
    header = next(source)
    for _ in range(header["rounds"]):
        row = next(source)
        layout = header["layouts"][row["layout"]]
        if len(row.get("storage", [])) >= 4:
            file = row["barriers"]["save"][3]
            job = row["handoffs"][3] if len(row["handoffs"]) > 3 else None
            elapsed = job["prior_file_sync_us"] if job else row["file_sync_us"]
            assert file["file_end_us"] - file["file_begin_us"] in (elapsed, elapsed+1)
            fourth[layout, row["storage"][3]["intent_stage"], elapsed >= 2000] += 1
        if marker := row.get("standby_intent"):
            remaining = slack_path(row)["restore"]
            margins[layout].append(remaining - marker["directory_begin_us"])
            crossings[layout] += marker["directory_begin_us"] < remaining <= marker["directory_end_us"]
    print(next(source)["counts"])
print(fourth)
for name, values in margins.items():
    print(name, len(values), median(values), crossings[name])
PY
```
