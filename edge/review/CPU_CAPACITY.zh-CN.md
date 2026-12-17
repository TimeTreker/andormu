# CPU 轮询机会、剩余预算与容量准入

## 结论

在 8 个竞争进程与 Edge 共用 8 个逻辑 CPU 时，交接后错槽从 468 次降到 263 次，单通道最长连续交接后错槽从 4 次降到 2 次。超预算从 300 次升到 361 次。**两个版本在这个负载下都没有一次达到 99% 启动覆盖率。** 新版减少了部分交接失败，仍不满足严格计时要求。

这 361 次超预算中，有 34 次在回调入口已经用掉一半以上的预约时间。其余 327 次仍有至少一半时间可用。单靠启动门槛无法保证回调及时投递回执。需要在目标机上进一步区分回调耗时、被抢占时间和等锁时间。

## 方法

比较 458524f 与 b083e91 的 Release 构建。使用 [Mock DAG](../applications/autodrive/dag.yaml) 和[计算及内存负载](../applications/autodrive/load.yaml)。两版都将自适应提前唤醒设为 200 到 500 µs，最多两个工作线程轮询。节点沿用默认最小剩余时间 1 µs。配对试验关闭 CPU 准入，保证两版读同一份部署。另用[受限部署](../applications/autodrive/deployment-limited.yaml)单独测量准入。两种部署使用相同的预约、绑定和负载。

Xeon w9-3475X 开发机，Linux 7.0.0-48-generic，普通优先级。仅测试进程和竞争进程使用逻辑 CPU 12 到 19。主机仍有其他工作，未独占核心。每次运行 20 个窗口，共 2 秒、1592 项预约和 280 个同刻组。配对测量分两批，每批每档 4 轮，每轮交替版本顺序。准入测量另做 4 轮。保留所有严格计时失败的运行。

[64 次逐次数据](cpu-capacity.json)包含二进制与部署文件哈希、计划指纹、静态预约摘要以及原始回执文件哈希。`batch` 的 pair 和 repeat 是两批配对测量，limit 是单独测量。base_alternate 表示旧版，alternate 表示新版。用 3a353f9 的[脚本](../benchmarks/cadence/groups.py)复核全部回执、负载、时序和分位数。`overruns_after_half_spent` 另按超预算记录中 `2 × (started_us − planned_us) > slot_end_us − planned_us` 统计。

## 配对结果

每行每版合计 12736 项预约。表中均为旧版 → 新版。连续次数取单通道、单次运行内最长的一段，只考虑已经交接的命令。派发前拒绝不计数，进入回调即清零。交接后错槽也可能由唤醒延迟或调度抢占导致，这一指标无法单独确定原因。

| 竞争进程 | 完成 | 派发前错槽 | 交接后错槽 | 最长连续 | 超预算 | 超任务期限 | 严格通过次数 |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 4 | 12288 → 12521 | 5 → 3 | 84 → 63 | 4 → 1 | 23 → 16 | 8 → 4 | 1 → 0 |
| 7 | 11941 → 12126 | 29 → 33 | 166 → 151 | 2 → 2 | 18 → 48 | 6 → 21 | 0 → 0 |
| 8 | 9350 → 9768 | 168 → 139 | 468 → 263 | 4 → 2 | 300 → 361 | 181 → 182 | 0 → 0 |

先分别求每次运行已启动任务的启动偏差 P99，再取 8 次的中位数。CPU 时间为探针进程的中位数，不含竞争进程。未启动任务可能让分位数显得偏低，另列全体预约中至少 99% 实际启动的运行次数。

| 竞争进程 | 已启动任务 P99 µs | CPU ms | 达到 99% 启动覆盖次数 | 未全启动组数 |
| ---: | ---: | ---: | ---: | ---: |
| 4 | 332.5 → 282 | 685.0 → 663.9 | 4 → 2 | 222 → 108 |
| 7 | 646.5 → 670.5 | 581.9 → 598.5 | 1 → 1 | 374 → 266 |
| 8 | 1020 → 997 | 610.4 → 583.5 | 0 → 0 | 1206 → 1202 |

两批波动明显。4 个竞争进程时，首批交接后错槽为 2 → 14，复测为 82 → 49。8 个竞争进程时，两批分别为 258 → 123 和 210 → 140。不能据此承诺所有负载下的延迟都有改善。

## 准入与故障注入

受限部署每个调度器允许 6 个在途任务，启动时要求额外 2 个逻辑 CPU。只允许 7 个 CPU 时，在执行前拒绝启动。正常负载每档共 6368 项预约，以下为单独测量，不能用来推断开启准入带来的性能差异。

| 竞争进程 | 完成 | 在途峰值 | 容量拒绝 | 交接后错槽 | 超预算 | 严格通过次数 |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 0 | 6336 | 6 | 0 | 8 | 3 | 2 |
| 4 | 5828 | 6 | 0 | 136 | 38 | 0 |
| 7 | 6175 | 6 | 0 | 39 | 10 | 0 |
| 8 | 6200 | 6 | 0 | 23 | 11 | 0 |

正常测量没有触发容量拒绝。另用[阻塞回调](../tests/cpu_schedule.cpp)和[本地及跨进程延迟注入](../tests/dag_trial.py)验证容量耗尽。把上限设为 1，首个回调延迟 80 ms，在 60 ms 时到期的独立任务被拒绝，后续预约恢复。超预算和超期通知均不释放名额。[预算边界测试](../tests/timing_events.cpp)验证剩余 4 µs 可启动、3 µs 拒绝。[Master 复核测试](../tests/runtime_timing.cpp)检查不一致的事件和回执。

## 回调阶段复测

另用 [Linux 工作线程计时](../docs/QUALIFICATION.zh-CN.md#区分执行抢占与回执投递)在 8 个竞争进程下运行新版。参数与配对测试相同，开启 `--worker-time`，只运行候选程序。[8 轮记录](worker-time.json)中，12736 项预约有 9060 项启动，共 427 次超预算。其中 1 次在回调入口前越界，28 次在回调内越界，398 次在返回后至回执投递之间越界。8 轮均未通过严格计时检查。这里的计数不能用于重分类前面未插桩的 361 次超预算。

各轮 P99 的中位数分别为领命到入口 2 µs、回调经过时间 289.5 µs、回调线程 CPU 时间 288197.5 ns、返回至投递 2320 µs。最后一段包括封装、抢占和获得调度锁的等待。单看这些时间无法断定具体原因。进一步优化应保持真实投递时刻，避免把回调返回时刻当作可消费时刻。

## 复测

在 Edge 目录下运行。将原版 Release 程序放在 build/base/edge_dag，新版放在 build/edge_dag。每次复测使用新的输出目录。

```bash
sed 's/max_polling_workers: 6/max_polling_workers: 2/' applications/autodrive/deployment-adaptive.yaml > build/fair.yaml
for tag in pair repeat; do
  for n in 4 7 8; do
    taskset -c 12-19 python3 benchmarks/cadence/groups.py build/base/edge_dag build/edge_dag \
      --paired --only alternate --alternate build/fair.yaml --workers "$n" --windows 20 --rounds 4 \
      --raw "build/$tag-$n" > "build/$tag-$n.json"
  done
done
for n in 0 4 7 8; do
  taskset -c 12-19 python3 benchmarks/cadence/groups.py build/base/edge_dag build/edge_dag \
    --only alternate --alternate applications/autodrive/deployment-limited.yaml \
    --workers "$n" --windows 20 --rounds 4 --raw "build/limit-$n" > "build/limit-$n.json"
done
taskset -c 12-19 python3 benchmarks/cadence/groups.py build/base/edge_dag build/edge_dag \
  --only alternate --alternate build/fair.yaml --workers 8 --windows 20 --rounds 8 \
  --worker-time --raw build/meter > build/meter.json
```
