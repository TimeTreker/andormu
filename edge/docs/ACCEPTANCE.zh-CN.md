# Edge 主机分级验收

在 Edge 目录启用 Linux YAML 构建。使用与应用同名、同修订的独立 [Acceptance 文件](../applications/autodrive/acceptance.yaml)。两个字段都必填。未知字段、重复键、多文档、未知等级及名称或修订不符在启动前拒绝。该文件只用于试验评分，不改变计划、运行时超时策略、检查点准入条件或生产发布门限。

```yaml
apiVersion: andormu.edge/v1
kind: Acceptance
name: autodrive
revision: 1
spec:
  timing: standard
  recovery: standard
```

## 多进程连续计时

```sh
p=applications/autodrive
build/edge_dag stream "$p/dag.yaml" "$p/deployment.yaml" "$p/mock.yaml" "$p/processes.yaml" \
  --windows 20 --acceptance "$p/acceptance.yaml" --audit
```

省略 `--acceptance` 保留原严格模式、输出格式和退出码。指定文件时必须给定正窗数，`--audit` 可省略。汇总中的 `timing_pass` 始终是严格结果，`acceptance.passed` 是选定档位的结果。退出 0 表示所选档位通过，3 表示有报告但未通过，1 或 2 表示运行或参数错误。中断导致窗口不完整时不能通过所选档位。

| timing | 本次运行的条件 |
|---|---|
| strict | 每个实例都完成且没有任何计时事件，包括预算警告 |
| functional | 所有实例都完成，允许按策略发布的预算警告 |
| standard | 完成率至少 99.9%，允许未完成数为总数整除 1,000 |
| high | 完成率至少 99.99%，允许未完成数为总数整除 10,000 |

完成要求 Runtime Master 确认有效终态。仅预算允许 `warn`，有警告但及时发布的实例仍计入完成。按计划实例计分，超时丢弃与缺输入均计入未完成，一次任务跨越多个时限只扣一次。另按事件在 `actions` 中保留每种动作的次数。回调失败、取消、没有计时依据且非缺输入的拒绝会计入 `blocking_failures`。这类失败、降级和停止在所有档位都阻止通过。失联、身份或回执校验失败仍走运行错误路径。

例如 1,592 个任务的 standard 档允许一次计时丢弃，high 档不允许丢弃。不得按显示百分比四舍五入，也不得跨次合并后判定通过。这些阈值是主机 Mock 试验目标。硬实时保证仍需目标平台、持续时间、负载和最坏时延证据。

## 独立恢复试验

在 Edge 目录运行。每批使用新的私有目录，磁盘试验应选择要验证的文件系统。只允许针对本次启动的 CPU Mock 测试进程注入故障。

```sh
p=applications/autodrive
cmake --build build --target edge_dag test_stream_takeover
python3 -B benchmarks/recovery_acceptance.py build/edge_dag \
  "$p/dag.yaml" "$p/deployment.yaml" "$p/mock.yaml" "$p/processes.yaml" \
  "$p/acceptance.yaml" --rounds 2 --directory build/recovery-run
```

`edge_dag acceptance DAG DEPLOYMENT MOCK PROCESSES --windows N --acceptance FILE` 只做配置和任务展开检查。恢复工具读取该命令的 JSON，按 `recovery` 单独判定。正常计时试验仍单独运行。返回 0 表示整批恢复通过，3 表示有完整报告但未达标。参数、进程身份、日志或证据异常返回 1 或 2，不能据此宣称通过。

| recovery | 每轮注入和通过条件 |
|---|---|
| standard | 各启动一次独立服务，分别终止主进程和一个工作进程。两次都需在 1,000,000 µs 内重新激活 |
| fast | 同样的两次试验，分别不超过 100,000 µs |
| seamless | 每轮一次首窗磁盘热备接管。原时轴上完成对账、恢复、持久化和授权，恢复窗严格计时通过，首次启动延迟不超过 1,000 µs |

前两档要求 Linux pidfd。默认每次运行 10 窗，可用 `--windows N` 调整，须留出足够的注入时间并满足服务的单次超时。工具只向核对过父子关系、可执行文件和进程组的本次子进程发送信号。从发送信号开始计算到新会话各域共同激活，包含故障发现时间。只有确认旧组退出、日志与清单一致、新会话完整结束、任务和进程数一致才评分。`strict_timing_passed` 另计恢复后严格通过的次数。该试验验证无状态 Mock 从头重启，不证明业务状态连续、首次有效输出时限或掉电恢复。

seamless 使用同目录的 `test_stream_takeover`，也可指定 `--takeover-probe`。固定一次首窗提交后切换，不接收 `--windows`。保留探针全部校验和原始 `takeover.jsonl`。主窗口未能提交的 `no_cut` 单列为 `not_injected`。没有有效注入时 `all_injected_passed` 为 null。只有 `within_budget == requested > 0` 才能通过整批，缺失尝试或伪造汇总按证据错误处理。更深窗口、连续故障与发布检查仍保留原入口。

## 超时动作验证

在 Edge 目录运行以下回归，构建时需启用 YAML 和测试。

```sh
ctest --test-dir build --output-on-failure -R '^(timeout_policies|runtime_timing|timing_events|dag|acceptance|dag_acceptance|recovery_acceptance)$'
```

[跨进程测试](../tests/timeout_policies.cpp)装载 YAML 图级默认规则与节点覆盖，固定同一张四节点图。生产者在回调中等到 Runtime Master 确认预算事件后才返回。检查事件与授权、生产者终态、下游读到的值、可选和必需任务，避免仅靠延时推断动作。以下结果针对预算超时且没有越过截止时间的情况。

| budget | 生产者与下游 | 后续任务与计分 |
|---|---|---|
| warn | 事件发生时仍待定。回调及时返回后发布，消费者读到 42 | 两个独立任务运行。严格档失败，功能档通过 |
| drop | 生产者过期，结果被抑制，消费者因缺输入被拒绝 | 两个独立任务运行。本图总共 4 个任务，普通档也不允许丢失 |
| degrade | 同样抑制输出并拒绝缺输入的消费者 | 仅取消本域后续标有 `skip_on_degrade` 的可选任务。必需任务仍执行，所有档位均未通过 |
| stop | Master 在通知观察者前撤销许可，返回 `TimingStop` | 后续任务取消，未排空的域不能作为验收成功证据 |

[监督回归](../tests/runtime_timing.cpp)另覆盖截止时间、端到端超时、跨域停止、重复、伪造和缺失的事件。图加载器禁止在预算以外的约束上配置 `warn`。

可显式选择[预备重启与快速档复测](SERVICE.zh-CN.md#预备重启)。`--prepare-retry` 仅适用于有限服务，验收等级本身不改变运行参数。

## 低延迟进程配置

在 Edge 目录运行以下 100 ms 自动驾驶 Mock。保留原配置作基线。该组合沿用 [20–90 µs 的窗首预唤醒](../applications/autodrive/deployment-window-brief.yaml)，最多三个工作线程轮询。[进程布局](../applications/autodrive/processes-low-latency.yaml)在同刻先派发启动时限更紧的任务，时限也相同时优先 GNSS、车辆状态、IMU。GNSS 的单次缺失会影响整窗内的定位。主进程及三个工作进程从本窗 2,500 µs 开始，间隔 10,000 µs 规划下一窗，避开窗首采集。该配置不指定 CPU，不修改任务的周期、输入版本、预算、时限或丢弃策略。

```sh
p=applications/autodrive
build/edge_dag stream "$p/dag.yaml" "$p/deployment-window-brief.yaml" "$p/mock.yaml" \
  "$p/processes-low-latency.yaml" --windows 20 --acceptance "$p/acceptance.yaml" --audit
```

[正反序对照](../review/input-dispatch-trials.json)使用同一 Release 探针，CPU 12–19，每个负载按 ABBA、BAAB 各一批，每侧共 4 次，每次 20 窗、1,592 个任务。`benchmarks/stream_pressure.py --audit-schedule` 核对两侧预约、跨域绑定和发布时限，并从逐次日志重新核算汇总。A 为原始 deployment 和 processes，B 为上面组合。文件中 ab 的 a 和 ba 的 b 对应原配置。下表均为次数，左为原配置，右为低延迟配置。

| 竞争进程 | 任务缺输入 | 错过时隙 | 所需跨域输出缺失 | 跨域发布迟到 |
|---|---|---|---|---|
| 0 | 1,408 → 261 | 245 → 50 | 1,061 → 158 | 0 → 0 |
| 4 | 2,089 → 379 | 409 → 95 | 1,609 → 241 | 2 → 0 |
| 8 | 1,559 → 992 | 305 → 206 | 1,208 → 519 | 20 → 26 |

每个消费者实例只计一次缺输入，跨域输出按绑定计数。背景负载未固定，不能把组合收益归因于某个单项。满载迟到发布增加，双方严格计时都为 0/12，暂保留显式选择。

## 本机样本

Release，CPU 12–19，原 100 ms 自动驾驶 Mock，未固定背景负载。单次 [20 窗计时](../review/acceptance-timing.jsonl) 完成 1,443/1,592，15 条丢弃事件，134 个任务缺输入，共 149 个未完成，standard 允许 1 个，严格和 standard 均未过。[独立恢复记录](../review/acceptance-recovery.jsonl) 中 standard 两轮 4/4 达标（101,972–153,563 µs），恢复后严格计时 1/4。fast 另两轮 0/4 达标（132,593–152,402 µs），严格计时 2/4。两组均为单次进程故障。

[磁盘试验原始记录](../review/acceptance-takeover.jsonl) 中原图首窗 8 次，2 次未到注入点，6 次已注入，5 次在保存阶段耗尽余量，1 次在旧主退出阶段耗尽，0 次恢复。另用 `tests/recovery_acceptance.py` 的两独立源图把窗口和周期都改为 300 ms、选择 seamless，3/3 达标。小图仅用于校验成功路径。主机样本不构成生产验收。

### 历史对照

按[前一批数据](../review/stream-dispatch-separation-trials.json)中每条 `runs[].total` 分别核算。216 次每次 1,592 个任务，严格通过 4 次，其余 212 次最少也有 2 个未完成。仅按完成数筛选，standard 最多也只有 4 次可通过。旧汇总不含全部动作和终态明细，不能补发新档位的正式结论。

对原有[接管](../review/stream-dispatch-separation-takeover.jsonl)与[同步时机](../review/stream-dispatch-separation-promotion.jsonl)两份记录，复用 `stream_boundary.summarize` 验证 6 批。448 次中 442 次未到目标提交，6 次到达且均未通过。旧试验轮换多个较深的目标窗口，与本次固定首窗试验分列。
