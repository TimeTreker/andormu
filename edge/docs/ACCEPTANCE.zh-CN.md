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

### 为什么要单独检查重启后的计时与无缝接管

100 ms 快速重启只回答新会话何时可以运行。示例的 IMU 每 5 ms 采样，车辆状态每 10 ms 采样。100 ms 已相当于 20 个 IMU 周期、10 个车辆状态周期。即使共同激活按时完成，新会话仍可能漏掉采样，导致定位、规划或控制没有可用输入。严格计时检查激活之后的每个实例，包括超时警告和缺输入，单独给出结果。

意图标记在授权执行之前写入并同步，防止下一任 Master 把可能已经产生外部效果的窗口当成尚未开始。复用封存页会改变写入时机和退出时保留的文件。独立无缝试验用另一批故障逐次核对旧组清空、独占租约、有效检查点、算子恢复、标记同步和原时轴上的首个回调，防止只看到某一段变快就断言服务能连续运行。需要连续输出时应检查整条路径。允许停顿并从头恢复的应用可按其容许中断时间选择恢复档位，并另行确定输出时限。

### 运行与判定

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

## 单备组磁盘接管

[磁盘进程配置](../applications/autodrive/processes-low-latency-disk.yaml)在低延迟布局上选用单页封存、72.5 ms 预写、700 µs 检查点轮询、1 ms 恢复轮询、封存前提示及[目录提前同步](PROCESSES.zh-CN.md)。仍用原 100 ms 图，首次启动最多延迟 1,000 µs，所有任务和时限不变。需在支持该配置的磁盘上使用全新私有目录。在 Edge 目录执行

```sh
p=applications/autodrive
sed 's/recovery: standard/recovery: seamless/' "$p/acceptance.yaml" > build/seamless.yaml
taskset -c 12-19 python3 -B benchmarks/recovery_acceptance.py build/edge_dag \
  "$p/dag.yaml" "$p/deployment-window-brief.yaml" "$p/mock.yaml" "$p/processes-low-latency-disk.yaml" \
  build/seamless.yaml --rounds 32 --directory build/seamless-disk
python3 -B benchmarks/stream_boundary.py review/direct-standby.jsonl --timing --slack --exits --sync-threshold-us 2000
```

[原始批次](../review/direct-standby.jsonl)按执行顺序保存，包含未能提交的尝试。前八批使用 `stream_takeover.py --mode hot --binary-b build/test_stream_takeover --alternate-processes B --max-first-start-us 1000` 交叉布置同一二进制和两份配置。按 `layout` 统计。P 是磁盘配置移除 `standby_directory_sync`，E 是完整磁盘配置，Q 从 E 删除两个 `intent_poll` 字段，R 从 P 将这两个字段替换为 `checkpoint_planner: per_window`。样本来自本机 ext4，普通调度，CPU 范围只作用于测试进程。部分对照与编译或回归同时进行，背景负载未固定。

| 批次 | CPU | 配置 A / B | 提交次数 | 按时接管次数 |
|---|---|---|---|---|
| 1 | 12–19 | 低延迟 / P | 20、23 | 0、0，各 24 次 |
| 2 | 12–19 | P / R | 24、25 | 0、0，各 32 次 |
| 3 | 12–35 | P / R | 18、23 | 0、0，各 24 次 |
| 4 | 12–19 | P / E 初版 | 29、24 | 0、0，各 32 次 |
| 5 | 12–35 | P / E 初版 | 28、28 | 0、2，各 32 次 |
| 6 | 12–35 | E / Q | 28、29 | 0、1，各 32 次 |
| 7 | 12–19 | P / E | 31、30 | 0、0，各 32 次 |
| 8 | 12–35 | P / E | 30、29 | 0、1，各 32 次 |

首批已提交样本的保存耗时中位值 1,613 → 808 µs。第二批改为每窗退出规划线程，旧主退出中位值 2,429 → 1,468 µs，工作进程回收中位值 99.5 → 1,333 µs，未采用。第六批仅关闭主组后继意图的轮询，收益不明确，保留 E 用于继续对照。第四和第五批之后增加错误和重复提示拒绝检查。

最终两批对照中，P 分别有 8、7 次在备组锁内目录同步期间超过激活时限，E 均为 0 次，合计 22 次确认复用。E 仍有 12 次在恢复后的新意图阶段越界。第八批 E 有 15 次保存时已超时，保存耗时中位值 6,632 µs，P 有 12 次，保存耗时中位值 1,351 µs。预同步只在保存完成后开始。两组数据不能证明存储尾延迟有稳定改善。

第九、十批为回归结束后用 E 单独执行的 [seamless 验收](../review/direct-recovery.jsonl)。CPU 12–19 请求 32 次，5 次未提交、27 次注入、0 次按时接管。其中 13 次在旧主退出时越界，9 次在工作进程回收时越界，余下 5 次未完成验证。CPU 12–35 请求 32 次，6 次未提交、26 次注入、4 次按时接管，首次启动延迟 10、66、15、9 µs。另 22 次中，6 次在退出或回收时越界，8 次未通过验证，3 次恢复越界，5 次新意图持久化越界。两批均未通过。旧组回收后距原激活时刻的余量中位值分别为 −476 和 345 µs。后续须缩短旧组退出和回收、验证与意图落盘，继续核对保存尖峰。

## 退出与工作进程回收

[逐窗执行线程](PROCESSES.zh-CN.md)只改变检查点工作进程的线程生命周期。A 为 [原磁盘配置](../applications/autodrive/processes-low-latency-disk.yaml)，B 为[逐窗配置](../applications/autodrive/processes-disk-retire.yaml)。[原始记录](../review/lane-retirement.jsonl)共六批，每批 64 次。测量方式与单备组对照一致，仍是原 100 ms 图、首窗提交后旧主突然退出。第 1、2 批依次使用 CPU 12–19 和 12–35，第 5、6 批交换配置次序复测。按 layout 和进程文件摘要合并。前两批与编译和回归重叠，后两批在回归完成后运行。主机其他负载未固定。

只对已提交样本计算微秒数，P95 取向上取整的样本位置。整组退出为每条记录的 `master_exit_us + worker_reap_us`，从旧主调用退出到父进程确认整个旧组清空。旧主、回收两段均包含观察者调度延迟。按时接管分母保留全部试验。

| CPU | 配置 | 提交 | 旧主中位 | 回收中位 / P95 | 整组中位 / P95 | 按时接管 |
|---|---|---|---|---|---|---|
| 12–19 | A | 47 | 2,468 | 38 / 1,839 | 2,741 / 4,449 | 0/64 |
| 12–19 | B | 43 | 1,651 | 102 / 1,460 | 2,056 / 3,453 | 0/64 |
| 12–35 | A | 52 | 1,243.5 | 784.5 / 2,918 | 2,127.5 / 4,361 | 3/64 |
| 12–35 | B | 55 | 1,098 | 296 / 841 | 1,488 / 2,046 | 6/64 |

小 CPU 集合下回收中位值上升，收集快照中位值也从 95 升至 119 µs。较大集合下 B 有 26 次在恢复后的新意图阶段越界。第 3 批在较大集合下对比 B 与关闭两个 intent_poll 字段并设置 `checkpoint_planner: per_window`，整组退出中位值从 1,412 升至 2,105.5 µs，按时 4/32 → 0/32。第 4 批在较小集合对比 B 与去掉 restore_poll_us，整组退出中位值 1,893 → 2,203.5 µs，按时 4/32 → 1/32。保留常驻规划线程与恢复轮询，逐窗执行线程仍由调用方选择。

## 封存页提前同步

A 为[逐窗执行线程](../applications/autodrive/processes-disk-retire.yaml)，B 为[增加封存页提前同步](../applications/autodrive/processes-disk-presync.yaml)。[原始记录](../review/sealed-presync.jsonl)前四批各 64 次，依次为 CPU 12–19、12–35 的正序和同样两组的反序。前两批与编译及回归重叠，反序与后续单独验收在回归后运行。用前述 `stream_boundary.py` 命令核对，按配置摘要合并。下表为微秒中位数，只计实际观察到该阶段的记录，括号内是样本数。未到达某阶段不补零。

| CPU | 配置 | 提交 | 提前同步 | 锁内读取 | 整体验证 | 按时接管 |
|---|---|---|---|---|---|---|
| 12–19 | A | 53 | 654.5 | 176 (35) | 327 (33) | 8/64 |
| 12–19 | B | 52 | 876 | 61.5 (32) | 230.5 (28) | 6/64 |
| 12–35 | A | 63 | 643.5 | 216 (57) | 418.5 (54) | 12/64 |
| 12–35 | B | 57 | 814 | 64 (50) | 242 (47) | 14/64 |

提前同步与旧组退出重叠，锁内读取包含在验证内，不能累加。B 缩短了验证，提前同步自身更长。8 个 CPU 的整组退出中位数从 1,742 增至 2,003 µs，24 个 CPU 基本持平。端到端收益随主机负载变化，默认仍在提升后完成数据同步。

末两批为 B 的[独立验收](../review/sealed-presync-recovery.jsonl)。按前述命令替换进程配置并为每批选择空目录。CPU 12–19 有 11 次未注入、21 次注入、3 次按时，其中 8 次在旧主退出阶段越界。CPU 12–35 有 7 次未注入、25 次注入、3 次按时，其中 8 次在新意图阶段越界。两批均未通过。

## 工作进程规划线程与组合复测

[规划线程对照](../review/worker-planning.jsonl)只比较工作进程规划线程生命周期。A 是[提前同步](../applications/autodrive/processes-disk-presync.yaml)，B 是[再逐窗回收工作进程规划线程](../applications/autodrive/processes-disk-workers.yaml)。每批 64 次，前四批的 CPU 集合、次序和回归重叠情况同封存页对照。按进程配置摘要统计。退出和回收仍只统计实际提交，单位为微秒，P95 使用向上取整的样本位置。分母保留没有注入的尝试。

| CPU | 配置 | 提交 | 旧主中位 | 回收中位 / P95 | 整组中位 / P95 | 按时接管 |
|---|---|---|---|---|---|---|
| 12–19 | A | 47 | 1,500 | 73 / 1,109 | 1,917 / 2,781 | 8/64 |
| 12–19 | B | 56 | 1,275 | 66 / 724 | 1,392.5 / 2,171 | 12/64 |
| 12–35 | A | 56 | 1,162.5 | 292 / 802 | 1,490.5 / 2,610 | 6/64 |
| 12–35 | B | 54 | 1,144 | 189.5 / 660 | 1,421.5 / 2,277 | 17/64 |

工作进程快照收集的中位值在小集合从 78 增至 92 µs，在大集合从 90.5 降至 86 µs。两种集合的 B 分别有 25 和 22 次在新意图阶段越界。

末两批为 B 的[独立 seamless 验收](../review/worker-planning-recovery.jsonl)。使用原 100 ms DAG、首窗提交后注入旧主退出、首个任务启动上限 1,000 µs 和原严格计时要求。

| CPU | 请求 | 未提交 | 已注入 | 注入后未达标 | 按时接管 |
|---|---|---|---|---|---|
| 12–19 | 32 | 18 | 14 | 12 | 2 |
| 12–35 | 32 | 6 | 26 | 17 | 9 |

两组未提交均为计时失败。小集合未提交的 18 次中，IMU、车辆状态各有 13 次出现计时事件，两项有重叠。小集合已注入样本的收集中位值达 920 µs，8 次在旧主退出阶段越界。大集合已注入样本有 14 次在新意图阶段越界。两组验收均保持失败。

[最终组合对照](../review/disk-group-retirement.jsonl)把 A 换回原始 [processes-low-latency-disk.yaml](../applications/autodrive/processes-low-latency-disk.yaml)，B 保持上述三项优化。四批均在编译和回归结束后依次运行，次序与前四批相同，未控制其他主机负载。比较的是同一个 Release 二进制的配置差异。原 DAG、时钟、故障位置、授予权限前的全组回收和磁盘屏障保持不变。

| CPU | 配置 | 提交 | 旧主中位 | 回收中位 / P95 | 整组中位 / P95 | 按时接管 |
|---|---|---|---|---|---|---|
| 12–19 | A | 47 | 2,571 | 34 / 1,828 | 2,749 / 5,347 | 1/64 |
| 12–19 | B | 29 | 1,763 | 50 / 853 | 1,962 / 3,214 | 4/64 |
| 12–35 | A | 59 | 1,203 | 669 / 2,021 | 2,023 / 3,353 | 4/64 |
| 12–35 | B | 55 | 1,192 | 121 / 433 | 1,384 / 2,102 | 21/64 |

组合降低了已提交样本的整组退出中位值和回收 P95，但小集合回收中位值升高，收集中位值 177 → 838 µs，首窗提交也有明显回退。未能提交的尝试不进入退出分位数，因此不能用退出速度推断首窗可靠性。大集合上 B 仍有 18 次在新意图阶段越界。两者均未满足验收要求。

小集合的 B 有 35 次在首窗计时检查失败。按每轮 `timing_details` 中的模块去重，25 次涉及 IMU，18 次涉及车辆状态。两者可能重叠。

[小集合追加对照](../review/disk-lane-recheck.jsonl)用 C 检查只保留常驻执行线程的效果。C 从 B 删除 `checkpoint_lanes: per_window`，保留工作进程逐窗规划与封存页提前同步。CPU 12–19 每批 64 次，四批按 A/C、B/C、C/A、C/B 运行。合并第一和第三批，A 与 C 分别提交 41 和 42 次，按时 0/64 和 1/64。合并第二和第四批，B 与 C 分别提交 50 和 44 次，按时 8/64 和 0/64，整组退出中位数分别为 1,869.5 和 2,515.5 µs。无法据此把小集合的首窗回退归因于单个线程选项。保留原默认配置，按目标负载验证各阶段。

## 八个 CPU 的采集争用

以下对照使用 CPU 12–19 的普通调度，考察 100 ms 首窗。两批各 128 次，在第二批反转 A、B 配置。每批使用同一份 Release 探针，原图、`deployment-window-brief.yaml`、Mock 输入和 1,000 µs 首任务启动上限均固定。采用 `stream_takeover.py` 已有的交叉顺序。没有人为固定后台负载，不能外推到目标车机。

[按进程配置复算](../benchmarks/stream_profiles.py)接受两份布局、同一个二进制的直接热备试验。它先检查每批的顺序、计时回执、阶段关系、终态和数目，再用 Processes 文件摘要合并反序批次。主机负载和 CPU 集合不在探针头中，只合并同组试验。命令从 Edge 目录执行。

```sh
python3 -B benchmarks/stream_profiles.py review/motion-layout.jsonl
sha256sum applications/autodrive/processes-disk-{workers,motion}.yaml
```

`timing_attempts` 对未提交的计时明细按节点、每轮去重，`timing_events` 保留同轮多次事件。首窗未提交没有注入故障，恢复窗的失败不混入首窗统计。阶段延迟只统计观察到的样本，P95 使用向上取整的样本位置。未全部通过返回 3。

[首轮原始数据](../review/motion-layout.jsonl)比较[原布局](../applications/autodrive/processes-disk-workers.yaml)和[分开图像与运动采集](../applications/autodrive/processes-disk-motion.yaml)。新布局让相机和激光雷达与各自的预处理共用感知进程，保留原来三个工作进程、所有任务相位和时限。只适用于这些 Mock 算子。

| 布局 | IMU 轮次 / 事件 | 车辆状态轮次 / 事件 | GNSS 轮次 | 已提交 | 按时接管 |
|---|---|---|---|---|---|
| 原布局 | 39 / 63 | 24 / 28 | 12 | 78/128 | 6/128 |
| 分开采集 | 33 / 73 | 24 / 34 | 7 | 79/128 | 8/128 |

IMU 受影响的轮次减少，车辆状态持平，两者总事件数均上升。该布局仅作为后续实验的对照。

### 让 IMU 与定位共用驾驶进程

[8 CPU 布局](../applications/autodrive/processes-disk-8cpu.yaml)将 IMU 从采集域移到定位所在的驾驶域，保持车辆状态与 GNSS 同域。相机和激光雷达仍与各自的预处理同域。见[节点和依赖图](AUTODRIVE.zh-CN.md#8-cpu-进程分布)。这是应用层布局，可由 YAML 更换。主机未改变调度权限或系统级 CPU 设置。

[直接对照](../review/disk-8cpu-layout.jsonl)仍对比原布局，使用 `8583eaa` 的 Release 二进制和相同输入，两批各 128 次，试验与其他 CPU 上的编译或回归有重叠。IMU 的受影响轮次同为 19，事件数 31 → 21。车辆状态从 14 轮、15 个事件升至 17 轮、24 个事件。提交 94 → 95，按时接管 20 → 19。仅调整进程边界不能稳定降低两种输入的超时。

### 主进程的快照回包预算

[回包等待](PROCESSES.zh-CN.md)与工作进程的请求轮询可以分别配置。下列三组在 CPU 12–19 上各用正反两批、相同二进制和原 100 ms 严格契约。部分试验与其他 CPU 上的回归或编译重叠。延迟单位为 µs，括号内为实际到达该阶段的样本数，首窗失败仍计入每组总轮数。

1. [单独改变回包预算](../review/disk-8cpu-reply.jsonl)。从 8 CPU 布局到[回包 60 µs](../applications/autodrive/processes-disk-8cpu-reply.yaml)，工作进程均保留 700 µs。收集中位值 / P95 从 89 / 152（87）升至 98 / 261（89）。按时 31/96 → 21/96。提前阻塞在低争用下也会增加再次唤醒的成本。
2. [采集与回执组合对照](../review/disk-8cpu-focus.jsonl)。原布局与[高频输入配置](../applications/autodrive/processes-disk-8cpu-focus.yaml)使用同一个二进制。后者沿用 8 CPU 进程分组，将车辆状态排在同开始时刻且同最迟开始限制的 GNSS 前，在车辆状态交接时先释放调度锁再通知工作线程，优先发布同批已完成的车辆状态回执，IMU 与车辆状态的窗内释放启用调度器 200 µs 等待下限。快照回包预算 60 µs。

| 配置 | IMU 轮次 / 事件 | 车辆状态轮次 / 事件 | 提交 | 收集中位 / P95 | 保存 P95 | 按时接管 |
|---|---|---|---|---|---|---|
| 原布局 | 14 / 15 | 9 / 10 | 105/128 | 86 / 266 | 11,235 | 36/128 |
| 高频输入 | 4 / 4 | 1 / 1 | 121/128 | 105 / 245 | 11,859 | 28/128 |

3. [回包预算复测](../review/disk-8cpu-balanced.jsonl)。在高频输入配置上只把回包预算从 60 改成 [190 µs](../applications/autodrive/processes-disk-8cpu-balanced.yaml)。收集中位值 / P95 从 113 / 517（64）升至 123.5 / 707（72），按时均为 14/96。后台压力不同，不能将不同组的绝对结果当作配对样本。

本轮新选项默认继承原预算，不修改已有 YAML 的行为。组合对照只说明本次试验的整体差异。两类输入改善没有带来稳定的端到端收益。

### 8 CPU 快照与磁盘尾延迟

[短轮询配置](../applications/autodrive/processes-disk-8cpu-tail.yaml)沿用[高频输入配置](../applications/autodrive/processes-disk-8cpu-focus.yaml)的分组与回执策略。工作进程等待快照请求的轮询预算从 700 减到 120 µs。Master 仍共用 60 µs 回包预算，规划线程的轮询提示从封存前移到提交后。保留 72.5 ms 预写、正文与封存两道同步、接管后的独占校验以及意图替换和目录同步。未修改默认部署。架构与[数据流](AUTODRIVE.zh-CN.md#8-cpu-进程分布)均按该分组绘制。

以下为 CPU 12–19、同一 Release 探针的正反顺序交叉对照。没有同时跑编译和整套回归，其他主机负载未固定。每行的超时事件来自未提交首窗的计时记录，包含漏槽、预算超限和截止超限，单轮可有多次。延迟单位为 µs。收集、正文、封存、保存和请求至持久化均只统计到达提交的轮次。备组目录同步另列样本数。各阶段的 P95 不能相加。

[与高频输入对照](../review/disk-8cpu-tail.jsonl)，每侧 128 次。两项配置同时变化，不能分摊各自贡献。

| 配置 | IMU / 车辆状态事件 | 提交 | 收集中位 / P95 | 正文 / 封存 P95 | 保存 P95 | 请求至持久化 P95 | 备组目录 P95（次数） | 按时 |
|---|---|---|---|---|---|---|---|---|
| 高频输入 | 33 / 33 | 87 | 147 / 599 | 625 / 362 | 1,157 | 1,762 | 949（37） | 12 |
| 短轮询 | 18 / 37 | 96 | 283.5 / 546 | 557 / 355 | 1,069 | 1,478 | 702（46） | 17 |

短轮询降低了这组收集和同步的 P95，但收集中位值、车辆状态事件数回退。请求至持久化按每轮排空后等待预写完成、收集和保存的耗时之和计算，已提前完成的预写不能重复计入。旧记录缺预写信息时不补零。

[对照原布局](../review/disk-8cpu-final.jsonl)与[反向复测](../review/disk-8cpu-confirm.jsonl)，合计四批，每侧 256 次。两组分别按时 8 → 16、14 → 10，各自分母均为 128。按配置摘要合并全部尝试如下。

| 配置 | IMU 轮次 / 事件 | 车辆状态轮次 / 事件 | 提交 | 收集 P95 | 正文 / 封存 P95 | 请求至持久化 P95 | 备组目录 P95（次数） | 按时 |
|---|---|---|---|---|---|---|---|---|
| [原布局](../applications/autodrive/processes-disk-workers.yaml) | 62 / 123 | 43 / 59 | 162 | 1,126 | 581 / 507 | 2,210 | 763（50） | 22 |
| 短轮询 | 23 / 38 | 42 / 99 | 188 | 546 | 11,149 / 387 | 11,870 | 777（89） | 26 |

短轮询组合的车辆状态事件中 84 次是窗内漏槽，首窗失败可能包含同一源的多次漏槽。匿名意图预写同步至少 5 ms 的 14 次提交中，12 次保存也至少 5 ms。其余 174 次提交中有 2 次。这一相关性无法证明尖峰由预写引起。原布局也有正文同步最长 16,133 µs 的样本。当前数据不能支持替换默认配置。

[独立验收](../review/disk-8cpu-recovery.jsonl)使用同一短轮询布局和 `seamless`，保留原 100 ms 时轴和 1,000 µs 首次启动上限。[全部 64 次尝试](../review/disk-8cpu-seamless.jsonl)中，16 次未到注入点，48 次注入，5 次按时接管，未通过。按首次耗尽余量的阶段归类，21 次在旧主退出，4 次在工作进程回收，5 次在保存，6 次在意图发布，另外 7 次在释放间隙、接管检查、恢复或意图发布之后。旧主退出中位耗时 1,909.5 µs，旧组退出加回收 P95 为 3,490 µs，开始收集时的剩余时间中位值只有 3,397.5 µs。

在 Edge 目录复算，退出码 3 表示数据通过校验但接管未全数达标。

```bash
python3 -B benchmarks/stream_profiles.py review/disk-8cpu-tail.jsonl
cat review/disk-8cpu-{final,confirm}.jsonl > build/compare-8cpu.jsonl
python3 -B benchmarks/stream_profiles.py build/compare-8cpu.jsonl
python3 -B benchmarks/stream_boundary.py review/disk-8cpu-seamless.jsonl \
  --timing --slack --exits --sync-threshold-us 2000
```

### 车辆状态与下游同进程

[车辆状态同进程布局](../applications/autodrive/processes-disk-chassis.yaml)把车辆状态和三个消费者放在驾驶进程，IMU 和 GNSS 共用采集进程，同一开始限制下先派发 IMU。见[端口与进程图](AUTODRIVE.zh-CN.md#车辆状态与消费者同进程)。本次用 77.5 ms 预写，工作进程快照请求轮询 340 µs，Master 回包轮询 60 µs，提交后提示。用 [deployment-window-brief.yaml](../applications/autodrive/deployment-window-brief.yaml) 与[原布局](../applications/autodrive/processes-disk-workers.yaml)做同一探针、CPU 12–19、两组共四批交叉对照。比较整套配置，不推断单项因果。

[第一组](../review/disk-8cpu-chassis.jsonl)每侧 128 次，按时 28 → 41，快照请求至持久化 P95 从 2,082 降至 1,731 µs。[反向复测](../review/disk-8cpu-local.jsonl)每侧 128 次，按时 6 → 8，该 P95 从 2,473 升至 2,678 µs。主机负载未固定。合并两组的分母均为 256。单位为 µs。

| 配置 | IMU 轮次 / 事件 | 车辆状态轮次 / 事件 | GNSS 轮次 / 事件 | 提交 | 收集中位 / P95 | 保存 P95 | 请求至持久化 P95 | 按时 |
|---|---|---|---|---|---|---|---|---|
| 原布局 | 69 / 157 | 47 / 88 | 29 / 34 | 157 | 130 / 1,078 | 1,520 | 2,473 | 34 |
| 车辆状态同进程 | 32 / 53 | 35 / 99 | 4 / 4 | 198 | 185 / 575 | 1,342 | 1,947 | 49 |

车辆状态有 19 轮报告多次事件，单轮最多 8 次。预写同步 P95 为 2,073 → 1,758，正文同步 597 → 795，封存同步 465 → 393。备组目录同步 P95 为 720 → 914，分别观察 72 和 101 次。正文与目录尾延迟未稳定改善。

[单独验收](../review/disk-chassis-recovery.jsonl)仍按 1,000 µs 首次启动上限。[64 次](../review/disk-chassis-seamless.jsonl)中有 23 次首窗未提交，41 次注入，14 次按时接管。13 次在旧主退出阶段耗尽余量，8 次在意图发布，3 次在发布之后，另外 3 次分布在保存、身份检查与校验。验收不通过。

```bash
cat review/disk-8cpu-{chassis,local}.jsonl > build/compare-chassis.jsonl
python3 -B benchmarks/stream_profiles.py build/compare-chassis.jsonl
python3 -B benchmarks/stream_boundary.py review/disk-chassis-seamless.jsonl \
  --timing --slack --exits --sync-threshold-us 2000
```

### 窗内唤醒和连续漏槽

`stream_profiles.py` 的 `missed_slot_runs` 只统计带逻辑序号的 `missed_slot`。每轮按节点去重和排序，报告有漏槽的轮次、至少连续两槽的轮次以及最长连续槽数。预算和截止超限只计入原事件统计。不同尝试之间不拼接。先前[车辆状态同进程对照](#车辆状态与下游同进程)每侧 256 次，IMU 连续漏槽轮次 15 → 11，最长 16 → 4。车辆状态连续漏槽轮次 9 → 18，最长均为 7。单轮漏槽总数与连续长度有别。

[全窗自适应等待试验](../review/disk-8cpu-activation.jsonl)两侧均选择 [deployment-activation.yaml](../applications/autodrive/deployment-activation.yaml)，窗内也允许自适应等待，每进程最多三个工作线程参与轮询。每侧 128 次，从原布局到车辆状态同进程布局，IMU 事件 50 → 49，车辆状态事件 19 → 35，车辆状态连续漏槽轮次 0 → 1。收集 P95 从 1,128 降至 487 µs，请求至持久化 P95 从 2,186 升至 2,826 µs。提交 72 → 78，按时 10 → 14。另有[独立验收](../review/disk-activation-recovery.jsonl)，[64 次](../review/disk-activation-seamless.jsonl)中 48 次到达注入点，8 次按时。没有同期交叉比较两种 Deployment，不能据此断言全窗自适应等待更好。

[只改提前等待范围](../review/disk-8cpu-narrow.jsonl)的试验回到 [deployment-window-brief.yaml](../applications/autodrive/deployment-window-brief.yaml)。对照车辆状态同进程配置和[只给 IMU 增加窗内提前量](../applications/autodrive/processes-disk-chassis-imu.yaml)。两份 YAML 仅 `interior_poll_lanes` 不同，均不提前执行。此处的提前量针对派发器。

| 每侧 96 轮 | IMU 受影响轮次 / 事件 | 车辆状态受影响轮次 / 事件 | 车辆状态连续漏槽轮次 / 最长 | 提交 | 收集 P95 | 请求至持久化 P95 | 按时 |
|---|---|---|---|---|---|---|---|
| IMU 和车辆状态 | 14 / 15 | 14 / 26 | 6 / 5 | 68 | 500 | 1,837 | 15 |
| 仅 IMU | 8 / 20 | 16 / 25 | 3 / 5 | 72 | 583 | 2,763 | 18 |

IMU 最长连续漏槽从 1 增至 10。收集与请求至持久化 P95 的单位均为 µs，仅统计已提交样本。

[仅 IMU 提前与原布局对照](../review/disk-8cpu-isolated.jsonl)每侧 128 次，IMU 事件 36 → 29，车辆状态事件 23 → 28。收集 P95 从 1,365 降至 519 µs，但正文同步 P95 从 666 升至 2,183 µs，请求至持久化 P95 从 2,701 升至 2,845 µs。提交 89 → 98，按时 12 → 15。[独立验收](../review/disk-imu-only-recovery.jsonl)的 [64 次尝试](../review/disk-imu-only-seamless.jsonl)中，44 次注入，9 次按时。18 次在意图发布时耗尽余量，10 次在旧主退出时耗尽。

本轮四组独立验收都是同一 100 ms Mock 图，CPU 12–19，使用磁盘上的全新目录。各组均未达标。它们在不同时间运行，不能按通过数给配置排名。继续保留默认配置、原有任务时限及所有持久化检查。下一步需要在固定的同机竞争负载下分离线程等待和文件系统等待，重点复核车辆状态连续漏槽、旧主退出和意图目录同步。

```bash
for run in activation narrow isolated
do
  python3 -B benchmarks/stream_profiles.py "review/disk-8cpu-$run.jsonl"
done
```

### 固定竞争负载

Linux 下 `stream_takeover.py --competitors N` 记录调用方可用逻辑 CPU 列表，在按编号排序的前 N 个 CPU 上各运行一个和 `stream_pressure.py` 相同的持续计算进程。每个竞争进程受父进程和 300 秒上限约束。启动后、每次探针结束时检查，失效则中止，不生成完整批次。显式 0 记录空竞争组，省略则保留旧格式。只固定本次注入的 CPU 竞争，其他主机负载、文件系统和设备状态不受控。不要跨不同竞争条件合并。

```bash
p=applications/autodrive
dir=$(mktemp -d build/fixed-XXXXXXXX)
taskset -c 12-19 python3 -B benchmarks/stream_takeover.py build/test_stream_takeover \
  "$p"/{dag,deployment-window-brief,mock,processes-disk-chassis}.yaml \
  --binary-b build/test_stream_takeover --alternate-processes "$p/processes-disk-chassis-retire.yaml" \
  --competitors 4 --audit-parent --audit-master --directory "$dir" \
  --mode hot --rounds 64 --max-first-start-us 1000 > "$dir/forward.jsonl"
python3 -B benchmarks/stream_profiles.py review/fixed-planner.jsonl
```

[首组原始记录](../review/fixed-planner.jsonl)使用 `ece6e3c` 的 Release 探针，反向再跑一批交换两份 Processes 输入。后续固定负载对照默认同样采用 CPU 12–19、4 个竞争进程、100 ms 首窗磁盘热备和 1,000 µs 首启动上限。退出码 3 表示未全数达标。每批内部按布局和探针交错，合并时按布局摘要重新归组。

[原配置](../applications/autodrive/processes-disk-chassis.yaml)与[逐窗回收 Master 规划线程并取消其提示](../applications/autodrive/processes-disk-chassis-retire.yaml)各 64 次，提交 35 → 31，按时接管 1 → 0。原配置车辆状态漏槽 45 次，36 次有工作线程领取失败记录，9 次在派发端。连续漏槽轮次 7 → 8。旧主退出前线程 2 → 1，退出墙钟中位值 1,979 → 1,837 µs，P95 为 3,481 → 3,717 µs。这里启用父线程等待与旧主占用采样，不能与关闭采样的批次做配对比较。测量保留组回收和持久化检查。

### 工作线程的 CPU 集合

在 [车辆状态同进程布局](../applications/autodrive/processes-disk-chassis.yaml)上只给车辆状态工作线程配置 [CPU 16–19](../applications/autodrive/processes-disk-chassis-fixed.yaml)，派发线程、其他通道和规划线程都保留原设置。没有独占 CPU。按上一节的命令更换两份 Processes，去掉两个审计参数，每批 96 次，正反各一批。以下每侧 96 次，延迟单位为 µs。

[同一二进制的交叉对照](../review/fixed-lane.jsonl)中，车辆状态连续漏槽轮次 4 → 3，最长连续 5 → 4，总事件 33 → 31，IMU 总事件 54 → 52。提交 63 → 59，按时 1 → 2。收集 P95 为 711 → 659，Master 退出 P95 为 3,223 → 3,280，请求至持久化 P95 为 3,402 → 3,865。差异较小，不能证明持续改善。

### Master 独立放置

[双通道分组试验](../review/fixed-split.jsonl)尝试在原配置上将[车辆状态移至 CPU 18、19，IMU 移至 CPU 16、17](../applications/autodrive/processes-disk-chassis-split.yaml)。每侧 96 次。连续漏槽的轮次分别从 2 增至 10、从 4 增至 19。提交 58 → 41，按时均为 1。减少调度器可选 CPU 在本次负载下有明显代价，保留作反例。

[仅调整 Master 的对照](../review/fixed-master.jsonl)仍以[原配置](../applications/autodrive/processes-disk-chassis.yaml)为基线。[新配置](../applications/autodrive/processes-disk-chassis-master.yaml)只把主备 Master 的调度线程限制到 CPU 16–19，其余线程仍可用 CPU 12–19。两侧都采用原 DAG、相同的构建和磁盘，关闭父进程和占用采样。每侧 128 次。Master 退出从退出前最后一次读钟计至父进程回收旧主，包括父进程唤醒等待，不含后续工作组回收。下表给出到达提交的样本，单位为 µs。

| 指标 | 原配置 | Master 独立放置 |
|---|---:|---:|
| 车辆状态连续漏槽轮次 / 最长连续槽数 | 7 / 6 | 6 / 6 |
| IMU 连续漏槽轮次 / 最长连续槽数 | 3 / 9 | 10 / 13 |
| 提交 / 按时接管 | 77 / 1 | 76 / 4 |
| 退出中位 / P95 | 2247 / 3434 | 2161.5 / 3541 |
| 正文同步 P95 / 最大 | 712 / 1681 | 509 / 836 |
| 封存同步 P95 / 最大 | 297 / 1118 | 294 / 315 |
| 保存 P95 / 最大 | 1338 / 2768 | 924 / 1193 |
| 请求至持久化 P95 / 最大 | 2327 / 6603 | 1691 / 4194 |

连续漏槽统计覆盖每侧全部 128 次。退出中位略降，P95 上升。保存尾部缩短，但 IMU 回退。备组目录同步只观测到 8 和 14 次，最大值 1016 → 1854 µs。保留为实验配置。

[另一组固定负载试验](../review/fixed-solo.jsonl)把 [Master 限至 CPU 19 并逐窗回收其规划线程](../applications/autodrive/processes-disk-chassis-solo.yaml)，相应取消规划线程的提示。相对于原配置，每侧 96 次，提交 54 → 48，按时 0 → 2。退出 P95 为 4211 → 3964 µs，但工作组回收 P95 为 764 → 1956 µs，正文同步 P95 为 645 → 3178 µs，车辆状态连续漏槽轮次 4 → 9。两项一起调整，不能归因于其中一项。

### 窗首轮询与窗内定时唤醒

[窗内定时配置](../applications/autodrive/processes-disk-chassis-timer.yaml)沿用[每窗开头自适应等待](../applications/autodrive/deployment-window-brief.yaml)。车辆状态线程在窗内按预约时间唤醒，到期后最多短等 60 µs，仍须领取授权，启动时限不变。[原始交错对照](../review/fixed-timer.jsonl)按固定竞争负载运行，每侧 128 次。按次统计的分母包括未到达注入点的尝试。事件计数来自首窗失败的计时明细。

| 指标 | 原配置 | 定时唤醒 |
|---|---:|---:|
| 车辆状态连续漏槽轮次 / 最长连续槽数 | 13 / 6 | 3 / 2 |
| 车辆状态漏槽数，派发端 / 领取端 | 29 / 64 | 20 / 25 |
| 车辆状态计时事件 / 有事件的轮次 | 94 / 48 | 57 / 47 |
| IMU 计时事件 / 连续漏槽轮次 | 137 / 15 | 169 / 15 |
| 提交 / 按时接管 | 47 / 0 | 42 / 1 |
| 已提交样本的退出 P95，µs | 3490 | 3389 |
| 保存 P95 / 最大，µs | 1047 / 10863 | 1172 / 5358 |

车辆状态连续漏槽减少，受影响轮数变化小。IMU 事件增加，首窗提交减少。单次改善不足以替换原配置。

### 备组等待与旧主退出

旧主退出可能与备组等待算子状态的最后一毫秒重叠。[仅回包轮询](../applications/autodrive/processes-disk-chassis-reply.yaml)让工作进程保持阻塞，Master 保留分发后的回包轮询。与[窗内定时配置](../applications/autodrive/processes-disk-chassis-timer.yaml)的[交错对照](../review/fixed-reply.jsonl)只改变上述等待分工。每侧 96 次，微秒数按实际提交计算，包含拒绝接管的样本。整组退出按每一轮的旧主退出和工作进程回收耗时相加再取分位数。

| 指标 | 原工作进程和 Master 均轮询 | 仅 Master 回包轮询 |
|---|---:|---:|
| 提交 / 按时接管 | 51 / 1 | 51 / 0 |
| 车辆状态连续漏槽轮次 | 0 | 1 |
| 旧主退出中位 / P95 | 2243 / 3090 | 2118 / 3781 |
| 整组退出中位 / P95 | 2332 / 3137 | 2274 / 3881 |
| 请求至持久化 P95 | 2998 | 2440 |

中位下降但退出尾部上升。备组阻塞等待还可能把时间转移至恢复时，保留原有的默认继承。

### 磁盘同步尖峰

[提前预写](../applications/autodrive/processes-disk-chassis-stage.yaml)把匿名意图页的预写时间从 77.5 ms 移至 42.5 ms，给同步留下更多时间。两版都保留正文和封存字节各自的持久化屏障、接管前独占和对账、意图替换和目录同步。规划晚到时该偏移不保证实际开始时间。遇到提前排空仍要等预写结束才能收集状态。

[固定负载对照](../review/fixed-stage.jsonl)与上一组的仅回包轮询布局比较，每侧 96 次。运行 `python3 -B benchmarks/stream_profiles.py review/fixed-stage.jsonl --sync-threshold-us 2000` 可复算。诊断阈值默认 2000 µs，统计耗时大于或等于阈值的末次提交各阶段。缺少某个阶段的记录不补零，不把诊断阈值用于判定接管成功。

| 末次提交阶段 | 77.5 ms 预写 P95 / 最大，µs | 42.5 ms 预写 P95 / 最大，µs | 尖峰次数 / 样本数 |
|---|---:|---:|---:|
| 预写同步 | 6815 / 6929 | 2109 / 3008 | 10/58 → 5/49 |
| 正文同步 | 1972 / 2015 | 714 / 2079 | 1/58 → 1/49 |
| 封存同步 | 298 / 377 | 364 / 1945 | 0/58 → 0/49 |
| 备组意图目录同步 | 495 / 495 | 716 / 716 | 0/2 → 0/5 |

请求至持久化 P95 为 2668 → 2549 µs，最大 4710 → 5076 µs。提交 58 → 49，按时接管 0 → 1。车辆状态连续漏槽均为 1 轮，计时事件 19 → 33，IMU 事件 33 → 67。预写尖峰有所减少，但正文同步尖峰次数没有减少，封存尾部、首窗完成情况回退，目录样本太少。

### 固定负载组合复核

[组合配置](../applications/autodrive/processes-disk-chassis-combined.yaml)采用 Master 调度线程 CPU 16–19、窗内车辆状态定时唤醒、60 µs 短等和 42.5 ms 预写。保留常驻 Master 规划线程，取消提交后空等意图的提示，仍按原路径通知实际任务。备组保留原先的 1000 µs 状态和回包轮询。未改应用、验收档位、激活时刻或任何同步屏障。

[正反向对照](../review/fixed-combo.jsonl)继续采用 CPU 12–19，4 个竞争进程分别固定在 CPU 12–15，每侧 128 次，退出和持久化耗时仅统计首窗提交样本。µs 数值越小越好。固定的是附加竞争负载，主机其他任务和磁盘活动仍然可能变化。下表展示组合效果，不能单独归因于其中一个参数。

| 指标 | 原配置 | 组合配置 |
|---|---:|---:|
| 车辆状态连续漏槽轮次 / 最长连续槽数 | 12 / 7 | 0 / 1 |
| 车辆状态派发端 / 领取端漏槽数 | 21 / 58 | 18 / 14 |
| 车辆状态计时事件 / IMU 计时事件 | 80 / 98 | 36 / 128 |
| IMU 连续漏槽轮次 / 最长连续槽数 | 11 / 9 | 11 / 17 |
| 提交 / 按时接管 | 59 / 0 | 52 / 0 |
| 旧主退出中位 / P95 / 最大 | 2300 / 3626 / 6382 | 2197.5 / 4201 / 5617 |
| 整组退出中位 / P95 | 2406 / 3719 | 2412 / 4258 |
| 预写同步 P95 / 至少 2 ms 次数 | 6672 / 5 | 1719 / 1 |
| 正文同步 P95 / 至少 2 ms 次数 | 1780 / 1 | 582 / 2 |
| 封存同步 P95 / 至少 2 ms 次数 | 1027 / 0 | 286 / 0 |
| 保存 P95 / 最大 | 2955 / 3160 | 1124 / 3916 |
| 请求至持久化 P95 / 最大 | 3319 / 3504 | 1680 / 4250 |

[独立验收](../review/fixed-gate.jsonl)只运行组合配置，64 次中首窗未提交 33 次，31 次注入，按时接管 1 次。另 30 次按余量耗尽的位置分为旧主退出 23、旧组回收 2、状态恢复 2、校验 1、意图 1、保存 1。车辆状态有 1 轮连续漏 2 槽。31 次提交的预写、正文和封存均未达到 2 ms，只有 2 次观测到备组意图目录同步。原时轴接管未通过，车辆状态连续漏槽仍存在。未将组合配置设为默认。

```bash
p=applications/autodrive
dir=$(mktemp -d build/fixed-gate-XXXXXXXX)
taskset -c 12-19 python3 -B benchmarks/stream_takeover.py build/test_stream_takeover \
  "$p"/{dag,deployment-window-brief,mock,processes-disk-chassis-combined}.yaml \
  --mode hot --rounds 64 --max-first-start-us 1000 --competitors 4 \
  --directory "$dir" > "$dir/gate.jsonl"
```

### 规划线程退出复核

[仅切换 Master 规划线程为逐窗回收](../applications/autodrive/processes-disk-chassis-joined.yaml)，在收集前等待退出，其余沿用组合配置。两侧均取消提交后轮询。[交错对照](../review/fixed-joined.jsonl)每侧 96 次，延迟单位为 µs。

| 指标 | 常驻规划线程 | 逐窗回收 |
|---|---:|---:|
| 首窗提交 / 按时接管 | 56 / 1 | 49 / 0 |
| 车辆状态连续漏槽轮次 | 0 | 0 |
| IMU 计时事件 | 46 | 74 |
| 旧主退出中位 / P95 | 2086 / 3464 | 1824 / 3528 |
| 工作进程回收中位 / P95 | 28.5 / 1072 | 717 / 1680 |
| 整组退出中位 / P95 | 2169.5 / 3493 | 2648 / 4219 |
| 正文同步至少 2 ms / 观测数 | 22/56 | 24/49 |
| 正文同步 P95 | 20908 | 20591 |

旧主退出中位数下降，但整组退出和首窗提交均回退，不采用该调整。固定的 CPU 竞争不能固定存储负载。本批两侧合计 45 次正文同步达到 10 ms，其中 12 次达到 20 ms。45 次的同步线程 CPU 耗时中位约 135 µs，44 次有两次主动切换、零次被动切换。仅据线程活动无法确定设备或文件系统根因。磁盘所在分区使用率约 98%。不将本批和早先的低延迟批次合并估算。

### 连续运行复核

用 `edge_process_receipts` 做独立的非故障滚动试验。未启用磁盘检查点或故障切换，不测预写和退出。两侧沿用同一份 [100 ms 部署](../applications/autodrive/deployment-window-brief.yaml)。[两批结果](../review/fixed-rolling.json)中 `ab` 的 a 和 `ba` 的 b 代表[原配置](../applications/autodrive/processes-disk-chassis.yaml)，另一侧代表[组合配置](../applications/autodrive/processes-disk-chassis-combined.yaml)。按每批 ABBA 顺序运行，每档每侧共 4 次，每次 12 窗。复算时检查预约、远程生产版本和发布时限一致，另保留车辆状态错槽的逻辑序号 `vehicle_missed_ticks`。连续槽可跨窗，不跨运行。表中箭头从原配置指向组合配置。

| 竞争进程数 | 完成任务 / 3808 | 车辆状态错槽 | 最长连续错槽 | IMU 错槽 | 控制错槽 | 缺输入任务 |
|---:|---:|---:|---:|---:|---:|---:|
| 0 | 3789 → 3439 | 2 → 5 | 1 → 1 | 0 → 44 | 0 → 1 | 16 → 306 |
| 4 | 3476 → 3473 | 30 → 12 | 8 → 2 | 25 → 34 | 5 → 2 | 262 → 272 |
| 8 | 2875 → 2964 | 13 → 6 | 2 → 1 | 28 → 21 | 48 → 6 | 586 → 576 |

4 个竞争进程下两侧各有 2 次车辆状态连续漏槽，持续长度缩短。8 个竞争进程下跨进程输入迟到 2 → 8，未发布 316 → 308。零附加竞争时 IMU 和缺输入明显回退，不建议全负载使用组合配置。短时样本不能代替持续运行验收。

```bash
cmake --build build --target edge_process_receipts
p=applications/autodrive
dir=$(mktemp -d build/rolling-XXXXXXXX)
a="$p/processes-disk-chassis.yaml"
b="$p/processes-disk-chassis-combined.yaml"
for order in ab ba
do
  python3 -B benchmarks/stream_pressure.py build/edge_process_receipts "$p/dag.yaml" \
    "$p/deployment-window-brief.yaml" "$p/deployment-window-brief.yaml" "$p/mock.yaml" \
    "$a" "$dir/$order" --processes-b "$b" --windows 12 --cpus 12,13,14,15,16,17,18,19 \
    --audit-schedule || test "$?" = 3 || break
  previous=$a
  a=$b
  b=$previous
done
```

### 恢复回包测试与退出观察

本轮全部回归均排除硬件测试。最初把新增的单侧恢复轮询用例并入 `stream_coverage`，Release 约 24.6 秒，ASan + UBSan 超过 25 秒。现将两种单侧轮询作为独立的 `stream_restore_reply` 加入发布必测清单，原覆盖用例仍在，二者分别维持 25 秒上限。Release 和启用 CUDA 编译的主机套件分别通过 75/75。

拆分后的首轮 ASan + UBSan 为 74/75。覆盖测试在第 2 窗退役时，连续 19 次读取仍见两个线程。观察耗时 2079 µs，末次读取时为 2075 µs，观察者 CPU 耗时约 2075 µs，未记录到调度切换。后续任务列表仍有两个运行态条目。这不能确认是否仍在执行规划任务。未延长 2 ms 观察时间或添加重试。单独复测用时 23.1 秒，通过。ASan + UBSan 整套原样复测通过 75/75。仍需定位线程退出的偶发长尾。

### Master 与规划线程的 CPU 范围

以 `088b91e` 的[组合配置](../applications/autodrive/processes-disk-chassis-combined.yaml)为基线。[规划线程同组配置](../applications/autodrive/processes-disk-chassis-planner.yaml)只改变常驻 Master 规划线程的继承范围，和调度线程一起使用 CPU 16–19。工作进程范围不变。沿用 100 ms Mock DAG、CPU 12–19、附加竞争进程各占 CPU 12–15 中的一个、激活后 1000 µs 首启动上限。主机其他进程和磁盘负载不受控。[正反向交错原始记录](../review/fixed-mp.jsonl)每侧 96 次。以下耗时仅统计已提交首窗的尝试，单位 µs。

| 指标 | 仅调度线程 | 调度及规划线程 |
|---|---:|---:|
| 首窗提交 / 按时接管 | 57 / 1 | 54 / 0 |
| 旧主退出中位 / P95 / 最大 | 2230 / 3598 / 5328 | 2350.5 / 3356 / 3688 |
| 工作进程回收 P95 / 最大 | 823 / 875 | 497 / 5021 |
| 整组退出 P95 / 最大 | 3654 / 5357 | 3473 / 6222 |
| 请求至持久化 P95 | 11881 | 11782 |
| IMU 计时事件 / 车辆状态计时事件 | 75 / 26 | 76 / 30 |

旧主退出 P95 下降 6.7%，但中位上升，最慢工作进程回收使整组最大耗时回退。车辆状态连续漏槽的轮数从 0 到 2。保留为可选实验。

### 多进程独立源唤醒

[两条源通道](../applications/autodrive/processes-disk-chassis-sources.yaml)相对[上一轮组合配置](../applications/autodrive/processes-disk-chassis-combined.yaml)只新增采集域的 IMU 优先源。车辆状态仍在驾驶域。两侧保持每窗开头的自适应等待、窗内 60 µs 定时短等、相同的图、进程划分和任务时限。未配置独立规划线程放置。

[连续运行对照](../review/fixed-sourcesrun.json)按[连续运行复核](#连续运行复核)的命令交换两份进程配置，正反各一批。每档每侧 4 次，每次 12 窗，共 3808 个任务。保留两条源通道的错槽逻辑序号，连续槽跨窗计算，运行之间断开。

| 附加竞争进程 | IMU 错槽 | IMU 最长连续错槽 | 车辆状态错槽 | 完成任务 | 缺输入任务 |
|---:|---:|---:|---:|---:|---:|
| 0 | 0 → 1 | 0 → 1 | 4 → 1 | 3735 → 3798 | 67 → 6 |
| 4 | 27 → 23 | 3 → 1 | 4 → 12 | 3581 → 3438 | 182 → 317 |
| 8 | 26 → 70 | 2 → 2 | 12 → 14 | 2930 → 2813 | 611 → 792 |

表中从仅车辆状态定时唤醒指向两条通道定时唤醒。两条源各自短等 60 µs 时，4 个竞争进程下 IMU 连续漏槽缓解，但满载和缺输入明显回退。

[固定 4 个竞争进程，首窗磁盘热备对照](../review/fixed-sources.jsonl)每侧 96 次。IMU 计时事件 103 → 39，连续漏槽轮次 12 → 2，最长 13 → 2，派发端错槽 12 → 10，领取端 88 → 25。车辆状态事件 38 → 32。提交 35 → 39，但均无按时接管。旧主退出 P95 从 3414 增至 4139 µs，正文同步 P95 从 680 增至 2749 µs。首窗与连续试验的负载、故障处理和观测范围不同，不能用这里的改善替代连续验收。

### 收到授权前的轮询

[双源阻塞等待](../applications/autodrive/processes-disk-chassis-park.yaml)把两条源通道到期后的短等预算设为 0。仍需定时唤醒、有效授权和独立的启动检查。[连续运行对照](../review/fixed-parkrun.json)基线仍为原[组合配置](../applications/autodrive/processes-disk-chassis-combined.yaml)，改用每次 16 窗，每档每侧共 5088 个任务。每侧仅 4 次，不能和前批不同长度试验合并。

| 竞争进程 | IMU 错槽 | 车辆状态错槽 | 缺输入任务 | 远程未发布 / 迟到 |
|---:|---:|---:|---:|---:|
| 0 | 24 → 24 | 10 → 7 | 156 → 257 | 58 / 0 → 113 / 0 |
| 4 | 37 → 37 | 17 → 10 | 489 → 235 | 244 / 0 → 113 / 1 |
| 8 | 58 → 67 | 23 → 16 | 996 → 893 | 486 / 9 → 362 / 95 |

零竞争缺输入和满载远程迟到回退。保留为对照，仍需分别核查领取端和发布端。

### 直接预写与同步耗时

[直接预写](../applications/autodrive/processes-disk-chassis-direct.yaml)与[普通匿名页预写](../applications/autodrive/processes-disk-chassis-sources.yaml)只相差意图预写方式，预写偏移均为 42.5 ms。两条源通道各有 60 µs 的定时短等。按[固定负载](#固定竞争负载)的交错顺序，使用同一 Release 探针和同一分区。[原始记录](../review/fixed-dio.jsonl)每侧 96 次。

直接写会把部分工作移到写系统调用，不能只比较 `fsync`。`stream_profiles.py` 现同时计算开始预写到开始预留的间隔 `prewrite_to_reserve_us` 与完整准备耗时 `stage_us`。若指定分步预留，前者也包含等到预留时刻的时间。这里没有指定分步预留。请求至持久化包括排空后实际等待、收集与保存，不重复计算已完成的准备。

| 指标，µs | 普通匿名页 | 直接预写 |
|---|---:|---:|
| 预写同步 P95 / 最大 | 1845 / 2283 | 1219 / 2776 |
| 开始预写至预留 P95 | 1994 | 1643 |
| 整段准备 P95 / 最大 | 2061 / 2506 | 1741 / 3492 |
| 正文同步 P95 / 最大 | 618 / 1652 | 558 / 589 |
| 封存同步 P95 / 最大 | 482 / 1968 | 300 / 401 |
| 请求至持久化 P95 / 最大 | 1586 / 4763 | 1728 / 2453 |
| 旧主退出 P95 | 3174 | 3688 |

普通匿名页提交 29 次，按时接管 1 次。直接预写提交 40 次，按时接管 0 次。仅已提交样本计入各阶段，各有 1 次预写同步达到 2 ms，正文和封存均未达到。备组目录同步只有 5、4 个样本。整段准备 P95 下降约 16%，但最大值回退，未证明持续稳定。故障测试覆盖直接写短写、同步失败后旧页可读、未封存时拒绝发布、主备签名不符和正常接管。

### 联合配置复核

将[上一组配置](../applications/autodrive/processes-disk-chassis-combined.yaml)与[双源短轮询配置](../applications/autodrive/processes-disk-chassis-bounded.yaml)重新交错运行。后者让主组和备组各自的规划线程继承 Master 范围，给车辆状态和 IMU 各自的接收线程定时唤醒，仅对匹配且到期的定时等待者先释放调度锁再开放邮箱，将窗内轮询上限从 200 降至 60 µs，并启用直接预写。两侧使用相同的 Release 二进制、100 ms Mock 图、启动与任务时限。表中的变化是联合结果，无法归因于某一项。未改变默认配置。

[连续运行](../review/fixed-boundedrun.json)使用 CPU 12–19，正反序两批，每种负载每侧共 4 次，每次 16 窗。每行每侧 5088 个任务。使用 `stream_pressure.py --audit-schedule` 核对预约和输入版本，分别从单次日志计算最长连续漏槽，不跨进程会话拼接。这组不执行磁盘故障注入。

| 竞争进程 | IMU 漏槽 / 最长 | 车辆状态漏槽 / 最长 | 控制漏槽 | 缺输入 | 所需跨域输出缺失 / 迟到 | 完成任务 |
|---:|---|---|---|---|---|---|
| 0 | 32 / 4 → 14 / 1 | 10 / 1 → 6 / 2 | 0 → 4 | 163 → 93 | 85 / 1 → 46 / 1 | 4874 → 4965 |
| 4 | 29 / 4 → 16 / 2 | 19 / 2 → 15 / 3 | 7 → 2 | 338 → 280 | 181 / 0 → 123 / 1 | 4680 → 4762 |
| 8 | 48 / 2 → 37 / 1 | 14 / 1 → 12 / 2 | 7 → 8 | 869 → 695 | 437 / 8 → 301 / 7 | 3809 → 4220 |

[磁盘首窗对照](../review/fixed-bounded.jsonl)固定 4 个竞争进程在 CPU 12–15。两侧各 128 次，首窗提交 73 → 71 次，按时接管均为 0。IMU 连续漏槽轮次 8 → 2，最长 3 → 2。车辆状态连续漏槽轮次 2 → 1，但发生漏槽的轮次 15 → 21。下表只统计已提交样本，整组退出按逐次相加后取分位。

| 环节，µs | 原配置 P95 / 最大 | 双源短轮询 P95 / 最大 |
|---|---:|---:|
| 预写同步 | 1768 / 2010 | 1205 / 1513 |
| 完整准备 | 2212 / 2480 | 1963 / 2273 |
| 正文同步 | 556 / 2818 | 598 / 631 |
| 封存同步 | 292 / 389 | 304 / 411 |
| 请求至持久化 | 1594 / 3731 | 1651 / 1891 |
| 旧主退出 | 3109 / 3872 | 3785 / 4919 |
| 工作进程回收 | 871 / 2770 | 587 / 1160 |
| 整组退出 | 3687 / 4478 | 3858 / 4981 |

[独立热备验收](../review/fixed-bounded-gate.jsonl)保持首次启动偏差上限 1000 µs。64 次中 29 次未到注入点，35 次已注入但均被拒绝。首次耗尽余量的阶段为旧主退出 27、工作进程回收 3、恢复 2、验证 1、意图 1、提升身份检查 1。35 次预写、正文、封存同步均小于 2 ms，只有 1 次测到备组意图目录同步。连续运行三档的 IMU 漏槽和缺输入均下降，但车辆状态最长连续漏槽均增加 1，零竞争和满载控制漏槽增加。严格计时、旧组回收、磁盘同步尾部和原时轴接管均保持开放。

### 旧主退出与备组预同步

在[双源短轮询配置](../applications/autodrive/processes-disk-chassis-bounded.yaml)上，只把 Master 与其规划线程范围从 CPU 16–19 改为 [CPU 18–19](../applications/autodrive/processes-disk-chassis-pair.yaml)。主备使用同一配置，工作进程仍可用 12–19，竞争进程仍占 12–15。未独占任何 CPU。使用同一分区、探针和接管时限。

[正反序对照](../review/fixed-pair.jsonl)每侧 128 次。首窗提交 79 → 89 次，按时接管 3 → 2 次。IMU 连续漏槽轮次 1 → 0，车辆状态连续漏槽轮次 2 → 3。以下 P95 仅统计已提交样本，单位为 µs。

| Master 范围 | 旧主退出 | 工作进程回收 | 整组退出 | 预写同步 | 正文同步 | 封存同步 | 请求至持久化 |
|---|---:|---:|---:|---:|---:|---:|---:|
| 16–19 | 2990 | 971 | 3632 | 1259 | 669 | 294 | 1925 |
| 18–19 | 3164 | 1494 | 3840 | 1266 | 638 | 981 | 2994 |

两批的整组退出 P95 分别为 3021 → 3202 和 3632 → 3983 µs。两 CPU 方案使工作进程回收成为首次耗尽余量的轮次从 11 增至 31，不采用该调整。

[另两批](../review/fixed-pairwait.jsonl)使用 `--audit-parent`，每侧 64 次。只在这两批中先用 `waitid(WNOWAIT)` 观察，再用 `wait4` 回收。读数开销保留在预算内，不与常规样本合并。备组在旧主开始退出前或同时进入等待的仅 1/28 和 2/36。时长 P95 如下，父进程排队只覆盖等待采样区间，不能代表进入等待之前的排队。

| Master 范围 | 开始退出至进入等待 | 等待至首次观察 | 首次观察至回收 | 父进程排队 | 与退出重叠的预同步 | 旧主退出 | 整组退出 |
|---|---:|---:|---:|---:|---:|---:|---:|
| 16–19 | 2538 | 1405 | 42 | 9.84 | 2414（27 次） | 3067 | 3232 |
| 18–19 | 3297 | 1980 | 49 | 21.805 | 3154（34 次） | 3323 | 4109 |

直接热备在进入退出等待之前完成备组预同步。用 `stream_profiles.py` 和 `stream_boundary.py --exits` 查看 `standby_presync_us` 与 `exit_presync_overlap_us`。前者覆盖预同步区间，后者为它与旧主开始退出至父进程确认回收区间的交集。预同步使用相对持久化时间，须用同一轮的 `observer_us` 对齐。两者不能与退出相加，不能从时限扣除。缺失预同步不补零。观察到的 6 次旧主退出至少 3000 µs，其中 3 次重叠达 2744–3320 µs。仅凭重叠不能推断旧主在内核中实际退出的时刻。

新增检查拒绝预同步晚于等待开始的记录。16 份历史归档中的 1784 条退出等待记录通过核验，其中 196 条附预同步时间。Release、ASan + UBSan、启用 CUDA 编译的主机回归各 75/75，排除硬件用例。增加统计后，三套构建的接管和恢复用例各复测 2/2，离线接管检查 53/53。

### 只提前同步目录

在相同的 4 进程固定负载下，比较[提交后同步镜像与目录](../applications/autodrive/processes-disk-chassis-bounded.yaml)与[只提前同步目录](../applications/autodrive/processes-disk-chassis-directory.yaml)。唯一变量是 `standby_image_sync` 从 `on_commit` 改到 `on_promotion`。取得独占租约后仍完成镜像同步与检查，未取消任何持久化屏障。

[交错对照](../review/fixed-directory.jsonl)各 128 次，首窗提交 61 → 68 次，按时接管 3 → 1 次。旧主退出 P95 在两批分别为 3679 → 3771、2992 → 3446 µs。合并同配置按提交统计如下。预同步只在收到提示并实际执行时计入。

| 指标，µs | 镜像和目录均提前 | 只提前同步目录 |
|---|---:|---:|
| 预同步样本数 | 59 | 67 |
| 预同步中位 / P95 | 1551 / 2748 | 1193 / 3290 |
| 预同步与旧主退出重叠 P95 | 2748 | 3281 |
| 旧主退出 P95 | 3487 | 3514 |
| 工作进程回收 P95 | 1099 | 1418 |
| 整组退出 P95 | 3589 | 3767 |
| 请求至持久化 P95 | 1734 | 1946 |

[只提前同步目录的独立验收](../review/fixed-directory-gate.jsonl)中，32 次未到注入点，32 次已注入，1 次按时接管。其余首次耗尽余量的阶段为旧主退出 21、工作进程回收 1、提升身份核对 2、提升加载 2、意图 5。启动上限仍为 1000 µs。预写、正文、封存同步在 32 次提交中均未达到 2 ms。备组意图目录同步只有 6 个样本。虽然提前同步的中位耗时下降，退出及整组回收 P95 仍回退，不推荐切换。不同时间段的独立验收不能直接作为 A/B 对照。

复核命令在 Edge 目录执行。前两条验证原始记录并按配置摘要重新分组。未全部通过时返回 3。最后一条运行离线测试。

```sh
python3 -B benchmarks/stream_profiles.py review/fixed-directory.jsonl
python3 -B benchmarks/stream_profiles.py review/fixed-pairwait.jsonl
python3 -B tests/stream_takeover_check.py
```

### 备组屏障与退出分段

[首窗磁盘对照](../review/fixed-barriers.jsonl)采用 Release、100 ms Mock、CPU 12–19，4 个竞争进程固定在 12–15。使用 `--audit-parent` 采样，正反序各 96 次，每个配置共 96 次。启动偏差上限 1000 µs。对照[镜像与目录均提前](../applications/autodrive/processes-disk-chassis-bounded.yaml)和[只提前同步目录](../applications/autodrive/processes-disk-chassis-directory.yaml)。两侧首窗提交 55 / 53，按时接管 13 / 11。以下为有读数的次数及 P95，单位 µs。

| 阶段 | 均提前 | 只提前同步目录 |
|---|---:|---:|
| 镜像预同步 | 48 / 1354 | 未执行 |
| 目录预同步 | 48 / 1391 | 43 / 1850 |
| 预同步整体 | 48 / 2175 | 43 / 1850 |
| 退出至等待入口 | 55 / 2374 | 53 / 1878 |
| 入口至首次观察 | 55 / 2292 | 53 / 1546 |
| 观察至回收 | 55 / 54 | 53 / 44 |
| 锁内加载时的镜像同步 | 未执行 | 32 / 374 |
| 整组退出 | 55 / 3432 | 53 / 2625 |

最慢一轮整组退出 6456 µs，未执行预同步，退出等待占 5383 µs。另一次旧主退出 3402 µs，预同步两段与退出分别重叠 1772、1111 µs，进入等待后仅 18 µs 才观察到退出。不能仅凭终点判断哪一步在阻塞。两侧分别有 6、10 次在保存阶段已经耗尽余量。正文同步 P95 均超过 10 ms，文件系统剩余可用约 2.1 GiB。CPU 负载受控，存储背景负载未固定。暂不改变默认值。

针对性测试覆盖同步、封存、接管和失败拒绝。离线重算 21 份固定负载记录共 3904 次尝试，并核查 1892 条等待记录。重算成功只说明证据一致，未通过的验收仍然失败。

### 双源配置逐窗退出

[固定负载复测](../review/fixed-drain.jsonl)仍使用父进程采样。只在[双源短轮询配置](../applications/autodrive/processes-disk-chassis-bounded.yaml)中增加 [checkpoint_planner 逐窗回收](../applications/autodrive/processes-disk-chassis-drain.yaml)。每侧 96 次。首窗提交 63 → 61，按时接管 1 → 3。旧主退出 P95 为 3101 → 2588 µs，工作进程回收 P95 为 660 → 1289 µs。整组退出 P95 为 3158 → 2901 µs，最大 3511 → 5088 µs。

保存阶段已耗尽余量的有 51、50 次。两侧正文同步 P95 均超过 10 ms，实际观测预同步只有 12、11 次。只有主进程先退出无法保证整组更快清空。保留常驻规划线程基线，后续分别复核有提示和无提示的完整路径。

### 备组并行预同步

[串行基线](../applications/autodrive/processes-disk-chassis-bounded.yaml)与[并行方案](../applications/autodrive/processes-disk-chassis-parallel.yaml)只相差 `standby_sync_order`。仍在 42.5 ms 预写。使用[同负载父进程采样](../review/fixed-syncpair.jsonl)，每侧 96 次，提交 67 → 74 次，按时接管均为 0。65 → 60 次在保存阶段已经耗尽余量。两侧正文同步 P95 为 10676、10644 µs，整组退出 P95 为 2246、2916 µs。

分别只有 2 和 14 次观测到预同步。并行组同时处于两段同步的时长中位为 84.5 µs，最长 937 µs。最长一次目录同步为 5002 µs。未到预同步的尝试也包含在整组退出统计中，不能将两侧差异全归因于同步顺序。保留默认串行。另行复测预写时机，减少在保存阶段就失去的接管机会。

### 推迟预写与分组复核

[预写时机对照](../review/fixed-stage82.jsonl)使用相同的固定负载、父进程采样和 100 ms 原图，每侧 96 次。只把[原 42.5 ms](../applications/autodrive/processes-disk-chassis-bounded.yaml)改到[82.5 ms](../applications/autodrive/processes-disk-chassis-late-stage.yaml)。提交 56 → 67，按时接管 4 → 22。整组退出 P95 在两批分别为 4107 → 4014、2909 → 2374 µs。正文同步达到 2 ms 的次数为 32/56 → 3/67。较晚准备有时会妨碍收集，3 次在收集前已经越界。IMU 连续漏槽轮次 0 → 2。

| 阶段，µs | 42.5 ms P95 | 82.5 ms P95 |
|---|---:|---:|
| 准备 | 11438 | 16501 |
| 正文同步 | 10642 | 1553 |
| 请求至持久化 | 11907 | 4779 |
| 旧主退出 | 3331 | 2944 |
| 工作进程回收 | 756 | 392 |
| 整组退出 | 3375 | 3251 |

[保持 82.5 ms 再比较同步顺序](../review/fixed-latepair.jsonl)，从串行到[并行](../applications/autodrive/processes-disk-chassis-late-parallel.yaml)，每侧 96 次，首窗提交 62 → 61，按时接管 24 → 25。全部提交均执行预同步。预同步 P95 为 2097 → 1547 µs，进入等待前与预同步不重叠的剩余耗时 P95 为 257 → 1234 µs，整组退出中位 1592 → 1387 µs、P95 为 3303 → 3388 µs。并行收益没有稳定传到整组回收。

`stream_profiles.py` 的 `exit_by_presync` 按实际记录分列串行、并行、仅目录、只有总时长和未观测五种情况。每次只归入其中一组，未到提交点仍计入总体尝试次数。固定 CPU 竞争并未固定存储背景活动，不将不同批次的绝对数当成单项效果。

### 整组退出与独立验收

先在[82.5 ms 串行配置](../applications/autodrive/processes-disk-chassis-late-stage.yaml)中仅关闭备组工作进程的提前轮询，保留 Master 1000 µs 恢复回包轮询。[阻塞等待](../applications/autodrive/processes-disk-chassis-late-park.yaml)与原配置[各 96 次](../review/fixed-latepark.jsonl)，仍使用 `--audit-parent`。首窗提交 66 → 55，按时接管 23 → 28。工作进程回收 P95 为 357 → 205 µs，整组退出 P95 为 2665 → 3383 µs。

[常规正反序对照](../review/fixed-overlap.jsonl)关闭额外等待和父进程采样。A 为[42.5 ms 的串行基线](../applications/autodrive/processes-disk-chassis-bounded.yaml)，B 为[82.5 ms、并行同步、工作进程阻塞等待](../applications/autodrive/processes-disk-chassis-late-overlap.yaml)。仍使用同一个 Release 探针、100 ms 首窗、CPU 12–19、4 个竞争进程和 1000 µs 启动偏差上限。各 128 次，首窗提交 65 → 71，按时接管 11 → 25。两批整组退出 P95 分别为 2723 → 2929、2510 → 2133 µs，变化方向不同。

| 指标，µs | A 中位 / P95 | B 中位 / P95 |
|---|---:|---:|
| 请求至持久化 | 975 / 1784 | 869 / 1270 |
| 预同步（63、71 次） | 1192 / 2094 | 626 / 1941 |
| Master 退出 | 1383 / 2501 | 1251 / 2537 |
| 工作进程回收 | 25 / 585 | 25 / 1017 |
| 整组退出 | 1508 / 2572 | 1306 / 2650 |

首次耗尽余量在旧主退出或回收的轮次为 27 → 8，恢复阶段为 4 → 17。IMU 连续漏槽轮次 4 → 2，车辆状态 2 → 1。较快到达后续阶段并不保证原时轴可接管。

独立验收同样关闭额外采样。[B 组](../review/fixed-overlap-gate.jsonl)未注入 26 次，注入 38 次，按时 7 次。拒绝中 13 次在恢复时耗尽余量，7 次在意图持久化之后，5 次在旧主退出时。[仅推迟预写](../review/fixed-stage82-gate.jsonl)未注入 40 次，注入 24 次，按时 3 次。两组均未通过，不互作配对基线。配置仍为实验选项。

新增 `--single` 只接收一份完整的单配置热备记录，核对指定 Processes 文件的 SHA-256，保留原采样设置和预算。以下命令在 Edge 目录运行，原始证据未全数达标时退出 3，输入错误或摘要不匹配时退出 2。

```sh
p=applications/autodrive
python3 -B benchmarks/stream_profiles.py review/fixed-overlap.jsonl
python3 -B benchmarks/stream_profiles.py review/fixed-overlap-gate.jsonl \
  --single "$p/processes-disk-chassis-late-overlap.yaml"
python3 -B benchmarks/stream_profiles.py review/fixed-stage82-gate.jsonl \
  --single "$p/processes-disk-chassis-late-stage.yaml"
```

### 监督故障诊断

本轮 Release 和启用 CUDA 的非硬件回归各 75/75。ASan + UBSan 首轮 74/75，`supervision` 监控端未在预期检查处收到合法续租，另一个进程报告 `std::bad_variant_access`。原样单独复测通过。首次日志不足以确认哪一端先失败，也不能据此推断存储或调度根因。

原测试在有执行结果时直接取 `CpuReport`，遇到诊断分支反而可能丢失实际错误。现在先检查结果类型和记录是否为空，报告模式、IPC 状态、错误类型及详情。监控端在按下标读写消息前检查长度。没有改变运行时代码、故障注入、续租条件、超时或成功判断。改动后两个 Release 版本各单独通过 1 次，ASan + UBSan 在 CPU 48–55 上另连续通过 5 次。续租异常保留为待复现项。

### 固定负载退出观测里程碑

本轮自 `842c9e6` 起共记录 1792 次固定负载尝试，含正反序对照与两组单独验收，后者不合并评分。**完成主机侧分段计时和证据复核，整组退出尾延迟与生产验收未通过。** 未更改默认同步顺序、默认预写时间、原时轴、任务时限或接管门槛。

[关闭额外采样的预写时机复测](../review/fixed-stage82plain.jsonl)在三套回归结束后进行。使用同一个 Release 探针、同一分区、CPU 12–19，4 个竞争进程固定在 12–15，原 100 ms 自动驾驶 Mock 首窗，首次启动偏差上限 1000 µs。两份进程配置只改变 `checkpoint_stage_us`。各 128 次。

| 指标 | [42.5 ms](../applications/autodrive/processes-disk-chassis-bounded.yaml) | [82.5 ms](../applications/autodrive/processes-disk-chassis-late-stage.yaml) |
|---|---:|---:|
| 首窗提交 | 82 | 79 |
| 观测到预同步 | 5 | 72 |
| 两批按时接管 | 0 + 0 | 4 + 20 |
| 正文同步 ≥ 2 ms | 76/82 | 1/79 |
| 正文同步 P95，µs | 20832 | 541 |
| 请求至持久化 P95，µs | 21825 | 4233 |
| 旧主退出 P95，µs | 2300 | 3126 |
| 工作进程回收 P95，µs | 840 | 835 |
| 整组退出中位 / P95，µs | 1474.5 / 2449 | 1414 / 3312 |

原配置有 77 次在保存时越界，未观测到预同步。推迟预写有 5 次在收集之前或收集时越界，1 次在保存时越界。两侧已提交样本实际经历的阶段不同。两批整组退出 P95 分别为 2450 → 3454、2390 → 2882 µs。先前带父进程采样的改善没有复现。尚无证据表明某一配置在相同存储负载下能稳定降低整组退出 P95。

复核覆盖 30 份固定负载归档、5504 次尝试。870 条带退出等待采样，572 条同时有预同步，723 条有镜像或目录分段。逐条核对进入等待、首次观察、回收的总时长，核对重叠去重和各分组总数。另有 1772 条历史预同步只保留总耗时，不推算分段。25 份进程布局与架构图的 15 个节点、19 个输入一致。

Release、启用 CUDA 编译的非硬件回归各 75/75。ASan + UBSan 首轮 74/75，[补强监督测试诊断](#监督故障诊断)后整套复测 75/75。离线接管检查 56/56。本机测试未执行硬件复位、掉电或车辆实测。下一步在相同的预同步路径上比较等待前后排队和回收，降低恢复分发与意图持久化后至实际启动的延迟，复现监督续租异常。

### 预同步与旧组回收并发

[串行基线](../applications/autodrive/processes-disk-chassis-late-stage.yaml)与[并发回收](../applications/autodrive/processes-disk-chassis-release.yaml)只改变 [standby_sync_order](PROCESSES.zh-CN.md#同步期间回收旧组)。两组均使用同一 Release 探针、原图、100 ms 首窗、82.5 ms 预写、1000 µs 首启动限制，CPU 12–19，4 个竞争进程固定在 12–15。每项正反两批交错对照。操作系统和磁盘背景负载未固定。

| 观测，时长为 P95，µs | [父进程采样](../review/fixed-release-sync.jsonl)，各 96 次 | [常规](../review/fixed-release-plain.jsonl)，各 128 次 |
|---|---:|---:|
| 已提交 / 实际预同步 | 64 / 63 → 65 / 65 | 61 / 60 → 51 / 49 |
| 按时接管 | 20 → 19 | 19 → 9 |
| 退出开始至进入等待 | 2275 → 227 | 未采样 |
| 整组退出，已提交 | 2712 → 2596 | 2891 → 3110 |
| 整组退出，已预同步 | 2712 → 2596 | 2852 → 3110 |
| 退出开始至同步并回收完成，已预同步 | 2715 → 2809 | 2862 → 3800 |

并发组常规采样中，提交同步任务至实际开始 P95 为 1167 µs，整组清空后距离屏障完成的正差 P95 为 834 µs。提前进入等待没有稳定改善完整路径，默认配置保持串行。离线检查 57/57，定向 Release 测试 6/6，包含拒绝与异常退出。两份记录使用 `python3 -B benchmarks/stream_profiles.py` 分别重算，均返回 3，严格接管未通过。

### 恢复回包与工作组回收

本节均采用上节常规采样条件。每对试验只改变一项，每侧 128 次。[工作进程阻塞、Master 提前轮询](../applications/autodrive/processes-disk-chassis-late-park.yaml)为共同基线。两次试验分时进行。

[逐窗退出](../review/fixed-restore-quiet.jsonl)只在[实验配置](../applications/autodrive/processes-disk-chassis-quiet.yaml)启用 `checkpoint_planner: per_window`。首窗提交 74 → 78，按时 24 → 27。旧主退出中位 1339 → 1098.5 µs，但工作组回收 P95 为 616 → 1411 µs，整组退出 P95 为 2546 → 3610 µs。两批整组退出尾部均回退，后续保留常驻规划线程。

[关闭 Master 恢复回包轮询](../review/fixed-restore-block.jsonl)只在[双侧阻塞配置](../applications/autodrive/processes-disk-chassis-block.yaml)设置 `restore_reply_poll_us: 0`。首窗提交 81 → 73，按时接管 14 → 18。整组退出 P95 为 2765 → 2517 µs。首次在恢复阶段耗尽余量 32 → 6 次，在发布意图时耗尽 7 → 17 次，发布后被拒 9 → 15 次。不能把前一阶段减少的失败全算成有效接管。

| 恢复观测，µs | 回包轮询 | 回包阻塞 |
|---|---:|---:|
| 总时间中位 / P95 | 181.5 / 974 | 107 / 891 |
| 首个确认等待 P95 | 73 | 86 |
| 第二个确认等待 P95 | 811 | 51 |
| 第三个确认等待 P95 | 795 | 775 |

[分析工具](../benchmarks/stream_profiles.py)从最后一次发送完成开始按顺序计算各域确认间隔。分项百分位不能相加。只在收到全部回复时有完整恢复耗时。第二批阻塞配置的恢复 P95 仍达 981 µs，后续复核各域唤醒时的调度竞争。两对记录均未通过严格门槛。

### 恢复等待的临时调度范围

[正反序对照](../review/fixed-restore-spread.jsonl)两侧均阻塞等待状态包和回包，按原 100 ms 时轴、相同固定负载，均为 128 次。只将[原配置](../applications/autodrive/processes-disk-chassis-block.yaml)改为[指定三个等待 CPU](../applications/autodrive/processes-disk-chassis-spread.yaml)。首窗提交 68 → 73，按时接管 25 → 18，两批分别为 20 → 15 和 5 → 3。恢复阶段首个越界 3 → 10 次。

| 指标，µs | 继承 | 仅等待时指定 CPU |
|---|---:|---:|
| 整组退出 P95，全部提交 | 3476 | 2806 |
| 整组退出 P95，实际串行预同步 | 3476 | 2810 |
| 退出至提升检查 P95，实际串行预同步 | 3478 | 2810 |
| 恢复中位 / P95 | 103 / 234 | 343 / 1082 |

两批首窗未提交共 39、76 次，主机负载变化明显。恢复等待时的 CPU 分配不直接控制旧主回收，不能据此推断因果。按时接管次数和恢复时间支持本机继续使用未指定 CPU 的配置。保留[可选调度范围](PROCESSES.zh-CN.md#热备接收恢复包的-cpu-范围)供有独立 CPU 的部署验证。

### 固定负载恢复验收里程碑

从 `2265d10` 开始，本轮完成 1280 次固定负载磁盘接管尝试，另有 48 次独立的有限服务故障注入。采用相同 100 ms 图、[双侧阻塞进程配置](../applications/autodrive/processes-disk-chassis-block.yaml)和 CPU 12–19。固定测试进程的 CPU 竞争，未控制其他主机活动和存储背景。所有运行时默认值、原图和验收时限保持不变。[复现命令](SERVICE.zh-CN.md#固定竞争负载验收)。

#### 单次故障的快速重启

[快速档](../applications/autodrive/acceptance-fast.yaml)开启 `--prepare-retry`，有限服务每次运行 10 窗，共 792 个任务。每批分别注入 6 次 Master 退出和 6 次单个工作进程退出，每次均在新启动的测试服务内只注入一次。从信号发送至新会话共同激活不超过 100000 µs。每批独立判定。

| 竞争进程 / 批次 | 按时激活 | 中位，µs | 最慢，µs | 新会话严格计时 |
|---|---:|---:|---:|---:|
| [4 个](../review/recovery-fast-four.jsonl) / 1 | 12/12 | 56981.5 | 70907 | 3/12 |
| 4 个 / 2 | 12/12 | 55091.5 | 97061 | 1/12 |
| [8 个](../review/recovery-fast-eight.jsonl) / 1 | 12/12 | 71272 | 91518 | 0/12 |
| 8 个 / 2 | 12/12 | 55741.5 | 63482 | 0/12 |

四批均通过快速重启，逐份复核清单、文件摘要、两个会话、各阶段时长之和与最终评分。最慢一次为 4 个竞争进程下的一次工作进程失效，仅余 2939 µs。**只关闭上述配置与样本范围内的单故障快速重启测试**。该路径从头执行 Mock，不能证明业务状态连续或第一份有效控制输出按时。连续故障、长时间运行、恢复后的严格计时仍开放。

#### 原时轴磁盘接管

[无缝档](../applications/autodrive/acceptance-seamless.yaml)独立运行 64 次，CPU 12–15 各一个竞争进程。核对[计划与评分](../review/recovery-block-seamless.jsonl)和[逐次记录](../review/fixed-block-gate.jsonl)。首窗未提交 33 次，实际注入 31 次，按时 5 次，整批 **5/64，失败**。其余 26 次按首次耗尽余量或拒绝位置分组，保存 3、旧主退出 5、取得租约 1、恢复 1、持久化新意图 10、发布后严格计时 6。下轮优先检查首窗漏槽与接管意图同步。

本轮回算 36 份固定负载接管归档共 6784 次，包含 999 条退出等待采样和 114 条并发同步任务。逐条检查等待区间相加、并发同步跨段交集及会合先后。核对 28 份底盘进程 YAML 与图中 15 个节点、19 个输入。Release、启用 CUDA 编译的非硬件测试、ASan + UBSan 均为 76/76。接管离线测试 57/57。新增验收入口的回归在三套构建上单独复测通过。ASan + UBSan 监督测试再连续复测 5 次均通过，先前的续租异常未复现，根因仍未确认。未执行 GPU 复位、断电或实车测试。

### 重启后的启动偏差

有限服务的每次完整部署在 `deployment.start_delay` 中给出启动数 `started` 以及 `started_us − planned_us` 的最近秩 P95、P99、最大值（µs）。没有启动样本时省略三个延迟值。漏槽只计 `MissedSlot`，按计划时刻分成零时刻 `opening_missed`、首个半开窗口内 `first_window_missed` 和全部 `missed_slots`，三者不能相加。跨次比较应同时报告任务数、启动数、漏槽与计时通过数。新会话以该次共同激活为时间原点，预备重启和普通重启共用口径。没有完整终态的尝试不能推算延迟或计作通过。

### 工作进程的可选 CPU 集合

[工作进程集合](PROCESSES.zh-CN.md)支持单核或多核，CPU 号由部署方指定。测试覆盖有限服务、跨窗重建、启动集合外的 CPU、重复和空集合、未知进程、冲突绑定、父进程集合不变以及检查点预告签名不匹配。缩小允许集合也可能增加排队，评估时保留原图、固定竞争进程、全部尝试和原始截止时间，比较启动延迟、漏槽和完成率。

### 租约内热备意图页更新

[热备接管意图](PROCESSES.zh-CN.md#热备接管意图)的 `standby_rewrite_us` 依次记录恢复后到文件同步开始、同步结束和开始关闭的偏移。离线检查保留 `intent_us` 全段和 `verify_us`，另报文件同步区间。只有替换路径统计重命名和目录同步。不能仅凭一段同步变短判断整条路径达标。回归覆盖租约、身份与字节变化、被拒绝的算子恢复、短写、同步失败、超长回退、重复加载、接管后继续封存、证据缺失及倒序。

### 热备意图延迟对照

在 `549c6b4` 上使用 [100 ms 部署](../applications/autodrive/deployment-window-brief.yaml)、CPU 12–19、4 个固定竞争进程、相同探针与 ext4 设备。两批各 128 次，第二批交换两份进程配置。首个回调启动偏差上限 1000 µs，原图时限及严格计时不变。[原始记录](../review/fixed-intent-pages.jsonl)可用 `python3 -B benchmarks/stream_profiles.py review/fixed-intent-pages.jsonl` 复核。退出码 3 表示存在未通过尝试。

| 发布策略 | 首窗提交 | 漏槽涉及的尝试 | 零时刻漏槽 / 首窗全部漏槽 | 意图完成样本 | 意图中位 / P95，µs | 校验至意图完成中位 / P95，µs | 无缝通过 |
|---|---:|---:|---:|---:|---:|---:|---:|
| [新文件](../applications/autodrive/processes-disk-chassis-block.yaml) | 61/128 | 66 | 59 / 157 | 49 | 483 / 962 | 674 / 1234 | 19/128 |
| [原页更新](../applications/autodrive/processes-disk-rewrite.yaml) | 74/128 | 50 | 49 / 138 | 54 | 270.5 / 390 | 556.5 / 904 | 34/128 |

两批意图 P95 分别为 962→399 和 949→360 µs，校验至意图完成 P95 为 1234→904 和 1102→763 µs。仅关闭本机这两批的意图延迟对照。延迟只覆盖已到达该阶段的尝试，包括随后被拒绝的激活。全部首窗失败都有事件明细。首窗漏槽分批为 57→64 和 100→74，方向不一致，不能据此认定调度改善。两组均未达到无缝验收，保留默认替换协议。

### 缩小工作进程范围的代价

CPU 12–19，12–15 各一个竞争进程。每组 A、B、B、A 四批，每批 4 次 Master 和 4 次工作进程单故障。预备重启 10 窗，每配置 12672 个任务。使用 [FAST](../applications/autodrive/acceptance-fast.yaml)，原始批次均通过 100 ms 重新激活。表中的延迟是逐次启动偏差 P99 的中位数，单位 µs。用 `python3 -B benchmarks/restart_profiles.py 文件名` 复算。

| 对照 | 配置 | 重新激活最慢，µs | 启动偏差 | 首窗漏槽 / 总漏槽 | 完成任务 | 严格计时 |
|---|---|---:|---:|---:|---:|---:|
| [进程集合](../review/restart-domain-masks.jsonl) | 原配置 | 59723 | 396.5 | 17 / 71 | 12270 | 2/16 |
| 同组 | 相邻集合 | 62093 | 246.5 | 16 / 140 | 12106 | 2/16 |
| [等待策略](../review/restart-dispatch-only.jsonl) | 原配置 | 60214 | 298 | 22 / 56 | 12337 | 3/16 |
| 同组 | 只改自适应等待 | 60810 | 332.5 | 30 / 153 | 11935 | 3/16 |

原配置沿用 [短等待](../applications/autodrive/deployment-window-brief.yaml)和[双侧阻塞](../applications/autodrive/processes-disk-chassis-block.yaml)。[调度器等待](../applications/autodrive/deployment-dispatch-brief.yaml)在各次释放前允许调度线程轮询 90–180 µs，关闭工作线程的自适应轮询。第二组只换此部署。第一组还使用[相邻 CPU 集合](../applications/autodrive/processes-disk-domains.yaml)，有限激活提前量从 3 改为 7 ms。有限服务不执行热备磁盘协议。

额外两批独立无缝验收未通过。[原页更新](../review/recovery-disk-page.jsonl)配短等待，首窗提交 40/64，[首窗漏槽 39，接管通过 6/64](../review/fixed-disk-page-gate.jsonl)。17 次首先在 Master 退出阶段耗尽余量。[相邻集合](../review/recovery-domains-page.jsonl)配调度器等待并取消流式回执定时器，首窗提交 22/64，[首窗漏槽 131，通过 4/64](../review/fixed-domains-page-gate.jsonl)。这两批分别验收，未做交错配对。保持默认调度配置不变。

### 首窗与重启抖动对照里程碑

从 `89faaea` 起完成两项本机 CPU Mock 对照，分别覆盖[接管意图](#热备意图延迟对照)和有限重启。正式归档的 120 次单故障重启均在原 100 ms 预算内激活，最慢 74787 µs，只有 14 次新会话严格计时通过。另有 448 次交错热备尝试和三批共 192 次独立无缝验收。主机共享，外部负载和磁盘背景未锁定。这些数据不能证明生产可用性。

#### 有限服务的三核共享配置

同一份 [DAG](../applications/autodrive/dag.yaml)、Mock 和验收策略。CPU 12–19，固定竞争进程占用 12–15。A 沿用 [原部署](../applications/autodrive/deployment-window-brief.yaml)和[原进程配置](../applications/autodrive/processes-disk-chassis-block.yaml)。B 使用[调度器短轮询](../applications/autodrive/deployment-dispatch-brief.yaml)和[三核共享](../applications/autodrive/processes-disk-three-cpus.yaml)，采集与驾驶共享 CPU 16–18，感知继承启动集合。有限服务在全部就绪后预留 7 ms，原配置为 3 ms。重新激活总预算保持 100 ms。结果指组合效果。

[原始批次](../review/restart-three-cpus.jsonl)按 A、B、B、A 运行，每批各 4 次 Master 和工作进程单故障。每次在预备的新会话内执行 10 窗。延迟单位 µs，P95、P99 先在每次会话内计算，再取会话中位数。

| 配置 | 按时激活 | 首窗漏槽 / 总漏槽 | 已完成 / 计划 | P95 / P99 | 最大启动偏差 | 严格计时 |
|---|---:|---:|---:|---:|---:|---:|
| A | 16/16 | 20 / 70 | 12323 / 12672 | 228 / 358.5 | 3488 | 1/16 |
| B | 16/16 | 8 / 49 | 12524 / 12672 | 146 / 272 | 861 | 3/16 |

两对首窗漏槽分别为 15→7 和 5→1，均发生在首窗内部，零时刻均无漏槽。最差会话 P99 从 628 增至 695 µs。另用 B 做[四竞争进程复测](../review/restart-three-repeat.jsonl)及[八竞争进程压力测试](../review/restart-three-busy.jsonl)，分别 12/12 按时激活，严格计时均 0/12，总漏槽 167 和 300，P99 中位数 348 和 630.5 µs。仅关闭指定配对样本的性能对照，稳定性仍开放。

#### 热备及剩余门槛

[热备交错对照](../review/fixed-three-cpus.jsonl)固定原短等待部署和原页更新，只改变滚动进程允许集合。每组 96 次。三核共享使首窗漏槽从 56 变为 52，零时刻漏槽从 25 变为 18，首窗提交从 61 降到 59，无缝通过从 32 降到 22。[完整 B 组合独立评分](../review/recovery-three-page.jsonl)与[逐次记录](../review/fixed-three-page-gate.jsonl)显示首窗提交 27/64，无缝通过 1/64。保留原调度默认值。优先处理连续漏槽、旧 Master 退出和恢复后的严格计时。

早期试跑有额外工作进程丢失、身份复核失败及激活超过 100 ms 的样本。工具拒绝了不完整批次，未纳入上述正式记录。跳过部分工作线程唤醒的实现使 64 次首窗漏槽从 21 增至 33，已撤回。所有故障都针对测试子进程。未执行硬件复位或物理掉电试验。最终 `build`、`build-cuda`、`build-sanitize` 分别执行 `ctest --test-dir 构建目录 -LE hardware -j4 --output-on-failure`，各 76/76 通过。已按归档摘要复核探针、可执行文件、YAML 与对应的测试脚本。

#### 复核命令

在 Edge 目录执行以下命令。快速重启的工具核对完整批次及原评分。热备命令在有尝试未通过时返回 3，仍会输出统计。

```sh
python3 -B benchmarks/restart_profiles.py review/restart-three-cpus.jsonl
python3 -B benchmarks/stream_profiles.py review/fixed-three-cpus.jsonl
python3 -B benchmarks/stream_profiles.py review/fixed-three-page-gate.jsonl \
  --single applications/autodrive/processes-disk-three-cpus.yaml
```

复跑沿用[固定竞争负载命令](SERVICE.zh-CN.md#固定竞争负载验收)，替换对应 Deployment 和 Processes 文件。有限对照每批 `--rounds 4`，独立复测 `--rounds 6`。热备交错采用同一探针和 `--alternate-processes`，交换次序各跑一批。

### 优先源提前唤醒与限时等待

在 `stream_receipt_wake: timer` 下允许同时指定 `receipt_timer_lead_us` 和 `receipt_timer_spin_us`。提前量与预算之和不超过 1000 µs，且小于最短窗口。授权、启动检查、原预约和超时策略保持不变。[配置与记录](PROCESSES.zh-CN.md)说明两项独立语义。Release 的 deployment、stream、dag_stream 覆盖上限、越界、实际运行与篡改记录。

短测用 CPU 12–19、100 ms Mock、[原布局](../applications/autodrive/processes-disk-rewrite.yaml)与只增加 100 µs 提前量的布局。每侧两次各 8 窗，`--audit-locks`。8 个竞争进程时 IMU 漏槽 23 → 26，车辆状态 11 → 12，缺输入任务 353 → 262。两组均有超时，不能按单项收益选用该预算。继续以原预约对照短预算。

### 主组复用封存页的退出代价

[实验配置](../applications/autodrive/processes-disk-reuse.yaml)仅将[原配置](../applications/autodrive/processes-disk-rewrite.yaml)的 `intent_prewrite` 从 `direct_4k` 改为 `reuse_4k`。热备首次恢复仍用 `standby_intent: rewrite_4k`。测试覆盖组合约束、签名、跨两窗续跑、错误身份和内容、短写、同步失败、大记录替换和损坏记录。Release 的 durable、deployment、stream_cut、stream_takeover_check 通过。

[两批交错采样](../review/fixed-primary-reuse.jsonl)固定 CPU 12–19，四个竞争进程占用 12–15。100 ms CPU Mock，首个回调偏差上限 1000 µs。正反序各 128 次，每侧合计 128 次。仅在已提交样本上计算微秒分位数。每行保留原始分母。

| 主组 | 首窗提交 | 无缝通过 | 旧主退出中位 / P95 | 整组退出 P95 | 保存 P95 | 从请求至持久化 P95 |
|---|---:|---:|---:|---:|---:|---:|
| 匿名预写 | 53/128 | 3/128 | 2140 / 3615 | 4020 | 1035 | 3696 |
| 原页复用 | 48/128 | 6/128 | 1724.5 / 2948 | 3303 | 16196 | 16567 |

两批旧主退出 P95 分别为 3273 → 2832 和 3615 → 4388 µs。首窗漏槽合计 148 → 171，保存有尖峰。另做[无额外竞争的第三窗接管](../review/follow-primary-reuse.jsonl)，24 次中 4 次到达目标，2 次按时接管，共记录 23 次正常推进的原页标记同步。该项验证实际滚动路径，不与首窗合并。两个命令均返回计时未过的 3。

```sh
python3 -B benchmarks/stream_profiles.py review/fixed-primary-reuse.jsonl
python3 -B benchmarks/stream_boundary.py review/follow-primary-reuse.jsonl --slack --timing --sync-threshold-us 2000
```

### 双向滚动输入审计

[审计程序](../benchmarks/stream_orders.py)逐条重读两个 `stream_pressure.py --audit-schedule` 目录的原始回执，复核摘要、启动预约、远端端口绑定及发布时限，并校验每组汇总。传入两份布局时另查文件摘要和静态进程归属。该采样不报告动态工作线程身份。要求相同二进制、部署、图、Mock、CPU 序列和窗口数，第二批交换进程布局，分位数按批次保留。归档包含回执摘要及各组计数，不含原始回执行。运行 `python3 -B benchmarks/stream_orders.py 正序目录 反序目录 --layouts A.yaml B.yaml` 可在保存了原始回执的机器上生成该格式。

[短等待对照](../review/rolling-short-orders.json)使用 `5058650`，CPU 12–19，原[100 ms 部署](../applications/autodrive/deployment-window-brief.yaml)和[原布局](../applications/autodrive/processes-disk-rewrite.yaml)。[短等待](../applications/autodrive/processes-receipt-short.yaml)选用 16 µs 窗内调度等待、12 µs 提前量及 12 µs 定时预算。每个竞争档先 ABBA 再 BAAB，每次 20 窗。每侧 6368 个任务，3520 个跨进程输入端口。下表每格为原布局 → 短等待。

| 竞争进程 | IMU 漏槽 | 车辆状态漏槽 | 跨进程缺失端口 | 缺输入任务 | 控制缺输入 |
|---:|---:|---:|---:|---:|---:|
| 0 | 13 → 16 | 9 → 4 | 113 → 44 | 253 → 74 | 110 → 27 |
| 4 | 39 → 45 | 14 → 13 | 108 → 134 | 228 → 338 | 104 → 158 |
| 8 | 99 → 69 | 24 → 21 | 614 → 535 | 1152 → 1205 | 467 → 518 |

满载的定位缺输入从 478 降至 405，但控制链退化。跨进程统计包括同一生产者的多次使用，缺输入任务也包括本域依赖，两者可能同时向不同方向变化。保留该配置为反例。

ASan + UBSan 首轮并发回归的 `stream_seal` 在读取非预期返回类型时中止。新测试输出场景、行号、任务与原始诊断，并在主动停止、拒绝进入下一窗后分别核对新租约接续的四个序号。Release、CUDA 主机构建、ASan + UBSan 单独复跑该项均通过。初次异常没有原始诊断，继续保留。

### 分开核对传感器漏槽与恢复激活

[传感器配置](../applications/autodrive/processes-disk-sensors.yaml)在主组复用基础上，将窗内调度等待设为 40 µs，定时提前 25 µs，短等预算 20 µs。对照[原布局](../applications/autodrive/processes-disk-rewrite.yaml)。固定 CPU 12–19、[100 ms 部署](../applications/autodrive/deployment-window-brief.yaml)。无实时优先级，未隔离桌面和其他后台工作。各档的独立判定分母保持不变。

[滚动正反序](../review/rolling-sensor-orders.json)每侧每档 6368 个任务、3520 个跨进程端口。[复现命令](PROCESSES.zh-CN.md)包含静态进程归属复核。此试验不启用检查点。各格为原布局 → 传感器配置。

| 竞争进程 | IMU 漏槽 | 车辆状态漏槽 | 跨进程缺失 / 迟到 | 缺输入任务 | 控制缺输入 |
|---:|---:|---:|---:|---:|---:|
| 0 | 0 → 2 | 0 → 2 | 0 / 0 → 6 / 0 | 0 → 34 | 0 → 22 |
| 4 | 42 → 34 | 16 → 9 | 227 / 0 → 112 / 1 | 461 → 258 | 193 → 114 |
| 8 | 59 → 87 | 19 → 18 | 577 / 7 → 581 / 14 | 1063 → 1078 | 427 → 420 |

4 竞争进程下，正反两批的缺输入任务分别为 132 → 85、329 → 173。两批合计降低约 44%，但正序两种高频传感器各增加 1 次漏槽。零竞争与满载退化，保留默认值。

[固定负载磁盘试验](../review/fixed-sensor-orders.jsonl)每侧 128 次，四个竞争进程。旧主退出 P95 从 3166 降到 3051 µs，保存 P95 从 948 升到 5334 µs。首窗 IMU 漏槽 47 → 47，车辆状态 33 → 50，首窗提交 61 → 54，按时接管 1 → 4。分节点计数只纳入首窗的漏槽，不把同一节点触发的其他计时事件算入。

使用[固定负载验收命令](SERVICE.zh-CN.md#固定竞争负载验收)替换为传感器配置。[有限服务重启](../review/restart-sensors.jsonl)12/12 在 100 ms 内激活，最慢 63299 µs。新会话共完成 9056/9504 个任务，漏槽 103 次，首窗占 26 次。严格计时 1/12。有限服务没有启用滚动定时器或磁盘复用。[独立无缝评分](../review/recovery-sensors.jsonl)为 0/64，[逐次记录](../review/fixed-sensors-gate.jsonl)中 47 次未提交首窗，17 次注入后未按时接管，5 次首先在旧主退出阶段用完余量。

```sh
python3 -B benchmarks/restart_profiles.py review/restart-sensors.jsonl
python3 -B benchmarks/stream_profiles.py review/fixed-sensor-orders.jsonl
python3 -B benchmarks/stream_profiles.py review/fixed-sensors-gate.jsonl \
  --single applications/autodrive/processes-disk-sensors.yaml
```

### 满载传感器与旧主退出验证里程碑

从 `3780cf4` 继续，完成两项主机验证。第一，在同一满载对照的正反次序中，IMU 和车辆状态的漏槽都减少。第二，验证旧主复用封存页在拒绝接续、内容变化、短写、同步失败时不能授权执行，能在合法接续时保留版本与时轴。硬件、长稳、严格计时及独立无缝验收仍开放。

#### 满载改善的适用范围

[共享配置](../applications/autodrive/processes-disk-shared-sensors.yaml)将 capture 和 driving 的 CPU 集合限制在 16–19，二者与 Master 共享，perception 保留 12–19。在采集域内预约时刻和启动上限都相同的任务中优先处理 GNSS，采用 16 µs 窗内调度等待、12 µs 提前量及 12 µs 短等。磁盘路径同时启用主组封存页复用。对照仍用[原布局](../applications/autodrive/processes-disk-rewrite.yaml)。该试验比较组合，不能归因于其中某个选项。保持 DAG、[部署](../applications/autodrive/deployment-window-brief.yaml)、数据源和时限不变。

[正反序回执摘要](../review/rolling-shared-orders.json)中，每档每侧 6368 个任务、3520 个跨进程输入端口。每格为原布局 → 共享配置。

| 竞争进程 | IMU 漏槽 | 车辆状态漏槽 | 全图漏槽 | 跨进程缺失 / 迟到 | 缺输入任务 | 控制缺输入 |
|---:|---:|---:|---:|---:|---:|---:|
| 0 | 8 → 33 | 4 → 52 | 24 → 94 | 109 / 0 → 133 / 0 | 228 → 448 | 96 → 208 |
| 4 | 42 → 52 | 18 → 19 | 90 → 118 | 196 / 1 → 195 / 4 | 457 → 381 | 215 → 155 |
| 8 | 79 → 54 | 19 → 6 | 179 → 126 | 437 / 8 → 436 / 4 | 896 → 871 | 364 → 378 |

8 个竞争进程下两批 IMU 分别为 39 → 23、40 → 31，车辆状态 14 → 2、5 → 4。缺输入任务正序 591 → 398，反序 305 → 473。IMU 对应的缺失端口从 81 降至 58，GNSS 从 260 升至 280。空闲时退化明显，满载下控制缺输入仍增加。默认配置不变。

#### 固定负载下的热备和独立验收

四个竞争进程固定在 CPU 12–15。[两批磁盘对照](../review/fixed-shared-orders.jsonl)交换布局次序，每侧 96 次。首窗 IMU 漏槽从 16 增至 42，车辆状态从 15 增至 23，首窗提交 60 → 44。已提交样本的 Master 退出中位数从 1988 降至 1759 µs，P95 从 2760 升至 2929 µs，保存 P95 从 961 升至 6403 µs。按时接管 3 → 5 次。[只改主组意图的对照](#主组复用封存页的退出代价)有不同的尾部表现，不能按中位数选择发布配置。

下列每批独立评分。首窗未提交时探针无法执行退出注入。所有请求均保留在批次通过率分母，只有整批全部通过才算合格。

| 配置 | 首窗未提交 | 注入次数 | 旧主退出时越界 | 无缝通过 |
|---|---:|---:|---:|---:|
| [只改主组意图](../review/recovery-primary-reuse.jsonl) · [记录](../review/fixed-primary-reuse-gate.jsonl) | 42 | 22 | 6 | 0/64 |
| [传感器配置](../review/recovery-sensors.jsonl) · [记录](../review/fixed-sensors-gate.jsonl) | 47 | 17 | 5 | 0/64 |
| [共享配置](../review/recovery-shared-sensors.jsonl) · [记录](../review/fixed-shared-sensors-gate.jsonl) | 42 | 22 | 12 | 2/64 |

[共享配置下的有限服务](../review/restart-shared-sensors.jsonl)12/12 在 100 ms 内重新激活，最慢 84184 µs，恢复后 9127/9504 个任务完成，漏槽 71 次，严格计时 0/12。与[传感器配置](#分开核对传感器漏槽与恢复激活)合计 24 次单故障均按时激活，严格计时合计 1/24。两批分别判定。

Release、ASan + UBSan、启用 CUDA 编译的主机回归最终各通过 76/76。未运行硬件用例。首次 ASan + UBSan 的 stream_seal 异常仍未能复现。追加首窗分节点统计后，在三种构建中复跑 stream_takeover_check 通过。原始滚动回执与摘要、归属表、热备结果与独立验收摘要均已复核。

```sh
python3 -B benchmarks/restart_profiles.py review/restart-shared-sensors.jsonl
python3 -B benchmarks/stream_profiles.py review/fixed-shared-orders.jsonl
python3 -B benchmarks/stream_profiles.py review/fixed-primary-reuse-gate.jsonl \
  --single applications/autodrive/processes-disk-reuse.yaml
python3 -B benchmarks/stream_profiles.py review/fixed-shared-sensors-gate.jsonl \
  --single applications/autodrive/processes-disk-shared-sensors.yaml
```

### 减少开窗时无效的工作线程唤醒

Release 的 stream、deployment、cpu_schedule 均通过。新用例分别在启用和禁用回执定时器时执行两个窗口，检查首次开窗、预热接收线程数、所有实例的启动时刻和结果。配置及运行时授权条件见 [Processes](PROCESSES.zh-CN.md)。不提前执行，不复用上一窗的输入，也不放宽截止时间。该项关闭无效唤醒的功能验证，单独测量 GNSS 到定位及控制的缺输入。

### 跨版本输入缺失归因

[对照脚本](../benchmarks/stream_orders.py)核验两批原始回执、排程与绑定，并对每个消费者校验归因总数。测试覆盖同一布局交换构建、缺少构建凭据、反序错误与篡改归因。`dag_stream` 通过。一个缺失任务只沿首个缺失端口归因一次，不能据此排除其他端口也缺失。使用方式见[多进程复核](PROCESSES.zh-CN.md)。

### 框架与测试宿主分离

[构建边界](OPERATORS.zh-CN.md)由 `AndormuEdge::sdk` 和独立的 `andormu_edge_mock` 两个目标实现。应用目标可单向依赖 SDK，核心和跨进程交换均不引用测试载荷。Mock 配置加载、绑定、注册和编码沿用原实现。Release 首组 9 项测试通过，涵盖算子、检查点和交换。移出压测配置后另测 CLI 入口并核验核心静态库符号。现有 Mock 客户端需改链接目标，通用客户端可继续链接 `andormu_edge_dag`。

### 独立应用与线程部署里程碑

仅构建通用 DAG 目标，安装后移动前缀，再从源码树外经 `find_package` 构建[独立应用](OPERATORS.zh-CN.md#独立构建与线程部署)。最终链接使用安装后的两个 Edge 静态库和 yaml-cpp，安装目录不含 Mock 与 Trial 头文件。两种部署的[同一测试](../applications/counter/verify.cmake)连续 5/5 通过，每次分别执行三窗并比较回调线程 ID 与输出。将倍增算子改成未注册名称会在无输出时拒绝。此项关闭 C++17 主机应用接入与线程部署验证。多进程性能、动态插件装载和目标设备时限不在本项结论内。

### 分负载核对输入回退

[输入回退检查](PROCESSES.zh-CN.md)接收源和消费者名称，框架不含应用节点名称。通过回归用例验证构建和布局反转、同一布局跨版本、拒绝未知或重复节点、按负载识别隐藏回退与源端口增加。Release、CUDA 主机和 ASan/UBSan 构建的 `dag_stream` 均通过。两批实测负样本确认退出 3 且保留回退明细。

### 工作线程与跨窗回归分组

[stream 测试](../tests/stream.cpp)原合并入口在首次消毒器套件 20.13 秒超时，同一二进制独立运行完成，用时 20.27 秒。测试按 `--workers` 和 `--windows` 两个入口分组，保留不传参数的完整执行路径。未改运行时预算或时钟。复测 Release、CUDA 主机构建、ASan/UBSan 各 78/78 非硬件测试通过。两组在消毒器下分别为 10.68 秒和 9.72 秒。此前记录的偶发异常仍保留原记录，本轮未复现。

### 应用输入归因与框架验收边界

[分负载结果、试验配置与复核方法](../review/gnss/README.zh-CN.md)覆盖两个基线、四个候选及两代构建。使用 CPU 12–19 上的 Mock 多进程运行，分别加入 0、4、8 个竞争进程。每组都验证正反序回执、预约、端口来源、截止时刻和进程归属图。每个缺失任务只归因于首个缺失端口。此处没有使用旧样本填补缺失，也没有改动应用 DAG 的时限。

- 比较共享布局和提前 2 ms 的组合，24 窗复测中轻载定位缺失 30 → 21、控制缺失 64 → 17。但满载对应值为 501 → 568、627 → 672，GNSS 归因到控制的次数为 311 → 366。提前 3 ms 也未通过。
- 与原始布局对照时，提前 2 ms 在半载消除了本批控制任务中追到 GNSS 的缺失，但控制总缺失 139 → 281，完成 787 → 643。其余输入与定位本身必须保留在验收范围内。
- 保持原窗边界且仅限制采集进程时，相对共享布局，首批轻载定位与控制缺失 252 → 75、217 → 83，分离 SDK 后独立复测却为 176 → 230、180 → 236。各批背景负载和构建存在差异，无法凭此将变化归因于 SDK 拆分。

同一采集候选与[未限制采集进程的原布局](../review/gnss/capture-original.json)独立复测，每档每侧 80 个 GNSS 实例、1600 个定位任务、768 个控制任务。下表仅代表本次组合对照。

| 竞争进程 | 追到 GNSS 的定位缺失 | 追到 GNSS 的控制缺失 | 定位全部缺失 | 控制全部缺失 | 全图缺失 |
|---:|---:|---:|---:|---:|---:|
| 0 | 76 → 60 | 59 → 51 | 95 → 75 | 107 → 72 | 250 → 165 |
| 4 | 168 → 171 | 106 → 121 | 231 → 239 | 197 → 248 | 494 → 574 |
| 8 | 369 → 209 | 262 → 163 | 460 → 353 | 431 → 395 | 1146 → 940 |

轻载与满载在本批中改善，但半载以及[共享布局对照](../review/gnss/capture-shared.json)出现回退。所有这些试验只用于评估候选组合，不作为生产验收证据。应用默认布局、调度预算及恢复准入条件未更改。关闭的是主机 SDK 独立构建与线程部署。GNSS 与轻载回退、恢复后严格计时、独立无缝接管和目标设备验收继续开放。

### 恢复点与独占租约核对

[SDK 独立测试](../tests/stream_service.cpp) 使用两个进程和相差一拍的输入，在有对账器及无对账器两种模式下分别改变恢复点的八个字段。错误观察、首次启动携带恢复点和已经被替代的恢复点均被拒绝。正确恢复时检查节点计数和跨窗载荷的采样时刻。Release 的 `stream_expected` 通过。接口与信任边界见[算子恢复](OPERATORS.zh-CN.md#固定监督器确认的恢复点)。

### 有状态服务连续接续

[监督器](STREAM_SERVICE.zh-CN.md)在 Linux 专用进程中管理多进程 CPU DAG。使用两条独立进程通道、每窗 600 ms、每拍 300 ms 的测试图，分别验证原始边界和提前 10 ms 的内部边界。每组主动终止两个测试 Master，五个绝对窗号各出现一次，累计 19 个任务，最后的租约记录、版本及下个边界匹配，未遗留可等待子进程。两项 Release 测试通过。本项没有使用应用配置，不能推断 100 ms 应用接管时延。

### 服务失败封锁与持续执行退出

[故障与退出矩阵](STREAM_SERVICE.zh-CN.md#失败与退出验收)已在 Release、CUDA 主机和 ASan/UBSan 下分别通过 4/4 个 SDK 测试。观察者挂起时进度超时会触发进程组清理。清理证据不完整时报告单独的失败。重启额度用尽后不再自动尝试。服务退出均验证无遗留子进程。

### 通用服务连续故障验证里程碑

[验收程序与运行方法](STREAM_SERVICE.zh-CN.md#100-ms-连续故障验证)只使用通用 SDK。两次运行均使用 CPU 12–19 和工作区磁盘，各 600 窗、2399 个任务，分别在第 50、100、…、550 窗之前重新建立 Master 和工作进程组。每次均核对原时轴和载荷，计时错误、缺失、重复窗口及残留进程均会使测试失败。两轮都正常退出。

| 构建 | 接续次数 | 提交观察到最后一域授权检查的中位数 | 最大值 | 原激活时刻最小剩余量 |
|---|---:|---:|---:|---:|
| [Release](../review/stream-service-release.csv) | 11/11 | 9414 µs | 12459 µs | 14621 µs |
| [移动安装前缀后的外部客户端](../review/stream-service-installed.csv) | 11/11 | 8221 µs | 9412 µs | 15417 µs |

关闭 Mock 宿主时单独构建并安装 SDK，8/8 项独立测试通过。另将客户端源码和通用断言头移到树外，以 `find_package(AndormuEdge)` 重建，四组功能测试全部通过。三种完整主机构建 Release、CUDA 主机及 ASan/UBSan 各通过 82/82 非硬件测试。试验时其他 CPU 上有构建和回归任务，未施加约定的固定负载。本轮通过限于通用双进程短时验证，不能外推为目标设备、真实业务或长稳的保证。

### 通用服务资源准入

[SDK 限额](STREAM_SERVICE.zh-CN.md#资源准入) · [资源用例](../tests/stream_service.cpp)

Release 与 ASan/UBSan 各通过 5 组服务测试。覆盖准入失败时目录仍为空、原调用者限制不变、继承更低软限制、首次和替换后的 Master 与两个工作进程均无法分配 128 号描述符。持续负载下的采样峰值另验。

### 监督器崩溃与共享重试额度

[守护模式及边界](STREAM_SERVICE.zh-CN.md#监督器崩溃恢复) · [设计决策](../adr/0007-stream-service.md)

Release 与 ASan/UBSan 各通过 7 组服务测试。覆盖跨代额度、已用账本、损坏记录、目录别名、无关子进程、回调拒绝、超时、执行中失效、最新提交未确认和终态缺失。每次退出后检查未遗留子进程。此结果限于单次 Linux 启动且服务管理进程存活。

### 服务退出账本核验

[退出后核对账本](STREAM_SERVICE.zh-CN.md#退出后核对账本) · [SDK 客户端](../tests/stream_service.cpp)

三种主机构建各通过 7 组服务回归。安装后的独立 SDK 客户端通过资源限制、监督器接续和故障矩阵。复核独占期间不可查、损坏记录不可用、成功关闭与报告一致、失败后的回执可能落后，以及管理进程丢失时剩余四个后代的回收。

### 固定竞争负载与同代资源复核

[验收命令和门槛](STREAM_SERVICE.zh-CN.md#负载下的资源与稳定性验收) · [实测记录](../review/stream-service-stability.json) · [判定反例](../tests/stream_stability_check.py)

本机 Linux Release，通用的两进程有状态 CPU 测试图。每组使用 8 个逻辑 CPU 和 4 个持续竞争进程，部分时段同机还有其他回归任务。均在本地磁盘建立独立目录，退出码为 0。各组独立运行，存在时间重叠。

| 用例 | 窗口 / 任务 | 接续原因 | 完整采样 | 进程 / 线程 / 描述符峰值 | RSS / 文件块峰值 KiB |
|---|---|---|---:|---|---|
| 10 分钟，普通监督 | 6000 / 23999 | Master 119 次 | 2958 | 4 / 9 / 34 | 17600 / 300 |
| 3 分钟，交替故障 | 1800 / 7199 | 监督器 18 次、Master 17 次 | 886 | 5 / 10 / 49 | 19676 / 96 |
| 3 分钟，连续同代 | 1800 / 7199 | 无 | 887 | 5 / 10 / 49 | 19940 / 24 |

三组使用逐步交付的 SDK。第一组在资源准入阶段执行，第二组使用 T491 的守护协议，第三组使用关闭 DAG 测试宿主的 SDK 并复核退出账本。每次接续检查绝对时间、版本、前拍数据和状态。前两组从提交观测到最后一个域的激活发送检查最长分别为 13859 和 16514 µs，最小激活余量分别为 13421 和 20971 µs。连续同代组首尾各 88 个完整样本，RSS 均值增加 27.818 KiB、文件描述符均值增加 0.136、线程均值不变。采样只说明这三次运行的观测范围。24 小时持续运行与生产准入仍开放。

最终非硬件回归中 Release、ASan/UBSan、启用 CUDA 的主机构建各通过 86/86。关闭 DAG 测试宿主的 SDK 通过 12/12，安装后外部客户端通过 3 组。此前 ASan/UBSan 并发回归有一次 84/85。原有 `stream_coverage` 在第 2 窗（从零计）读取 49 次，2019 µs 内最后读到 Threads=2，随后列举任务时仅见一个。未改 2 ms 判据。该项独立连续通过 3 次，最终全套复测通过。保留这次失败，尚不能据此排除间歇性问题。

### 独立线程退出复现

[探针说明](PROCESSES.zh-CN.md#独立复核线程退出) · [原始结果](../review/thread-exit-probe.txt)

修改前的 ASan/UBSan `stream_coverage` 连续 6 次通过。将原观察逻辑提取为[共享测试函数](../tests/thread_observation.hpp)后，Release 和 ASan/UBSan 的原覆盖测试均通过，保留故意阻塞的反例。独立探针首批各 20000 次，Release 0 次、ASan/UBSan 4 次超时。第二批同一 CPU 范围各 40000 次，各 2 次超时。两批合计 8 次超时均发生在 join 已成功返回之后。该现象不依赖 DAG 或 ASan。历史失败未记录目标线程 ID 和退出时间，不能据此唯一确定当时原因。

### 末窗规划线程提前退出

[生命周期](PROCESSES.zh-CN.md#独立复核线程退出) · [对照、异常和复测数据](../review/stream-planner-exit.txt)

Release、ASan/UBSan、启用 CUDA 的主机非硬件回归各 87/87。关闭应用宿主的独立 SDK 通过 12/12，安装后客户端通过 3 组。新增 `stream_planner_exit` 覆盖关闭跟踪及末窗发布失败。原 2 ms 线程数检查和 25 s 外层时限未变。

保留两次单独试验失败。首轮 ASan 对照在中间窗 1 失去观察机会。规划函数已返回，join 结束后 31 µs 才开始收集。观察开始距 join 完成 3637 µs，377 µs 时唯一读数为两个线程，观察总耗时 4770 µs，CPU 396063 ns，有一次非自愿切换。未能证明当时的额外任务属于哪一线程。另一次六轮复测中首轮在 `advanced_boundary` 错过恢复边界，后五轮通过。该用例的独立诊断中，反例矩阵占用 88138 至 239490 µs。原失败没有对应分段数据，需隔离复核。

### 分组复核恢复边界和退出时限

[观察与边界约束](PROCESSES.zh-CN.md#独立复核线程退出) · [原始记录](../review/stream-exit-observation.txt)

两轮非硬件回归中，Release 和启用 CUDA 的主机构建每轮 88/88，ASan/UBSan 首轮 87/88、第二轮 88/88。ASan 的 `stream_coverage` 单独复测 6/6。首轮并发失败发生在中间窗 1，规划线程 1051159 已从规划函数返回，完成 join 后 11 µs 开始收集，751 µs 后开始观察。29 次读数均为 2，末次在 2033 µs，观察者无上下文切换，事后仍能读到同一 ID。与前次观察者被抢占的样本分开记录。没有证据说明规划函数在 join 后继续执行，Linux 任务计数的偶发超时仍未消除。

按读数完成时间执行原有 2 ms 上限。独立空线程试验先对比首次读到多线程后的处理方式，立即让出 CPU 的两批共 4/40000 超时，先重读一次的两批共 1/40000 超时。样本不足以认定稳定收益。编译期覆盖恰好到限和晚 1 ns 等分支，运行时保留故意阻塞反例。

将恢复边界的 79 条检查分入两组，额外核对原点不变、接续时限未耗尽。定向 ASan 最小余量从前次 92092 µs 到本次 183704 µs。各组均按原时轴实际接续。将 `stream_dispatch_boundary` 和 `stream_planner_exit` 加入发布必测清单。

### 超时后核对目标线程目录

[事后查询](PROCESSES.zh-CN.md#独立复核线程退出) · [逐次结果](../review/thread-exit-followup.txt) · [服务入口](STREAM_SERVICE.zh-CN.md)

并发回归期间另用 CPU 44–49 顺序运行两组独立空线程探针。Release 有 6/60000 次、ASan/UBSan 有 13/60000 次超过 2 ms。两个探针均返回 1。19 次末次计数都是 2，7 次观察者有非自愿切换。失败后有 11 次还能直接查到刚 join 的线程目录，另 8 次首次查询该目录就已消失。所有 19 次均最终读到 ENOENT，首次确认缺失的时刻距观察起点 2022 至 4692 µs。最长一例在 4526 µs 仍能查到目标，观察者没有上下文切换。两种现象可能重叠，不能由此推断所有历史失败的原因或给出最大退出时间保证。

三种主机构建非硬件回归各 88/88。随后新增普通和带守护的监督器入口反例，每种构建重跑服务相关 8/8。检验拒绝多线程进程、未创建检查点或预留账本、无残留子进程。独立 SDK 在临时文件系统上 54 项通过，`storage_witness` 要求可写 ext4 而跳过，同一二进制在 Edge 构建目录 ext4 上以模拟目标补测通过。安装后的独立客户端通过限制、资源、守护和故障 4 组。

### 整日长稳首次运行失败

[输入校验、退出码与失败记录](../review/stream-steady-24h-e85fcc0.json) · [主机门槛](STREAM_SERVICE.zh-CN.md)

北京时间 2026-12-28 14:32:51 至 12-29 09:38:19，`e85fcc0` 的 Release 独立 SDK 在 CPU 23–30 上运行 `--steady-minutes 1440`，CPU 23–26 各带一个竞争进程。服务和驱动均以 1 退出。运行 68728 秒后报告 `stream timing failed before cut`，未产生成功结果。原报告缺少具体任务、违规类型与最后一次提交位置，无法确认此次违规原因或关联到线程计数试验。

已采到 338842 个完整进程树样本，峰值 5 进程、10 线程、49 个描述符、21932 KiB RSS、347300 KiB 虚拟空间、5 个具名文件和 45056 字节分配块。峰值未超限，完整样本数未达到全程下限 345600。末点、任务总数与首尾均值均不作通过判定。

### 服务计时拒绝保留任务和确认进度

[错误字段](STREAM_SERVICE.zh-CN.md#提交前计时拒绝) · [注入与短测](../review/stream-rejection.txt)

普通与带守护的监督器均在第 2 窗拒绝 `produce/2` 的超预算执行。守护账本为失败状态，只确认前 1 窗和 3 次任务，无重启。另用临时测试客户端向 100 ms 图注入相同故障，驱动以 1 退出。通过两次实际报文转发验证恰好到限、超过 1 和 2 字节的任务字段及超长说明的拒绝。未注入故障的独立 SDK 在相同 CPU 和负载下 1 分钟通过 600 窗、2399 次任务和 296 个完整样本。

Release、ASan/UBSan、启用 CUDA 的主机非硬件回归各 88/88。独立 SDK 54 项通过，跳过的存储见证在可写 ext4 上补测通过，安装后客户端故障测试通过。以上验证诊断与封锁行为，首轮长稳失败原因仍未确定。

### 整日长稳复测与派发错槽

[复测命令、输入、确认进度与失败记录](../review/stream-steady-24h-5e8783a.json) · [诊断说明](STREAM_SERVICE.zh-CN.md#提交前计时拒绝)

北京时间 2026-12-29 09:44:37 至 18:04:09，`5e8783a` Release 独立 SDK 使用与首轮相同的驱动、CPU、负载和时限，从空目录开始。运行 29972 秒后，服务和驱动均以 1 退出。失败账本记录 299712 个已确认窗口、1198847 次任务、零重启、零监督器丢失。147506 个完整进程树样本，峰值 5 进程、10 线程、49 个描述符、21400 KiB RSS、347416 KiB 虚拟空间、5 个文件和 45056 字节分配块。两轮均核对了输入哈希、退出状态和清理结果。两轮分开判定，均不满足整日要求。

第 299712 窗（从零计数）域 1 的 `consume/599424` 报告 `missed_slot`。计划时刻为 29971200000 µs，启动上限为 29971218000 µs，观测时刻为 29971239866 µs。最终回执无开始和结束时刻，表明在派发前已过期。时间差 21866 µs。未记录当时的激活发送时间，无法区分 Master 授权晚、唤醒晚或调度线程被抢占。该记录与 ASan 线程退出观察分属独立试验。

`runtime_timing` 用相同逻辑偏移验证派发前和领取后两种错槽的报文编码、解码和回执校验。两者都可报告 `in_flight=0`。后续诊断根据终态回执标注阶段，并在有数据时给出激活发送余量。用合成数据分别核对正、负余量。最终主机非硬件回归 Release、ASan/UBSan、启用 CUDA 的构建分别 88/88。独立 SDK 54 项通过，存储见证在可写 ext4 补测通过，安装后故障测试通过。最终版本只做了额外 1 分钟长稳程序复核，600 窗、2399 次任务、295 个完整样本，零重启。

### 同代长稳启动延迟统计

独立 SDK 和 ASan/UBSan 服务回归各 8/8，驱动单测 5/5。合成 864000 窗的计数覆盖首尾格、恰好 1 ms、缺失读数和提前或过期的启动。另在 CPU 40–47 上做 1 分钟驱动联调，600 窗、2399 次任务和 296 个完整进程树样本。首批 1199 个、窗内 1200 个，最小激活发送余量 3866 µs。此组仅验证统计链路，不参与 CPU 23–30 的同负载比较。见[长稳程序说明](STREAM_SERVICE.zh-CN.md)。

### 复查退出时的文件描述符采样

一轮临时性能对照在 600 窗后读取 `/proc/<pid>/fd` 时遇到权限拒绝。原采样器没有再次读取状态，无法认定具体原因，该轮不计为通过。驱动单测 6/6，覆盖正常枚举、地址空间已消失、仍有地址空间和复查也被拒绝。未降低完整样本数、首尾覆盖和资源要求。

### 可验证的普通调度时间片

[SDK 交替试验](../review/stream-tail-slice.json)使用同一二进制，CPU 23 至 30，其中 23 至 26 持续竞争。按默认、短片、短片、默认各 60 秒，100 ms 窗、18 ms 预算与 32 ms 相对截止均不变。短片组同时指定普通线程时间片 100 微秒与调度线程定时器容差 1 纳秒。四轮各提交 600 窗、2399 个任务，零重启。

|配置及顺序|起点 P99.9（微秒）|窗内 P99.9（微秒）|启动延迟至少 1 ms 的次数|最小激活余量（微秒）|
|---|---:|---:|---:|---:|
|默认 1|4072|4025|114|20383|
|短片 1|1420|1311|18|1488|
|短片 2|1428|1433|7|22783|
|默认 2|2658|4891|35|21423|

短样本未分离两个选项各自的效果，激活余量仍有波动。另一次开发期探针与编译同时运行，在 384 窗后因派发前错槽失败。当时发送已晚 21164 微秒，观察到错槽时晚 21210 微秒。该探针也修改工作线程定时器容差，未列入同一二进制的四轮对照。无法据此认定延迟源于编译或磁盘。

Release、ASan + UBSan、CUDA 主机构建各通过 CPU 配置、DAG、滚动调度、运行时计时 4 项测试。长稳驱动检查 7/7。配置默认关闭，未修改应用或主机调度设置。

### 普通服务并行准备与授权屏障

[服务换窗说明](STREAM_SERVICE.zh-CN.md#提交前计时拒绝)。正常服务的相邻窗口可重叠处理 Ready 和持久化意图。只有上一窗已完成提交和回调、未请求停止且准备命令全部送达时才排队。所有域的授权均须晚于最后一次 Ready 和写入成功。写入失败时，核对没有多运行任务、原检查点仍然可读且子进程已回收。没有观察者请求备用预览时不编码预览。

首轮非硬件回归在三种构建都发现逐窗模式的末窗多起了一个线程（`stream_cut` 和 `stream_seal`）。修正后无预览的逐窗末窗继续同步发布，原退出检查保留。新增中间窗与末窗写入失败、成功顺序及计时拒绝用例。确认同步末窗没有沿用上一窗的等待时刻。

其中首轮 ASan + UBSan 还在 `stream_coverage` 第 1 窗复现独立的 2 ms 退出观察超时。规划线程 2520442 在单调时钟 1294443589896 µs 完成 join，观察从 1294443590822 µs 开始。2095 µs 内采样 21 次，观察者 CPU 时间 2090260 ns，无主动或非主动切换。目标目录在观察开始后 3174 µs 仍可见，3360 µs 首次不可见。保留门槛和未结项。

[主机回归摘录](../review/stream-handoff-checks.txt)。修正后 Release 和启用 CUDA 的非硬件测试各 88/88。ASan + UBSan 并发 87/88，未启用跟踪的 `stream_planner_exit` 观察 2006 µs 后仍未在限时内确认线程数为一，事后额外任务状态已不可读。串行 88/88。独立 SDK 54 项通过，临时文件系统跳过的存储见证在 ext4 以模拟目标补测通过，安装后独立客户程序的正常和故障组通过。

[固定调度配置的换窗对照](../review/stream-tail-handoff.json)使用 100 微秒普通时间片、1 纳秒调度线程定时器容差。CPU 23 至 30，前四个有竞争。计划每组两分钟，按旧、新、新、旧运行。前三组各完成 1200 窗、4799 个任务，零重启。

|顺序|起点 P99.9（微秒）|窗内 P99.9（微秒）|最小激活余量（微秒）|
|---|---:|---:|---:|
|旧 1|1710|1394|−2972|
|新 1|1519|679|37964|
|新 2|919|796|36303|
|旧 2|失败|失败|未汇总|

旧 2 在确认 1063 窗、4251 个任务后，`consume/2126` 派发前错槽。尝试激活时尚有 46992 微秒，错槽时已过计划时刻 31537 微秒。单次发送时刻无法定位接收、调度或抢占环节。小样本且基线有失败，未推断固定收益或硬实时上界。

### 窗内派发超时的整日复测

[输入、时刻、资源与失败回执](../review/stream-steady-24h-2e98704.json)。北京时间 2026-12-30 11:07:56 至 15:21:05，独立 SDK Release 使用 CPU 23 至 30 和前四核持续竞争，短时间片 100 µs、调度线程定时器容差 1 ns。100 ms 窗、18 ms 启动预算、32 ms 相对截止、磁盘检查点和零重试均不变。

运行 15189 秒后测试、驱动均以 1 退出，账本确认 151882 窗、607527 个任务，重启和监督器丢失均为零。完整进程树样本 74711 份，峰值 5 进程、10 线程、49 个描述符、21632 KiB RSS、348284 KiB 虚拟内存、5 文件、45056 字节磁盘。进程组已退出，状态目录已清空。没有完整首尾增长量或整日直方图。

`produce/303765` 在窗内第二拍错槽，超过启动上限 4801 µs。上一窗采集保存用时 24886 µs，此后 175 µs 开始准备。Master 尝试授权时距该任务计划时刻还有 73151 µs，不能以较长的上窗保存时间解释整次延误。未记录这一拍的实际唤醒和监督用时。

### 服务内逐次派发诊断

[诊断字段和开销](STREAM_SERVICE.zh-CN.md#提交前计时拒绝) · [交替试验](../review/stream-tail-audit.json)

SDK 可显式启用逐次记录。故障注入核对缺省无记录、启用后起点时序一致、窗内拒绝返回同一任务的等待与派发时刻。三拍窗故障用例的首版沿用两拍窗的四槽，启动前被容量检查拒绝。仅该反例改用覆盖两窗的六槽。长稳图保持两拍、四槽。Release、启用 CUDA 的主机构建和串行 ASan + UBSan 非硬件回归各 88/88。独立 SDK 临时文件系统 54 项通过，存储见证在 ext4 使用模拟目标补测通过。安装后独立客户端正常和故障组通过。

探索性短测有编译重叠，窗内 P99.9 按 0、100、300、0 微秒轮询分别为 1027、869、1201、932 微秒。正式交替对照在全部构建和测试结束后，以同一程序、相同审计、CPU 23 至 30、前四个 CPU 持续竞争，时间片 100 微秒、定时器容差 1 纳秒各跑 60 秒。每轮 600 窗、2399 个任务全部提交，零重启。按关闭、100、100、关闭微秒轮询，窗内 P99.9 分别为 984、1127、1595、784 微秒。每组 2400 次窗内启动中，达到 1 毫秒的次数分别为关闭 2 次、开启 7 次。继续关闭提前轮询，保留测试开关。

### 窗内定时等待晚返回

[原始失败与确认进度](../review/stream-steady-24h-4f567ba.json)。北京时间 2026-12-30 15:39:17 至 21:10:05，开启逐次派发审计，保持上一轮的调度参数和竞争负载。运行 19848 秒，服务与驱动均以 1 退出，确认 198476 窗、793903 次任务，零重启、零监督器丢失。97639 份完整进程树样本，峰值 5 进程、10 线程、49 个描述符、22212 KiB RSS、348424 KiB 虚拟内存、5 文件、45056 字节磁盘。进程组已退出，状态目录已清空。

`consume/396953` 在域 1 窗内第二拍派发前被拒绝。上窗采集保存花费 1628 µs，激活提前 46689 µs 收到，起点等待在 65 µs 返回。窗内定时等待应于 50000 µs 结束，实际在 69250 µs 取得调度锁。监督检查使用 18 µs 墙钟时间和 12215 ns 线程 CPU 时间，无上下文切换。决定时距截止启动上限已过 1276 µs。此时等待包含内核唤醒、就绪队列及重新加锁，不能归因到其中某一步。

### 调度器放置与内核队列观测

[部署条件与指标](STREAM_SERVICE.zh-CN.md#负载下的资源与稳定性验收) · [六轮原始结果](../review/stream-tail-control.json)

通过现有的共享 CPU 配置让 Master 和两个域调度器共用继承集合的最后 N 个 CPU。工作线程仍可用 23 至 30，竞争进程持续运行在 23 至 26。无独占、无主机调整。检查每次提交时 Master 的实际集合和所有已记录的调度器窗内等待的两端 CPU。诊断增加工作域调度线程就绪队列累计差，观测值包括重新加锁期间的调度等待。每次仅保留上一段等待，缺失和回退不当成零。

同一 SDK 和驱动依次测量全部、末四、末二、末二、末四、全部，每轮 120 秒、1200 窗、4799 个启动，零重启。沿用 100 微秒时间片和 1 纳秒调度线程定时器容差，开启派发审计，关闭提前轮询。

|Master 与调度器|达到 1 ms 次数（两轮）|窗内 P99.9（微秒）|起点 P99.9（微秒）|最小激活余量（微秒）|
|---|---|---|---|---|
|23 至 30|235、7|2129、820|1712、1520|17494、37236|
|27 至 30|7、5|1774、749|1315、1475|18055、35079|
|29 至 30|11、15|1273、1040|1382、1807|18555、−11057|

初期与构建重叠的单轮探针结果相反，全部 CPU 和末四个 CPU 分别为 28 和 218 次达到 1 ms。正式对照也有较大的轮间波动。选择末四个 CPU 验证整日运行，不改变 SDK 默认值，不外推到应用。Release、启用 CUDA 的主机构建、串行 ASan + UBSan 非硬件测试各 88/88。独立 SDK 54 项通过，存储见证在 ext4 用模拟目标补测通过，安装后客户程序正常和故障两组通过。

### 工作线程启动后的超期

[运行记录](../review/stream-steady-24h-efa72a9.json)。北京时间 2026-12-30 21:34:43 至次日 02:36:42，运行 18119 秒，确认 180661 窗、722643 次任务，零重启和零监督器丢失。核对四个竞争进程分别使用 CPU 23 至 26，Master 和调度器共享 27 至 30，工作线程可使用 23 至 30。88868 份完整样本，峰值 5 进程、10 线程、51 个描述符、22380 KiB RSS、348444 KiB 虚拟空间、5 文件、45056 字节磁盘。驱动与服务均返回 1。

`consume/361322` 超出执行预算。观察时仍有一个在途任务。未采集回调内部的 CPU 时间与缺页。失败后约 22 秒，本机 `/proc/pressure/memory` 的 full avg60 为 39.20，随后看到 8 GiB 交换空间几乎耗尽。采样并非任务级记录，不能据此认定单次延迟原因。

### 有界程序映像锁页与回调观测

[锁定范围](STREAM_SERVICE.zh-CN.md#启动时锁定程序映像) · [同一二进制交替试验](../review/stream-tail-image-lock.json)

主机每进程锁页上限 8192 KiB。未改变主机或调用者限额。检查 1 字节上限在首次提交前拒绝，驱动对锁页样本不足及峰值超过预算均判失败。Release、启用 CUDA 的主机构建、串行 ASan + UBSan 非硬件回归各 88/88，驱动测试 8/8。独立 SDK 通过 54 项，临时文件系统跳过的存储见证在 ext4 以模拟目标补测通过，安装后正常运行与故障注入通过。

启用调度、锁和回执审计，Master 和域调度器共享 CPU 27 至 30。按未锁、锁定、锁定、未锁各 120 秒，四轮均确认 1200 窗、4799 次任务，零重启。锁定两轮的完整采样分别为 591 和 590 份，均测得三个子进程锁页，单进程峰值 6012 KiB。服务 RSS 峰值从未锁两轮的最高 20728 KiB 增至 29200 KiB。启动至少延迟 1 ms 的次数合计从 365 降至 298，最大延迟从 2244 增至 6243 微秒。启动时驻留有成本，短样本不能证明整体最坏时延改善。

另外一分钟锁页试运行与其他测试重叠，最小授权余量 −15742 微秒。用临时程序对照现有封存页复用与默认磁盘路径，各两轮 60 秒，均使用锁页。封存页两轮 50 次延迟至少 1 ms，最小余量 −1669 微秒，默认路径两轮 29 次，最小余量 18044 微秒。此对照与构建、回归部分重叠，仅作筛选。整日复测保持原磁盘写入路径。

### 调度器就绪队列长尾确认

[输入、失败记录和主机压力](../review/stream-steady-24h-1b13a34.json)。北京时间 2026-12-31 02:59:35 至 07:31:30，Master 和调度器共享 CPU 27 至 30，启用 8192 KiB 预算锁页，逐次记录。16315 秒后服务和驱动返回 1，账本确认 163147 窗、652587 次任务、零重启、零监督器丢失。80206 份完整进程树样本，峰值 5 进程、10 线程、51 个描述符、30008 KiB RSS、348484 KiB 虚拟空间、3 个锁页进程、单进程锁页 6012 KiB、5 文件、45056 字节磁盘。

`consume/326295` 在派发前被拒绝，超过启动界限 366 µs。激活提前 47036 µs 收到，起点等待在第 207 µs 返回。第 42393 µs 到第 68323 µs 的窗内等待包含就绪队列增量 18278420 ns，接近整个晚返回区间。终止时 CPU 压力 some avg60 为 7.68，内存压力 full avg60 为 0.00。不能用主机均值断言某一线程的延迟来源。

### 普通调度优先级对照

[配置和边界](CPU_EXEC.zh-CN.md#普通调度线程的-nice-值) · [八轮原始记录](../review/stream-tail-nice.json)

Linux 上使用可选 RealtimeKit 支持，独立 SDK Release，CPU 23 至 30，前四个各有一个竞争进程。Master 与两个调度线程共享末四个 CPU，工作线程保留全部八个 CPU。固定 100 µs 时间片、1 ns 调度器容差、每个进程 8192 KiB 映像锁页上限和原有任务时限。1 分钟预检中读回两域各两个普通线程为 nice −10，其他六个为 0。

每轮 120 秒，四轮分别按默认、−10、−10、默认及 −5、默认、默认、−5 执行。各组每种设置有 9598 次任务启动。首组达到 1 ms 的次数从 14 增至 154，最长从 1714 µs 增至 2157 µs。第二组从 29 增至 52，最长从 1818 µs 增至 3030 µs。八轮均满足任务预算，优先级调整没有稳定改善长尾，整日试验继续使用默认优先级。

默认构建的调度器与工作线程均覆盖启用请求被拒绝且尚未激活的路径。Release 和启用 CUDA 的主机非硬件回归各 88/88。独立 SDK 开关两种构建各 54 项通过，各有一个存储见证在临时文件系统跳过，均在 ext4 用模拟目标补测通过。两种安装均可构建运行外部客户程序。串行 ASan + UBSan 为 87/88，`stream_coverage` 第 1 窗在 join 后 2496 µs 开始观察，第一次读完已经是 4697 µs，计数 1。观察总耗时 4709 µs，CPU 时间 704276 ns，非自愿切换 1 次。保留这次超时。

### 单线程观察固定缓冲区

[空线程原始记录](../review/thread-observation-buffer.txt)。本次只修改测试。使用新的 `pread` 从零偏移采样，不在两次观察之间复用内容。覆盖跨块字段名、跨块数字、截断、溢出、非法字符、真实存活线程和完成时间边界。Release、启用 CUDA 的主机构建和 ASan + UBSan 的 `stream_coverage`、`stream_planner_exit` 各 2/2。

CPU 44 至 49 顺序运行四组各 60000 个空线程，没有 DAG、IPC、检查点或应用负载。Release 修改前后进程用户时间 1.35、0.85 秒，超时 8、8 次。ASan + UBSan 按修改后、修改前顺序运行，用户时间 4.48、8.89 秒，超时 5、3 次。全部 24 次超时的末次计数为 2，事后确认相应任务目录消失。四组都以 1 退出。降低了观测程序的用户时间，未证实超时率降低。

### 通用长稳工作线程共享集合

[选项说明](STREAM_SERVICE.zh-CN.md) · [四轮对照](../review/stream-tail-worker-set.json)。CPU 23 至 30，四个竞争进程各用 23 至 26 中的一个 CPU。Master 和调度线程在 27 至 30。普通优先级、100 µs 时间片、1 ns 调度器容差、8192 KiB 锁页上限、磁盘检查点、派发诊断与所有计时门槛固定。工作线程按全部八个、末四个、末四个、全部八个 CPU 交替运行，每轮 120 秒。各组 9598 次任务启动，零重启。

共享末四个 CPU 后，窗内最慢启动从 1933 µs 降至 1150 µs，窗首最慢从 1934 µs 降至 1919 µs。最小激活余量从 16372 µs 增至 37983 µs。达到 1 ms 的启动总次数从 27 增至 30。选用共享集合复测整日最大延迟，四个竞争进程持续运行，工作线程不直接与它们争用同一逻辑 CPU。此配置仅用于通用 SDK 长稳试验。

驱动单测 8/8。默认独立 SDK 通过 54 项，存储见证在 ext4 模拟目标补测通过，安装后客户程序可运行。Release 与启用 CUDA 的主机非硬件回归各 88/88。同时运行的串行 ASan + UBSan 为 87/88，`stream_coverage` 窗口 1 在 join 后 1609 µs 起观察，40 次采样的末次计数为 2，观察耗时 2013 µs，观察者 CPU 时间 2007101 ns，无上下文切换。事后首次查询已不可见，距观察起点 3313 µs。停止其他测试后单独运行完整串行 ASan + UBSan 通过 88/88，偶发超时仍开放。

### 共享工作集合的整日失败

[原始记录](../review/stream-steady-24h-76080b4.json)。北京时间 2026-12-31 08:28:48 至 09:23:16，`76080b4` 普通调度、工作线程共享末四个 CPU。守护账本确认 32673 窗和 130691 次任务，零重启。消费域提前 45723 µs 得到激活发送，窗内定时等待晚 28371 µs 返回，就绪队列计数增加 28342326 ns。派发判定比启动上限晚 10392 µs。任务未运行，服务和驱动以 1 退出。完整样本 16063，峰值未超限，末点和首尾均值无法判定。核对了输入哈希与空状态目录。

### 限额下实时轮转对照

[调度契约](CPU_EXEC.zh-CN.md#服务授权的实时轮转调度) · [四轮对照](../review/stream-tail-rr.json)

独立 SDK 通过 `ANDORMU_EDGE_RTKIT=ON` 编译，使用同一个程序，按普通、轮转、轮转、普通顺序各 120 秒。CPU 23 至 30，前四个各有一个竞争进程，后四个供 Master、调度线程和工作线程共享。普通调度使用 100 µs 时间片。轮转模式通过本机服务只给两条调度线程与两条工作线程申请优先级 1，测试进程及后代的实时 CPU 时间软硬上限均为 20000 µs。该限额与 18 ms 任务预算独立。其余参数、资源和计时门槛保持不变。

|调度|起点 P99.9（µs）|窗内 P99.9（µs）|最大启动延迟（µs）|达到 1 ms 次数|
|---|---|---|---|---|
|普通|992、935|836、903|1719|7/9598|
|轮转|694、611|828、751|990|0/9598|

两轮实时配置的 590、589 个完整进程树样本均核对了四条实时线程和锁页。短样本无法证明最坏时间上界。未修改主机策略、其他进程或任何应用。

驱动单测 9/9。独立 SDK 开关两组各通过 54 项，临时文件系统上跳过的存储见证均在 ext4 用模拟目标补测通过，安装后客户程序均通过。Release 非硬件回归 88/88，启用 CUDA 的主机回归首轮 87/88，`stream_planner_exit` 2015 µs 内采样 87 次，末次计数为 2，独立复测 88/88。串行 ASan + UBSan 87/88，`stream_coverage` 在 2032 µs 内采样 58 次，末次计数为 2，观察者无上下文切换。规划线程目录事后首次查询已消失，距观察起点 3326 µs。该用例单独连续复测 3/3。两次失败均保留，2 ms 观察问题仍开放。

### 实时轮转整日试验换窗超时

[原始记录](../review/stream-steady-24h-f64b665.json)。北京时间 2026-12-31 09:50:12 至 2027-01-01 07:05:15，`f64b665` 在限额下运行 76503 秒。已确认 765020 窗、3060079 次任务，零重启、零监督器丢失。6、12、18 小时抽查进程身份均未变。共 375747 个完整进程树样本，峰值 5 进程、10 线程、51 个描述符、31180 KiB RSS、4 条优先级 1 的实时轮转线程。

上一窗采集和保存合计 63812 µs，提交后 597 µs 开始准备下一窗。此时已经晚 15170 µs。消费域收到激活时晚 18511 µs，判定时比任务上限晚 554 µs，未执行该次任务。服务与驱动均以 1 退出。输入哈希与清理结果核验通过。完整样本数达标，连续时长、末点和首尾均值未通过整日验收。

### 实时轮转下的检查点分段与封页对照

[驱动与观测范围](STREAM_SERVICE.zh-CN.md) · [四轮原始记录](../review/stream-tail-rr-seal.json)

使用相同的独立 SDK Release 和限额下实时轮转配置，每轮 120 秒，按原发布、封页、封页、原发布顺序执行。四轮均完成 1200 窗，零重启，任务限额不变。封页组启用现有 `checkpoint_sealed_4k` 和 `rewrite_primary_intent`，没有取消持久化屏障。

|路径|采集最大值（µs）|保存最大值（µs）|单窗总计最大值（µs）|总计达到 10 ms 次数|最小激活余量（µs）|
|---|---|---|---|---|---|
|原发布|976|43900|44080|220|−896|
|封页|967|6659|6722|0|27661|
|封页|3907|5610|5716|0|39617|
|原发布|1122|10776|10868|1|36813|

原发布的两次样本波动较大。封页组采集峰值也有上升。本组对照仅用于选择下一次整日试验配置。原路径保持默认。各次均单独统计，不能用分段峰值之和推算单窗总计。

驱动单测 9/9。Release、启用 CUDA 的主机构建和独立串行 ASan + UBSan 非硬件回归各 88/88。RealtimeKit 开关两种独立 SDK 各 54 项通过，各一个存储见证跳过并在 ext4 模拟目标补测通过，均通过安装和外部调用。历史 2 ms 观察超时仍开放。

## 本机样本

Release，CPU 12–19，原 100 ms 自动驾驶 Mock，未固定背景负载。单次 [20 窗计时](../review/acceptance-timing.jsonl) 完成 1,443/1,592，15 条丢弃事件，134 个任务缺输入，共 149 个未完成，standard 允许 1 个，严格和 standard 均未过。[独立恢复记录](../review/acceptance-recovery.jsonl) 中 standard 两轮 4/4 达标（101,972–153,563 µs），恢复后严格计时 1/4。fast 另两轮 0/4 达标（132,593–152,402 µs），严格计时 2/4。两组均为单次进程故障。

[磁盘试验原始记录](../review/acceptance-takeover.jsonl) 中原图首窗 8 次，2 次未到注入点，6 次已注入，5 次在保存阶段耗尽余量，1 次在旧主退出阶段耗尽，0 次恢复。另用 `tests/recovery_acceptance.py` 的两独立源图把窗口和周期都改为 300 ms、选择 seamless，3/3 达标。小图仅用于校验成功路径。主机样本不构成生产验收。

### 历史对照

按[前一批数据](../review/stream-dispatch-separation-trials.json)中每条 `runs[].total` 分别核算。216 次每次 1,592 个任务，严格通过 4 次，其余 212 次最少也有 2 个未完成。仅按完成数筛选，standard 最多也只有 4 次可通过。旧汇总不含全部动作和终态明细，不能补发新档位的正式结论。

对原有[接管](../review/stream-dispatch-separation-takeover.jsonl)与[同步时机](../review/stream-dispatch-separation-promotion.jsonl)两份记录，复用 `stream_boundary.summarize` 验证 6 批。448 次中 442 次未到目标提交，6 次到达且均未通过。旧试验轮换多个较深的目标窗口，与本次固定首窗试验分列。
