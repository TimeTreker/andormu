# 后继窗准备顺序、同刻错槽和父进程等待

**保留默认准备顺序。** 本机普通调度 CPU Mock 中，GNSS、车辆状态和 IMU 的同刻错槽多发生在新窗口的激活阶段。提前通知单个进程没有稳定改善结果。严格计时通过 2/192，均为无竞争运行。100 毫秒 DAG 的磁盘接管 0/512，服务恢复与生产验收仍未通过。

## 从激活到领取

复核[上轮锁审计](stream-timer-spin-trials.json)四批满载原始文件，逐次比对 SHA-256，得到 [304 个后继窗的派发余量](stream-prepare-prior.json)。上轮有 71 次在 GNSS 开始监督检查时启动时间已经耗尽。68 次在工作进程接受激活时已经越界，2 次在接受后至开窗时首次观测到越界。只有 1 次发生在最后等待返回时，该返回包含重新持锁。另有检查结束时越界 1 次，领取时越界 4 次。

因此本轮调整主进程发送后继窗 Prepare 的顺序。对比[原顺序](../applications/autodrive/processes-receipt-timer-brief.yaml)、[先通知 driving](../applications/autodrive/processes-receipt-driving-first.yaml)、[先通知 perception](../applications/autodrive/processes-receipt-perception-first.yaml)。按域号分别为 1/2/3、2/1/3、3/2/1。配置 `stream_prepare_order` 只决定后继窗发送准备指令的先后。首窗、域号、CPU 调度、原预约、全部 Ready、身份校验和 Activate 顺序不变。配置约束和审计格式见[进程说明](../docs/PROCESSES.zh-CN.md)。

在 [100 毫秒 DAG](../applications/autodrive/dag.yaml) 中，后继窗内部边界比原定首组预约早 3000 微秒，三个源的启动上限均为相对内部边界的 3500 微秒。对齐本轮满载锁采样的 304 个后继窗。

- 103 次 GNSS 所在域接受激活时已经超限，同刻车辆状态和 IMU 也都错槽。GNSS 另有 6 次在开窗时、1 次在等待返回时、3 次在领取时越界。
- 103 次里有 67 次在等齐 Ready 期间越界，12 次在发送 Activate 之后至工作进程收到时越界，11 次在准备指令发送期间越界，其余 13 次分布于其他阶段。
- [按域核对的 Ready 记录](stream-ready-crossings.json)包括各负载下共 79 个越界窗口。满载的 67 窗中，29 窗有 1 个域未按时就绪，6 窗有 2 个，32 窗有 3 个。最后被受理的域为 driving 46 次、perception 14 次、capture 7 次。

### 主进程何时回到接收循环

在满载的 137 条未按时就绪的域记录中，41 条在 Ready 接收、26 条在 Register 接收关联的 poll 区间内越界。按运行、窗口和批次去重后只有 31 次 poll。墙钟时长中位 3344 微秒，最长 4944 微秒，线程 CPU 增量中位 19066 纳秒。30 次记录到一次自愿切换，另一次记录到一次非自愿切换。

涉及 Register 的 19 个批次里，18 个批次至少有一个域在发送返回且主进程开始监督后，仍与 poll 重叠至少 1000 微秒。按每批最长交集计算，中位 3159 微秒。该观测包含接收线程恢复运行的延迟，无法单独确定内核唤醒时间。下一步优先分解主进程在 Register 和 Ready 到达前后的运行队列与唤醒时延，保留消息身份、进展期限和全部域屏障。

## 压力试验

使用 `a5550ce` 的 Release 探针、[部署](../applications/autodrive/deployment.yaml)和 [Mock](../applications/autodrive/mock.yaml)，逻辑 CPU 12–19，每次 20 窗。竞争进程数 0、4、8 对应无竞争、半载和满载。同负载下 ABBA，下一批互换 A 和 B。压力、编译、磁盘试验和回归串行，期间执行了离线核对和 Git 操作。主机背景负载没有固定。

[首组十二批](stream-prepare-trials.json)严格计时 2/144，均为无竞争正序，分别是 locks 的 driving-first 和 preceipts 的基线。locks 开启锁与激活审计，receipts 开启回执审计，plain 关闭额外审计。plocks、preceipts、pplain 使用独立基线比较 perception-first。各批原始回执文件和输入的哈希均保留。

每行合计四次运行。车辆状态未发和迟交按绑定的 800 个生产实例去重，取最早消费时限。错槽和控制缺输入按对应节点的实例计算。回执与发布列是已发布车辆状态从完成到处理回执、完成到发布的 P99 微秒数，正序/反序分列。没有该项采样记为“—”。

| 采样 | 竞争 | 布局 | 未发 | 迟交 | 车辆错槽 | IMU | GNSS | 控制缺输入 | 回执 | 发布 |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| locks | 0 | timer-brief | 15 | 0 | 15 | 52 | 6 | 199 | 166/195 | 208/201 |
| locks | 0 | driving-first | 10 | 0 | 9 | 9 | 0 | 106 | 108/210 | 122/225 |
| locks | 4 | timer-brief | 21 | 0 | 21 | 39 | 6 | 162 | 186/187 | 198/203 |
| locks | 4 | driving-first | 32 | 2 | 32 | 73 | 7 | 274 | 306/197 | 317/216 |
| locks | 8 | timer-brief | 47 | 4 | 38 | 73 | 17 | 505 | 109/245 | 110/247 |
| locks | 8 | driving-first | 46 | 7 | 37 | 73 | 26 | 563 | 70/1820 | 74/1823 |
| receipts | 0 | timer-brief | 6 | 1 | 6 | 86 | 5 | 205 | 147/172 | 159/178 |
| receipts | 0 | driving-first | 4 | 0 | 4 | 28 | 4 | 110 | 111/158 | 120/168 |
| receipts | 4 | timer-brief | 26 | 1 | 25 | 96 | 2 | 255 | 162/152 | 168/165 |
| receipts | 4 | driving-first | 21 | 1 | 19 | 63 | 4 | 185 | 178/136 | 293/144 |
| receipts | 8 | timer-brief | 18 | 3 | 11 | 63 | 7 | 283 | 87/33 | 88/37 |
| receipts | 8 | driving-first | 43 | 7 | 32 | 82 | 12 | 454 | 251/1458 | 400/1485 |
| plain | 0 | timer-brief | — | — | 6 | 23 | 1 | 83 | — | — |
| plain | 0 | driving-first | — | — | 6 | 12 | 0 | 80 | — | — |
| plain | 4 | timer-brief | — | — | 16 | 66 | 3 | 162 | — | — |
| plain | 4 | driving-first | — | — | 26 | 67 | 2 | 218 | — | — |
| plain | 8 | timer-brief | — | — | 20 | 103 | 6 | 343 | — | — |
| plain | 8 | driving-first | — | — | 12 | 42 | 5 | 213 | — | — |
| plocks | 0 | timer-brief | 8 | 0 | 7 | 15 | 2 | 65 | 112/118 | 125/128 |
| plocks | 0 | perception-first | 15 | 0 | 15 | 32 | 6 | 168 | 171/104 | 243/137 |
| plocks | 4 | timer-brief | 16 | 1 | 14 | 35 | 6 | 189 | 174/152 | 188/162 |
| plocks | 4 | perception-first | 13 | 1 | 11 | 38 | 5 | 177 | 159/177 | 166/232 |
| plocks | 8 | timer-brief | 73 | 9 | 64 | 116 | 39 | 627 | 1807/1326 | 1812/1332 |
| plocks | 8 | perception-first | 48 | 4 | 43 | 95 | 31 | 574 | 52/803 | 104/805 |
| preceipts | 0 | timer-brief | 15 | 0 | 14 | 118 | 11 | 247 | 153/124 | 165/130 |
| preceipts | 0 | perception-first | 6 | 0 | 6 | 12 | 0 | 39 | 170/87 | 191/98 |
| preceipts | 4 | timer-brief | 14 | 0 | 13 | 45 | 2 | 113 | 191/156 | 196/189 |
| preceipts | 4 | perception-first | 11 | 0 | 9 | 44 | 1 | 145 | 180/118 | 199/144 |
| preceipts | 8 | timer-brief | 11 | 3 | 8 | 59 | 2 | 214 | 67/40 | 71/62 |
| preceipts | 8 | perception-first | 38 | 8 | 33 | 67 | 10 | 374 | 112/1237 | 113/1239 |
| pplain | 0 | timer-brief | — | — | 3 | 10 | 1 | 54 | — | — |
| pplain | 0 | perception-first | — | — | 4 | 46 | 2 | 61 | — | — |
| pplain | 4 | timer-brief | — | — | 21 | 70 | 3 | 238 | — | — |
| pplain | 4 | perception-first | — | — | 29 | 57 | 3 | 235 | — | — |
| pplain | 8 | timer-brief | — | — | 11 | 53 | 1 | 224 | — | — |
| pplain | 8 | perception-first | — | — | 9 | 59 | 2 | 165 | — | — |
| plainr | 0 | timer-brief | — | — | 11 | 44 | 6 | 184 | — | — |
| plainr | 0 | driving-first | — | — | 8 | 85 | 3 | 185 | — | — |
| plainr | 4 | timer-brief | — | — | 17 | 48 | 4 | 161 | — | — |
| plainr | 4 | driving-first | — | — | 32 | 52 | 3 | 223 | — | — |
| plainr | 8 | timer-brief | — | — | 18 | 54 | 5 | 275 | — | — |
| plainr | 8 | driving-first | — | — | 23 | 65 | 4 | 304 | — | — |
| pplainr | 0 | timer-brief | — | — | 11 | 150 | 4 | 189 | — | — |
| pplainr | 0 | perception-first | — | — | 10 | 31 | 3 | 121 | — | — |
| pplainr | 4 | timer-brief | — | — | 4 | 17 | 0 | 33 | — | — |
| pplainr | 4 | perception-first | — | — | 13 | 52 | 0 | 134 | — | — |
| pplainr | 8 | timer-brief | — | — | 8 | 65 | 2 | 242 | — | — |
| pplainr | 8 | perception-first | — | — | 10 | 44 | 7 | 233 | — | — |

首组关闭额外审计时，满载控制缺输入从 343 降至 213、从 224 降至 165。但半载 driving-first 从 162 增至 218。开回执审计后，满载两组控制缺输入分别从 283 增至 454、从 214 增至 374。为核实差异，对无额外审计的两种顺序再各做正反序复测。

[关闭额外审计的复测](stream-prepare-repeat.json)共 48 次，严格计时 0/48。plainr 和 pplainr 分别复测 driving 和 perception 优先。满载下，driving 优先的控制缺输入从 275 增至 304，车辆状态错槽从 18 增至 23。perception 优先的控制缺输入从 242 降至 233，但 GNSS 错槽从 2 增至 7。两次无额外审计的试验合计，满载控制缺输入分别从 618 降至 517、从 466 降至 398，半载却从 323 增至 441、从 271 增至 369。不同负载、批次和采样方式下改善方向不一致，保留默认顺序。

## 检查点与接管

[八批磁盘记录](stream-parent-wait-trials.jsonl)使用 `1b8e1bd` 的接管探针、同一 DAG 和 Mock、[启动部署](../applications/autodrive/deployment-startup.yaml)。工作区磁盘临时目录，CPU 12–19，无额外竞争进程。每批 64 次，测试程序仅在目标提交后模拟测试子进程退出。按同一时钟判断接管，首条任务启动延迟上限 1000 微秒。未到达提交点的尝试全部留在总数里。

### 交替跟随

以[最早启动上限优先](../applications/autodrive/processes-page-start-limit.yaml)为基线，比较[先准备 driving](../applications/autodrive/processes-page-driving-first.yaml)及[先准备 perception](../applications/autodrive/processes-page-perception-first.yaml)。交替跟随按第三至第六窗相邻配对，同一对照两批互换配置。启用 `--audit-stops --audit-wait --audit-parent`。每行 64 次，均未通过。后两列为实际窗间交接的中位数，单位微秒。

| 对照组 | 顺序 | 首窗失败 | 到达目标 | 窗间交接 | Ready | 主组意图目录同步 |
|---|---|---:|---:|---:|---:|---:|
| driving | 基线 | 38 | 0 | 30 | 576.5 | 1122.5 |
| driving | driving 优先 | 34 | 0 | 32 | 657 | 951 |
| perception | 基线 | 32 | 4 | 46 | 647 | 967 |
| perception | perception 优先 | 32 | 0 | 43 | 625 | 888 |

- 256 次中 136 次在首窗失败，涉及车辆状态错槽的有 78 次、IMU 75 次、GNSS 16 次，可以重叠。首窗仍按原顺序准备，不把首窗结果归因于后继顺序。
- 151 次窗间交接中，规划线程 136 次在轮询，15 次走阻塞路径。意图排队中位 2 微秒，最长 1344 微秒。前序正文同步中位 406 微秒，最长 1961 微秒。主组意图目录同步中位 951 微秒，最长 1942 微秒。
- 116 次在首窗之后、目标提交之前失败。保存期间越界 10 次、开始处理意图前 10 次、意图期间 40 次、仅等 Ready 时 1 次、授权检查阶段 7 次，另有 48 次在授权检查时仍有余量。意图期间有 32 次在目录同步时越界，其中 12 次尚未等齐 Ready。因此仅追踪达到 2 毫秒的慢同步会漏掉这些越界。
- 4 次目标提交中，首次越界落在保存、旧主退出和旧工作组回收的次数分别为 1、1、2。

### 单备组和父进程观测成本

首窗后接管，同一二进制交替使用[默认实例顺序](../applications/autodrive/processes-page-hint-seal.yaml)和[最早上限优先](../applications/autodrive/processes-page-start-limit.yaml)。保持 `--audit-stops --audit-wait`，首尾两批加 `--audit-parent`，中间两批关闭。各行 128 次。下表为已到达目标的尝试所测中位数，单位微秒。

| 采样 | 目标提交 | 旧主退出至首次观察 | 观察后至回收 | 工作组回收 | 组清空后余量 | 通过 |
|---|---:|---:|---:|---:|---:|---:|
| 父线程计数 | 49 | 2381 | 138 | 60 | −847 | 0 |
| 仅观察等待 | 74 | 2088 | 16 | 147 | −491 | 0 |

123 次目标提交中，10 次在保存期间越界、78 次在旧主退出至回收期间、17 次在工作进程回收期间、14 次在接管核验同步期间、4 次在核验身份或装载期间。没有进入备组新意图目录同步的样本。首次观察后至回收期间发生的 5 次越界均在开启父线程计数的批次。采集开销留在时限内，两种方式分别报告。

父线程计数的 49 条记录里，等待前读取计数中位 156 微秒，观察后读取中位 123 微秒。完整采样包含旧主退出前的等待，中位提前约 138 毫秒开始。旧主退出至首次观察至少 2 毫秒的有 32 次，其中 31 次旧主有非自愿切换，3 次父线程有非自愿切换，3 次父线程运行队列计数增加至少 500 微秒。不能由零增量推断没有排队，也不能把整段计数当成退出后的开销。下一步核对旧主退出前的工作线程、映射与资源清理，继续保留组清空、独占、身份核对、恢复核验、持久化及逐域授权。

## 复核与验收

- 在本机原始压力目录使用 `stream_activation.py DIRECTORY gnss 500 --consumer control --worker 2`。按同一批、运行下标、窗口和域号核对 `dispatch`、`outstanding` 和原始计时。窗口检查时限取原激活时刻加 3500 微秒。用 `stream_publication.py DIRECTORY vehicle_status imu gnss --queue-threshold-us 500` 复查锁采样。
- 使用 `stream_boundary.py CAPTURE --slack --exits --timing --sync-threshold-us 2000` 复核磁盘归档，按各批头部的布局映射和采样开关解释结果。8 批校验通过，严格验收返回 3。
- Release、ASan + UBSan、启用 CUDA 编译的主机回归各通过 70/70。排除了 CUDA 设备用例，没有使用特权调度、重置设备或断电。CPU Mock 仍未满足调度、跨进程输入完整性及接管时限。还需目标机长期负载、真实业务对账、服务管理、独立见证、GPU 隔离、掉电恢复与发布回退验证。
