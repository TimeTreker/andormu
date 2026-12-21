# 采集线程、调度锁与接管前的目录同步

**严格计时 4/216，磁盘按时接管 0/448。** 不限制工作线程的 CPU 并先释放调度锁，在两组未开额外审计的满载试验中都减少了两个源的错槽和控制缺输入。零竞争和锁审计下有回退。保留默认配置。复用标记减少了授权前的重复构造，目录同步的尾延迟仍不稳定。

## 对照设计

[100 ms DAG](../applications/autodrive/dag.yaml)、[Mock](../applications/autodrive/mock.yaml)和[压力部署](../applications/autodrive/deployment.yaml)均不改时限。普通调度，CPU 12–19，竞争进程数 0、4、8。各档 ABBA，每次 20 窗，第二批交换 A、B。每行合计四次，车辆状态 800 个跨域绑定。前几批有 CPU 20–35 上的编译和 36–49 上的回归，另有离线复算。压力和磁盘接管分开运行，主机其他负载不固定。各组只做同批比较，系统测试会产生采样开销。

压力用 `c7e31ed` 对应的同一份 Release 探针。[逐次汇总](stream-dispatch-separation-trials.json)保存布局、输入和日志摘要、每次退出状态、分组节点事件、锁审计及慢队列样本。locks 系列开启锁、主进程和域调度线程的排队审计，plain 系列关闭额外审计。字母 a、b 区分正序和反序。

- locks / plain 对比 [timer-brief](../applications/autodrive/processes-receipt-timer-brief.yaml) 和 [separate-sources](../applications/autodrive/processes-receipt-separate-sources.yaml)。后者让主进程和采集调度线程共享 CPU 18，IMU 和车辆状态工作线程避开该核。
- plocks / pplain 从 [shared-capture](../applications/autodrive/processes-receipt-shared-capture.yaml) 出发，只增加上述两个工作线程的排除名单。
- slocks / splain 对比 timer-brief 和 [separate-two](../applications/autodrive/processes-receipt-separate-two.yaml)，共享集合和源线程排除集合均为 CPU 14、18。
- ulocks / uplain 对比 timer-brief 和 [unlock-sources](../applications/autodrive/processes-receipt-unlock-sources.yaml)。都保留启动时允许集合，后者对选定源和同进程独立源先释放调度锁，再开放对应邮箱。原有逐命令监督、许可和截止时间不变。rplain 在磁盘试验后单独复测，不与构建和测试套件重叠。

## 车辆状态与 IMU

未发、迟交按车辆状态的绑定实例去重，迟交取最早消费上限。错槽、控制缺输入按节点实例计数。回执、发布为已发布车辆状态自完成起的 P99 微秒，分列正序/反序。破折号表示未采样。

| 组 | 竞争 | 布局 | 未发 | 迟交 | 车辆错槽 | IMU 错槽 | GNSS 错槽 | 控制缺输入 | 回执 | 发布 |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| locks | 0 | timer-brief | 13 | 0 | 12 | 22 | 6 | 149 | 131/99 | 141/138 |
| locks | 0 | separate-sources | 22 | 0 | 21 | 41 | 13 | 255 | 147/481 | 165/486 |
| locks | 4 | timer-brief | 26 | 0 | 25 | 54 | 12 | 223 | 181/241 | 197/285 |
| locks | 4 | separate-sources | 20 | 0 | 19 | 80 | 8 | 214 | 414/342 | 421/350 |
| locks | 8 | timer-brief | 45 | 4 | 41 | 85 | 25 | 542 | 635/784 | 638/785 |
| locks | 8 | separate-sources | 76 | 48 | 38 | 138 | 25 | 571 | 2259/3309 | 2261/3316 |
| plain | 0 | timer-brief | — | — | 0 | 4 | 0 | 23 | — | — |
| plain | 0 | separate-sources | — | — | 17 | 66 | 4 | 126 | — | — |
| plain | 4 | timer-brief | — | — | 17 | 74 | 4 | 185 | — | — |
| plain | 4 | separate-sources | — | — | 250 | 552 | 2 | 502 | — | — |
| plain | 8 | timer-brief | — | — | 9 | 86 | 6 | 232 | — | — |
| plain | 8 | separate-sources | — | — | 13 | 108 | 5 | 465 | — | — |
| plocks | 0 | shared-capture | 39 | 3 | 39 | 67 | 7 | 207 | 479/520 | 488/525 |
| plocks | 0 | separate-sources | 35 | 0 | 34 | 75 | 14 | 285 | 474/436 | 479/443 |
| plocks | 4 | shared-capture | 39 | 0 | 39 | 82 | 11 | 324 | 243/277 | 252/282 |
| plocks | 4 | separate-sources | 177 | 0 | 173 | 438 | 11 | 458 | 301/303 | 306/309 |
| plocks | 8 | shared-capture | 58 | 12 | 47 | 100 | 27 | 546 | 989/908 | 990/914 |
| plocks | 8 | separate-sources | 57 | 49 | 39 | 156 | 31 | 582 | 2480/2299 | 2486/2302 |
| pplain | 0 | shared-capture | — | — | 11 | 38 | 1 | 67 | — | — |
| pplain | 0 | separate-sources | — | — | 4 | 11 | 1 | 36 | — | — |
| pplain | 4 | shared-capture | — | — | 28 | 103 | 5 | 205 | — | — |
| pplain | 4 | separate-sources | — | — | 8 | 59 | 0 | 105 | — | — |
| pplain | 8 | shared-capture | — | — | 0 | 41 | 0 | 146 | — | — |
| pplain | 8 | separate-sources | — | — | 3 | 57 | 0 | 223 | — | — |
| slocks | 0 | timer-brief | 11 | 0 | 10 | 14 | 8 | 180 | 120/78 | 140/89 |
| slocks | 0 | separate-two | 7 | 1 | 7 | 23 | 5 | 108 | 80/158 | 104/218 |
| slocks | 4 | timer-brief | 23 | 0 | 22 | 59 | 7 | 207 | 215/251 | 246/258 |
| slocks | 4 | separate-two | 43 | 2 | 42 | 101 | 12 | 292 | 177/501 | 208/511 |
| slocks | 8 | timer-brief | 46 | 3 | 36 | 80 | 24 | 514 | 35/635 | 51/637 |
| slocks | 8 | separate-two | 84 | 31 | 58 | 177 | 33 | 590 | 1851/1736 | 1856/1743 |
| splain | 0 | timer-brief | — | — | 2 | 5 | 0 | 34 | — | — |
| splain | 0 | separate-two | — | — | 4 | 15 | 2 | 53 | — | — |
| splain | 4 | timer-brief | — | — | 15 | 39 | 0 | 122 | — | — |
| splain | 4 | separate-two | — | — | 6 | 41 | 1 | 87 | — | — |
| splain | 8 | timer-brief | — | — | 13 | 37 | 5 | 233 | — | — |
| splain | 8 | separate-two | — | — | 14 | 114 | 2 | 360 | — | — |
| ulocks | 0 | timer-brief | 9 | 1 | 8 | 18 | 6 | 145 | 174/139 | 187/145 |
| ulocks | 0 | unlock-sources | 11 | 0 | 11 | 38 | 5 | 194 | 147/214 | 179/232 |
| ulocks | 4 | timer-brief | 31 | 2 | 30 | 68 | 4 | 211 | 225/201 | 259/326 |
| ulocks | 4 | unlock-sources | 54 | 1 | 54 | 94 | 20 | 441 | 168/185 | 198/192 |
| ulocks | 8 | timer-brief | 25 | 13 | 23 | 80 | 14 | 420 | 823/2821 | 824/2824 |
| ulocks | 8 | unlock-sources | 44 | 8 | 44 | 79 | 29 | 513 | 602/838 | 603/1167 |
| uplain | 0 | timer-brief | — | — | 13 | 25 | 4 | 147 | — | — |
| uplain | 0 | unlock-sources | — | — | 9 | 89 | 7 | 178 | — | — |
| uplain | 4 | timer-brief | — | — | 11 | 31 | 2 | 120 | — | — |
| uplain | 4 | unlock-sources | — | — | 23 | 40 | 1 | 120 | — | — |
| uplain | 8 | timer-brief | — | — | 12 | 49 | 6 | 251 | — | — |
| uplain | 8 | unlock-sources | — | — | 4 | 42 | 1 | 154 | — | — |
| rplain | 0 | timer-brief | — | — | 11 | 51 | 2 | 102 | — | — |
| rplain | 0 | unlock-sources | — | — | 6 | 46 | 2 | 142 | — | — |
| rplain | 4 | timer-brief | — | — | 26 | 101 | 4 | 250 | — | — |
| rplain | 4 | unlock-sources | — | — | 23 | 42 | 1 | 162 | — | — |
| rplain | 8 | timer-brief | — | — | 13 | 59 | 7 | 298 | — | — |
| rplain | 8 | unlock-sources | — | — | 12 | 55 | 2 | 253 | — | — |

## 解锁与排队

只看已授权的车辆状态，按相同窗口、相同计划时刻另计两源同时错槽，包含未授权实例。同核指派发和领取的两个 CPU 采样点相同。解锁列按在监督解锁期间返回的授权实例统计，非自愿切换按外层采样内至少一次计，本批线程计数齐全。慢解锁指实际释放区间达到 500 微秒。一个检查可关联多个授权，无法仅凭两个 CPU 号或这段外层采样确定切换位置。

| 组 | 竞争 | 布局 | 授权 | 同核 | 同时错槽 | 解锁样本 | 非自愿切换 | 慢解锁 | 慢且有切换 |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|
| locks | 0 | timer-brief | 794 | 61 | 9 | 165 | 20 | 0 | 0 |
| locks | 0 | separate-sources | 784 | 0 | 19 | 164 | 3 | 0 | 0 |
| locks | 4 | timer-brief | 790 | 278 | 15 | 187 | 107 | 0 | 0 |
| locks | 4 | separate-sources | 793 | 0 | 18 | 112 | 11 | 0 | 0 |
| locks | 8 | timer-brief | 766 | 732 | 34 | 103 | 99 | 5 | 5 |
| locks | 8 | separate-sources | 769 | 0 | 34 | 211 | 6 | 0 | 0 |
| plocks | 0 | shared-capture | 788 | 50 | 37 | 127 | 13 | 0 | 0 |
| plocks | 0 | separate-sources | 776 | 0 | 33 | 166 | 3 | 0 | 0 |
| plocks | 4 | shared-capture | 788 | 421 | 18 | 242 | 187 | 0 | 0 |
| plocks | 4 | separate-sources | 785 | 0 | 170 | 109 | 9 | 0 | 0 |
| plocks | 8 | shared-capture | 767 | 740 | 34 | 152 | 138 | 7 | 7 |
| plocks | 8 | separate-sources | 763 | 0 | 39 | 124 | 7 | 0 | 0 |
| slocks | 0 | timer-brief | 793 | 2 | 8 | 177 | 0 | 0 | 0 |
| slocks | 0 | separate-two | 794 | 0 | 6 | 220 | 0 | 0 | 0 |
| slocks | 4 | timer-brief | 792 | 140 | 16 | 148 | 65 | 0 | 0 |
| slocks | 4 | separate-two | 780 | 0 | 40 | 112 | 4 | 0 | 0 |
| slocks | 8 | timer-brief | 770 | 754 | 30 | 99 | 98 | 1 | 1 |
| slocks | 8 | separate-two | 746 | 0 | 58 | 103 | 3 | 0 | 0 |
| ulocks | 0 | timer-brief | 794 | 74 | 7 | 170 | 41 | 0 | 0 |
| ulocks | 0 | unlock-sources | 796 | 107 | 5 | 524 | 1 | 0 | 0 |
| ulocks | 4 | timer-brief | 796 | 342 | 16 | 213 | 148 | 0 | 0 |
| ulocks | 4 | unlock-sources | 778 | 446 | 34 | 491 | 4 | 0 | 0 |
| ulocks | 8 | timer-brief | 781 | 765 | 20 | 108 | 106 | 10 | 10 |
| ulocks | 8 | unlock-sources | 768 | 662 | 33 | 225 | 0 | 0 | 0 |

满载已发布车辆状态回执排队达到 500 微秒的实例，按入队时的调度器状态拆分。解锁交集列是监督中的子集，要求排队与实际释放区间的交集达到 500 微秒。

| 组 | 布局 | 慢回执 | 其中迟交 | 监督 | 解锁交集 | 回调 | 定时等待 |
|---|---|---:|---:|---:|---:|---:|---:|
| locks | timer-brief | 9 | 4 | 5 | 5 | 1 | 3 |
| locks | separate-sources | 52 | 47 | 9 | 0 | 16 | 27 |
| plocks | shared-capture | 12 | 12 | 8 | 7 | 4 | 0 |
| plocks | separate-sources | 49 | 46 | 1 | 0 | 27 | 21 |
| slocks | timer-brief | 5 | 3 | 1 | 1 | 0 | 4 |
| slocks | separate-two | 36 | 30 | 3 | 0 | 12 | 21 |
| ulocks | timer-brief | 17 | 13 | 10 | 10 | 1 | 6 |
| ulocks | unlock-sources | 9 | 7 | 7 | 0 | 0 | 2 |

限制调度核并让工作线程避开它后，三组满载慢解锁均降至零。单核两组慢回执却从 21 增至 101，双核从 5 增至 36。单核两组共有 91 次慢回执入队时调度器正在执行观察回调或等待定时器。不能把解锁改善直接当成整图改善。

不限制调度核、先解锁后开邮箱时，满载慢回执从 17 降到 9，发布 P99 两批均下降。但锁审计下车辆状态错槽从 23 增至 44，未发从 25 增至 44，控制缺输入从 420 增至 513。关闭额外采样后的首批正反序合计，车辆状态和 IMU 错槽分别从 12、49 降至 4、42，控制缺输入从 251 降至 154。单独复测时，满载车辆状态错槽 13 → 12、IMU 错槽 59 → 55、控制缺输入 298 → 253。两次关闭额外采样的满载对照共八次运行/侧，控制缺输入 549 → 407，减少约 26%。零竞争下控制缺输入反而从 249 增至 320。默认策略不变。

## 磁盘交接

[启动部署](../applications/autodrive/deployment-startup.yaml)，CPU 12–19，工作区私有目录，交替双热备。只允许退出测试进程。保持 1,000 微秒首次实际启动偏差上限和原始授权边界，保留失败。先核对配置与程序摘要、各目标的次数以及完整记录，再从每次交接重算剩余时间。统计只包含实际到达该步骤的样本。表内时长为中位数 / P95 / 最大值，单位微秒，P95 用最近秩。同步前从规划线程开始发布算至目录屏障开始，包含目录项操作。越界指开始同步时仍有正余量、同步返回时余量已耗尽。

[标记复用对照](stream-dispatch-separation-takeover.jsonl)四批，每批 64 次，paired-depth 在每个程序块轮换第 3 至 6 窗目标，块序 ABBA，第二批交换程序。对照 `c7e31ed` 和复用标记的 `5c0d1f1`。每个布局的每个程序每个目标 16 次。使用 [start-limit](../applications/autodrive/processes-page-start-limit.yaml) 和 [separate-sources](../applications/autodrive/processes-page-separate-sources.yaml)。两种布局都在提交后提示备组提前同步目录。

| 布局 | 标记 | 首窗失败 / 尝试 | 主组交接 | 同步前 | 目录同步 | 同步开始已超时 | 同步中越界 |
|---|---|---:|---:|---:|---:|---:|---:|
| start-limit | 重新编码 | 35/64 | 40 | 199.5 / 357 / 607 | 1051.5 / 1472 / 1837 | 6 | 11 |
| start-limit | 复用 | 34/64 | 42 | 152.5 / 407 / 504 | 1113.5 / 1602 / 2011 | 7 | 11 |
| separate-sources | 重新编码 | 43/64 | 22 | 187 / 396 / 966 | 881.5 / 1428 / 1610 | 12 | 7 |
| separate-sources | 复用 | 34/64 | 31 | 169 / 320 / 1148 | 895 / 1300 / 2066 | 17 | 7 |

两种布局同步前的中位耗时都下降，但各自的目录同步中位耗时略增。总体目录同步中位数从 1,020.5 到 970 微秒，P95 从 1,472 到 1,602 微秒。各布局样本比例不同，不能据合并中位数认定存储尾延迟下降。两侧各有 18 次在同步中越界，总共只有一次同步达到 2 毫秒。

全部 256 次均未到达目标提交，无法据此评估旧主退出和备组提升。146 次首窗失败中，102 次最早计时事件涉及 IMU 或车辆状态，两源有 24 对相同计划与观测时刻的错槽，另有 3 次首窗只记录到缺输入。首窗没有直接后继标记复用的发布步骤。

### 备组同步时机

[同步时机对照](stream-dispatch-separation-promotion.jsonl)使用复用标记的同一程序，paired-layout 两批，每批 96 次，同目标相邻配对，第二批交换 A、B。对照 start-limit 的提交提示与[提升后同步](../applications/autodrive/processes-page-promotion-only.yaml)。两边仍要求新的主组在发布下一次授权前同步目录。此批和上一批不可合并推断单项改动的效果。

| 同步策略 | 首窗失败 / 尝试 | 主组交接 | 目录同步 | 同步开始已超时 | 同步中越界 | 到达目标 | 按时接管 |
|---|---:|---:|---:|---:|---:|---:|---:|
| 提交后提示 | 46/96 | 73 | 882 / 1516 / 2397 | 15 | 16 | 3 | 0 |
| 提升后同步 | 52/96 | 64 | 1016.5 / 1351 / 2997 | 10 | 13 | 3 | 0 |

提升后同步在两批的目录同步 P95 都较低，分别为 1492 → 1351 和 1641 → 1164 微秒。中位数均较高，最大值的方向也不一致。到达目标后，4 次在旧主退出期间耗尽时间，2 次在回收工作进程时耗尽时间。没有一次能据此测量备组提升后的目录屏障。保留原策略，不改变接管预算。

## 复测与验收

在 Edge 目录构建 `edge_process_receipts` 和 `test_stream_takeover`。以下为 ulocks 正序，关闭额外采样时去掉三个审计参数。两份接管记录可分别复算四批和两批，均保留退出码 3。

```sh
p=applications/autodrive
a=$p/processes-receipt-timer-brief.yaml
b=$p/processes-receipt-unlock-sources.yaml
out=$(mktemp -d build/check-dispatch-XXXXXXXX)/ulocksa
taskset -c 12-19 python3 -B benchmarks/stream_pressure.py build/edge_process_receipts \
  "$p/dag.yaml" "$p/deployment.yaml" "$p/deployment.yaml" "$p/mock.yaml" "$a" "$out" \
  --processes-b "$b" --cpus 12,13,14,15,16,17,18,19 --windows 20 \
  --audit-locks --audit-master-queue --audit-worker-queue
python3 -B benchmarks/stream_placement.py "$out" "$a" "$b" --slow-us 500
python3 -B benchmarks/stream_publication.py "$out" vehicle_status imu gnss --queue-threshold-us 500
for batch in takeover promotion
do
  python3 -B benchmarks/stream_boundary.py "review/stream-dispatch-separation-$batch.jsonl" \
    --timing --slack --exits --sync-threshold-us 2000
done
```

两次运行时代码改动后，Release、ASan + UBSan 和 CUDA 构建各通过 70/70 项非硬件测试。两次离线工具改动后，三种构建各复跑 dag_stream 通过。八批锁审计原始日志均已复算，核对 6,990 次设置排除名单的车辆状态授权。只有回执通道提供派发和领取 CPU 号，其他通道靠启动回读和回调测试检查。

严格计时 4/216，全部来自零竞争。磁盘接管 0/448，其中 442 次未到目标提交。保留旧主回收、租约、对账、各项持久化和逐域授权。下一步优先查零竞争时的控制缺输入、首窗两个源的共同错槽和同步前已耗尽的余量。真实负载、目标机长测、隔离及断电验证仍在[剩余清单](../docs/DELIVERY.zh-CN.md#剩余工作)。
