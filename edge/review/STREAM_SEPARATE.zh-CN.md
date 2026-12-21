# 分开主进程与域调度线程，跟踪停止确认与登记

**保留原配置。** 满载时，分开调度线程后，driving 发送 Stopped 或 Register 用时至少 500 微秒的次数从 116 降到 0。主进程收到 Register 和 Ready 的等待却明显增加。采集域错过 GNSS 启动时限的激活从 30 增至 39 次，零竞争时从 1 增至 20 次。这些是两种激活审计下的合计，各有 152 次后续窗交接。没有证据支持把主进程固定在单个 CPU 作为通用默认值。

## 条件和因果边界

本机普通调度，逻辑 CPU 12–19，[100 毫秒 DAG](../applications/autodrive/dag.yaml)、[部署](../applications/autodrive/deployment.yaml)、[CPU Mock](../applications/autodrive/mock.yaml)。每次 20 窗，每批分别在 0、4、8 个竞争进程下跑 ABBA。半载竞争进程固定在 12–15，满载覆盖 12–19。未调整系统设置或复位设备。

- Release `8e1740a` 先用两侧相同的 [timer-brief](../applications/autodrive/processes-receipt-timer-brief.yaml) 跑 12 次，严格计时 0/12。满载 76 个后续窗中，上窗 Stopped 和本窗 Register 各有 47、3 次发送达到 500 微秒。50 次都记录到非自愿切换，且发送前和主进程受理时的 CPU 编号相同。关闭本域通道副本最多 4 微秒。
- Release `301b22c` 比较 timer-brief 与 [separate](../applications/autodrive/processes-receipt-separate.yaml)。后者仅加 `stream_master_cpu: 19`。在继承集合内限制主进程调用线程，并从各域调度线程集合排除 19。已有工作线程和外部竞争者仍可使用 19，后建的规划线程继承各自创建者的集合。未放宽任何预算。
- locks 为调度锁与激活审计，activation 为激活审计，receipts 为回执审计，plain 关闭额外采样。每种先正序再对调 A、B，8 批串行，与构建和主机回归分开。期间有离线分析和 Git 操作，背景负载不固定。各采样模式分别看，合计只用于描述观测频次。

## 发送与接收等待

满载每行有 76 个后续窗，按 driving 域对齐上窗 Stopped 和本窗 Register。慢指至少 500 微秒。返回偏差为工作进程上窗调用返回相对主进程收到 Stopped 的有符号偏差中位数，单位微秒。等待晚表示主进程开始发下一窗准备命令时，工作进程还没进入接收。登记接收按主进程进入监督、发送返回或主进程提前收到消息三者的重叠关系裁剪。Ready 接收从工作进程记录发送到主进程接收，包含通道开销和调度。

| 模式 | 布局 | Stopped 慢 | Register 慢 | 返回偏差 | 等待晚 | 登记接收慢 | Ready 接收慢 | GNSS 迟激活 | 其中在等齐 Ready 时越界 | 迟激活关联控制缺输入 |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| locks | timer-brief | 52 | 9 | 1031.5 | 49 | 7 | 4 | 25 | 15 | 329 |
| locks | separate | 0 | 0 | -7 | 0 | 17 | 36 | 25 | 22 | 312 |
| activation | timer-brief | 49 | 6 | 639.5 | 49 | 2 | 3 | 5 | 3 | 67 |
| activation | separate | 0 | 0 | -7 | 0 | 17 | 33 | 14 | 12 | 191 |

正式满载的 116 次慢发送全部记录到同 CPU 和非自愿切换，无自愿切换。采样点无法定位内核中切换发生的位置。separate 在两个顺序下均未观察到这两类慢发送。全部启用激活审计的 separate 窗口都核对主进程 Register 和 Stopped 接收 CPU 为 19，各域发送和关闭的有效起止 CPU 均在 12–18，末窗没有后继可以上报本窗 Stopped 的返回和关闭。

GNSS 在窗起点后 3000 微秒预约，采集域确认激活相对预约迟到至少 500 微秒即失去该启动机会。控制关联按首个缺失端口的根实例计。满载 separate 首次在等齐 Ready 时越界的 34 窗，最后确认域分别为采集 16、感知 14、驾驶 4。最后一域从记录发送到主进程收到 Register、Ready 至少 500 微秒的有 19、14 窗，可能重叠。两组主进程发送完准备命令到取得计划的最大间隔为 26、33 微秒，driving 收到准备到取得计划的最大间隔为 4、2 微秒。这些间隔没有覆盖后台准备计划的总耗时。

满载时，至少两个不同域的 Register 或 Ready 接收区间重叠达到 500 微秒的交接，timer-brief 有 23/152，separate 有 100/152。后者 100 次均存在一对重叠区间的接收终点相距不超过 50 微秒，34 次在等齐 Ready 时越界的交接中有 30 次符合这一特征。零竞争时也从 1/152 增至 23/152。多个域长时间等待后相继被受理，值得检查主进程在这期间是否得到调度。发送起点不等同于内核完成入队，不能据此断定主进程被抢占。

下一轮优先区分主进程等包、收到可读通知后排队、处理其他域以及受理消息时的线程 CPU 和切换。先定位主进程收包长尾，再判断是否需要扩大它的允许集合。保留逐域鉴权、全部 Ready 与 Stopped 屏障。

## 车辆状态、IMU 与控制

每行四次运行，跨进程绑定的车辆状态生产实例有 800 个，按实例去重。迟交按最早消费时限。错槽按源实例、控制缺输入按控制实例计。两列 P99 是已发布车辆状态完成到处理回执和发布的微秒数，按正序/反序分别计算。未采样显示“—”。

| 采样 | 竞争 | 布局 | 未发 | 迟交 | 车辆错槽 | IMU | GNSS | 控制缺输入 | 回执 | 发布 |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| locks | 0 | timer-brief | 5 | 0 | 5 | 4 | 1 | 49 | 112/97 | 129/109 |
| locks | 0 | separate | 21 | 0 | 21 | 28 | 16 | 227 | 98/76 | 109/110 |
| locks | 4 | timer-brief | 40 | 0 | 39 | 49 | 12 | 295 | 165/226 | 172/233 |
| locks | 4 | separate | 28 | 1 | 27 | 61 | 12 | 302 | 235/212 | 246/249 |
| locks | 8 | timer-brief | 46 | 4 | 39 | 103 | 28 | 572 | 1477/68 | 1484/72 |
| locks | 8 | separate | 45 | 12 | 40 | 81 | 29 | 594 | 2538/1540 | 2540/1543 |
| activation | 0 | timer-brief | 4 | 0 | 4 | 7 | 1 | 45 | 97/103 | 125/142 |
| activation | 0 | separate | 6 | 0 | 6 | 7 | 4 | 82 | 207/187 | 226/218 |
| activation | 4 | timer-brief | 21 | 1 | 21 | 52 | 4 | 173 | 213/179 | 221/219 |
| activation | 4 | separate | 14 | 0 | 11 | 25 | 3 | 109 | 406/186 | 412/200 |
| activation | 8 | timer-brief | 18 | 6 | 16 | 52 | 5 | 282 | 1624/66 | 1627/70 |
| activation | 8 | separate | 31 | 3 | 23 | 39 | 17 | 527 | 8/23 | 10/45 |
| receipts | 0 | timer-brief | 1 | 0 | 1 | 28 | 1 | 59 | 124/128 | 131/139 |
| receipts | 0 | separate | 11 | 1 | 11 | 31 | 9 | 169 | 180/124 | 189/142 |
| receipts | 4 | timer-brief | 39 | 1 | 35 | 99 | 4 | 313 | 179/280 | 218/290 |
| receipts | 4 | separate | 11 | 1 | 11 | 34 | 5 | 118 | 195/187 | 202/195 |
| receipts | 8 | timer-brief | 27 | 2 | 21 | 57 | 14 | 432 | 36/67 | 57/70 |
| receipts | 8 | separate | 34 | 3 | 30 | 53 | 24 | 518 | 45/17 | 54/24 |
| plain | 0 | timer-brief | — | — | 4 | 33 | 2 | 66 | — | — |
| plain | 0 | separate | — | — | 2 | 13 | 1 | 35 | — | — |
| plain | 4 | timer-brief | — | — | 17 | 50 | 0 | 135 | — | — |
| plain | 4 | separate | — | — | 16 | 53 | 2 | 167 | — | — |
| plain | 8 | timer-brief | — | — | 9 | 55 | 5 | 322 | — | — |
| plain | 8 | separate | — | — | 19 | 42 | 7 | 367 | — | — |

严格计时 0/96，三个负载各 0/32，两配置各 0/48，全部保留返回码 3。满载 plain 正序控制缺输入由 103 增到 183，反序由 219 减到 184，合计 322 → 367。车辆错槽两个顺序都增加，分别为 4 → 10 和 5 → 9。满载 receipts 的车辆状态发布 P99 从 57/70 降到 54/24 微秒，但未发从 27 增到 34。只看已发布的尾延迟会漏掉失败的任务。

## 按初始余量复核退出前资源

复核 [footprint](stream-footprint-trials.jsonl) 和 [prelink](stream-prelink-trials.jsonl) 两份历史归档，没有新增磁盘接管。先用 `stream_boundary.summarize` 校验全量，再从开启 `audit_master` 的四批 384 次中按进程配置哈希还原布局。239 次到达目标提交，均未按时接管。下表只取提交时余量 2501–2750 微秒的 31 次。保持部署和布局分组，页表为 KiB，其余时间为中位微秒。采样计入原预算。失联指备组观察到失联，回收合计含观察和等待，列间有重叠。

| 布局 | 部署 | 次数 | 线程 | 描述符 | 映射数 | 页表 | 采样 | 退出前至失联 | 再等首个工作进程¹ | 回收合计 | 回收后余量 |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| page | startup | 1 | 2 | 19 | 62 | 68 | 361 | 1175 | 47 | 1964 | 565 |
| page-join | startup | 2 | 1 | 19 | 62 | 72 | 391 | 856 | 1001 | 2753 | -206 |
| page-join | timer | 2 | 1 | 19 | 61–63 | 68–72 | 338 | 966.5 | 1021 | 2822 | -207 |
| page-hint-seal | startup | 12 | 2 | 14 | 61–62 | 64–72 | 469 | 1194 | 14.5 | 2170.5 | 533.5 |
| page-hint-prelink | startup | 14 | 2 | 14 | 61–62 | 64–72 | 432.5 | 1091.5 | 17.5 | 2215.5 | 434 |

¹ 父进程确认旧主退出到首次观察到工作进程退出的间隔，不推断实际死亡顺序。

在 seal 的 61/62 个映射子组，退出前至失联中位为 1214/1149 微秒（7/5 次）。在 prelink 则为 1091.5/1126.5 微秒（4/10 次）。方向相反，线程数和描述符在各自布局内也没有变化。page-join 组只剩一个线程，但等待首个工作进程超过 1 毫秒的中位值抵消了旧主更快退出的收益。样本小，没有同条件的通过组。保持常驻规划线程，后续按同一次提交对齐各工作进程收到停止、关闭通道与父进程确认回收的时刻，继续核对备组进入目录同步时的剩余预算。

## 复核方法

[九批摘要](stream-separate-trials.json)包含配置、探针和每次原始输出的 SHA-256、退出码、节点统计、已采样的发布统计和 1140 个后续窗分段。每个激活样本的 `slow_receptions` 保留相对本窗起点的各域慢接收区间。Register 用 `worker_path` 的 `register_receive` 逆推起点，Ready 用 `ready_sent_us` 作起点。不同域区间取较早终点减较晚起点，同一窗只计一次。摘要不含逐任务原始日志。在 Edge 根目录复测，反序对调两个进程配置。其余三种模式依次改用 `--audit-activation`、`--audit-receipts` 或去掉两个审计参数。压力命令返回 3 仍须保留样本。

```sh
p=applications/autodrive
out=$(mktemp -d build/separate-XXXXXXXX)
python3 -B benchmarks/stream_pressure.py build/edge_process_receipts \
  "$p/dag.yaml" "$p/deployment.yaml" "$p/deployment.yaml" "$p/mock.yaml" \
  "$p/processes-receipt-timer-brief.yaml" "$out/a" \
  --processes-b "$p/processes-receipt-separate.yaml" \
  --cpus 12,13,14,15,16,17,18,19 --windows 20 --audit-locks --audit-activation
python3 -B benchmarks/stream_activation.py "$out/a" gnss 500 --consumer control --worker 2
python3 -B benchmarks/stream_publication.py "$out/a" vehicle_status
python3 -B benchmarks/stream_boundary.py review/stream-footprint-trials.jsonl --slack --exits
python3 -B benchmarks/stream_boundary.py review/stream-prelink-trials.jsonl --slack --exits
```

退出前资源按两份归档中每次试验的 `layout` 选批头 `sha256.processes` 或 `sha256.alternate_processes`，再按 `slack_path(row)["save"]` 筛选。逐次核对 `observer_us + master_to_notice_us + notice_to_reap_us + worker_reap_us == reap_us`，对同组逐条取中位。没有合并不同部署的中位数。
