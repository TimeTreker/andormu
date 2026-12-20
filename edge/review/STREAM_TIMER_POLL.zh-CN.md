# 车辆状态独立定时与派发器回执轮询

[前一批锁采样](STREAM_SINGLE_RELEASE.zh-CN.md)中，满载定时等待时入队的 23 次车辆状态长回执中，22 次在交接后 100 微秒内入队。本次只改变 [timer 布局](../applications/autodrive/processes-receipt-timer.yaml)中的 `receipt_poll_us`，在 [poll 布局](../applications/autodrive/processes-receipt-timer-poll.yaml)设为 100。不启用单项预约提前唤醒。轮询从交接算起，遇到下一次派发、监督时限或首个回执均会结束。轮询时间不会增加执行预算。

Release `3cd8d8c`，100 ms 车端 CPU Mock，普通调度，CPU 12–19。pa、pb 两批低采样每次 40 窗。audita、auditb 两批锁采样每次 20 窗。每批按 0、4、8 个竞争进程依次跑 ABBA，后缀 a 表示 A 为 timer，后缀 b 表示 B 为 timer。各批串行，系统背景负载未固定，期间有离线检查。窗口数不同，分别比较同批两侧。[摘要与长排队明细](stream-timer-poll.json)格式同前一批。**严格计时 0/48**。每一档均保留退出码 3。

## 每档负载

正反序合计，低采样每行 1,600 个车辆状态绑定，锁采样每行 800 个。迟交按最早消费时限去重。末两列只计车辆状态排队至少 50 微秒且分别在派发器定时等待、轮询时入队的实例。

| 采样 | 竞争进程 | 布局 | 未发布 | 迟交 | 车辆错槽 | IMU 错槽 | GNSS 错槽 | 控制缺输入 | 定时等待 | 轮询 |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 低 | 0 | timer | 13 | 0 | 13 | 122 | 9 | 207 | 113 | 0 |
| 低 | 0 | poll | 9 | 0 | 8 | 17 | 1 | 80 | 18 | 2 |
| 低 | 4 | timer | 32 | 1 | 31 | 117 | 3 | 288 | 205 | 0 |
| 低 | 4 | poll | 82 | 2 | 81 | 147 | 4 | 552 | 165 | 0 |
| 低 | 8 | timer | 29 | 5 | 21 | 51 | 7 | 445 | 5 | 0 |
| 低 | 8 | poll | 30 | 20 | 27 | 27 | 2 | 211 | 40 | 0 |
| 锁 | 0 | timer | 13 | 0 | 13 | 57 | 5 | 181 | 69 | 0 |
| 锁 | 0 | poll | 13 | 0 | 12 | 46 | 7 | 190 | 48 | 1 |
| 锁 | 4 | timer | 15 | 0 | 15 | 38 | 2 | 80 | 65 | 0 |
| 锁 | 4 | poll | 28 | 0 | 27 | 36 | 5 | 245 | 58 | 0 |
| 锁 | 8 | timer | 8 | 5 | 5 | 20 | 0 | 163 | 2 | 0 |
| 锁 | 8 | poll | 15 | 11 | 15 | 22 | 3 | 153 | 15 | 0 |

## 满载尾延迟

每格为 timer → poll 的 P99，单位微秒。只取已发布实例，回执和发布从生产者记录完成算起。

| 批次 | 回执 | 发布 | 预约到发布 |
|---|---:|---:|---:|
| pa | 42 → 1622 | 53 → 1624 | 445 → 1798 |
| pb | 46 → 870 | 51 → 871 | 489 → 1055 |
| audita | 44 → 1515 | 52 → 1515 | 362 → 1676 |
| auditb | 24 → 2639 | 28 → 2640 | 339 → 2894 |

满载低采样控制缺输入在两批分别由 180 降至 86、265 降至 125。半载第一批由 103 增至 474，第二批由 185 降至 78。满载车辆状态迟交增加，四批回执和发布 P99 全部上升，维持默认关闭。

满载锁采样的 poll 侧有 17 次车辆状态长排队。2 次在观察回调期间入队，15 次在定时等待时入队，后者全部发生在原交接后 104–129 微秒，均已越过轮询上限。其中 13 次独立通知用时 0–2 微秒，2 次合并唤醒。[按任务复核](stream-timer-poll-slow.jsonl)显示，交接至领取为 104–128 微秒，领取至尝试投递 0–4 微秒，投递至入队 0–1 微秒。13 次使用邮箱定时器，2 次为普通通知。这里的 100 微秒是轮询上限，可能提前结束。未测量线程实际运行的 CPU 和被抢占的时长，不能据此推断调度因果。先核对派发器和工作线程是否争用同一 CPU，保留原预算。

## 复核

在 Edge 目录运行。反序批交换进程文件。锁采样改用 `--windows 20 --audit-locks` 并另设输出目录。有任意一次未达到原时限时采集退出 3。

```sh
p=applications/autodrive
python3 -B benchmarks/stream_pressure.py build/edge_process_receipts \
  "$p/dag.yaml" "$p/deployment.yaml" "$p/deployment.yaml" "$p/mock.yaml" \
  "$p/processes-receipt-timer.yaml" build/pa \
  --processes-b "$p/processes-receipt-timer-poll.yaml" --windows 40 \
  --cpus 12,13,14,15,16,17,18,19 --audit-receipts
python3 -B benchmarks/stream_publication.py build/pa vehicle_status imu gnss --queue-threshold-us 50
```
