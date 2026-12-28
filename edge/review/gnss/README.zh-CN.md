# 自动驾驶应用的 GNSS 输入对照

在 [100 ms 部署](../../applications/autodrive/deployment-window-brief.yaml) 使用原始 [DAG](../../applications/autodrive/dag.yaml) 和 [Mock 数据](../../applications/autodrive/mock.yaml)。每一行均为基线 → 候选。基线是 `ce3653e` 的 [shared](../../applications/autodrive/processes-disk-shared-sensors.yaml) 或 [original](../../applications/autodrive/processes-disk-rewrite.yaml)。候选分别使用减少无效唤醒后的构建和分离 SDK 后的构建。代码与进程配置同时变化，结果只能用于判断组合表现。

- [capture](capture.yaml) 保留原窗边界。采集使用 CPU 16–19，驾驶和感知仍可使用 12–19。仅在预约和最晚启动条件相同时优先 GNSS。
- [advance-2ms](advance-2ms.yaml) 放开采集进程的 CPU 范围，把内部切窗提前 2 ms，启用与 IMU 同刻的 GNSS 定时等待。[advance-pose](advance-pose.yaml) 额外对定位启用窗内调度轮询。[advance-3ms](advance-3ms.yaml) 只将 2 ms 改为 3 ms。提前切窗会影响上一窗的排空余量。这些试验未改变传感器时间戳、预约、端口绑定、最大年龄和截止时间。

每个组合在 CPU 12–19 上使用 [stream_pressure](../../benchmarks/stream_pressure.py) 的 `--audit-bindings`，同档负载跑 ABBA、BAAB 两批。各侧每档共四次。20 窗每侧有 80 个 GNSS 样本、1600 个定位任务、768 个控制任务。24 窗对应 96、1920、928。不同窗数、批次和构建之间不能直接按计数排名。部分时段机器还在其他 CPU 上构建和测试，未做整机隔离。

GNSS 缺口按引用该源但缺失的远端口计。归因沿每个任务冻结时报告的首缺端口回溯，包括本地和上一窗的依赖。定位和控制的全部缺失还包括其他源的影响。回退项统计[输入检查](../../benchmarks/stream_orders.py)在该负载下变差的计数项数。零回退不代表严格计时通过。表中的链接指向复测摘要，含原始回执散列及分批统计，复核需保留原始运行目录。

## 复核方法

以下命令在 Edge 目录执行。old 和 new 分别指向两个版本的 edge_process_receipts 可执行文件。退出 3 时保留报告。原始回执和复核结果按不同组合分别存放。

```bash
p=applications/autodrive
a="$p/processes-disk-shared-sensors.yaml"
b="review/gnss/capture.yaml"
out=$(mktemp -d)
run_order() {
  python3 -B benchmarks/stream_pressure.py "$1" "$p/dag.yaml" \
    "$p/deployment-window-brief.yaml" "$p/deployment-window-brief.yaml" \
    "$p/mock.yaml" "$2" "$out/$5" --processes-b "$4" --binary-b "$3" \
    --windows 20 --cpus 12,13,14,15,16,17,18,19 --audit-bindings || test "$?" -eq 3
}
run_order "$old" "$a" "$new" "$b" ab &&
  run_order "$new" "$b" "$old" "$a" ba &&
  python3 -B benchmarks/stream_orders.py "$out/ab" "$out/ba" \
    --layouts "$a" "$b" --binaries "$old" "$new" \
    --check-loss gnss localization control > "$out/loss.json"
```

## 逐档结果

| 候选构建 | 布局 | 基线 | 窗数 | 竞争进程 | GNSS 缺口 | 定位归因 | 控制归因 | 定位缺失 | 控制缺失 | 定位完成 | 控制完成 | 全图缺失 | 回退项 |
|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 52b5336 | capture | shared | 20 | 0 | 220 → 60 | 212 → 56 | 157 → 40 | 252 → 75 | 217 → 83 | 1344 → 1523 | 542 → 683 | 537 → 199 | 0 |
| 52b5336 | capture | shared | 20 | 4 | 240 → 160 | 202 → 158 | 157 → 117 | 337 → 215 | 357 → 236 | 1225 → 1371 | 393 → 530 | 839 → 530 | 0 |
| 52b5336 | capture | shared | 20 | 8 | 220 → 160 | 193 → 150 | 118 → 131 | 271 → 236 | 411 → 387 | 1253 → 1322 | 341 → 372 | 889 → 766 | 1 |
| 52b5336 | capture | original | 20 | 0 | 20 → 120 | 20 → 116 | 10 → 92 | 51 → 131 | 74 → 118 | 1549 → 1469 | 692 → 648 | 155 → 295 | 8 |
| 52b5336 | capture | original | 20 | 4 | 160 → 20 | 150 → 14 | 91 → 7 | 219 → 64 | 197 → 109 | 1375 → 1535 | 560 → 659 | 503 → 197 | 0 |
| 52b5336 | capture | original | 20 | 8 | 120 → 160 | 108 → 145 | 85 → 117 | 202 → 255 | 365 → 384 | 1324 → 1301 | 392 → 368 | 726 → 812 | 8 |
| 52b5336 | advance-2ms | shared | 20 | 0 | 200 → 20 | 186 → 20 | 129 → 17 | 262 → 41 | 243 → 88 | 1323 → 1553 | 519 → 679 | 600 → 170 | 0 |
| 52b5336 | advance-2ms | shared | 20 | 4 | 60 → 140 | 56 → 121 | 33 → 73 | 130 → 146 | 108 → 391 | 1460 → 1348 | 653 → 369 | 288 → 701 | 8 |
| 52b5336 | advance-2ms | shared | 20 | 8 | 220 → 140 | 197 → 130 | 128 → 112 | 253 → 235 | 426 → 425 | 1297 → 1324 | 328 → 331 | 872 → 877 | 0 |
| 52b5336 | advance-2ms | original | 20 | 0 | 0 → 40 | 0 → 36 | 0 → 32 | 3 → 44 | 11 → 55 | 1597 → 1554 | 757 → 712 | 15 → 120 | 8 |
| 52b5336 | advance-2ms | original | 20 | 4 | 180 → 20 | 158 → 18 | 113 → 16 | 216 → 37 | 185 → 77 | 1376 → 1544 | 577 → 688 | 481 → 140 | 0 |
| 52b5336 | advance-2ms | original | 20 | 8 | 260 → 120 | 240 → 109 | 194 → 96 | 331 → 194 | 435 → 512 | 1214 → 1329 | 320 → 242 | 977 → 915 | 2 |
| 52b5336 | advance-pose | shared | 24 | 0 | 140 → 40 | 122 → 39 | 76 → 34 | 215 → 67 | 265 → 175 | 1688 → 1837 | 659 → 752 | 581 → 320 | 0 |
| 52b5336 | advance-pose | shared | 24 | 4 | 120 → 140 | 112 → 121 | 75 → 87 | 162 → 155 | 143 → 284 | 1756 → 1701 | 783 → 635 | 382 → 557 | 7 |
| 52b5336 | advance-pose | shared | 24 | 8 | 380 → 420 | 327 → 378 | 234 → 291 | 425 → 487 | 456 → 554 | 1409 → 1354 | 443 → 356 | 1124 → 1340 | 8 |
| 52b5336 | advance-pose | original | 24 | 0 | 100 → 80 | 90 → 74 | 71 → 59 | 140 → 110 | 162 → 194 | 1777 → 1791 | 761 → 730 | 359 → 395 | 2 |
| 52b5336 | advance-pose | original | 24 | 4 | 220 → 80 | 192 → 74 | 133 → 58 | 276 → 109 | 236 → 262 | 1628 → 1772 | 680 → 663 | 613 → 460 | 2 |
| 52b5336 | advance-pose | original | 24 | 8 | 240 → 260 | 226 → 233 | 180 → 193 | 301 → 305 | 455 → 562 | 1530 → 1506 | 459 → 362 | 942 → 1087 | 8 |
| d9e97c2 | [advance-2ms](advance-2ms-shared.json) | shared | 24 | 0 | 0 → 20 | 0 → 20 | 0 → 17 | 30 → 21 | 64 → 17 | 1890 → 1899 | 862 → 911 | 119 → 43 | 4 |
| d9e97c2 | [advance-2ms](advance-2ms-shared.json) | shared | 24 | 4 | 100 → 120 | 71 → 104 | 46 → 64 | 133 → 144 | 92 → 409 | 1780 → 1674 | 830 → 511 | 277 → 708 | 8 |
| d9e97c2 | [advance-2ms](advance-2ms-shared.json) | shared | 24 | 8 | 440 → 520 | 405 → 454 | 311 → 366 | 501 → 568 | 627 → 672 | 1340 → 1255 | 277 → 234 | 1417 → 1591 | 8 |
| d9e97c2 | [advance-2ms](advance-2ms-original.json) | original | 24 | 0 | 120 → 20 | 114 → 18 | 91 → 16 | 123 → 25 | 106 → 38 | 1796 → 1893 | 821 → 890 | 267 → 70 | 0 |
| d9e97c2 | [advance-2ms](advance-2ms-original.json) | original | 24 | 4 | 80 → 0 | 77 → 0 | 53 → 0 | 143 → 53 | 139 → 281 | 1766 → 1808 | 787 → 643 | 346 → 450 | 2 |
| d9e97c2 | [advance-2ms](advance-2ms-original.json) | original | 24 | 8 | 140 → 260 | 133 → 240 | 93 → 217 | 243 → 326 | 445 → 495 | 1601 → 1512 | 464 → 421 | 890 → 1034 | 8 |
| d9e97c2 | advance-3ms | shared | 24 | 0 | 140 → 40 | 129 → 40 | 104 → 33 | 177 → 69 | 133 → 165 | 1740 → 1850 | 792 → 761 | 360 → 323 | 2 |
| d9e97c2 | advance-3ms | shared | 24 | 4 | 40 → 600 | 36 → 508 | 31 → 320 | 118 → 694 | 181 → 740 | 1797 → 1130 | 744 → 122 | 369 → 1920 | 8 |
| d9e97c2 | advance-3ms | shared | 24 | 8 | 240 → 740 | 217 → 658 | 156 → 391 | 278 → 805 | 440 → 662 | 1585 → 1045 | 469 → 234 | 927 → 1877 | 8 |
| d9e97c2 | advance-3ms | original | 24 | 0 | 0 → 120 | 0 → 114 | 0 → 88 | 19 → 173 | 77 → 314 | 1900 → 1746 | 851 → 609 | 126 → 583 | 8 |
| d9e97c2 | advance-3ms | original | 24 | 4 | 120 → 560 | 111 → 472 | 76 → 270 | 185 → 704 | 160 → 764 | 1732 → 1132 | 766 → 104 | 405 → 1945 | 8 |
| d9e97c2 | advance-3ms | original | 24 | 8 | 340 → 720 | 318 → 610 | 247 → 352 | 432 → 800 | 544 → 745 | 1436 → 1029 | 379 → 148 | 1199 → 2019 | 8 |
| d9e97c2 | [capture](capture-shared.json) | shared | 20 | 0 | 100 → 180 | 86 → 164 | 54 → 113 | 176 → 230 | 180 → 236 | 1410 → 1358 | 580 → 522 | 412 → 567 | 8 |
| d9e97c2 | [capture](capture-shared.json) | shared | 20 | 4 | 120 → 140 | 109 → 127 | 65 → 77 | 208 → 194 | 184 → 179 | 1382 → 1395 | 577 → 583 | 472 → 449 | 4 |
| d9e97c2 | [capture](capture-shared.json) | shared | 20 | 8 | 180 → 200 | 164 → 191 | 153 → 157 | 241 → 276 | 334 → 341 | 1316 → 1304 | 417 → 420 | 720 → 752 | 7 |
| d9e97c2 | [capture](capture-original.json) | original | 20 | 0 | 80 → 60 | 76 → 60 | 59 → 51 | 95 → 75 | 107 → 72 | 1502 → 1525 | 659 → 695 | 250 → 165 | 0 |
| d9e97c2 | [capture](capture-original.json) | original | 20 | 4 | 180 → 180 | 168 → 171 | 106 → 121 | 231 → 239 | 197 → 248 | 1365 → 1349 | 569 → 514 | 494 → 574 | 6 |
| d9e97c2 | [capture](capture-original.json) | original | 20 | 8 | 420 → 240 | 369 → 209 | 262 → 163 | 460 → 353 | 431 → 395 | 1074 → 1207 | 324 → 361 | 1146 → 940 | 0 |
