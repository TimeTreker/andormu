# 分步预写与双热备接管

CPU Mock 主图 **15/480 按时接管**。218 次成功提交目标检查点，203 次在提交后拒绝接管，262 次因主组计时失败未到达目标。相邻对照未证明分步预写能提高按时接管率，保留默认连续预写。[交付清单](../docs/DELIVERY.zh-CN.md#剩余工作)的服务恢复与生产验收仍开放。

## 试验约束

- 主图使用同一 Release 程序（运行时代码 `6e62a11`，探针 `e617aef`，相邻复算 `8412c7f`）、[100 毫秒 DAG](../applications/autodrive/dag.yaml)、[启动部署](../applications/autodrive/deployment-startup.yaml)和 [Mock 算子](../applications/autodrive/mock.yaml)。配置只改变同一规划线程在窗内的预写时刻。每窗预留 4,096 字节，工作区 `build` 位于 ext4。未复位设备、断电或接入车辆。
- 主组在第 3、4、5、6 窗之一成功提交后退出，注入点在下一次执行意图之前。若主组先超时，试验仍计入分母。保持原单调时钟，先回收旧组，再取得独占锁、核验目录与镜像、恢复状态并持久化执行意图。首次实际启动偏差上限为 1,000 微秒。没有延长期限或省略文件、目录同步。
- [原始记录](stream-reserve-trials.jsonl)含 10 批。每批按程序及输入文件 SHA-256、文件系统设备号、尝试顺序、目标版本、逐窗同步时段、启动时限及总数复核。归档头部另加批名和布局名。部分批次与脚本测试、复算或 Git 操作重叠，系统负载没有固定，勿将不同批次的差异归因于配置。
- `stage` 使用[连续预写布局](../applications/autodrive/processes-page-stage.yaml)，两步从 62.5 毫秒开始连续执行。`early` 从 32.5 毫秒开始连续执行。`split` 使用[分步预写布局](../applications/autodrive/processes-page-split.yaml)，第一步在 32.5 毫秒，第二步在 64.5 毫秒。`later` 只把第二步改到 80.5 毫秒。偏移以本窗激活为原点，提前排空可以打断等待。

## 结果

表中 A、B 各占一半尝试。目标提交与按时接管都按 A / B 排列。前四批沿用 `paired-depth`，把同一可执行文件也传给 `--binary-b`，每连续 16 次才换布局。后三批用 `paired-layout`，每对使用相同目标窗并交替布局顺序。

| 批次 | A | B | 各自尝试 | 目标提交 A / B | 按时接管 A / B |
|---|---|---|---:|---:|---:|
| forward | stage | split | 32 | 10 / 0 | 0 / 0 |
| reverse | split | stage | 32 | 14 / 28 | 1 / 8 |
| matched | early | split | 32 | 26 / 26 | 0 / 0 |
| matched-reverse | split | early | 32 | 29 / 24 | 0 / 0 |
| paired-early | early | split | 32 | 3 / 3 | 0 / 0 |
| paired-stage | stage | split | 32 | 10 / 0 | 0 / 0 |
| paired-later | split | later | 48 | 18 / 27 | 3 / 3 |

相邻对照逐对核验了提交和按时启动。两种结果各自按同一分母计数。

- paired-early 有 3 对共同提交，29 对都未提交。两边各有 27 次在首窗保存的文件同步时越界。
- paired-stage 有 10 对仅 stage 提交，22 对都未提交。split 在第 2 窗首次失败 28 次，其中 26 次已在首窗文件同步时越界。
- paired-later 有 14 对共同提交、4 对仅 split、13 对仅 later、17 对都未提交。**同样的 3 对**两边都按时接管，另 45 对都未按时接管。两边已完成的镜像预写同步至少 10 毫秒的次数分别为 7/109、39/147。按完成的预写计算，两边均未观察到排空请求后还在预写。失败且未收集的窗口缺少该时段，不能排除更长的等待。

## 时间用在哪里

单位为微秒。主图每个目标窗 120 次尝试，第 3 至 6 窗按时接管分别为 5、1、5、4 次。262 次未提交的首次失败分布为 38、190、12、4、17、1 次。第 2 窗首次失败的 190 次中，154 次已在前一窗保存的文件同步时越界，14 次在目录同步时越界。首窗失败没有前一窗保存。

在形成目标检查点的 218 次中，开始收集时余量中位数 3,514.5，保存耗时中位数 1,370，主进程退出 1,353.5，随后工作进程回收 251。每行只使用观测到该阶段结束的样本，余量为到下一次原定激活的有符号时间。未运行的阶段不作为零耗时样本。

| 时刻 | 正余量 / 有观测 |
|---|---:|
| 开始收集 | 218 / 218 |
| 完成保存 | 211 / 218 |
| 观察到主进程退出 | 193 / 218 |
| 回收旧组 | 176 / 218 |
| 备组目录同步完成 | 59 / 175 |
| 状态恢复完成 | 22 / 45 |
| 接管意图持久化 | 15 / 22 |

105 次首次在备组目录同步时越界。仅看这 105 次，旧组回收后余量中位数 356，锁和身份检查后剩 287，目录同步耗时中位数 552，结束时余量中位数为 −271。15 次成功时，旧组回收后余量中位数 1,548，接管意图落盘后余量为 62–528，首次启动偏差为 37–54。后续应分别核对首窗文件同步长尾，以及保存和旧主退出后剩给备组的时间。不能把删除同步屏障或提前放行作为提速方案。

## 复算与复测

在 Edge 目录运行。完整归档的复算退出码为 3，表示存在计时失败。每个批次各输出一行，`layout_pairs` 分目标窗列出相邻对照。预写总时长包含主动等待，`reserve_offset_us` 是从第一步开始到第二步开始的时间，`reservation_us` 是第二步自身时长。

```sh
python3 -B benchmarks/stream_boundary.py review/stream-reserve-trials.jsonl \
  --timing --slack --exits --sync-threshold-us 10000
```

复测相邻布局时可按下列方式生成临时配置。测其他批次时按表替换 A、B 和总次数。每次运行在私有目录中使用新的检查点。

```sh
a=applications/autodrive
d=$(mktemp -d build/reserve-XXXXXXXX)
split="$a/processes-page-split.yaml"
sed -e '/checkpoint_reserve_us:/d' -e '/# Experiment only/d' "$split" > "$d/early.yaml"
sed -e 's/checkpoint_reserve_us: 64500/checkpoint_reserve_us: 80500/' \
  -e '/# Experiment only/d' "$split" > "$d/later.yaml"
python3 -B benchmarks/stream_takeover.py build/test_stream_takeover \
  "$a/dag.yaml" "$a/deployment-startup.yaml" "$a/mock.yaml" "$split" \
  --alternate-processes "$d/later.yaml" --directory build --mode paired-layout \
  --rounds 96 --max-first-start-us 1000
```

小图使用 [tests/takeover](../tests/takeover) 的四份 YAML，在 `processes.yaml` 的 `spec:` 下一行起依次插入 `  checkpoint_stage_us: 32500`、`  checkpoint_reserve_us: 64500`。使用 `paired-depth`、4 次尝试、20,000 微秒首次启动偏差上限。Release、ASan + UBSan 和 CUDA 构建各 4/4 按时接管，最大偏差分别为 287、534、300 微秒。三者运行的都是 CPU Mock。第一次小图预检也通过 12 次，但 Release 探针仍为旧输出，归档使用重新编译并完整复测的 12 条。小图结果不计入主图。
