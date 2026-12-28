# Linux Mock 服务故障恢复

通用有状态应用使用 [Linux CPU 服务 SDK](STREAM_SERVICE.zh-CN.md)，支持从已确认的持久化边界继续。下文仅适用于无状态测试宿主。

从 `edge/` 运行。状态目录必须是一个新路径，父目录由本机受信用户管理。

```sh
app=applications/autodrive
python3 tools/service.py build/edge_dag "$app/dag.yaml" "$app/deployment.yaml" "$app/mock.yaml" "$app/processes.yaml" --windows 10 --state build/service-run-01 --restarts 1 --timeout 30
```

监督程序按指定窗数启动一次[多进程部署](PROCESSES.zh-CN.md)，等待结束。每次尝试都从第 0 拍建立新的 Mock 实例、会话、控制通道和内存池。适用于无外部副作用的测试图。不能用于车辆执行器，也不继承业务状态。

新启动在创建状态目录前调用同包 `edge_dag --service-probe`，要求 5 秒内正常退出并精确返回 `andormu-edge-service-v1`。此命令只检查可执行文件加载和接口版本，不运行图。若缺少共享库，先核对部署环境。对账时先锁定并验证历史、身份与输入，再预检，耗时计入恢复时间。预检失败不推进日志。

有限部署使用 `--service-events`，发生计时事件时在汇总及服务终态中保留 `timing_sample`，包含任务、约束、上限和观察值。样本按域和任务的遍历顺序选择，不代表全局最早失败。普通 deploy 输出保持原格式。

1. 独占创建运行目录，记录二进制、配置摘要和启动意图。只在本进程设置 Linux 子进程回收属性。Master 和工作进程分别绑定父进程退出信号。
2. 监督程序为 Master 建立独立进程组。Master 退出或超过整轮超时后先保留其可等待身份，终止该组剩余进程，回收本轮 Master 和孤儿工作进程。回收无法确认时禁止重启。
3. 记录终态、时间、标准输出和错误日志的摘要。每个状态文件独立同步，目录按清单分批同步。核对历史摘要、输入文件与会话记录。仅进程异常终止、链路丢失或进展超时可在配置次数内重启。配置错误、异常日志、重试耗尽、状态目录已存在均封锁。未裁决的旧目录不能自动恢复。
4. 共同激活时间、会话、进程唯一性、任务总数、停止确认和计时结果均需一致。返回 0 表示本轮通过，3 表示计时或完成情况未通过，1 表示服务失败。计时失败不重试。最终记录中的 recovery_us 从首次发现中断算到最后一轮成功建立的共同激活时刻，不包含首次故障检测延迟。

监督程序优先用 Linux pidfd 等待本次启动的直接子进程退出。就绪信号只用于唤醒，仍以 `waitid` 配合 `WNOWAIT` 确认，清理组成员前保留 Master 的可等待身份。无法打开 pidfd 时最多每 5 毫秒复查一次。两条路径使用同一单调时钟截止时间。清理孤儿工作进程时如尚无可回收成员，从 100 微秒开始加倍退避，最长 5 毫秒，回收限时仍为 5 秒。有限服务重启与滚动热备使用不同的恢复协议。

## 有限激活与恢复清单

[低延迟布局](../applications/autodrive/processes-low-latency.yaml)为有限部署选择 3 ms 就绪提前量。未设置时仍为 50 ms。全部 Ready 后才确定激活时间，授权已晚仍拒绝。滚动运行、磁盘接管和时限判定不受影响。若 Python 缺少 pidfd_open，先尝试 libc 同名接口，失败仍用 waitid 轮询。

监督程序逐条写入并同步 reaped、lost 的文件内容。未预备时，两条记录与下一 intent 或终态共同提交，running 独立提交。预备时还可合入 running。先同步目录确保本批记录和日志的名称落盘，再同步临时清单、原子替换 head、再次同步目录。两次目录同步都成功才更新内存中的已提交清单。单独存在的状态文件不能授予执行权，清单外的残留文件阻止崩溃后采用旧目录。保留原始回收、启动前输入校验和独立会话。恢复清单检查失败时停止。

[同一 10 窗 Mock 三批试验](../review/fresh-activation.jsonl)使用 CPU 12–19 和窗首短轮询。旧配置 0/6 达到 100 ms，提前量改到 3 ms 后 5/8，再加清单归并和 pidfd 后 8/12。背景负载未固定，部分试验与其他核上的构建重叠，不能推断独立收益。三批都未整批达标。

## 预备重启

Linux 上在 `tools/service.py` 添加 `--prepare-retry`，需要本机受信目录支持 O_TMPFILE、通过 /proc/self/fd 链接匿名文件及 Unix SOCK_SEQPACKET。默认不启用，恢复旧目录时需保持相同设置。只用于无状态 CPU Mock。可在 Edge 目录复现实测，使用新的状态目录。

```sh
p=applications/autodrive
sed 's/recovery: standard/recovery: fast/' "$p/acceptance.yaml" > build/fast.yaml
taskset -c 12-19 python3 -B benchmarks/recovery_acceptance.py build/edge_dag \
  "$p/dag.yaml" "$p/deployment-window-brief.yaml" "$p/mock.yaml" "$p/processes-low-latency.yaml" \
  build/fast.yaml --prepare-retry --rounds 10 --directory build/fast-retry
```

1. 有重试额度时额外保留至多一个未授权的 Master，使用独立会话、进程组和匿名日志。它提前完成 YAML 校验、计划分区和共享池准备。在创建第一个工作进程和初始化算子前，向监督程序报告准备完成并等待。代价是多占用一个进程及下一轮的计划和池内存。准备受当前尝试的超时约束。
2. 只有检测到可重试的损失、核实旧组已退出、核对文件和会话后，才把匿名日志链接到本次尝试。已知预备进程的身份，因此可将 intent 和 running 连同 reaped、lost 一起提交清单。逐条同步状态文件，按上述顺序同步目录和清单，完成发布后再次检查日志和输入摘要，再发送单字节授权。EOF、错误长度、未知消息或校验失败不能创建工作进程。正常完成则撤销未用预备进程，不消耗重试额度。
3. 测量仍从发送故障信号到新一代共同激活。试验核实信号发出前另一个 Master 存活且没有子进程，重启时核对预备 PID，并要求全部新域完成有效终态报告。不会向日志中的历史 PID 发送信号。

[三批记录](../review/prepared-retry.jsonl)依次为分开提交意图与运行状态的 11/12（最慢 101,562 µs），合并清单后 20/20（中位 52,873、最慢 75,000 µs），加上准备过程截止时间检查后 20/20（中位 62,311.5、最慢 96,470 µs）。末批分别有 10 次 Master 和 10 次单个工作进程失效，严格计时仅 7/20。部分测试与其他核上的编译或回归并行，背景负载不固定。100 ms 只在这两批单故障试验中达标，未证明更大窗口数、连续故障或实车的时限。

## 恢复清单的两次目录同步

同一预备重启清单包含 reaped、lost、intent 和 running。原来四个文件各同步一次目录，替换 head 后再同步一次。现在这批文件共享第一次目录同步，保留替换后的第二次目录同步。文件内容各自同步。清单前后的目录同步故障注入都确认没有发送授权，预备进程已回收，应用输出为空。

按上面的 10 窗、CPU 12–19、每批各 10 次 Master 和工作进程故障条件[重新测量](../review/restart-barriers.jsonl)。背景负载未固定。并行回归指在本机同时运行其他测试，未模拟规定的车载负载。

| 目录同步方式及条件 | 100 ms 内激活 | 中位值 µs | 最慢 µs | 恢复后严格计时 |
|---|---|---|---|---|
| 逐条，独立 | 19/20 | 52,190 | 100,987 | 5/20 |
| 按清单，并行回归 | 20/20 | 50,511.5 | 77,887 | 8/20 |
| 按清单，独立 | 20/20 | 50,823.5 | 63,745 | 9/20 |

单次故障快速激活达到本次样本门限。仍需验证连续故障、长时间负载和恢复后的严格计时。尚未验证物理掉电。

### 重启偏差复核

`python3 -B benchmarks/restart_profiles.py FILE.jsonl` 接受拼接的完整 `fast` 批次。只允许部署和进程配置摘要以及轮数不同，按两份配置的摘要分组。复核角色顺序、会话去重、准备模式、启动与漏槽覆盖、100 ms 激活评分和严格计时评分。服务日志与清单完整性由原始试验核查，离线摘要不能代替原始清单。输出 `per_run` 先取每个会话内全部启动样本的分位数，再对会话分位数报告中位、P95 和最大值。检查 `totals` 和样本数，未启动的任务不参与延迟计算。无完整终态或批次评分的记录会被拒绝。

### 固定竞争负载验收

`benchmarks/recovery_acceptance.py --competitors N` 在调用者允许使用的逻辑 CPU 中按编号选择前 N 个，每个放置一个有 300 秒上限的计算进程。显式 0 记录空竞争集，省略则保留原清单格式。快速重启由验收工具在两个角色的整批独立试验期间维持负载，每次前后核查 CPU 范围和竞争进程。原时轴接管只由探针驱动程序创建负载。工具核对记录中的 CPU 清单、探针与四个输入文件的摘要、检查点所在设备号、原始评分和退出状态。竞争进程提前结束、CPU 范围变化或输入不一致时，整批不得计为通过。

以下使用同一份 [Processes](../applications/autodrive/processes-disk-chassis-block.yaml)。在 Edge 目录、支持预备重启的主机上执行。每个命令都需要独立的新目录。快速重启仅计有限 Mock 服务的新会话激活，进程配置中的滚动和热备选项只用于原时轴接管。

```sh
p=applications/autodrive
d=$(mktemp -d build/recovery-load-XXXXXXXX)
taskset -c 12-19 python3 -B benchmarks/recovery_acceptance.py build/edge_dag \
  "$p"/{dag,deployment-window-brief,mock,processes-disk-chassis-block,acceptance-fast}.yaml \
  --prepare-retry --rounds 6 --competitors 4 --directory "$d/fast"
taskset -c 12-19 python3 -B benchmarks/recovery_acceptance.py build/edge_dag \
  "$p"/{dag,deployment-window-brief,mock,processes-disk-chassis-block,acceptance-seamless}.yaml \
  --rounds 64 --competitors 4 --directory "$d/hot"
```

[验收记录](ACCEPTANCE.zh-CN.md#固定负载恢复验收里程碑)分开报告快速重启、重启后严格计时、首窗提交和原时轴接管。增加到 8 个竞争进程时只复测快速重启。

## 监督程序崩溃

初次运行不带 --resume。监督程序异常退出后，可在相同命令末尾加 --resume 显式对账。只适用于单次有限展开的无副作用 Mock。每次重启都会重新计算整段图。保留初始的参数与输入路径，不能扩大重试额度。

1. 监督程序独占锁定私有运行目录，Master 与工作进程继承同一打开文件描述。仍有旧成员持锁时拒绝恢复。不向记录中的历史 PID 发送信号。
2. 核对 Linux 启动标识、输入角色和摘要、时限、全部已提交记录和日志、文件清单与状态顺序。只允许最后状态为 running，有唯一启动身份且标准输出仍为空的中断。出现临时文件、未裁决的部分输出、终态、无额度或历史不一致时封锁。
3. 以 lease_released 记录旧成员已释放锁，退出码未知。保留旧日志，计入已使用的重试额度。新一轮必须使用不同的会话。依赖受信启动器、无外部副作用的算子及私有文件系统，不防整目录回滚或有写权限者伪造证据。

[故障回归](../tests/service.py)只终止测试自己的后代，覆盖工作进程、Master、监督程序、并发接管和不完整历史。生产前还需业务状态检查点恢复、长期在线运行和目标环境掉电验证。

有状态 C++ 部署可通过[对账接口](OPERATORS.zh-CN.md#接入服务管理器的对账)读取最近完整窗口，核对业务记录后申请接管。对账模式随检查点保存。这里的 Python 监督程序仍只重启无状态 Mock。
