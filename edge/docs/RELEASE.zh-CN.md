# Edge 验收与候选包发布

当前允许在本机验证 Linux CPU Mock 候选包。生产状态见[交付清单](DELIVERY.zh-CN.md)。包内没有 GPU 驱动、车辆控制程序或动态依赖。每轮交付保留源码版本、工具链及依赖版本、二进制和包的 SHA-256、原始测试结果、未通过项和上一份可信包的摘要。摘要从受信构建记录取得，单独的 SHA-256 不能证明发布者身份。

## 1. 两份独立构建

在干净的 Edge 源码上使用相同的 Linux x86-64 工具链、CMake 与 CTest 3.21 以上版本、C++17、Python 3.8 以上版本、yaml-cpp 0.8 及 OpenSSL 3 开发文件。以下命令从 `edge/` 运行。两个构建目录均应为新目录。使用非系统依赖时先设置受信的库和 CMake 查找路径。禁用构建机 RPATH。目标环境必须能找到对应的动态库。

```sh
for build in build-rc-a build-rc-b
do
  cmake -S . -B "$build" -DCMAKE_BUILD_TYPE=Release -DCMAKE_SKIP_RPATH=ON \
    -DANDORMU_EDGE_YAML=ON -DANDORMU_EDGE_CUDA=OFF -DANDORMU_EDGE_WITNESS=ON
done
cmake --build build-rc-a --parallel
cmake --build build-rc-b --parallel --target edge_dag
python3 tools/release.py candidate build-rc-a build-rc-b build-rc-a/edge-mock.tar > build-rc-a/digest.json
```

[打包程序](../tools/release.py)检查两个构建配置和二进制，按固定顺序、权限与时间戳组装两份归档，逐字节比较。首个构建必须包含指定功能回归。检查 CTest 清单和实际 JUnit 结果一致，无跳过、失败或遗漏。重新核对测试后的二进制，临时展开并运行 DAG 检查，最后独占写入包。完整主机验收还需另跑 ASan、UBSan、实际可用的 CUDA 测试以及[压力和故障用例](QUALIFICATION.zh-CN.md)。

## 2. 本地试装和回退

先用可信构建记录中的归档摘要核验包。可在已存在的受信私有目录运行 `probe-mock`。它在该文件系统中临时展开，使用调用者的动态库路径执行包内程序，检查服务协议 v1 和 DAG 配置，核对内容后清理。预检不会运行图、切换版本或创建服务状态。动态加载失败、协议不匹配、配置失败或文件改变都会阻止试装。此检查不覆盖真实服务时限。打包和激活均重复执行上述检查。

先停止原来的测试会话。确认运行环境和独立构建记录后，在受信的本地目录试装。`SHA` 为构建记录中的归档摘要，`PREVIOUS` 和 `PREVIOUS_SHA` 为上一份已验证的包和原始摘要。启动检查失败时保留当前版本。切换成功后只影响下一次从 current 启动的进程。

```sh
archive=build-rc-a/edge-mock.tar
python3 tools/release.py verify "$archive" "$SHA"
python3 tools/release.py probe-mock "$archive" "$SHA" build-rc-a
python3 tools/release.py activate-mock "$archive" "$SHA" build-rc-a/lab
cat build-rc-a/lab/current/RUN.md
python3 tools/release.py production-check "$archive" "$SHA"
```

运行[包内检查](CANDIDATE.md)，保留计时失败的原始结果。需要回退时停止本轮测试，重新验证上一份可信包并切换，之后核对配置、进程和新会话。没有上一份可信包时保持停止。受信目录中的旧版本会保留，按本地留存计划处理。

```sh
python3 tools/release.py activate-mock "$PREVIOUS" "$PREVIOUS_SHA" build-rc-a/lab
```

### 连续进程故障

仅对已经验证的本机 CPU Mock 包运行[连续故障试验](../benchmarks/service_restarts.py)。需要 Linux pidfd、Python 的 `signal.pidfd_send_signal`，以及 Python 或系统 libc 提供的 `pidfd_open`。使用独立私有目录和与试装相同的加载器环境。从 Edge 目录运行以下命令，输出目录必须尚不存在。

```sh
python3 -B benchmarks/service_restarts.py build-rc-a/lab/current build-rc-a/losses >build-rc-a/losses.jsonl
```

探针启动自己的服务，核对实时父子关系、进程组和可执行文件，通过 pidfd 终止本次测试中的一个 Master 或工作进程。在下一组重复一次。覆盖四种顺序，每次允许两次重启，另用一次重启预算验证封锁。逐项核对日志清单、会话、旧组回收和最后一组的三域终态。任一重新激活后的计时失败使整批返回 3。此试验使用原包的 30 窗无状态 Mock 配置，不能证明原时钟连续、状态恢复或业务一致。

每批保留监督脚本与二进制 SHA-256。每次故障的 `signal_to_observation_us` 和 `signal_to_record_us` 从信号发出前计至监督程序观察到退出及创建回收记录。后者还包括旧组清空、日志同步和摘要。再分别记录回收到故障、故障到新意图、新意图到运行记录的间隔。每条日志时间在写盘前读取，下一间隔含本条写盘。预算耗尽时无新意图和激活。成功建立最后一组时还保留 `running_to_activation_us`，该值有符号，监督程序被抢占时运行记录可能晚于激活。分段之和必须等于第二次发信号至新激活的实测间隔。

[离线复核](../benchmarks/service_recovery.py)可读以上五行 JSONL 或归档的候选报告。使用可信构建给出的 SHA-256 和对应归档，无须运行包内程序。

```sh
python3 -B benchmarks/service_recovery.py build-rc-a/losses.jsonl "$archive" "$SHA"
```

复核验证归档及其二进制、监督程序的摘要，核对五组故障顺序、14 个独立会话、重启预算、时间分段和计时结论。退出码 0 表示四次重启的最终运行均满足计时且第五组正确封锁，3 表示记录一致但计时未通过，2 表示输入或记录不一致。报告中的日志摘要用于区分各组，原始日志和进程身份仍由现场探针验证。离线一致性检查无法证明记录来源或替代目标机验收。

## 3. 生产判定

`production-check` 对受支持的 Mock 归档固定返回 3。损坏归档或未知格式返回 1。当前没有生产签发路径。不得将本机试装、Mock 数据、有限时域资源上界、手工填写的通过标志或单次恢复时间用于生产放行。

| 必要证据 | 放行检查 |
|---|---|
| 真实负载与时间合同 | 目标系统、操作系统、真实数据和算子版本、资源配置、预算与故障处理策略经确认。保留完整时间事件、错槽、超限、丢弃和最坏尾延迟 |
| 持续服务 | 在约定时长和压力下跨进程滚动，核对输入精确性、在线回收、峰值和稳定态内存、无遗留进程及会话 |
| 故障与恢复 | 重复注入工作进程、Master、监督者、存储和通信故障。验证检查点一致、旧代不可再发布、中断符合预算和无法对账时封锁 |
| 硬件 | 在专用测试平台独立验证 GPU 隔离、复位凭据、物理断电恢复、存储与独立见证，见[硬件验收](../review/GPU_COLD_RECOVERY.md) |
| 发布和回退 | 版本、工具链、产物、配置和全部验收证据绑定同一可信身份，完成独立审核、签发、受控试装与回退演练 |

任何缺项均保持生产封锁。本流程不执行设备复位或断电。
