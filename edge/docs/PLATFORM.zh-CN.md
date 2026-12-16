# Linux 部署验证

## 专用 NVIDIA PCIe 功能复位

[监督端接口](../include/andormu/edge/pci_reset.hpp) 只接受一块专用设备、一个物理功能和一个独占 IOMMU 组。部署方须预先确认该功能就是整个旧设备域，厂商和平台已验证其 FLR 可终止旧工作并使全部旧映射失效。禁止热插拔、并发管理、共享卡、对等访问、虚拟化分区和其它提交者。若存在独立的设备内状态或无法证明上述前提，维持隔离。设备恢复可用性还需另行验证。

1. 从受信清单获取 BDF、设备 ID、子系统厂商和设备 ID（十六进制）及本次启动的 IOMMU 组号（十进制）。分配时[绑定地址](GPU_IPC.zh-CN.md)。先执行只读检查，例如 `./build/edge_gpu_probe 0000:01:00.0 2b85 10de 2059 7`。程序不打开 VFIO，不触发复位。退出码 0 表示可以进入独占检查，1 表示不满足前提，2 表示参数错误。
2. 由受信平台管理者隔离其它进程、显示路径和驱动入口，预先完成独占移交。仍由 nvidia 驱动持有、同槽其它功能、启动显示器、虚拟功能或 [reset_method](https://www.kernel.org/doc/Documentation/ABI/testing/sysfs-bus-pci) 允许总线回退时拒绝。不能安全移交仍有 CUDA 上下文的卡时，保持封锁。库不会解绑驱动、改写 sysfs 或调用外部命令。请同时核对 [NVIDIA 的设备恢复要求](https://docs.nvidia.com/deploy/nvidia-smi/)。
3. 经批准后，独立监督进程在单线程中构造 NvidiaReset，针对已隔离的工作进程调用 attest。先完成通道身份、范围和挑战校验，再创建没有 DMA 映射的 [VFIO](https://docs.kernel.org/driver-api/vfio.html) Type1v2 容器，独占组和设备，复查身份与唯一方法 flr，调用 VFIO_DEVICE_RESET。打开和关闭 VFIO 设备本身也可能影响设备。禁止用此 API 做探测。
4. 复位后再次核对范围、D0 电源状态、真实 PCI 配置空间、FLR 能力、总线主控关闭、无待完成事务和未纠正错误。缺少配置空间读取权限、系统调用失败或证据冲突时不回传成功。每个实例仅尝试一次，失败也保留已取得的描述符。不得 fork。独占权保持至受控移交，销毁实例时释放。IPC 等待超时无法中断内核操作。
5. [跨启动仲裁](RECOVERY.zh-CN.md)可在 recover_after_power_loss 的验证函数中，先核验 ColdStart、所有非 GPU 入口和旧域清单，再要求同一作用域下的 `guard.reset_and_verify()==ResetStatus::Verified`。每次重新核验，禁止复用上一次的结果。成功后仍须重建设备、验证健康、安装并仲裁新代次。

[回归](../tests/pci_reset.cpp) 使用受控的 sysfs、配置空间和调用顺序，实际机器只做只读检查。上线前需要在隔离台架上验证具体型号与固件的复位语义、失联和超时行为。

## ext4 与直连 PCIe NVMe

[存储验证](../include/andormu/edge/storage.hpp) 为部署前的独立检查。先在每个计划使用的物理卷上确认配置，再用同一挂载点下的全新目录验证 [EDG 写入路径](RECOVERY.zh-CN.md)。父目录须已持久化且由部署方独占，测试期间不允许重挂载、改动目录及设备配置。不要以活动账本作为试验目录。工具不会清理试验数据。

```sh
./build/edge_storage_probe inspect build
./build/edge_storage_probe run build/trial-01 128 16384
./build/edge_storage_probe run build/trial-02 4 8388608 100000
```

- inspect 只读。根据目录描述符、设备号及 sysfs 核对实际设备链，要求可写 ext4、内部日志、开启[写屏障](https://docs.kernel.org/admin-guide/ext4.html)、ordered 或 journal 模式、文件系统错误计数为零。只接受直连的在线 PCIe NVMe 命名空间或其分区。队列须报告直写，或回写且支持 [FUA](https://docs.kernel.org/block/writeback_cache_control.html)。卷标识由 WWID、分区号、起点与长度计算，供防止误用。依赖受信内核和设备报告，无法证明控制器断电保护或抵御伪造。其它拓扑及证据缺失时拒绝。
- run 独占创建子目录并同步父目录。参数为次数（1 至 65536）、正文长度（64 字节至 8 MiB）及可选单次保存预算（微秒，缺省或 0 只测量）。按次生成不同的 STR v1 正文，调用 DurableFile::save，再打开 image 逐字节核对，最后关闭写方并以只读模式重新核验。任一故障或超预算立即返回非零。三个最大值分别统计完整保存、文件同步与目录同步，各自向上取整，可来自不同样本。完整保存包含编码、校验、写入、替换和两次同步，不含生成试验数据和读回。示例中的 100000 仅为参数演示。
- 同一内核读回可能命中页缓存。实测最大值仅描述本轮样本，须按真实队列负载、填充率、温度、固件及镜像规模复测。配置通过、进程中断和跨启动读回都不能单独证明物理断电行为。

### GPU 日志的见证卷

按[受控准入](RUNTIME.zh-CN.md)部署时，GPU 账本从同一 Master 的许可继承设备卷标识。主机参考路径可显式传入 required_volume。监督者必须保存独立的试验目录和 StorageReceipt。该试验见证存储配置，不能代替每个 GPU 账本自己的启动和修订号下界。导入方和仲裁账本使用同一合格卷上的不同目录。

在 CPU 和 GPU 的最大镜像长度、并发队列、温度及设备固件条件下分别实测。GPU 受控路径在写入前复核文件系统和块设备状态。目录打开失败、缓存策略变化或卷标识不一致时不得继续提交。设备复位、存储掉电和时限资格须分别验证。

### 存储试验见证账本

[StorageLedger](../src/storage_witness.cpp) 在独立主机上为一次试验保留一个水位。清单固定目标机和见证机的两个 Linux 启动身份、两个卷标识、非零随机数、次数和每次字节数。启动身份相同或卷标识相同均拒绝。不同标识不能证明独立供电，仍须台架核对。水位 0 不代表已确认任何写入。每次仅接受下一代或当前代的同一回执。写入、文件同步、替换、目录同步及读回均成功后才可确认。

查询与重传都核对见证卷及已提交镜像。发现不一致即停止服务。目标机断电后应保留见证机运行，停止接收并在同一次见证机启动中只读提取水位。见证机重启、身份不匹配或低于已知下界时，本次试验无法提供合格证据。保留原始目录，查明原因后使用全新试验。

### 双机存储试验

构建时启用 `ANDORMU_EDGE_WITNESS`。两台机器都用 `edge_storage_probe inspect` 核对各自的存储卷。使用不同的 Linux 内核、独立供电和单独的试验凭据。按[证书与目录要求](../review/GPU_WITNESS.md)分别固定客户端、服务端证书及受信 CA。存储试验使用单独的服务进程、清单和监听端口，不能与 GPU 日志互换。下面所有命令都不会触发断电或复位。

1. 在见证机上准备全新的 0700 私有目录 DIR。用独立取得的目标机启动身份、目标卷、规模和见证卷初始化一次。把标准输出的单行清单保存在目录之外，安全地复制给目标机。初始化后首次启动用下界 0，见证进程重启时使用已独立记录的最新下界。见证机自身重启后不得延用原试验。
2. 目标机执行 witness-query 核对服务，未写入时应为 empty。用全新目录执行 witness-arm。目标机先核对启动身份、卷和空水位，随后每次读回后通过双向认证的 TLS 提交该代回执。任何回包丢失或不匹配均停止，不得用旧清单再次发起写入。同一次试验只授权一个写入者。
3. 取证时先排除写入方。在线查询可供核对，最终取证应停止服务并在见证机上执行 witness-floor，传入外部保留的最低确认代，至少为 1。它以共享锁读取最后已持久化的完整回执。把输出的 ack 行交给下节的 verify。若回包丢失，目标机的 checked 不能充当下界。

```sh
edge_storage_probe witness-init DIR TARGET_BOOT TARGET_VOLUME COUNT BYTES WITNESS_VOLUME
edge_storage_probe witness-serve DIR MANIFEST MIN_GENERATION IP PORT TIMEOUT_MS CA CERT KEY CLIENT_CERT
edge_storage_probe witness-query MANIFEST IP PORT TIMEOUT_MS CA CERT KEY SERVER_CERT
edge_storage_probe witness-arm NEW_DIR MANIFEST SAVE_BUDGET_US IP PORT TIMEOUT_MS CA CERT KEY SERVER_CERT
edge_storage_probe witness-floor DIR MANIFEST MIN_GENERATION
```

保存预算仅约束单次写入，0 表示只测量。max_readback_us 为读回与比较的最大用时，max_witness_us 为见证回调用时，max_cycle_us 为成功一代从生成正文到确认的最大用时。每个 TLS 请求单独限时，无法中断阻塞的文件系统调用。不同阶段的最大值可能来自不同代。

### 独立见证与跨启动核验

1. 隔离台架的外部见证者启动 `./build/edge_storage_probe arm build/trial-03 128 16384`，按行收发。每次完整保存、读回、预算和卷身份检查成功后，标准输出给出 `ack BOOT VOLUME NONCE GENERATION COUNT BYTES`。数字使用十进制。独立核对试验身份和从 1 开始的连续代号，先将整行持久化到独立故障域，再原样回送该行及换行符至标准输入。见证者须设等待期限。断开、拒绝或格式不符均停止写入。第一次确认前中断则无可信下界。
2. 由台架单独记录实际断电事件和试验条件。程序不会断电或重启设备。再次启动后，从独立见证者取得最后一条已持久化的完整记录，作为 `./build/edge_storage_probe verify build/trial-03 ack BOOT VOLUME NONCE GENERATION COUNT BYTES` 的参数。禁止从待检盘推导这些值。
3. verify 加共享锁，只读 image，保留 pending。要求当前 boot_id 不同、原 boot_id 匹配、存储配置和卷标识通过、记录校验正确且所有字节都能由外部记录重建。只接受已确认代或其后完整的一代，且不超过 COUNT。后者对应替换已完成但见证者尚未记录。禁止跨代跳跃、回退和从暂存文件补齐。核验成功只描述该次试验，生产账本仍须遵守各自的外部下界和授权流程。
