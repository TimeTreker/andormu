# Linux 部署验证

## 专用 NVIDIA PCIe 功能复位

[监督端接口](../include/andormu/edge/pci_reset.hpp) 只接受一块专用设备、一个物理功能和一个独占 IOMMU 组。部署方须预先确认该功能就是整个旧设备域，厂商和平台已验证其 FLR 可终止旧工作并使全部旧映射失效。禁止热插拔、并发管理、共享卡、对等访问、虚拟化分区和其它提交者。若存在独立的设备内状态或无法证明上述前提，维持隔离。设备恢复可用性还需另行验证。

1. 从受信清单获取 BDF、设备 ID、子系统厂商和设备 ID（十六进制）及本次启动的 IOMMU 组号（十进制）。分配时[绑定地址](GPU_IPC.zh-CN.md)。先执行只读检查，例如 `./build/edge_gpu_probe 0000:01:00.0 2b85 10de 2059 7`。程序不打开 VFIO，不触发复位。退出码 0 表示可以进入独占检查，1 表示不满足前提，2 表示参数错误。
2. 由受信平台管理者隔离其它进程、显示路径和驱动入口，预先完成独占移交。仍由 nvidia 驱动持有、同槽其它功能、启动显示器、虚拟功能或 [reset_method](https://www.kernel.org/doc/Documentation/ABI/testing/sysfs-bus-pci) 允许总线回退时拒绝。不能安全移交仍有 CUDA 上下文的卡时，保持封锁。库不会解绑驱动、改写 sysfs 或调用外部命令。请同时核对 [NVIDIA 的设备恢复要求](https://docs.nvidia.com/deploy/nvidia-smi/)。
3. 经批准后，独立监督进程在单线程中构造 NvidiaReset，针对已隔离的工作进程调用 attest。先完成通道身份、范围和挑战校验，再创建没有 DMA 映射的 [VFIO](https://docs.kernel.org/driver-api/vfio.html) Type1v2 容器，独占组和设备，复查身份与唯一方法 flr，调用 VFIO_DEVICE_RESET。打开和关闭 VFIO 设备本身也可能影响设备。禁止用此 API 做探测。
4. 复位后再次核对范围、D0 电源状态、真实 PCI 配置空间、FLR 能力、总线主控关闭、无待完成事务和未纠正错误。缺少配置空间读取权限、系统调用失败或证据冲突时不回传成功。每个实例仅尝试一次，失败也保留已取得的描述符。不得 fork。独占权保持至受控移交，销毁实例时释放。IPC 等待超时无法中断内核操作。
5. [跨启动仲裁](RECOVERY.zh-CN.md)可在 recover_after_power_loss 的验证函数中，先核验 ColdStart、所有非 GPU 入口和旧域清单，再要求同一作用域下的 `guard.reset_and_verify()==ResetStatus::Verified`。每次重新核验，禁止复用上一次的结果。成功后仍须重建设备、验证健康、安装并仲裁新代次。

[回归](../tests/pci_reset.cpp) 使用受控的 sysfs、配置空间和调用顺序，实际机器只做只读检查。上线前需要在隔离台架上验证具体型号与固件的复位语义、失联和超时行为。
