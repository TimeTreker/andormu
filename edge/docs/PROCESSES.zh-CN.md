# Linux 多进程部署

启用 YAML 构建后，执行 `edge_dag deploy DAG.yaml DEPLOYMENT.yaml MOCK.yaml PROCESSES.yaml --windows 3`。拓扑声明节点，部署文件把节点映射到通道，进程文件把每个完整通道分给唯一工作进程。三个配置和 Mock 文件共用名称与修订号。下面的片段对应[命令行集成测试](../tests/dag_deploy.py)。

```yaml
apiVersion: andormu.edge/v1
kind: Processes
name: probe
revision: 1
spec:
  processes:
    alpha: [first]
    beta: [second]
```

从单线程启动器调用 [deploy](../include/andormu/edge/deployment.hpp)，每次提供全新的 RunId。先校验算子、映射和有限时域的全图，随后为每个进程编译切片。进程数为 1 至 16。每个子进程只初始化本地算子，关闭非本域的控制端点。Runtime Master 按 PID、身份、计划摘要和顺序核对消息。所有进程就绪后才发送共同激活时刻。激活前的初始化不能执行任务或向设备发送控制指令。

省略窗数时只运行一窗。进程级摘要包含 PID、会话和激活时刻。退出码 0 要求所有进程正常排空退出、任务全部完成、没有计时事件。3 表示任务或计时条件未满足，1 表示部署、监督或清理失败，2 表示参数错误。默认进展超时为 3 秒，必须覆盖启动、空闲和最长执行间隔。到期后停止授权并在清理宽限期后终止本次启动的未退出子进程。父进程消失时由 Linux 通知本次工作进程退出。

本阶段仅允许各进程之间无依赖的切片。单机全局并发配额不能拆分给多个进程。这里使用有界展开和本机参考激活协议，尚未覆盖多进程无限滚动或跨重启恢复。
