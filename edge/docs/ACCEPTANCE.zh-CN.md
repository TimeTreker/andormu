# Edge 主机分级验收

在 Edge 目录启用 Linux YAML 构建。使用与应用同名、同修订的独立 [Acceptance 文件](../applications/autodrive/acceptance.yaml)。两个字段都必填。未知字段、重复键、多文档、未知等级及名称或修订不符在启动前拒绝。该文件只用于试验评分，不改变计划、运行时超时策略、检查点准入条件或生产发布门限。

```yaml
apiVersion: andormu.edge/v1
kind: Acceptance
name: autodrive
revision: 1
spec:
  timing: standard
  recovery: standard
```

## 多进程连续计时

```sh
p=applications/autodrive
build/edge_dag stream "$p/dag.yaml" "$p/deployment.yaml" "$p/mock.yaml" "$p/processes.yaml" \
  --windows 20 --acceptance "$p/acceptance.yaml" --audit
```

省略 `--acceptance` 保留原严格模式、输出格式和退出码。指定文件时必须给定正窗数，`--audit` 可省略。汇总中的 `timing_pass` 始终是严格结果，`acceptance.passed` 是选定档位的结果。退出 0 表示所选档位通过，3 表示有报告但未通过，1 或 2 表示运行或参数错误。中断导致窗口不完整时不能通过所选档位。

| timing | 本次运行的条件 |
|---|---|
| strict | 每个实例都完成且没有任何计时事件，包括预算警告 |
| functional | 所有实例都完成，允许按策略发布的预算警告 |
| standard | 完成率至少 99.9%，允许未完成数为总数整除 1,000 |
| high | 完成率至少 99.99%，允许未完成数为总数整除 10,000 |

完成要求 Runtime Master 确认有效终态。仅预算允许 `warn`，有警告但及时发布的实例仍计入完成。按计划实例计分，超时丢弃与缺输入均计入未完成，一次任务跨越多个时限只扣一次。另按事件在 `actions` 中保留每种动作的次数。回调失败、取消、没有计时依据且非缺输入的拒绝会计入 `blocking_failures`。这类失败、降级和停止在所有档位都阻止通过。失联、身份或回执校验失败仍走运行错误路径。

例如 1,592 个任务的 standard 档允许一次计时丢弃，high 档不允许丢弃。不得按显示百分比四舍五入，也不得跨次合并后判定通过。这些阈值是主机 Mock 试验目标。硬实时保证仍需目标平台、持续时间、负载和最坏时延证据。
