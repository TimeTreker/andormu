# 注册和运行算子

[接口](../include/andormu/edge/operators.hpp) · [可编译示例和故障测试](../tests/operators.cpp) · [Mock 适配器](../src/mock_registry.cpp)

宿主程序链接 `andormu_edge_dag`，用 `load_dag` 读取拓扑与部署，用 `OperatorRegistry::add` 登记算子名称、端口类型、输出类型和工厂。YAML 的 `operator` 只用于查找。运行时不从配置加载动态库或执行命令。

```cpp
using namespace andormu::edge;
class Counter final : public StatefulOperator {
    std::int64_t value = 0;
public:
    std::any process(const CpuCall&) override { return ++value; }
};

Result<RollingReport> count(const Dag& dag) {
    OperatorRegistry registry;
    if (auto d = registry.add("counter",{{},"Count.v1"},[](const PeriodicTask&) {
        return std::make_unique<Counter>();
    })) return *d;
    return run_registered(dag,registry,{0,3});
}
```

这里的拓扑仅含使用 `counter` 且输出 `Count.v1` 的源节点。多个节点可共用同一个工厂，各自拥有一个跨窗实例。示例中 0 表示沿用部署窗口，3 表示执行三窗。端口和类型比对使用声明的模式名称，C++ 载荷类型由受信工厂保证。需要手动准备每次调用的内存时实现 `Operator::bind`，该函数可能与前一次调用并发。

1. 拒绝重复注册。核对所有节点的实现和端口并编译、验证首窗，之后才调用工厂。
2. 按模板节点顺序逐个创建和启动。工厂返回空或抛出时，已建实例逆序停止并析构。启动失败的实例也会先收到一次 `stop`。该函数必须能处理部分初始化并遵守 noexcept。
3. 执行期回调按节点所在的通道串行运行，其他通道可以并行。空值或异常记为失败，状态由实例持有。运行作用域内的绑定不能外泄。
4. 正常停止和错误路径都等待调度、规划及工作线程退出，随后逆序停止并释放实例。排空依赖用户回调最终返回。

`edge_dag run` 使用同一个注册入口，允许的实现来自内置 Mock 解释器，字段模板来自独立测试配置。

## 有状态多进程恢复

[完整计数器与恢复测试](../tests/stream_cut.cpp) · [接口](../include/andormu/edge/deployment.hpp) · [存储边界](../src/stream_cut.cpp)

通过 C++ 的 `deploy_stream` 显式启用。应用提供已创建的私有目录，每个部署一处。每个算子都必须同时实现 `Checkpointable`。启动、恢复、绑定、保存和停止都不能产生外部副作用。使用新的 Master 和会话，Epoch 严格增加一。示例中的身份字符串应由应用绑定部署内容、实际实现、状态格式和载荷编解码器版本。默认 CLI 和 Python Mock 服务没有开启这项能力。

`Checkpointable::can_checkpoint_bound()` 默认返回 false。只有同一工作进程内全部算子明确允许，才可以在本窗回调闭包和输出仍驻留时执行 `checkpoint()`。此时回调已执行完毕，主组已核对全局排空并发出请求。发送快照后再释放本窗调度对象，收到下一条命令前释放完毕。只有在这些对象的存活及析构不影响快照、恢复或外部资源时才可选择 true。此能力与 `can_prebind()` 独立。接口增加虚函数，算子和宿主需一起重编译。

```cpp
StreamHooks hooks;
hooks.checkpoint = StreamCheckpoint{directory, deployment_identity, resume};
auto result = deploy_stream(dag, registry, layout, new_run_id, windows, codec, hooks);
```

- 首次使用 resume=false。恢复使用 resume=true，只接受同一次 Linux 启动、旧进程全部释放锁、下一窗边界尚未过去的完整镜像。恢复时在新池里重新建立仍然可读的代次，不继承旧控制通道或指针。先启动并恢复每个算子，全部确认后才允许申请执行。算子拒绝恢复时保留已保存的边界。
- 激活前同步持久化在途标记，覆盖上一份可恢复镜像。随后发生失联、超时、缺输入、任务失败或保存不完整时，拒绝从更早的状态重放。存储同步失败时停止本次运行，重新打开时核对实际落盘的镜像。没有外部事务系统，无法裁决不确定副作用。
- 完成整窗、核对回执、确认所有读者排空后，收集各进程的节点状态、跨窗有效期、载荷、采样和实际发布时间。每进程状态包最多 16 KiB，含名称及封装。整个镜像最多 8 MiB。文件和目录同步完成后才通知 retired。观察者收到原始绝对窗号，返回的窗口计数只含本轮。
- 状态保存和存储同步占用实际窗间余量，不能推迟下个边界。只恢复业务状态、载荷和时间原点，调度等待估计从新进程初值开始。此功能依赖受信本地目录，无法防止整目录回滚。没有跨 Linux 启动或掉电恢复承诺。

### 接入服务管理器的对账

需要业务核对的部署在第一次启动时就提供 `StreamCheckpoint::reconcile`。是否要求对账会写入每次完整的检查点。恢复必须沿用同一模式，旧格式仍按无回调方式读取。不得通过替换身份或使用空校验器放行。

1. 服务管理器可用 `inspect_stream_checkpoint(directory)` 只读查看上一轮 RunId、部署身份、时间原点、下一窗逻辑起点与是否要求对账。存在占用、在途记录、旧启动记录或校验和失败时没有结果。只读结果允许包含已过期的边界，不能据此直接执行。
2. 分配不同的会话与 Master 标识，Epoch 增一。将预期边界与业务流水核对逻辑传给新 Master。Master 获得独占锁后重新读取记录、验证配置、状态包和共享载荷，再把当前的 `StreamRecoveryPoint` 交给回调。回调要比对部署、上一轮全部身份、时间原点及下一窗起点，确认业务流水正好覆盖已完成的窗口。读取后若发生了新提交，必须以锁内实际读到的边界重新决定。
3. 冷启动在创建工作进程之前对账。热备在工作进程预备完成、恢复业务状态之前对账。回调返回 false、抛出异常或返回时错过边界，均拒绝恢复，已提交镜像仍保留。工作进程恢复结束、准备写入新的在途记录前再次检查时间。回调必须自行限制外部查询时长，不产生副作用，不启动遗留线程。框架不会强制中止阻塞的回调。
4. [测试中的计数器](../tests/stream_cut.cpp)使用本地追加记录核对拍号。它只展示受信服务接入方式。真实事务需要业务系统提供权威流水和围栏，且必须验证落盘顺序。在途标记没有完整提交点，校验回调无权覆盖该状态。默认 Python Mock 服务仍只恢复无外部副作用的部署。

### 热备与预备接管

持续运行时，主组规划线程在下一窗切片准备后，预写并同步下一版本在途标记，另在独立匿名文件中预留并同步 16 KiB 正文空间。排空后才写入实际检查点。等长覆盖使用 fdatasync，其余写入使用 fsync。原子替换和目录同步保持不变。匿名文件不受支持时回到同步路径。每个 Master 至多多占两个匿名文件描述符。

`StreamCheckpoint::defer_marker_reclaim` 默认关闭。启用后，在支持匿名文件的预留路径上，主组用一个额外的 `O_PATH` 描述符引用当前在途标记。替换后，旧标记在下次规划或关闭时释放，恢复仍只读目录里的 `image`。文件和目录同步均保留。该选项改变回收发生的时机，实际收益取决于文件系统和负载。接口布局变更后请一起重编译宿主和调用方。`test_stream_takeover` 启用此选项并使用允许带绑定快照的 Mock 算子。

`StreamCheckpoint::defer_checkpoint_reclaim` 独立控制旧检查点的回收，默认关闭。只有即将发布的在途标记已预写、内容匹配且本进程持有写租约时，才会在替换前额外持有一个旧检查点的 `O_PATH` 引用。备组也必须先取得租约、核验、对账并恢复。下次规划预留或关闭时释放，旧文件不提供恢复依据。两项同时开启时至多保留两个额外引用，须计入文件描述符和磁盘空间预算。接口变更需要重编译。接管探针同时启用这两项。

带 `offer` 或 `coverage` 的连续主组从第二窗起，取走已校验的计划、切换共享池索引后，在同一把锁内将当前版本在途标记交给规划线程发布。主线程可同时复制本窗检查点边界、接收注册与 Ready。即使全部就绪，仍须等到该版本原子替换并同步目录后，才可发预告、准备后续版本和授权。标记写入失败时终止并回收，禁止继续执行。前一窗观察回调、正常停止判断、准备命令发送和后继计划校验仍在开始标记写入之前。首次启动和接管恢复保持原顺序。
主组收到全部 Ready 后，可在等待标记同步期间，使用本窗私有边界和不可变身份在内存中编码预告。此时备组还看不到该数据。等待失败则丢弃，禁止发出预告或授权。

小检查点可以使用 CPU cut v2，正文填充至 16 KiB，校验覆盖填充区，读取时要求填充全零。较大检查点、非预留路径和旧提交点保持 v1。升级主备双方后再开启滚动预备，旧版进程无法接续 v2。

[接口](../include/andormu/edge/deployment.hpp) · [两进程示例](../tests/stream_takeover.cpp) · [所有权决策](../adr/0005-stream-standby.md)

1. 单线程服务管理器在启动主 Master 前创建私有 `ipc::Channel::pair()`。主 Master 提供 `StreamHooks::offer`，每窗在激活前发送一次本窗 RunId 对应的下窗预告。回调应保持非阻塞。包内只有身份、配置摘要、时间和名义历史，受 16 KiB 上限约束。超限时拒绝该次运行。
2. 备用 Master 在独立进程中校验发送者 PID 和 UID，使用相同的受信 DAG、部署、身份和编解码器，设置 `checkpoint.resume=true` 与 `hooks.standby=StreamStandby{previous,packet,await_release}`，调用 `deploy_stream`。初始 RunId 由服务管理器分配，必须更换会话和 Master 身份并把 Epoch 加一。每个算子须显式实现 `can_prebind()` 返回 true，保证 start 无副作用，bind 只准备本拍资源，不提前读取可变业务状态。

同一开关在标准错误输出 `reap_us`，三列依次为保存完成到旧主请求退出、请求退出到观察到旧主退出、此后至整个旧组回收的时间。三者之和对应 `cut` 的最后一列。连续跟随时预告链路的断开也可能晚于旧主退出，第二列包含等待该通知的耗时。
3. 备用组先完成编译、建池、线程启动、回调绑定与 Ready，不读取旧组的共享内存。所有域就绪后才调用一次 `await_release`。服务管理器须在进展超时时间内确认旧组结束，或返回 false 取消。本次准备只对应一个排空边界。主组继续运行时旧预告失效，不能用于更新的边界。
4. 备组在独占锁下重新读取实际检查点，逐字节复核名义历史和保留期，核验持久化代次、状态与对账条件。仅从实际镜像恢复载荷。撤销 Master 对新池的写映射，向对应子进程发送受身份校验的状态包，等待所有恢复确认。持久化新在途标记后仍须处于原边界之前才能授权。新标记落盘之后的任何失败按在途处理，不自动重放。

冷热恢复都在全组 Ready 后写入新的在途标记。Master 导入历史后按每个 Activate 的发送时间戳检查原边界，过期返回 `ActivationElapsed`，停止后续授权。检查只覆盖授权时刻，不能保证接收和实际执行都准时。部分域可能已获授权，该窗口不得自动重放。

### 连续跟随

`follow_stream` 在独立的备用 Master 中运行。提供 `StreamFollower`，将预告通道的接收端、主进程 PID、首次 RunId 和确认失联回调交给它。每次接收都校验 PID、UID。只接受同一会话、同一 Master、同一 Epoch 下严格连续的版本。业务恢复窗数从接管后起算。示例见 [--follow 模式](../tests/stream_takeover.cpp)。

在备组 Ready 后，后继预告会取消尚未获得租约的准备。回收旧备组后使用全新的会话、Master 身份和池重新预备，常驻的备用 Master 进程保持不变。每次只保留一组待接管的工作进程。切换预备目标时存在空档，需测量额外进程和调度成本。取消时允许直接终止无业务副作用的备用子进程。

超时、重复或跳过版本、校验错误、恢复失败都终止跟随。链路丢失后调用 `confirm_loss`，回调须在超时内确认旧主异常退出并回收旧组，正常停止或无法确认时返回 false。此后仍执行独占租约和完整检查点验证。不同部署需要各自的预告通道，旧主不能把发送端留给不相关进程。

### 双组交替

要在换组期间保持至少一组就绪，使用 [StreamCoverage](../include/andormu/edge/deployment.hpp) 和两份独立的 `follow_stream`，参见[探针](../tests/stream_takeover.cpp)。这是同次 Linux 启动下的 CPU 流选项。服务管理器创建两对私有 IPC 通道，分别启动一个主 Master 和两个备用 Master，关闭无关端点。预算需同时覆盖三组进程、线程、池、描述符和预写 I/O。

1. 主 Master 在 `hooks.coverage` 借用两个不同 PID 和对应端点，覆盖对象在整个调用期间有效。开启检查点，不同时设置 `offer` 或 `standby`。两组均设置 `StreamFollower::alternating=true`，第一组使用首次 RunId，第二组仅把首次版本加一。进展超时需大于两窗加 50 毫秒，且覆盖实际准备和退出耗时。
2. 主组在激活前按窗交替预告。每个备组只跟随相隔两个版本的预告。所有工作进程就绪后，备组原样回送本次预告。排空后主组立即校验来源、内容和链路，不等待迟到的确认。确认缺失、错误、重复或已观测到断开时，保留在途标记并终止。只有确认后才向上一组发送带原 RunId 的撤销，再收集和保存新检查点。
3. 备组收到精确撤销才放弃，释放工作组后等待下一次预告。可用 `ready` 和 `retired` 记录就绪交叠，两者都应非阻塞。撤销后的备用 Master 仍在等待下一个预告，关闭其通道会结束跟随。链路丢失时仍由服务管理器的 `confirm_loss` 核验异常退出和回收，再由新主复核租约、真实提交点、状态和剩余时间。

此协议消除正常换组时先拆后建的空档。只有已提交的排空点才可恢复。首次就绪前、在途执行、就绪后并发故障及超时仍可能无法接续。成功接管后由服务管理器为新主重建后续保护。

### 测量接管余量

在 Linux 的 edge 目录用启用测试和 YAML 的构建执行。以下为独立实测，不计入通用 CTest 通过数。每次使用新的私有临时目录。探针进程预先装载同一份 YAML，创建初始 Master，在首窗检查点落盘并核对实例后让该 Master 退出。探针收回其工作进程，检查镜像，作为新 Master 尝试接续一窗。两次使用不同会话与 Master 身份，Epoch 加一。没有模拟外部服务管理器的启动或事务查询时间。

```sh
cmake --build build --target test_stream_takeover
t=tests/takeover
build/test_stream_takeover "$t/dag.yaml" "$t/deployment.yaml" "$t/mock.yaml" "$t/processes.yaml"
build/test_stream_takeover "$t/dag.yaml" "$t/deployment.yaml" "$t/mock.yaml" "$t/processes.yaml" --expire

app=applications/autodrive
for profile in spaced advance advance spaced; do
    build/test_stream_takeover "$app/dag.yaml" "$app/deployment-timer.yaml" \
        "$app/mock.yaml" "$app/processes-$profile.yaml"
    echo "exit=$?"
done
```

每个探针算子使用 YAML Mock 生成载荷，另存下一拍编号。绑定可提前完成，计数只在执行时递增。成功须逐一匹配两窗展开的实例、核对实际跨域发布、原始激活时间和后继检查点。探针的对账回调仅复核镜像身份与时刻。此处没有业务写入。上例后半段可重复 10 组用于对照。

[逐次记录](../review/stream-takeover.txt)每行前五列为构建、模式、组号、配置和返回码。其后为以下结果。时间单位为微秒，余量等于下一窗原定边界减去当前单调时刻，负值表示已经过期。

| 结果 | 后续各列 | 返回码 |
|---|---|---|
| resumed | 只读检查后余量、第二窗首次实际启动距边界的时间 | 0 |
| expired_rejected | 只读检查后余量。特意等到过期，复核旧镜像仍在且没有进入对账 | 0 |
| no_cut | 首窗没有可接管的提交点 | 3 |
| rejected | 只读检查后余量、进入对账次数、恢复调用返回时余量 | 3 |

返回 1 或 2 表示执行或参数错误。返回 3 的轮次须保留，不得按成功接管计算。两次余量的差包含准备与拒绝清理耗时，不能用它估计一次成功接管的完整耗时。

上述命令末尾加 `--hot` 可测预备接管。出现 `hot` 后的第一列是备组全部就绪时距目标边界的微秒数，0 表示未进入等待。接下来三列分别为独占租约与镜像核验、全组状态恢复确认、在途标记提交耗时，负一表示没有完成该阶段。其余字段与冷接管一致，第一项余量改为旧组回收后测量。热备直接在独占锁下核验已知目标，不另做只读探测。

应用可给 `StreamHooks::takeover_trace` 提供一个在调用期间有效的 `TakeoverTrace`。返回后读取最后一次尝试的单调时钟微秒时间戳，未完成项为 0。核验时间包含业务对账和载荷写入。状态确认时间包含向各域发送状态和等待确认。在途标记提交时间不包含预备阶段的匿名文件同步。

设置 `EDGE_TAKEOVER_TRACE=1`，探针在有提交点时额外输出 `cut` 和六列微秒值。依次是旧主开始收集状态时的边界余量、收集与编码耗时、保存镜像总耗时、其中的文件同步、其中的目录同步、保存成功至旧进程组回收耗时。最后一项包含探针核对旧窗实例的时间。两项同步耗时已计入保存总耗时。应用可在 `StreamHooks::commit_trace` 提供 `CommitTrace`，在本窗 `retired` 中读取。每窗重新计时，未提交时 `durable` 为 0。

可用[接管验收脚本](../benchmarks/stream_takeover.py)重复测试，`--directory` 指向待测文件系统上已有的目录。以下 1,000 微秒只用于演示，约束接管窗第一个实际启动距原定边界的延迟。节点时限仍由 DAG 定义。

```sh
python3 -B tests/stream_takeover_check.py
app=applications/autodrive
python3 benchmarks/stream_takeover.py build/test_stream_takeover \
  "$app/dag.yaml" "$app/deployment-timer.yaml" "$app/mock.yaml" \
  "$app/processes-spaced.yaml" --directory build --mode follow \
  --rounds 10 --max-first-start-us 1000
```

输出 JSON Lines，首行为输入摘要、设备号和参数，其后每轮一行，末行汇总。只有所有轮次接管成功、首启动达标、前后输入摘要和设备号一致才返回 0。任一轮没有提交点、未完成接续或超限则返回 3。参数、探针执行、记录校验错误或缺少末行都不能作为完整试验。设备号仅用来检查试验对象，不能证明掉电持久性。

同一份 DAG、部署与 Mock 可用 `--binary-b <第二份探针>` 在同一文件系统对照。`--rounds` 是总次数，必须是 4 的倍数。每组依次运行 A、B、B、A。若再传 `--alternate-processes <第二份进程布局>`，每组两个布局各跑 4 次，总次数必须是 8 的倍数，偶数组先运行第二个布局。`group` 从 1 开始，`side` 和 `layout` 分别用 a、b 标识二进制和布局。首末核验覆盖两份探针和所有配置。任一侧失败都令整批返回 3，不能只选通过的布局。

加 `--follow` 让原主运行三窗后退出，要求备组依次完成三次预备，接管后执行第四窗。设置 `EDGE_TAKEOVER_TMPDIR` 指向已存在的受信目录可更换试验存储，默认在 /tmp 下创建一次性私有子目录。

使用 `--paired` 或 `--paired-even` 分别在第三或第四窗提交后退出。脚本选择 `--mode paired` 或 `--mode paired-even`。标准错误中的 `coverage_us` 三列是主组版本、该版本 Ready 到收集前的微秒数、前一备组撤销时刻减去该版本 Ready 时刻。首次无前组时重叠列为 0。脚本核对完整的版本序列、非负交叠、最后版本的边界余量和三段回收耗时，保留拒绝及未形成目标检查点的轮次。

选择 `--mode paired-mixed` 时，相同程序和布局连续执行第三窗、第四窗退出各一次。下一对颠倒先后顺序。每轮独立创建检查点目录，记录实际的 `cut_mode`，按该方向核对交叠、交接和目标窗。总次数须为 2 的倍数，比较两版时为 8 的倍数，同时比较两个布局时为 16 的倍数。`stream_boundary.py` 按对照侧和实际退出方向分别汇总。

如果主组已排空但无法提交，`CommitTrace::failure` 标明计时或任务未完成、备组确认、预写、状态收集或保存。探针在主组退出后输出 `cut_failure`，依次记录主组版本、失败阶段、激活回调返回前距原边界的微秒数、未完成任务数、计时事件数、错槽数和最早错槽的计划启动相对窗起点的微秒数。授权余量可为负，尚未包括历史导入和逐域发送。第七项为 −1 时表示无错槽，JSON 中写为 null。未到达排空点的失败可能没有这条记录。任一失败都保留在总次数中。

新探针在 `cut_failure` 的原七列之后追加缺输入任务数和八个事件计数，按 [timing_names](../include/andormu/edge/graph.hpp) 顺序依次为错槽、超预算、超截止时间、输入截止、可见性、年龄、时间偏差、端到端超时。JSON 分别写入 `missing_inputs` 和 `by_limit`。缺输入与错槽属于不同的任务终态，合计不能超过未完成任务数。单个任务可能触发多个事件。超预算即使只采取告警策略也会阻止检查点提交。历史记录缺少整段分类时不会补零。解析器拒绝不完整的附加列和计数矛盾。变更 `CommitTrace` 后应一起重编译使用它的 C++ 调用方。

需要定位节点时，将进程内 `std::optional<RuntimeReport>` 的地址交给 `StreamHooks::rejected_timing`。启动时清空，只在检查点窗完整排空后因计时或任务不完整而拒绝提交时转移当窗报告，无需同时设置 `commit_trace`。报告不授予执行或恢复权，需与宿主一起重新编译。探针在主组清理后输出 `cut_timing` 的版本和逻辑窗起点，随后每项 `cut_event` 记录任务实例、约束、预约开始、实际开始、终态回执、阈值与首次观测。单位为微秒。开始或回执缺失记为 −1。阈值和观测对年龄与偏差表示时长，其他使用逻辑时刻。JSON 的 `failed_begin_us` 与 `timing_details` 配套出现。统计启动至回执耗时要使用 `finished_us`，计时事件可能在回执到达前发出。

第二窗及以后若有 `cut_failure`，必须同时有紧邻前一窗的 `prior_cut_us`。依次为版本、收集前余量、收集耗时、保存耗时、其中的文件及目录同步耗时、保存后余量。前窗终点和失败窗起点共用一个时刻。保存后余量减去失败窗的授权余量得到 `durable_to_guard_us`，包含前窗观察回调、换窗、在途标记持久化、工作组准备和预告等开销，不能单独算作在途标记写盘耗时。

`handoff_us` 覆盖连续主组从第二窗起的每次正常交接和最后一次排空失败的交接。第一列是目标版本，第二列为前窗持久化后的余量。以此次持久化为零点，随后四列依次为写在途标记的开始、完成、主组看到全部 Ready、激活回调结束的时间。末列为激活回调结束时的余量。均用微秒。JSON 中 `handoffs[].intent_us` 为标记写入耗时，`intent_after_ready_us` 为主组看到全部 Ready 后仍需等待标记落盘的时间。最外层的 `intent_us` 只表示接管后新主的标记耗时。

`primary_cut_us` 为每次交接补充前一窗版本、收集前余量、收集耗时、保存耗时、文件同步、目录同步和从持久化完成到观察回调即将返回的耗时。时间单位为微秒。探针最多保留三次交接，回收旧主后输出。JSON `handoffs[]` 内的 `prior_observer_us` 含探针逐项核对任务与输入的时间。`observer_to_intent_us` 从该观察点算到下一标记开始，包含换窗、发送准备命令和线程调度。该段不能单独归因于调度。旧记录可整组缺省，若有记录，必须逐次齐全，且最后的失败前序与 `prior_cut_us` 一致。

`intent_work_us` 依次记录目标窗版本、主组开始发送准备命令、发完所有准备命令、异步标记入队三个相对前窗持久化完成的时刻，以及本次标记发布中的文件和目录同步耗时。单位均为微秒。预写时已同步文件的路径，发布时文件同步耗时为零。JSON `handoffs[]` 按顺序拆成 `observer_to_prepare_us`、`prepare_us`、`sent_to_queue_us`、`queue_to_intent_us`，四者之和等于 `observer_to_intent_us`。排队时间包括线程调度和取锁。`intent_file_sync_us` 和 `intent_directory_sync_us` 已计入 `intent_us`。新字段只随整组记录提供，必须与前窗检查点、标记发布和 Ready 相符。新增字段后须重新编译所有使用 `CommitTrace` 的 C++ 调用方。

`python3 -B benchmarks/stream_boundary.py capture.jsonl` 可按批次与对照侧汇总当前格式的原始接管记录，也支持多批顺序拼接。它从收集前余量逐项扣除实测耗时，报告首次余量不足的阶段。`no_cut_N` 为第 N 窗未提交，`incomplete_verify` 等仅说明没有该阶段完成记录，`start_late` 为已恢复但超出首次启动偏差上限。任何一轮未通过均返回 3。该工具复核顺序、耗时等式和汇总，程序与配置摘要仍需对照原始文件核验。

`failed_primary` 只统计没有提交目标检查点的尝试。首窗按放行时刻区分 `initial_early` 和 `initial_late`。后续窗若放行时仍有正余量则记 `grant_early`。否则按原激活时刻观察上一窗收集、保存、标记开始前、标记与 Ready 均未完成、仅标记未完成、仅 Ready 未完成、两者已完成但尚未放行。余量为零计入耗尽。`unobserved` 表示没有足够的阶段数据。该分类描述观察时刻，不能单凭它认定故障根因。
