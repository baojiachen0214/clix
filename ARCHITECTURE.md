# CLIX 架构边界

CLIX 的产品结构分为三层。后层建立在前层之上，但不是使用前层的前置条件。

## Layer 1：Tool Registry + Instant Pipeline

这是核心产品面。注册表把现有 CLI 描述为具名工具：声明输入、默认值、输出、分类、说明、程序和 argv 模板。解析器把单行表达式编译为结构化 stage，执行器逐段绑定参数、启动进程并把命名输出传给下一段。

核心不变量：

1. 程序和 argv 分别交给 `std::process::Command`，CLIX 不通过 shell 拼接命令。
2. 模板占位符只能引用已声明输入或默认值。
3. `type` 与 `comment` 是发现和阅读元数据，不是权限或恢复能力。
4. 一次性 stage 不得隐式创建常驻进程，也不得把值提升为项目状态。
5. CLI 的业务数据格式由工具 adapter 负责；核心只负责边界、传递、限额和稳定错误分类。

Vault Recipe 是 Layer 1 的受控执行入口。Recipe 只执行预注册的绝对程序路径。普通动态参数必须声明，并作为完整 `%name%` argv 槽位绑定；不做子串插值。secret 只允许 stdin/fd3 注入，env 是显式 weaker opt-in，argv 永久禁止，opaque 模式不向调用方暴露执行输出。

## Layer 2：Persistent Workflow

`.clix` 文件把已经验证过的即时组合保存为可复现的图。它负责显式根节点、订阅边、并行 fan-out、闭环识别、队列背压和声明式策略，而不是另造一套工具定义。

工作流边界：

1. `start` route 是唯一主动根；其余 route 只订阅上游输出。
2. resident alias 在整张图中解析为同一实例；lazy alias 通过创建屏障保证先创建后使用。
3. 每条边有有界队列，循环域有独立 in-flight 上限；饱和时 fail-closed 暂停，不静默丢 token。
4. 普通 durable payload 先写入内容寻址文件，再按 enqueue-before-ack 更新 journal；读取时复核哈希。
5. volatile 值和 secret 明文禁止越过持久化边界；秘密只记录 Vault handle。

## Layer 3：Resident / Daemon / Recovery

这一层只面向需要长期状态、闭环或中断恢复的高级场景。resident runtime 使用版本化、1 MiB 上限的 length-framed JSON；实例按编号和工作目录隔离，并提供 TTL、stop、busy、degraded 事件和 GC。

恢复语义保守地采用 at-least-once：

1. 默认 `recovery = manual`。
2. 自动恢复必须同时满足工作流 `recovery = auto_safe` 和函数 `--idempotent --resumable`。
3. `type` 只用于分类，绝不授权重放。
4. 未提供可信 checkpoint adapter 的 resident 在 daemon 重启后视为内部状态丢失，必须人工确认。
5. CLIX 不承诺 exactly-once；需要外部副作用去重时，由工具使用 CLIX 提供的 idempotency key。

## 独立状态域

注册表、普通持久变量、带 TTL 的 session 值、Vault、Recipe 策略、resident 状态和 workflow journal 使用不同文件与生命周期。它们不能因为语法相似而互相替代。所有项目运行态都位于项目目录并被 Git 忽略；只有用户主动选择的定义或 `.clix` 工作流应进入版本管理。
