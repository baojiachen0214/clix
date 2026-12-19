# CLIX

CLIX 是面向人和 AI agent 的本地 CLI 工具组合层。它把已有命令注册成带名字、输入、输出、类型和说明的工具，再用一行可读的管道把它们连接起来。CLIX 的核心价值不是替代任务调度器或可视化编排器，而是让零散的本地 CLI 变得可发现、可组合、可安全调用。

项目当前只在仓库内运行，不会把 `clix` 安装到系统全局：

```text
cargo build
cargo run -- help
```

## 第一层：工具注册与即时管道

先把一个 CLI 注册成工具：

```text
cargo run -- define summarize \
  --inputs text \
  --outputs summary \
  --type text \
  --comment "把文本压缩为摘要" \
  -- /absolute/path/to/summarizer --input %text%
```

`clix list` 按注册信息呈现工具，供人查找，也为后续 agent 工具发现提供稳定入口。`type` 只负责分类，`comment` 只负责说明，不会暗中授予执行或恢复权限。

进入 CLIX REPL（运行 `cargo run`）后，可直接书写：

```text
[text="一段文字"] → summarize → [summary]
```

终端单行形式以 `→` 为正式箭头；CLIX REPL 和 `.clix` 文件也接受便于键盘输入的 `->`。这是因为普通 shell 会把未引用的 `>` 当作重定向符。方括号是否需要 shell 转义取决于具体 shell；REPL 不受这个限制。

即时管道适合探索、临时组合和 agent 发起的一次调用。普通函数每次启动一个子进程，参数通过结构化 argv 传递，不经过 shell。输出可继续送入下一个注册工具：

```text
[text="一段文字"] → summarize → translate → [translated]
```

`[name#]` 把输出固定到项目 session store；`clix [name#]` 读取，`clix temp drop NAME` 删除，`clix temp gc` 清理过期值。普通变量、固定值和秘密分别存储，生命周期互不混用。

## 安全调用：Vault 与 Recipe

Vault 使用 Argon2id + XChaCha20-Poly1305。`secret init/set/rotate/delete/list/lock` 的秘密输入仅来自隐藏 TTY，CLI 不提供 `get/show/export`。

Recipe 把“允许调用哪个程序、哪些固定参数、哪些普通参数以及如何注入秘密”固化为可审计策略。动态参数使用完整 argv 槽位 `%name%`：

```text
cargo run -- recipe create search \
  --program /absolute/path/to/search-cli \
  --cwd /absolute/path/to/project \
  --secret api_key \
  --injection fd \
  --argv --query \
  --argv %query% \
  --allow-param query

cargo run -- recipe run search query="rust cli composition"
```

`%query%` 会被替换成一个独立 argv 元素；它不会执行 shell，也不支持 `prefix-%query%` 这类字符串拼接。未声明、缺失、重复或未绑定到槽位的参数都会被拒绝。Secret→argv 永久禁止；默认通过 stdin 或 Unix fd 3 注入，env 注入必须显式允许 weaker policy。`--opaque` 不向调用方返回子进程 stdout/stderr。

`secret lock` 会轮换项目 Vault 的锁代际，并使此前已经打开的 CLIX Vault handle 立即失效；再次使用必须重新输入口令打开 Vault。它不能抹除外部进程已经读取到的明文，因此高敏任务仍应优先使用短生命周期、最小权限凭据和 `--opaque` Recipe。

## 第二层：可保存的 `.clix` 工作流

当一条即时管道需要反复运行、共享或进入 Git 管理时，再把它提升为 `.clix` 工作流。工作流增加显式起点、并行分支、闭环、背压和恢复策略，但沿用同一个工具注册表。

```text
workflow example {
  resident a = A eager
  resident c = C lazy

  start → a → B → c
  c → a
  c → A
  start → C → B

  policy {
    queue = 1
    cycle_in_flight = 1
    recovery = manual
    on_error = pause
    max_iterations = 3
    timeout = 30s
  }
}
```

只有以 `start` 开头的 route 会主动播种；其他 route 是等待上游数据的订阅边。因此示例有两个并行起点，`c → a` 与第一条 route 共同形成受限闭环。`workflow check FILE` 只编译并显示图摘要，`workflow run FILE` 才交给运行时执行。

## 第三层：高级常驻与恢复运行时

`fun` 是一次性进程。只有定义时声明 `--resident framed-v1` 的工具才能使用 `fun#1`；同编号实例复用同一 worker 和独立 workspace，不同编号彼此隔离。当前原生协议是有长度上限的 versioned framed JSON，任意 TUI 或 Codex CLI 还需要专用 adapter，不能直接假定兼容。

高级运行时包括 resident daemon、队列背压、hash-chain journal、checkpoint 和中断恢复。它们服务于确实需要长驻状态或闭环的场景，不是使用 CLIX 的前置条件。

恢复默认是 `manual`。只有工作流选择 `auto_safe`，且函数同时声明 `--idempotent --resumable`，CLIX 才会用原 idempotency key 自动重放；CLIX 不宣称 exactly-once。外部 CLI 输出默认是 volatile，只有显式声明 `--durable-output` 的普通输出才能进入恢复存储，秘密始终只能以 Vault handle 持久化。

主要命令：

```text
clix list
clix resident list|inspect|invoke|stop|gc
clix workflow check|run|list|inspect|pause|resume|stop|events|gc
clix errors list|show|clear
```

稳定退出码：成功 `0`；语法/绑定 `2`；策略/注册表 `3`；Vault/认证 `4`；子进程失败 `5`；超时 `6`；resident `7`；I/O、输出上限、协议或内部错误 `70`。
