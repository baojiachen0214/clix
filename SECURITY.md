# CLIX 安全边界

当前版本已实现项目级 Vault：Argon2id 派生 32 字节密钥，XChaCha20-Poly1305 对每条记录使用随机 nonce 和绑定项目/名称/版本的 AAD。口令仅从隐藏 TTY 输入，不写入磁盘、argv 或环境；CLI 不提供 get/show/export。文件采用版本化格式、0700/0600 权限和同目录原子替换。密钥与解密缓冲使用 zeroize。

当前已实现的安全不变量：

- 底层程序与 argv 分开传给 `std::process::Command`，不经过 shell。
- 模板占位符必须引用已声明输入或默认值。
- 项目注册表只在项目作用域写入，运行态 `.clix/` 已被 git 忽略。
- Recipe 普通参数必须同时出现在白名单和完整 `%name%` argv 槽位中；缺失、未知、重复、未绑定参数都会被拒绝。替换值始终是独立 argv 元素，不执行 shell，也不进行子串插值。
- Recipe 执行器在 Vault 解密后只允许 stdin 或 Unix fd 3 注入秘密；argv 永久禁止，env 需要显式 weaker opt-in。opaque recipe 不向调用方返回 stdout/stderr。
- `secret lock` 在项目级独占锁下轮换随机锁代际。此前打开的 Vault handle 在读取、列举或修改前都会核对代际并失败；新 handle 必须重新通过口令认证。锁无法追回已经交给外部进程的明文。
- Workflow 存储目录和文件拒绝符号链接、检查 owner/权限，并使用进程锁、线程内追加锁、fsync、原子 checkpoint 和 hash-chain journal。
- 外部 CLI 输出默认不可持久化；只有函数显式声明 `--durable-output` 后，普通 payload 才能进入 0600 内容寻址文件，并在读取时复核 SHA-256。秘密只持久化 Vault handle；volatile 值若试图跨越持久化边界，工作流立即暂停且不写入明文。
- Workflow 自动重放是双重 opt-in：工作流必须选择 `auto_safe`，函数必须显式声明 `--idempotent --resumable`。默认保持人工恢复；函数 `type` 文本不参与安全决策。

启动时 Unix 平台尽力设置 `RLIMIT_CORE=0`。当前没有可靠的 `mlock`，因此不声称能阻止换页、同用户调试器或管理员读取进程内存。

不保证抵御同用户管理员/root、调试器、被替换的二进制、恶意项目文件或完全受控主机。未来的 resident/Vault 设计应采用独立受限用户或 OS keychain/hardware/remote backend，并使用长度 framing、白名单配方、固定工作目录、输出/超时上限和脱敏事件。
