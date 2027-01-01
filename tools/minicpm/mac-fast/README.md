# 第三阶段 · MiniCPM-o 5.5 本机优化版

供 Apple Silicon Mac 试用。保留第二阶段的 mac-optimized 目录，本次不包含权重，使用其中的 FIT Q3 LES 和 Q8 配套组件。部署不修改旧模型或原启动脚本。

## 使用方法

1. 完整解包后，把 mac-fast 放在 mac-optimized 旁边。mac-optimized 需要已备齐 10 个 GGUF。如果你只解压过第二阶段的增量包，请先按第二阶段说明补齐 3 个沿用的文件。
2. 停止之前的模型服务和 Dive Makeup。请使用原生 arm64 终端，安装 Xcode 命令行工具、CMake、Python 3.9 或更新版本及 Git。首次编译需访问 GitHub。
3. 在 mac-fast 目录执行 `bash ./start.command`。原模型位于其他目录时用 `FIT_BASE="/完整路径/mac-optimized" bash ./start.command`。首次启动会完整校验和编译。成功后终端显示“已就绪”。
4. 打开随包的 DiveMakeup.app 测试版，选 MiniCPM-o-5.5，直连 `ws://127.0.0.1:19095/backend`，密钥留空。保持终端打开，按 Ctrl+C 关闭服务。建议先验证静态窗口提问、切换窗口、打断长回答和重连。原应用可连接新服务，打断与下一问的排队修复需要新版应用。
5. 这是在 Linux 交叉编译的 arm64 测试客户端，未经 Apple Developer ID 签名和公证。macOS 可能拒绝启动。若使用自己的可信本地构建，可在 Dive Makeup 基线 f8fea0f 上应用 divemakeup.patch 后按项目流程构建。请保留原版应用，不必覆盖旧版。
6. 回退时退出测试应用并关闭本终端的服务，再启动第二阶段的脚本和客户端。两个版本使用不同的引擎目录。

运行目录位于 `~/Library/Caches/FIT-Q3-LES/stage3-v1/runtime/`。server.log、init.json 和引擎生成的媒体可能包含会话内容，请妥善保存。缓存仅供个人本机使用。若上次强制关机留下 run.lock，请先用其中的 pid 核查进程，并确认 19095 无监听，避免同时运行两个实例。

## 优化与开关

在启动命令前设置开关即可单独回退，例如 `DIVE_STATIC_TOKENS=0 bash ./start.command`。

- **系统前缀**　DIVE_PREFIX_CACHE=1 时使用仅驻留内存的一份状态。需复用同一引擎上下文，工具定义与所有系统文本片段完全一致。系统音频不使用缓存。缓存包含首帧前的序列与循环状态，不保存对话、屏幕或麦克风数据。状态上限 256 MiB，命中有效期 15 分钟，超过期限在下次访问时清除。重启服务要重新预填充。
- **静态画面**　DIVE_FRAME_CACHE=1 复用上一帧的视觉特征。DIVE_STATIC_TOKENS=1 进一步在图片逐字节相同、静音时钟、无新输入事件、上下文仍有余量等条件下省去一次重复视觉输入。不会连续跳过两帧。每帧仍按原协议发送。新策略会改变模型上下文，如遇小字识别或指代异常可单独关闭它。
- **语音**　DIVE_EARLY_FC=1 允许在 FC 工具模式提前发送已凑齐的一秒语音，按已发样本数计算尾段。短句可能没有可提前发送的片段。DIVE_FC_INTERRUPT=1 接受客户端强制聆听，取消旧语音并在协议许可下结束上一回合。打断在服务端收到对应帧时生效，排队和在途推理仍可能产生延迟。
- **Mac 启动**　首次按 SHA-256 核对 10 个文件。后续以路径、设备、文件编号、大小及修改和状态变更时间的纳秒值复用结果，变化的文件重新计算摘要。该快捷检查不能替代不可信来源的完整校验。可用 `bash ./start.command --verify` 强制验全部权重。构建按上游版本、补丁、系统与工具链版本、编译配方和产物哈希复用。可用 `bash ./start.command --rebuild` 重建，旧构建会保留。
- **内存**　启动时读取物理内存和内存压力，使用 12、24 或 48 的 LES 解码窗口，保持 256 槽位、原始 top-8。36 GB 机器压力正常时选 48，压力升高时收窄，不支持运行中热切换。读不到压力时采用保守档。用 `DIVE_WINDOW=24 bash ./start.command` 可以覆盖选择。
- **性能检查**　停止服务后运行 `bash ./benchmark.command`。它会加载同一份 IQ3_S 专家权重，执行一次预热和三次固定文本测试。结果在 runtime/bench.txt 和 bench.log。若未检测到 GPU，Mac 版本拒绝将 CPU 结果当作 Metal 结果。建议检查日志中的 Metal 设备和层卸载信息。该测量只覆盖主模型前向计算。

## 版本

引擎为 [OpenBMB llama.cpp-omni](https://github.com/OpenBMB/llama.cpp-omni/tree/2a346dfb9cfb4e173d2292b2b0af7e40d1228d3b)，启动时自动应用 dive-omni.patch 和 dive-audio.patch。客户端补丁单独存放。测试基于 Linux CPU 后端，Apple Silicon 编译、内存分档效果、真实麦克风与扬声器、系统权限和主观音质尚待实机确认。
