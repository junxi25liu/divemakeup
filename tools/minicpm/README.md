# MiniCPM-o 5.5 · Apple Silicon 测试版

[下载第三阶段升级包](https://github.com/junxi25liu/divemakeup/releases/download/v0.12.0-minicpm-o55/DiveMakeup-FIT-Q8-Stage3-Mac-arm64.tar.gz) · [使用说明](mac-fast/README.md) · [验收清单](mac-checklist.md)

升级包中的客户端基于 [8711472](https://github.com/junxi25liu/divemakeup/commit/8711472fcaa8d881f455c57802c515571db873e3)。它是未签名、未公证的 macOS arm64 交叉构建。此目录提供启动脚本、性能检查工具、权重清单与两份 OpenBMB 引擎补丁。应用源码已经包含客户端修复。升级包中的 divemakeup.patch 仅用于从 f8fea0f 手工升级源码。

## 已有第二阶段权重

将解压后的 mac-fast 与包含 10 个权重的 mac-optimized 放在同一目录。进入 mac-fast 后执行 `bash ./start.command`。首次运行需要 Xcode 命令行工具、Git、CMake 和 Python 3.9+。请保留旧版应用和权重，切换前停止占用 19095 的旧服务。

## 首次准备权重

安装包不含 GGUF。以下指令用于按固定版本重建 17.75 GB 的权重目录。需从 Hugging Face 下载约 17.75 GB，执行转换时还要保留原始主模型和临时文件。建议在本机 SSD 预留至少 55 GB 空间。已备齐权重的用户可跳过此步骤。

在下载包解压后的 **mac-fast 目录** 中运行下列命令。请使用 Bash、Python 3.10 或更高版本、Git 和 curl。转换在独立的临时工作目录中完成。命令会拒绝覆盖已有的 mac-optimized 目录。

```bash
(
  set -euo pipefail
  here="$PWD"
  test -f "$here/SHA256SUMS.txt"
  test ! -e "$here/../mac-optimized" || { echo 'mac-optimized 已存在，请先检查原目录'; exit 1; }
  work="$(mktemp -d "$here/../minicpm-build.XXXXXX")"
  echo "工作目录 $work"
  cd "$work"
  mkdir weights
  python3 -m venv venv
  venv/bin/python -m pip install numpy tqdm pyyaml requests
  rev=2a346dfb9cfb4e173d2292b2b0af7e40d1228d3b
  git init -q engine
  git -C engine fetch --depth=1 https://github.com/OpenBMB/llama.cpp-omni.git "$rev"
  git -C engine checkout --detach "$rev"
  test "$(git -C engine rev-parse HEAD)" = "$rev"
  base=https://huggingface.co/SC117/MiniCPM-o-5_5-FIT-GGUF/resolve/70dcd873ff59f3691bdff3cea5e408fe7a3a4f8e
  model=MiniCPM-o-5_5-FIT-Q3_K_M.gguf
  curl -fL --retry 4 -o "$model" "$base/$model"
  echo "b6f2461bbc077912109cb920d5cecc68e507e165800cc3f480914a197e6c6601  $model" | shasum -a 256 -c -
  tool=engine/tools/moe/convert_les_gguf.py
  venv/bin/python "$tool" pack --model "$model" --out "weights/LCO-$model" --thinking keep
  venv/bin/python "$tool" verify --model "$model" --packed "weights/LCO-$model"
  while read -r digest path; do
    case "$path" in
      audio/*|vision/*|tts/*|token2wav-gguf/*)
        mkdir -p "weights/${path%/*}"
        curl -fL --retry 4 -o "weights/$path" "$base/Q8_0/$path"
        ;;
    esac
  done < "$here/SHA256SUMS.txt"
  (cd weights && shasum -a 256 -c "$here/SHA256SUMS.txt")
  mv -n weights "$here/../mac-optimized"
  echo '权重已备齐。可回到 mac-fast 目录启动。'
)
```

成功校验并启动后可自行清理上述 minicpm-build 临时目录。保留 mac-fast 和 mac-optimized。各步骤使用的权重来源为 [SC117 FIT Q3 与 Q8 组件](https://huggingface.co/SC117/MiniCPM-o-5_5-FIT-GGUF/tree/70dcd873ff59f3691bdff3cea5e408fe7a3a4f8e)，重排工具来自 [OpenBMB llama.cpp-omni](https://github.com/OpenBMB/llama.cpp-omni/tree/2a346dfb9cfb4e173d2292b2b0af7e40d1228d3b)。Linux 上已完成同版本转换及逐文件校验。macOS 的完整安装流程仍待真机验证。
