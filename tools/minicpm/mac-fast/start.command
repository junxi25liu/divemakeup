#!/bin/bash
set -euo pipefail
umask 077
export PATH="/opt/homebrew/bin:/usr/local/bin:$PATH"
payload="$(cd "$(dirname "$0")" && pwd -P)"
if [[ "$(uname -s)" != Darwin || "$(uname -m)" != arm64 ]]; then
  echo "请在 Apple Silicon 原生终端运行。" >&2; exit 1
fi
for tool in git clang xcrun cmake python3 lsof curl; do
  command -v "$tool" >/dev/null || { echo "缺少 $tool，请安装 Xcode 命令行工具和 CMake。"; exit 1; }
done
if lsof -nP -iTCP:19095 -sTCP:LISTEN >/dev/null; then
  echo "19095 正在使用。请先停止原服务。"; exit 1
fi
export DIVE_HOME="$HOME/Library/Caches/FIT-Q3-LES/stage3-v1"
export FIT_BASE="${FIT_BASE:-$payload/../mac-optimized}"
if [[ ! -d "$FIT_BASE" ]]; then echo "请把 mac-fast 和第二阶段 mac-optimized 放在同一目录，或设置 FIT_BASE。"; exit 1; fi
FIT_BASE="$(cd "$FIT_BASE" && pwd -P)"
mkdir -p "$DIVE_HOME/runtime"
# Avoid simultaneous cache rebuilds or running a benchmark alongside the service.
lock="$DIVE_HOME/run.lock"
if ! mkdir "$lock" 2>/dev/null; then
  echo "启动锁已存在，请检查是否已有进程运行。锁位置 $lock"; exit 1
fi
echo "$$" > "$lock/pid"
pid=""
cleanup(){
  if [[ -n "$pid" ]] && kill -0 "$pid" 2>/dev/null; then
    kill -TERM "$pid" 2>/dev/null || true
    wait "$pid" 2>/dev/null || true
  fi
  rm -f "$lock/pid"; rmdir "$lock" 2>/dev/null || true
}
trap cleanup EXIT
trap 'exit 130' INT TERM HUP
python3 "$payload/prepare.py" "$@"
window="$(cat "$DIVE_HOME/window")"
export DIVE_PREFIX_CACHE="${DIVE_PREFIX_CACHE:-1}" DIVE_FRAME_CACHE="${DIVE_FRAME_CACHE:-1}"
export DIVE_STATIC_TOKENS="${DIVE_STATIC_TOKENS:-1}" DIVE_EARLY_FC="${DIVE_EARLY_FC:-1}"
export DIVE_FC_INTERRUPT="${DIVE_FC_INTERRUPT:-1}" DIVE_RECONNECT=1
export OMNI_TTS_RETRY_FIRST=1 OMNI_O5_EAGER_PCM=1 OMNI_O5_WINDOW_MODE=capacity
export OMNI_O5_REQUIRE_PROMPT_CACHE=1 OMNI_VOC_DEVICE=gpu:0
export LLAMA_MOE_KEEP_DECODE=1 LLAMA_MOE_LOOKAHEAD_PREFETCH=1 LLAMA_MOE_LOOKAHEAD_PREFETCH_DEPTH=8
export LLAMA_MOE_IO_THREADS=8 LLAMA_MOE_F_NOCACHE=0 LLAMA_MOE_PREFILL_AHEAD=0
unset LLAMA_MOE_DECODE_WINDOW LLAMA_MOE_LAYER_WINDOWS
model="$FIT_BASE/LCO-MiniCPM-o-5_5-FIT-Q3_K_M.gguf"
build="$DIVE_HOME/build"
cd "$DIVE_HOME/runtime"
if [[ "${DIVE_BENCH:-0}" == 1 ]]; then
  clang++ -std=c++17 -O3 -I"$DIVE_HOME/engine/include" -I"$DIVE_HOME/engine/ggml/include" \
    "$payload/bench.cpp" -L"$build/bin" -Wl,-rpath,"$build/bin" -lllama -lggml -lggml-base -o ./bench
  ./bench "$model" "$window" 2>bench.log | tee bench.txt
  exit 0
fi
"$build/bin/llama-omni-server" -m "$model" --moe-slot-bank 256 --moe-decode-window "$window" --les2-profile off -ngl 99 -c 16384 -b 2048 -ub 512 -t 4 --seed 123 --host 127.0.0.1 --port 19095 >server.log 2>&1 &
pid=$!
echo "引擎日志 $PWD/server.log"
ready=0
for ((i=0;i<120;i++)); do
  kill -0 "$pid" 2>/dev/null || { echo '启动失败，请检查 server.log'; exit 1; }
  if curl --noproxy '*' -fsS --max-time 2 http://127.0.0.1:19095/health >/dev/null 2>&1; then ready=1; break; fi
  sleep 1
done
[[ "$ready" == 1 ]] || { echo "服务启动超时";exit 1; }
lsof -nP -a -p "$pid" -iTCP:19095 -sTCP:LISTEN >/dev/null
curl --noproxy '*' -fsS --max-time 360 -H 'Content-Type: application/json' -d '{"media_type":2,"duplex_mode":true,"use_tts":true,"fc_mode":true,"vision_backend":"metal","vision_coreml_model_path":"","output_dir":"./output"}' http://127.0.0.1:19095/v1/stream/omni_init >init.json
python3 -c 'import json,sys;sys.exit(0 if json.load(open("init.json")).get("success") is True else 1)' || { echo "初始化失败，请检查 init.json 和 server.log";exit 1; }
echo '已就绪。选择 MiniCPM-o-5.5，直连 ws://127.0.0.1:19095/backend，密钥留空。按 Ctrl+C 停止。'
wait "$pid"
