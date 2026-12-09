#!/usr/bin/env bash
# 演练脚本：驱动"暂停供稿 → 开启低延迟 → 单条直达 → 撤回成批"的完整流程。
# 用法: ./scripts/drill.sh        （默认打 http://127.0.0.1:8080，可用 BASE 覆盖）
set -euo pipefail
BASE="${BASE:-http://127.0.0.1:8080}"

post() { curl -sS -X POST "$BASE$1" -H 'Content-Type: application/json' -d "$2"; }
sub()  { post /subtitles "{\"seq\": $1, \"text\": \"$2\"}" >/dev/null; }
mode() { post /mode "{\"low_latency\": $1}" >/dev/null; }
step() { printf '\n\033[1m▶ %s\033[0m\n' "$*"; }

step "0. 等待模拟字幕端连上长连接"
for _ in $(seq 1 50); do
  if curl -sS "$BASE/stats" | grep -q '"connected": true'; then break; fi
  sleep 0.2
done
curl -sS "$BASE/stats?format=text"

step "1. 成批模式：速记员提交 3 条后暂停供稿（批大小 4，终端应一条都解不出）"
sub 1 "各位代表，现在开会"
sub 2 "首先审议第一项议程"
sub 3 "请工作人员播放录音"
sleep 1
curl -sS "$BASE/stats?format=text"

step "2. 在线开启低延迟模式（积压的 3 条应立即到达终端）"
mode true
sleep 1
curl -sS "$BASE/stats?format=text"

step "3. 单独再提交 1 条（终端无需等下一条，应立即解出）"
sub 4 "下面请张代表发言"
sleep 1
curl -sS "$BASE/stats?format=text"

step "4. 撤回低延迟，恢复成批发送；再提交 3 条（应再次积压在服务端）"
mode false
sub 5 "张代表：我补充三点"
sub 6 "第一，预算口径需要统一"
sub 7 "第二，工期要留出余量"
sleep 1
curl -sS "$BASE/stats?format=text"

step "5. 凑满一批（第 4 条）后整批发出，终端一次解出 4 条"
sub 8 "第三，验收标准要写进纪要"
sleep 1
curl -sS "$BASE/stats?format=text"

step "6. 完整 JSON 对照表"
curl -sS "$BASE/stats"

step "7. 录播带演示：截取 seq 5..7 导出，再回灌到本服务应整包拒收（反复制）"
curl -sS -D /tmp/drill_tape.h -o /tmp/drill_tape.gz "$BASE/tape?min_seq=5&max_seq=7"
grep -i 'x-inflated' /tmp/drill_tape.h
printf '导出正文：\n'
gzip -dc /tmp/drill_tape.gz
printf '回灌到已有同号记录的服务（预期 400 + member/offset）：\n'
curl -sS -X POST "$BASE/tape" --data-binary @/tmp/drill_tape.gz
