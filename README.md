# vidu-doubao-duplex

Vidu 数字人 × 豆包（火山引擎）语音全双工实时对话方案：浏览器麦克风 → 豆包全双工 WebSocket（ASR + LLM + TTS 一体）→ 定速喂流桥 → Vidu 组件 WS → ARTC 拉流。数字人能听、能说、能做动作、能唱歌、能边放歌边聊天。

> 另含一条并行的 **gpt-live-1.1 WebRTC** 引擎（级联式 ASR→LLM→TTS），配置 `engine` 即可切换。

## 架构

```
浏览器(duplex.html)                      云端桥(bridge.py)
┌──────────────────┐   HTTPS/WS    ┌─────────────────────────────┐
│ 麦克风 PCM 16k    │ ────────────► │ DuplexSession (src/duplex.py)│
│ 播放 24k PCM     │ ◄──────────── │   ├─ 豆包全双工 WS(上行ASR)    │
│ ARTC 拉流(画面)   │               │   ├─ _aq 音频队列             │
└──────────────────┘               │   ├─ _feeder 48B/ms 定速喂流  │
                                   │   └─ Vidu 组件 WS(type9动作)  │
                                   └─────────────────────────────┘
```

核心在 `src/duplex.py`，要点：

- **全双工会话**：`wss://openspeech.bytedance.com/api/v3/duplex/realtime/dialogue`，上行 pcm/16000，下行 pcm_s16le/24000；`_feeder` 按 48 字节/毫秒 定速推给 Vidu 组件，保证音画同步。
- **拟声词/语气声**：豆包全双工原生支持（哈哈哈哈、唉——、倒吸气等），由人设提示词引导，无需外挂 TTS（参考 `persona/example.md` 的【语气要演出来】一节）。
- **模型原生 Function Calling 做动作**：`perform_action` 工具（描述→type9 动作），不额外挂导演模型；`play_music` 工具点播曲库。
- **唱歌模式**：用户说"唱一首/来首歌"自动识别进入 song mode——唱时不调 play_music、禁手部遮嘴类动作；点歌时若正在放歌会先停掉。
- **边放歌边聊**：feeder 检测到当前队列有真实音频（歌声）就喂真音频，否则补静音，实现播放音乐过程中照常对话。
- **前台压音量（ducking）**：她接话时前端自动把 `<audio>` 音量压到 0.18，2 秒后恢复。
- **防抢话**：放歌前等她 ACK 说完——"开口过 + 连续安静 `music.quiet_s` 秒"才 kick 音乐。
- **脚本播报**：`speech_text_buffer.append/commit`（tts_type chat_tts_text）只出音频不出文本事件。

## 目录

```
src/
  bridge.py        FastAPI 桥 + 静态舞台 + REST/WS API + Basic Auth
  duplex.py        ★ 豆包全双工会话、动作/音乐/唱歌调度、feeder
  engine.py        引擎封装（gpt-live WebRTC / 组件会话管理）
  action_lib.py    动作库加载与匹配
  dm_router.py     弹幕/手动指令路由（过滤词表热更新）
  llm.py           LLM 客户端（gpt 引擎文本链路）
  rtc_tokens.py    ARTC/TRTC token
  vidu/            Vidu 平台客户端（上传形象/创建资产/组件WS/信令）
  tts/             gpt 引擎用的 TTS 适配（volc/minimax/omnivoice）
  config.py        配置加载（config.json + .env 环境变量注入）
stage/duplex.html  舞台前端（麦克风采集、ARTC 播放、设置面板）
persona/           人设示例（含语气演出规则）
tools/             动作库、弹幕过滤词表
```

## 快速开始

```bash
python -m venv .venv && . .venv/bin/activate
pip install -r requirements.txt

cp config.example.json config.json   # 填 vidu.api_key、duplex.api_key 等
cp .env.example .env                 # 或把 key 写进 .env（chmod 600），推荐
```

需要在 [火山引擎语音控制台](https://console.volcengine.com/speech/app) 开通：
1. **全双工对话**（`volc.speech.dialog`）→ 拿到 API Key 填 `duplex.api_key`
2. （可选，gpt 引擎）TTS 资源

Vidu 平台（https://platform.vidu.cn）创建数字人资产拿到 `avatar_id`（可用 `src/vidu/client.py` 的 `upload_bytes` + `create_avatar` 从一张图生成）。

启动：

```bash
python -m src.main --host 0.0.0.0 --port 8795
# 非本机监听必须配 bridge.auth（Basic Auth "用户名:密码"），否则拒绝启动
```

浏览器打开 `https://<host>:8795/duplex.html`，在设置面板填好（或提前写进 config.json）后点连线。

## 关键配置（config.json）

| 键 | 说明 |
|---|---|
| `duplex.api_key` / `duplex.model` | 豆包全双工 API Key / 模型版本（如 `1.2.6.1`） |
| `duplex.voice` | 音色（如 `zh_female_vv_jupiter_bigtts`） |
| `duplex.extension.dialog.extra.enable_music` | 开启豆包侧曲库检索（配合 play_music FC） |
| `action_llm.fc_enabled` | 允许模型用 perform_action FC 出动作 |
| `action.song.base_pool / spice_pool` | 唱歌时的律动/投入动作池 |
| `music.enabled` / `music.quiet_s` | 曲库开关 / ACK 说完后等待秒数 |
| `avatar.options[]` | 多形象选项（avatar_id + 场景人设 + idle 动作池） |
| `bridge.auth` | 舞台 Basic Auth（`用户名:密码`），公网监听必配 |

所有 key 推荐放 `.env`（不入库），`config.json` 里留空即可；`config.py` 启动时会从环境变量注入。

## 安全提示

- `config.json` / `.env` / `certs/` 均在 `.gitignore`，绝不提交；仓库里的 `config.example.json` 是脱敏模板。
- 自签证书放 `certs/cert.pem`、`certs/key.pem`（自行生成：`openssl req -x509 -newkey rsa:2048 -nodes -keyout certs/key.pem -out certs/cert.pem -days 3650`）。
- `/music/` 静态接口带鉴权与路径穿越防护；`/api/settings` 会回显部分配置，请保持 Basic Auth 开启。
- 点播歌库音频（版权原因）不入库，放 `music/` 目录即可。

## License

见 [LICENSE](LICENSE) 与 [NOTICE](NOTICE)。
