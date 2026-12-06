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

核心在 `src/duplex.py`。下面按链路逐段拆解豆包（doubao）与 Vidu 的交互逻辑，流程图与代码一一对应。

---

## 豆包全双工 × Vidu 交互逻辑详解

### 1. 会话建立与常驻链路

一次连线拉起两条独立长连接，桥（bridge）是两者唯一的交汇点：

```mermaid
sequenceDiagram
    participant B as 浏览器(duplex.html)
    participant G as 桥 bridge.py
    participant D as 豆包全双工WS<br/>(openspeech.bytedance.com)
    participant V as Vidu组件WS+信令

    B->>G: 1. GET /api/duplex/ticket (Basic Auth)
    G->>D: 2. WS session.create<br/>(model/音色/instructions/tools)
    D-->>G: session.created
    G->>V: 3. 创建 Vidu 组件会话 + 信令WS
    B->>V: 4. ARTC 拉流(画面+口型音频)
    B->>G: 5. WS 接入 /ws/duplex/{sid}<br/>(上行麦克风PCM 16k)
    loop 常驻喂流 _feeder
        G->>V: PCM s16le/24k, 100ms帧, 48B/ms 配速<br/>(语音/静音帧)
    end
    V-->>B: 渲染后的数字人 → ARTC
```

- **豆包 WS** 只负责"听懂+想+说"：上行用户麦克风 PCM(16k)，下行她的回复音频(24k)、文本、ASR、工具调用事件。
- **Vidu 组件 WS** 只负责"演"：桥把她的音频以 48B/ms 定速喂进去（`_feeder` 是唯一喂流者），Vidu 做口型同步并渲染动作(type9)，经 ARTC 推给浏览器。
- 她的**语音走 ARTC**，**音乐走前端 `<audio>`** —— 两条声道天然并存，这是"边放歌边聊天"的基础。

### 2. 一轮对话的完整事件流

```mermaid
sequenceDiagram
    participant U as 用户(浏览器麦)
    participant G as 桥
    participant D as 豆包
    participant V as Vidu

    U->>D: 麦克风PCM(浏览器→桥→豆包 input_audio_buffer.append)
    D-->>G: input_audio_transcription.started
    G->>V: type7 interrupt(冲掉Vidu残余音频)
    D-->>G: transcription.delta (字幕)
    D-->>G: transcription.completed(用户话收尾)
    G->>G: ★ _asr_to_vidu: 动作/音乐/唱歌调度(见§3)

    rect rgb(235,245,255)
    Note over D,V: 她回复(同一时刻并行发生)
    D-->>G: response.output_audio.delta
    G->>G: 入队 _aq(带代次gen)
    G->>V: _feeder 按48B/ms喂 Vidu(口型)
    V-->>U: ARTC 画面+声音
    D-->>G: output_text.delta/done
    G-->>U: reply 事件(前端字幕+压音乐音量)
    D-->>G: function_call_arguments.done(工具调用)
    G->>G: _handle_fc 执行工具
    G->>D: conversation.item.create(role=tool)<br/>工具结果回传(她由此"知道"歌名等)
    end
```

关键点：
- **代次（gen）机制**：每次打断 `_gen+1`，旧代音频在队列里被整体丢弃——用户随时插话，她立刻闭嘴。
- **句首抖动缓冲**（仅 gpt 引擎）：gpt 音频从浏览器实时滴灌回流没有余粮，她开口时先攒 400ms 再喂，防 Vidu 断粮卡顿；豆包批量到货自带余粮，不启用。

### 3. 用户说完一句话后：调度决策（`_asr_to_vidu`）

ASR 收尾文本按**固定优先级**过四道关卡：

```mermaid
flowchart TD
    A[ASR completed 文本] --> M{⓪ 放歌控制?<br/>暂停/继续/停止}
    M -- 是 --> M1[直接控制音乐<br/>不经过模型/不出动作]
    M -- 否 --> S{② 唱歌检测<br/>song_pattern 命中?<br/>如 唱一首/会唱吗/点歌}
    S -- 是 --> S1[正在放歌? 先 _music_stop]
    S1 --> S2[song_pending=true<br/>+ 定场动作: 坐直清嗓子准备唱]
    S -- 否 --> F{① 关键词快路径<br/>fast_rules 命中?<br/>受 director.enabled 管}
    F -- 是 --> F1[单动作直发 type9, 0ms]
    F -- 否 --> I[交给豆包模型自己决定:<br/>回复语音/文本 + 按需调 FC 工具]
```

> 优先级说明：⓪ 放歌控制和 ② 唱歌检测**永远生效**（`director.enabled` 只关 ① 快路径/原 recaption 导演——豆包方案下已关闭，动作全由模型 FC 出，见 §4）。

### 4. 动作驱动（四条路径，统一 type9 下发）

所有动作最终都是桥向 Vidu 信令发 `send_input_text(动作描述)`（type9），Vidu 在数字人身上渲染：

```mermaid
flowchart TD
    subgraph P1["路径1 · 模型FC主动作（豆包方案主力）"]
        A1["豆包模型对话中自主调用<br/>perform_action(description)"] --> A2["护栏: 字数2~40<br/>每轮上限 max_per_reply=2"]
        A2 --> A3["工具结果 done 回传<br/>模型知道动作已做"]
    end
    subgraph P2["路径2 · 关键词快路径"]
        B1["ASR文本命中 fast_rules<br/>如 比心/跳舞/打招呼"] --> B2["绕过模型直发, 0ms"]
    end
    subgraph P3["路径3 · 节拍池（_feeder按帧驱动）"]
        C1{"当前状态?"}
        C1 -- "唱歌中" --> C2["唱歌池: base_pool律动为主<br/>每spice_every个插spice_pool投入动作"]
        C1 -- "放歌·倾听中" --> C3["倾听池: 摇摆/打拍子/闭眼享受<br/>她没出声才发"]
        C1 -- "空闲" --> C4["闲置池: avatar.idle.pool<br/>随机小动作"]
    end
    subgraph P4["路径4 · 唱歌定场"]
        D1["点歌瞬间(还没开口)"] --> D2["坐直身体清嗓子<br/>压住Vidu自由发挥的捂嘴笑"]
    end
    A3 --> T
    B2 --> T
    C2 --> T
    C3 --> T
    C4 --> T
    D2 --> T
    T["动作队列 _act_queue<br/>按 act_gap 节拍逐个下发"] --> X["type9 → Vidu"]
```

- 唱歌模式加了一道**黑名单**（`_SONG_BAN_PAT`）：捂嘴/掩嘴/偷笑/话筒类动作在唱歌期间被过滤——唱着歌捂嘴看会很怪。
- 动作队列随语音铺：回复长动作就多，语音停队列自然停摆，不需要显式清队。

### 5. 音乐播放（play_music FC 全流程）

"放歌/来首歌"由**模型自主调用 play_music 工具**触发（歌名经工具结果回到她嘴里，她答应时能自然报歌名）：

```mermaid
flowchart TD
    A[用户: 放首歌/来点音乐] --> B[豆包调用 FC play_music]
    B --> C{护栏: 正在点歌/唱歌语境?}
    C -- 是 --> C1[拒绝: 返回工具结果纠正<br/>观众要你亲口唱, 直接开口]
    C -- 否 --> D[曲库轮换选下一首<br/>pending=true; 换曲则旧歌先停]
    D --> E[歌名双保险:<br/>①工具结果回传 ②写入instructions]
    E --> F[_music_kick 等她答应说完<br/>判定=开口过+连续安静quiet_s秒<br/>3秒没接话直接放/上限15秒]
    F --> G[+0.5s尾音 → playing=true<br/>gen+1清空残余语音队列]
    G --> H[广播 music play → 前端audio起播 /music/...]
    H --> I[feeder切音乐模式:<br/>她插话→喂真音频口型照动<br/>她不说→喂静音帧保直播节奏]

    H --> J[播放中控制]
    J -- 下一首 --> B
    J -- 暂停/继续 --> K[纯前端音量控制]
    J -- 别放了/停止 --> L[_music_stop+清instructions状态]
    J -- 点歌要她唱 --> M[先_music_stop再进唱歌模式]
```

配套行为：
- **前台 ducking**：她放歌期间接话，前端把 `<audio>` 音量压到 0.18，2 秒无新话恢复 1.0——人声不被音乐盖住。
- **放歌不停歌**：播放期间聊别的内容**不会**停歌（旧版"有新对话即停"已移除），只有显式控制指令和"点歌"才停。
- **异步防抢话**：`_music_kick` 用"开口过 + 连续安静"判定她说完，不能用"任一停顿"——豆包句间有微停顿，旧逻辑会把后半句话拦腰斩断。

### 6. 唱歌模式（她亲口唱，不经曲库）

```mermaid
flowchart TD
    A[点歌: song_pattern命中] --> B[放歌中?先停歌]
    B --> C[定场动作: 坐直清嗓子]
    C --> D[豆包直接开口唱<br/>音频走正常回复链路→口型]
    D --> E[speaking=true → song_mode=true]
    E --> F[_feeder按慢节拍act_gap_song下发动作:<br/>base_pool律动 + spice_pool投入]
    F --> G{8秒没有新句?}
    G -- 是 --> H[歌唱完了: song_mode=false]
    G -- 否 --> F
    E -.全程.-> X[_SONG_BAN_PAT过滤捂嘴类动作<br/>play_music FC被拒绝]
```

### 7. gpt 引擎的差异点

同一套桥和 Vidu 链路，语音引擎换成 gpt-live-1.1 WebRTC（级联式）：浏览器 DataChannel 直连网关，桥经浏览器回流拿她的音频再喂 Vidu，所以需要句首抖动缓冲；工具结果由页面代发（`fc_ack`）；动作出原 recaption 导演（`director.enabled`），没有豆包的 FC 主动作路径。TTS 无情绪参数，语气全靠人设里"句尾语气词+标点"的写法约束（见 `persona/example.md` 的 gpt 专用提醒块）。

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
