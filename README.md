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

#### 4.1 豆包 FC 动作 vs gpt 导演动作：两条完全不同的链路

**豆包：语音模型自己边说边调工具（FC 直发，不排队）**

```mermaid
flowchart TD
    S["豆包语音模型生成回复<br/>(音频delta与工具调用在同一WS交织流出)"] --> A{"模型自己判断:<br/>这里该配动作吗?"}
    A -- "是" --> B["下发 response.function_call_arguments.done<br/>(call_id + 动作描述10~30字)"]
    B --> C["_handle_fc 立即执行"]
    C --> D{"护栏: 字数2~40?<br/>本轮 _acts_fired < max_per_reply(2)?"}
    D -- "通过" --> E["sig.send_input_text(描述)<br/>= type9 直发 Vidu, 零排队"]
    E --> F["前端广播 action 事件"]
    E --> G["_arm_reset 安排动作复位"]
    E --> H["工具结果 done 回传<br/>(她知道动作已做)"]
    D -- "超限" --> X["丢弃"]
    A -- "否" --> I["只说话不发动作"]
    Z["计数器在每轮开口<br/>(response.output_audio.started)清零"] -.-> D
```

时序：FC 事件在用户说完后约 **1s** 到达——与语音首包延迟几乎相同，所以体感上"动作和开口同时出现"；长回复中模型可在句中再次调用（上限 2/轮），动作落在语义对应的位置。

**gpt：独立 recaption 导演模型看"用户说了什么"推理动作剧本（排队按节拍发）**

```mermaid
flowchart TD
    U["用户说话<br/>(网关ASR → DataChannel → 浏览器中继回桥)"] --> T["transcript completed<br/>到达桥"]
    T --> G{"action.director.enabled?"}
    G -- "true" --> R["recaption 导演 LLM 流式推理<br/>(默认 recaption3.1-turbo, 独立文本模型)<br/>输入 = 用户的话 + 人设摘要 + 她上轮回复"]
    R --> P["边流边解析: 1~4 个动作描述<br/>第一个不等数组流完先入队"]
    P --> Q["动作队列 _act_queue"]
    Q --> F2["_feeder 按 act_gap 节拍逐个 type9"]
    G -- "false (当前配置)" --> N["常规对话动作关闭<br/>只剩闲置池/倾听池氛围动作"]
    BR["用户打断"] -. "act_gen+1, 迟到的剧本作废" .-> R
```

**关键区别一览**

| 维度 | 豆包 FC | gpt 导演（recaption） |
|---|---|---|
| 谁决定动作 | 语音模型自己（生成回复时顺手调工具） | 独立文本模型（看用户的话推理） |
| 动作对齐对象 | **她说的内容**（说到哪配到哪，句中可插） | **用户说的话**（这轮该有什么反应） |
| 额外模型依赖 | 无（零额外调用/费用） | 多一路 recaption LLM（+费用+延迟） |
| 下发方式 | 事件到达即直发，**不排队** | 入 `_act_queue`，feeder 按 act_gap 节拍 |
| 首动作延迟 | ~1s ≈ 语音首包，**与开口同步** | recaption 首动作 ~1.3~1.6s + 队列节拍，**晚于开口** |
| 每轮数量 | max_per_reply（默认 2） | 1~4 个（max_actions 可配） |
| 中断处理 | gen 机制作废旧音频队列 | act_gen+1 作废整份剧本流 |
| 工具结果回传 | 需要（conversation.item.create） | 无工具概念 |
| 为什么这样做 | 豆包协议原生支持 FC，模型有"言行一体"的语义 | gpt 代理网关**不收 session.tools**（2026-11-26 实测），语音模型无法 FC，只能桥外挂导演 |

> ⚠ 当前配置状态：`action_llm.fc_enabled=true`（豆包 FC 生效）、`action.director.enabled=false`（豆包/gpt 的快路径+recaption 都关）。即豆包动作全靠 FC；**gpt 目前常规对话没有动作**，若要启用把 `action.director.enabled` 改回 true——注意这是全局开关，会同时恢复豆包的快路径（与 FC 并存不冲突）。两条链路共享底座的氛围动作池（闲置池 12s/个、放歌倾听池 6s/个），唱歌动作池仅豆包有。

#### 4.2 豆包 FC 动作的定义：工具 + 规则 + 人设三层

FC 动作在会话建立时注入三层定义，之后**做什么动作完全由模型自己实时判断**：

**第一层：工具定义**（`_tools()`，注册进 session.create）

```json
{
  "name": "perform_action",
  "description": "做肢体动作/表情。说话时想配合手势、动作或表情就调用, 参数是一句自然的动作描述(如: 朝镜头挥挥手、捂胸口惊讶地后仰)。调用后不用等结果, 继续说话。",
  "parameters": { "description": "一句自然的动作描述, 10~30 字" }
}
```

工具本身**没有枚举动作清单**——参数是自由文本，模型想做什么就描述什么；桥端只做字数护栏（2~40 字，超了丢弃）。

**第二层：使用规则**（`_instructions()` 给豆包引擎追加的「动作规则」段）

> - 你在直播镜头前，有一个真实的身体。说话时可以配合内容做肢体动作。
> - 想做动作时调用 perform_action，用一句自然的动作描述作参数（参考动作：{动作库前 60 个名字}）。
> - 每轮回复最多 **2 次**动作，大约每 **25 字**一次，不要每句都做。
> - ⚠ 绝对不要在回复文本里写出任何动作标记、方括号——那些会被你直接念出声（端到端语音模型，文本即语音）。
> - 调用工具不影响你继续说话，不用等工具结果。

这段是**频率控制**的软引导来源；硬上限由桥端 `_acts_fired` 计数强制（每轮开口时清零）。参考动作表来自 `tools/action-lib.json`（比心、挥手、托腮等），只是给模型词汇灵感，**不是白名单**。

**第三层：人设决定"什么时候想做动作"**——`persona/example.md` 的【语气要演出来】段（笑出声、倒吸气、撒娇拖长音……）塑造表演欲，当前形象的 `chat_scene`（坐姿、上半身出镜、场景陈设）约束动作空间。

**"什么情况做什么动作"的实际效果**——模型把动作和对话语义绑在一起（线上日志实测）：

| 用户说 | 模型自发动作 |
|---|---|
| "哈喽哈喽" | 挥挥手打招呼 |
| "能把手举起来吗" | 把右手高高举过头顶晃了晃 |
| "那个瓜子要不要？" | 伸手做出要接东西的样子 |
| "今天吃了猪脚饭" | 托着腮眼睛亮晶晶点头 |
| （聊得开心时） | 歪头笑 |

触发逻辑是模型自己学会的：**打招呼→挥手、被要求→执行、接到话题→情绪化反应**，频率按"每 25 字一次"自我节流。与 gpt 的"导演看用户的话安排动作"不同，豆包是说话模型在生成语音的同一时刻决定，动作与话的内容逐句对齐。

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

**人设注入（官方 API 实测，2026-12-06）**：gpt-live 的官方文档在 `developers.openai.com/api/docs/guides/`（页面 URL 加 `.md` 可取 Markdown 版，经服务器代理可达）。关键结论：

- 创建会话时 `session.instructions` 就是人设字段（上限 16,384 tokens），桥在 `POST /v1/live/sessions` 时注入，`session.started` 事件会回显确认（端到端实测：她以 Samantha 口吻自我介绍并感知场景）。
- 双保险：桥把人设文本随 `/api/duplex/sdp` 响应下发给浏览器；若 `session.started` 回显的 instructions 为空（偶发丢弃），浏览器在 DataChannel 上用 `session.instructions.append` 补注——`delegation_id` 必填但 session 级上下文传 `null`（官方文档 "Use `null` for session-wide context"），单条 `content` ≤500 tokens 需分块，PINEAPPLE 标记实验证实生效。
- DC 客户端事件白名单（服务端报错枚举）：`session.update`、`session.input_audio.mute/unmute`、`session.output_audio.fixture.play`、`session.instructions.append`、`session.thinking.append`、`session.commentary.append`、`decision.create`、`decision.item.create/delete`、`response.item.create`、`response.create`、`transport.dtmf.send`、`session.close`。注意 `session.input_audio.append` 不在 WebRTC DC 白名单（音频只走媒体轨道）。
- `session.tools` 仍被拒收（HTTP 400 unknown_parameter）→ gpt 引擎无 FC 动作，人设/工具规则里的动作段不注入。

### 8. qwen 引擎（阿里云百炼 Qwen-Omni-Realtime，2026-12-14 新增；12-15 加 WS 传输）

第三个引擎 `qwen`（页面「Qwen (qwen-omni)」按钮），两条传输方式按 `qwenlive.transport` 切换。官方文档：`help.aliyun.com/zh/model-studio/realtime`（页面加 `.md` 可取 Markdown）。

**传输一：服务端 WebSocket（`transport:"ws"`，默认）—— 只需 API Key，不用业务空间 ID**

- 服务端直连 `wss://{端点}/api-ws/v1/realtime?model=xx`（Bearer Key 鉴权），端点由 `qwenlive.ws_url` 指定。⚠ `model` 必须作为 URL 查询参数，缺了服务端直接 1009 关闭连接。
- 管道与豆包完全同构：浏览器麦克风 16k → 桥 WS → `input_audio_buffer.append`；她的音频 `response.audio.delta`（base64 24k s16le）→ `_aq` → feeder 喂 Vidu。闭麦=停止转发帧（无 mute 协议）。
- `session.update` 由服务端直发（人设 qwen.md / 音色 / server_vad 0.5+800ms / 转写 qwen3-asr-flash-realtime / `_tools_qwen()`）；FC 工具结果也由服务端直发（`conversation.item.create` 的 `item.type:"function_call_output"` + 显式 `response.create` 续答），不经页面 fc_ack。
- **端点与模型可用性实测（2026-12-15）**：
  - 国内 `wss://dashscope.aliyuncs.com/api-ws/v1/realtime`（北京百炼 key，`sk-`+十六进制）：`qwen3.8-omni-flash-realtime` / `qwen3.5-omni-plus-realtime` / `qwen-omni-turbo-realtime` 全可用 ✅（当前配置）
  - 国际 `wss://dashscope-intl.aliyuncs.com/api-ws/v1/realtime`（新加坡 key）：仅 `qwen3.5-omni-flash-realtime` / `qwen3-omni-flash-realtime` / `qwen-omni-turbo-realtime`；`qwen3.8` / `3.5-plus` 返回 `Model.AccessDenied`
  - 两站 key 不通用；「3.8/3.5-plus + 无 ws_url/workspace」组合代码直接报配置错误提示。

**传输二：浏览器 WebRTC（`transport:"webrtc"`，需业务空间 ID）**——复用 gpt 引擎的"浏览器直连 + 桥代理 SDP + 音频回流 feeder"骨架：

- **信令**：一步式 `POST https://{workspace}.{region}.maas.aliyuncs.com/api/v1/webrtc/realtime?model=xx`，请求体 = Offer SDP（`application/sdp`），响应 = Answer SDP（200 纯文本）。海外=新加坡 `ap-southeast-1`，Key 与北京不通用；URL 里要拼业务空间 ID。
- **事件通道**：客户端自建 DataChannel 只用于触发协商，服务端事件走固定 `txt` 通道；**收到 txt 首条消息后再发 `session.update`**（人设/音色/`turn_detection`/`tools`/`input_audio_transcription` 配置由桥随 SDP 响应带回页面）；FC 工具结果由页面代发（fc_ack）。
- 音频走 RTP 轨道 → 用 `response.created`/`response.done` 标记说话开始/结束（唱歌动作池依赖）。

**两传输共用的协议要点**：

- **原生 Function Calling**：`session.tools` 用嵌套结构 `{"type":"function","function":{...}}`；`perform_action`（动作→Vidu type9）与 `play_music` 都可用，与豆包同套工具。工具结果 `conversation.item.create`（`item.type:"function_call_output"`）后**必须显式 `response.create` 续答**。`response.function_call_arguments.done` 取 `call_id`，`response.output_item.done` 兜底（arguments 有空参中间态，代码按 call_id/item_id 去重）。
- **用户语音转写**：`session.input_audio_transcription: {"model":"qwen3-asr-flash-realtime"}` 启用；`…transcription.delta` 的 `text`=已确认前缀（累计快照）+`stash`=待确认尾巴（与 gpt-live 的纯增量不同，代码分别处理）。
- **打断**：`input_audio_buffer.speech_started`→打断清帧（gen+1 作废旧音频队列）。
- **动作通道：FC 为主，括号兜底**（2026-12-15）：qwen 端到端模型爱在回复文本里自带（动作）括号舞台指令，且**真的会念出声**（输出音频 ASR 复听实锤，人设禁止也不完全服从）；而引导它走 `perform_action` FC 工具则 transcript 零括号、动作全部经 FC 直发（不进音频）。因此人设动作规则与豆包一致（FC 主动作 + 严禁文本写括号），并把「输出格式铁律」前置到 instructions 顶部、session 温度压到 `qwenlive.temperature`（默认 0.4，实测默认温度下陪聊类人设 2/3 轮写括号且念出声，0.4 三轮零泄漏），`ActionTagStream(qwen=True)` 作兜底——万一仍泄漏括号，会从 `response.audio_transcript.delta` 流式剥离（半截扣留、收尾丢弃）并直发 Vidu type9，字幕只留干净口语。
- 人设：**完全由用户控制**（舞台设置抽屉「人设」→ `qwenlive.persona`，2026-12-15 起不再回落 `persona/qwen.md`；留空=一句极简兜底）；音色默认 Tina。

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
