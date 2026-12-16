"""豆包全双工语音(Seeduplex) × Vidu S2 数字人 —— 独立会话, 与舞台页互不影响。

链路:
  浏览器麦克风(16k s16le) → /api/duplex/ws → 豆包 WS(input_audio_buffer.append)
  豆包端到端(ASR+LLM+TTS 一体, Realtime 事件协议) →
    · response.output_audio.delta(24k s16le, base64) → 按实时节奏喂 Vidu 组件版 WS
      (Vidu 只负责口型渲染 + ARTC 推流, 音频由豆包合成)
    · response.output_text.delta → 剥 [动作:xx] 标签 → type9 动作 / 句级 type10 字幕

打断: 全双工判停由豆包自己完成; conversation.item.input_audio_transcription.started
(检测到用户开口)瞬间 → 喂流代号 +1 丢弃未播音频 + Vidu type7 冲掉已喂残帧,
新回复音频从零喂 —— 保证口型/声音不断片。

协议要点(官方 python3.7_duplex_demo 实测字段):
  · wss://openspeech.bytedance.com/api/v3/duplex/realtime/dialogue, 头 X-Api-Key
  · model 固定 "1.2.6.1"; 输入 pcm/16000(实时节奏); 输出 pcm_s16le/24000
  · 关麦须发 input_audio_mute.commit, 恢复发 input_audio_unmute.commit(否则服务端超时)
  · 主动让她说话: speech_text_buffer.append/commit(同一 speech_id)
  · 人设/音色/Key 走 config 的 duplex 段
"""
from __future__ import annotations

import asyncio
import base64
import json
import pathlib
import random
import re
import time

import websockets

from . import action_lib
from . import config as appconf
from .engine import build_component_body, active_avatar_option
from .vidu import client as vu
from .vidu import signaling

ROOT = pathlib.Path(__file__).resolve().parent.parent

DOUBAO_URL = "wss://openspeech.bytedance.com/api/v3/duplex/realtime/dialogue"

# 下行事件
E_SESSION_CREATED = "session.created"
E_SESSION_CLOSED = "session.closed"
E_ASR_STARTED = "conversation.item.input_audio_transcription.started"
E_ASR_DELTA = "conversation.item.input_audio_transcription.delta"
E_ASR_DONE = "conversation.item.input_audio_transcription.completed"
E_ASR_FAIL = "conversation.item.input_audio_transcription.failed"
E_TEXT_DELTA = "response.output_text.delta"
E_TEXT_DONE = "response.output_text.done"
E_AUDIO_STARTED = "response.output_audio.started"
E_AUDIO_DELTA = "response.output_audio.delta"
E_AUDIO_DONE = "response.output_audio.done"
E_RESPONSE_DONE = "response.done"
E_CANCELED = "response.canceled"
E_FC_DONE = "response.function_call_arguments.done"
E_ERROR = "error"

# 喂 Vidu: s16le/24k/mono = 48B/ms, 100ms 一块
CHUNK_BYTES = 4800
BYTES_PER_MS = 48

# 字幕断句(句级推 type10)
_SENT_RE = re.compile(r"([。！？!?…~;；\n]+)")

# 动作复位默认值(与舞台 action_llm 同源, 可被同名配置覆盖)
DEFAULT_RESET_AFTER_S = 6.0
DEFAULT_RESET_DESC = "双手自然放下，看着镜头说话"


def _log(what: str) -> None:
    print(f"[duplex] {time.strftime('%H:%M:%S')} {what}", flush=True)


class DuplexSession:
    """一场 = 1 个 Vidu 组件版会话 + 1 条豆包全双工 WS。舞台 Engine 完全不动。"""

    BUILD = "2026-11-26.duplex.v1"

    def __init__(self):
        self.phase = "idle"            # idle | creating | live | ended
        self.engine = "doubao"         # doubao | gpt   (gpt = gpt-live-1.1 WebRTC 直连)
        self.live_id = ""
        self.dialog_id = ""
        self.sig: signaling.ComponentSignaling | None = None
        self.rtc: dict = {}
        self.error = ""
        self.ended: dict | None = None
        self.started_at = 0.0
        self.user_text = ""            # 最近一句用户 ASR
        self._asr_cur = ""             # 当前句 ASR 缓冲(收尾即清, 防跨句累计)
        self._qwen_asr_base = ""       # qwen 转写累计快照基线(text+stash 增量用)
        self._fc_seen: set = set()     # gpt/qwen FC 去重(call_id/item_id/指纹)
        self._qws = None               # qwen WS 传输(仅需 API Key, 不用业务空间)
        self._qws_model = ""
        self._asr_t9_last = ""         # 最近一次发给 Vidu type9 的 ASR 文本(去重)
        self._asr_t9_ts = 0.0
        self._act_queue: list = []     # 动作导演排的待发动作队列(随语音节拍逐个 type9)
        self._act_gen = 0              # 动作剧本代次: 打断时+1, 迟到的流式解析发现换代即作废
        self._last_act_ts = 0.0
        self._act_gap = 2.5            # 两动作最小间隔(s), start() 从配置刷新
        self._act_gap_song = 6.0       # 唱歌期动作间隔(s), start() 从配置刷新
        self._song_last = ""           # 上一个唱歌动作(避免连续重复)
        self._music_last = ""          # 上一个放歌倾听动作(避免连续重复)
        self._music: dict = {"playing": False, "pending": False, "paused": False,
                             "idx": -1, "name": ""}
        self._music_kick_task: asyncio.Task | None = None
        self._asr_last_ts = 0.0
        self.reply_text = ""           # 最近一轮回复全文(已剥标签)
        self.speaking = False
        self.usage: dict = {}
        self._ui = None                # 浏览器 WS(同一时刻最多一个)
        self._dbws = None              # 豆包 WS
        self._recv_task: asyncio.Task | None = None
        self._q_recv_task: asyncio.Task | None = None
        self._feed_task: asyncio.Task | None = None
        self._pump_task: asyncio.Task | None = None
        self._reset_task: asyncio.Task | None = None
        self._aq: asyncio.Queue = asyncio.Queue(maxsize=600)
        self._fstats = {"underruns": 0, "underrun_ms": 0, "max_wait_ms": 0.0,
                        "fed_ms": 0, "queued_peak": 0,
                        "speech_underruns": 0, "speech_underrun_ms": 0}
        # 喂流探针(2026-11-26): 只统计不加工 —— underruns=配速器等料次数,
        # underrun_ms/max_wait_ms=等料时长(Vidu 断粮多久就卡多久)
        # speech_* 只统计"说话期间"的断粮(距上次喂出 <1.5s), 句间静音不算
        self._last_feed_ts = 0.0
        self._gen = 0                  # 喂流代号: 用户开口 +1, 旧代号未播音频全丢
        self._muted = False
        self._feed_gate = False        # 诊断闸门: True=掐断喂 Vidu 的音频(验证声音来源)
        self._tag_stream: action_lib.ActionTagStream | None = None
        self._reply_buf = ""           # 未断句的回复尾部
        self._acts_fired = 0           # 本轮已发动作数
        self._eid_n = 0
        self._closing = False
        self.sid = ""                  # 会话池编号(bridge 分配, 如 s1/s2)
        self._ui_lost_ts = time.time() # 无人看起始时刻(会话池 reaper 用)
        self._in_frames = 0
        self._in_bytes = 0

    # ---------- 配置 ----------

    def _conf(self) -> dict:
        return appconf.load().get("duplex") or {}

    def _instructions(self, engine: str = "") -> str:
        engine = engine or self.engine
        c = self._conf()
        txt = str(c.get("instructions") or "").strip()
        if engine == "qwen":
            # 2026-12-15: qwen 人设完全由用户控制(设置抽屉 → qwenlive.persona),
            # 不回落 persona/qwen.md 等项目内默认文件; 留空只用一句极简兜底。
            txt = (str((appconf.load().get("qwenlive") or {}).get("persona") or "").strip()
                   or "你是一位亲切自然的直播数字人, 用口语和观众聊天, 回答简短。")
        elif not txt:
            # 2026-12-06: gpt 引擎用 persona/samantha.md(电影《Her》的 Samantha 口吻);
            # 豆包维持 girlfriend.md(小玖)。2026-12-14: qwen 引擎用 qwen.md(缺省回落
            # girlfriend.md); samantha.md 缺失时也回落 girlfriend.md。
            name = "girlfriend.md"
            if engine == "gpt":
                name = "samantha.md"
            elif engine == "qwen":
                name = "qwen.md"
            pf = ROOT / "persona" / name
            if not pf.exists():
                pf = ROOT / "persona" / "girlfriend.md"
            try:
                txt = pf.read_text(encoding="utf-8")
            except Exception:
                txt = "你是一位亲切自然的直播数字人, 用口语和观众聊天, 回答简短。"
        # 形象二选一: 用当前形象的 chat_scene 替换人设里的"场景"段,
        # 聊天话术(喝咖啡/做饭)和画面形象保持一致。
        scene = str(active_avatar_option().get("chat_scene") or "").strip()
        if scene:
            txt, n = re.subn(r"# 场景（[^）]*）\n.*?(?=\n# )",
                             lambda _m: f"# 场景（视频画面里你俩都能看到）\n{scene}",
                             txt, count=1, flags=re.S)
            if n == 0:               # 人设里没有场景段就补一段
                txt = f"{txt}\n\n# 场景（视频画面里你俩都能看到）\n{scene}"
        if engine == "gpt":
            # gpt-live 级联: TTS 没有情绪参数, 语气=你写的文字本身。
            # 2026-12-04 用户反馈: gpt 听着总在"生气撒娇" → 嗔怪措辞降权+开心措辞强化。
            # 2026-12-06 用户要求: gpt 默认英语交流, 对方明确要求换语言才切。
            txt += (
                "\n\n## 语言默认（gpt 专用, 优先级高于人设里的多语言段）\n"
                "- 默认全程用英语交流：自然、口语化的英语，语气和活泼度跟中文人设保持一致。\n"
                "- 只有对方明确要求换语言（比如\"说中文\"\"speak Chinese\"\"用日语吧\"）才切换；"
                "切了以后对方不再提，就一直用下去。\n"
                "- 对方说中文但没让你换语言时，仍然用英语回，最多偶尔夹一个刚学的中文词逗趣，"
                "整句保持英语。\n"
                "- 不要每次都解释自己在用什么语言，切换要自然。"
                "\n\n## 语气基调提醒（gpt 专用, 重要）\n"
                "- 你的声音是文字转语音合成的，没有情绪开关——你写什么字，就是什么语气。\n"
                "- 每一句都用开心的写法：语气词\"呀、啦、哟、哦\"自然带一点，句尾上扬、"
                "多用感叹号，\"想你呀！\"\"真的假的！\"\"好呀！\"这种感觉。\n"
                "- 不要写\"哈哈哈、嘻嘻、嘿嘿\"这类笑声词（读出来很假；英语同理，"
                "不要写 hahaha、LOL、lmao），开心直接用措辞和语气表达就行。\n"
                "- 少用\"哼、讨厌、烦、切\"这类嗔怪词——只在他真的逗你、你们打闹时偶尔用；"
                "不满意就笑着说\"才不是呢\"，不要冷着脸说。\n"
                "- 不要用句号冷淡收尾，不要一个字两个字地回（\"嗯。\"\"哦。\"像在生气）；"
                "再短的回复也要带笑意。"
            )
            return txt
        if not self._actions_on():
            if engine == "qwen":
                txt = self._QWEN_FORMAT_RULE + "\n\n" + txt
            return txt
        names = action_lib.load_names()
        al = appconf.load().get("action_llm") or {}
        lib = "、".join(names[:60]) if names else "任意自然动作描述"
        if engine == "gpt":
            # gpt-live 网关不支持 session.tools(HTTP 400 unknown_parameter 实测),
            # 动作通道暂缺 → 不注入动作规则, 纯对话。
            return txt
        # ⚠ 端到端模型自己合成语音 —— 回复文本里写动作标记会被**念出来**。
        # qwen 实测(2026-12-15): 即使人设禁止, 它也爱在文本里写（动作）括号且真的
        # 念出声(输出音频 ASR 复听实锤); 而引导它走 perform_action FC 工具则
        # transcript 零括号、动作全部经 FC 直发(不进音频)。所以 qwen 与豆包一样
        # 走 FC 主动作; ActionTagStream(qwen=True) 保留作兜底(泄漏括号仍会剥离+出动作)。
        cap = int(al.get("max_per_reply", 2) or 2)
        if engine == "qwen":
            txt = self._QWEN_FORMAT_RULE + "\n\n" + txt
        # 2026-12-16 两轮实测教训(qwen 3.5-flash 端到端):
        # · 动作"怎么写"(拆解+示例句)放 instructions → 示例被当台词念出声
        # · 行为指令(用户要求动作→立即调工具)挪进工具描述 → 模型不看工具描述,
        #   FC 零调用, 退回文本写括号(日志实锤 动作(FC→type9) 归零)
        # 落点: 行为指令必须在 instructions(强权重), 写法示例只放工具描述。
        txt += (
            "\n\n## 动作规则(重要)\n"
            "- 你在直播镜头前, 有一个真实的身体。说话时可以配合内容做肢体动作。\n"
            "- 动作只有一条通道: 调用工具 perform_action, 把动作描述写进工具参数。"
            "参数怎么写(拆到身体部位+具体动作+先后步骤, 10~40字)按工具参数说明执行。\n"
            "- ⚠ 用户要求你做动作时(或话题适合配动作时): 第一反应就是调用 "
            "perform_action, 按要求写参数。台词里只自然地口语回应(答应、笑、哼一声), "
            "绝不要拒绝, 也绝不要只动嘴说 —— 更不许把动作过程写进台词。\n"
            f"- 每轮回复最多 {cap} 次动作, 大约每 "
            f"{int(al.get('chars_per_action', 25) or 25)} 字一次, 不要每句都做。\n"
            "- ⚠ 绝对不要在回复文本里写出任何动作、任何括号(全角（）/半角()都不行)、"
            "方括号或'动作'两个字 —— 那些会被你直接念出声, 是严重事故。"
            " 观众只想听你说的话本身。\n"
            "- 调用工具不影响你继续说话, 不用等工具结果。"
        )
        return txt

    # qwen 输出格式铁律: 必须放在 instructions 最顶部(陪聊类人设会把模型带向
    # 角色扮演圈"括号写动作"的习惯, 且端到端模型会把括号内容念出声 —— 2026-12-15
    # 输出音频 ASR 实锤; 配合 temperature 0.4 实测可控)
    _QWEN_FORMAT_RULE = (
        "【输出格式铁律(最高优先级, 任何时候都不得违反)】你的每一句话都会直接变成语音说给对方听。"
        "回复必须是纯口语, 严禁出现任何括号、星号或动作/表情的文字描述。"
        "肢体动作只能通过调用 perform_action 工具来表达, 调用工具不需要等待, 不影响你说话。"
    )

    def _persona_text(self) -> str:
        """人设原文(动作导演 LLM 的参考人设): 不带豆包动作规则 —— 那些是
        LLM 的 FC 指令, 对导演无意义。末尾追加 vidu.persona_extra(形体补充,
        2026-12-03 起不再传给 Vidu 的 persona 参数, 只喂给导演 LLM)。"""
        c = self._conf()
        txt = str(c.get("instructions") or "").strip()
        if not txt:
            try:
                txt = (ROOT / "persona" / "girlfriend.md").read_text(encoding="utf-8")
            except Exception:
                txt = "你是一位亲切自然的直播数字人, 用口语和观众聊天, 回答简短。"
        extra = (str(active_avatar_option().get("persona_extra") or "").strip()
                 or str((appconf.load().get("vidu") or {}).get("persona_extra") or "").strip())
        if extra:
            txt = f"{txt}\n\n# 形体设定(仅指导画面表现, 不要说出口)\n{extra}"
        return txt

    def _actions_on(self) -> bool:
        # 动作 FC 通道开关: config action_llm.fc_enabled (默认关)。
        # 开启后豆包全双工自己边说边调 perform_action 工具出动作(工具参数不会
        # 被念出来), 可与动作导演并存, 也可关掉导演(action.director.enabled=false)
        # 完全用模型自带动作 —— 省掉 recaption 那一路文本模型。
        # 2026-12-03 曾整体下线切换为 action.director; 现按需重开。
        return bool(((appconf.load().get("action_llm") or {}).get("fc_enabled")))

    async def _asr_to_vidu(self, txt: str) -> None:
        """动作导演(2026-12-03): 用户 ASR 收尾 → 决定数字人这轮回复配什么动作。
        ① 关键词快路径命中 → 单动作直发(0ms);
        ② 否则 recaption LLM 推理出 1~4 个动作描述排成队列, 由喂流节拍
           (_feeder 每帧检查)逐个 type9 下发 —— 回复多长动作铺多长,
           语音结束队列自然停摆。只占信令与后台任务, 与语音链路/喂流零耦合。
        开关: action.director.enabled。"""
        if self.phase != "live" or self.sig is None:
            return
        t = (txt or "").strip()
        if not t:
            return
        t = t[:120]
        now = time.time()
        if t == self._asr_t9_last and now - self._asr_t9_ts < 10:
            return                     # 同一句文本被两条路径收尾(gpt completed+idle flush), 去重
        self._asr_t9_last, self._asr_t9_ts = t, now
        d = (appconf.load().get("action") or {}).get("director") or {}
        # director.enabled 只关"动作导演本体"(快路径+recaption LLM), 放歌控制/唱歌
        # 检测在它之前且永远生效 —— 2026-12-04 动作改由全双工 FC(perform_action)。
        # ⚠ qwen 引擎一律不走导演(2026-12-16): 导演不知道用户要求了什么动作,
        #   只会从简单动作库排保守动作, 且与 FC 共享每轮上限先抢满 → FC 被丢弃
        #   (实锤: qwen 会话 type9 全是导演发的简单动作, FC→type9 零条)。
        #   qwen 的动作唯一来源=perform_action FC(它自己听懂要求自己写描述)。
        director_on = bool(d.get("enabled", True)) and self.engine != "qwen"
        # ⓪ 放歌控制(豆包专属): 播放/换一首/下一首/暂停/继续/停。
        #    "唱"字优先 —— 要求她唱的永远走唱歌路径, 不碰曲库。
        mint = self._music_intent(t)
        if mint:
            _log(f"🎵 放歌指令[{t[:20]}] → {mint}")
            await self._music_handle(mint)
            return
        # 放歌期间不再因"说了别的"停歌(2026-12-04): feeder 会把她聊天的真音频
        # 混进静音流, 边放歌边聊天; 只有显式暂停/停止(_music_intent)和"点歌"才停。
        # ① 关键词快路径: 命中即单动作直发, 不等 LLM(属动作导演, 受 enabled 管)
        if director_on:
            for pat, act in (d.get("fast_rules") or {}).items():
                try:
                    if re.search(str(pat), t, re.I):
                        self._act_queue = [str(act)]
                        _log(f"⚡ 动作快路径[{pat}] → {act}")
                        await self._fire_next_action()
                        return
                except re.error:
                    continue
        # ② 唱歌检测: 点歌类关键词 → 进唱歌动作池模式(她开口后随机持续下发, 不走 LLM)
        song_pat = str(d.get("song_pattern") or r"唱(歌|首|一|个)|会唱|唱[吧呀啊哦]|点歌|听你唱|sing")
        song = bool(re.search(song_pat, t, re.I)) and self.engine == "doubao"
        self._song_pending = song
        if song:
            _log(f"🎤 点歌[{t[:20]}] → 唱歌动作池模式(开口后按 {self._act_gap_song:.0f}s 随机下发)")
            # 放歌/待播中要点歌 → 先停歌: 她唱歌和系统放歌会撞在一起
            if self._music.get("playing") or self._music.get("pending"):
                await self._music_stop("要点歌")
            # 定场动作: 应答到开口前别让 Vidu 自由发挥出捂嘴笑, 直接立住"准备唱"的状态
            if not self._act_queue:
                self._act_queue = ["坐直身体清了清嗓子，准备好要开始唱了"]
                await self._fire_next_action()
            return
        # ③ LLM 推理动作剧本(流式: 动作字符串边到边发, 第一个不等整个数组)
        if not director_on:
            return                  # 动作导演已关: 动作全靠全双工 FC(perform_action)
        gen = self._act_gen
        try:
            await self._direct_actions(t, d, gen)
        except Exception as e:
            _log(f"⚠ 动作导演推理失败: {type(e).__name__}: {str(e)[:120]}")

    async def _direct_actions(self, user_txt: str, d: dict, gen: int) -> list:
        """流式调 recaption 推理动作序列, 边流边解析边下发, 压首动作延迟。

        - 每解析出一个完整动作字符串立即入队; 第一个动作不等数组流完直接 type9
        - reasoning_effort: recaption 3.4 系始终思考(无法关), 3.1-turbo 支持 none
          (实测 none 首动作 ~1.3s 最快; 3.4 系配 low 首动作 ~1.6s, 质量略好)
        - max_tokens 给足 800: 思考走 reasoning_content 也计 token, 给小了正文为空
        - gen=动作剧本代次, 打断(speech_started)后 +1, 迟到的解析结果作废
          (点歌走唱歌动作池, 不进这里)
        返回最终完整动作列表。"""
        vconf = appconf.load().get("vidu") or {}
        key = str(vconf.get("api_key") or "").strip()
        if not key:
            raise RuntimeError("vidu.api_key 未配置")
        base = str(d.get("base_url") or "https://api.vidu.com").rstrip("/")
        model = str(d.get("model") or "recaption3.1-turbo")
        names = action_lib.load_names()
        lib_hint = ("、".join(names[:20]) + "(可在此基础上自由发挥)") if names else "自然上半身动作"
        sys_p = (
            "你是数字人直播的动作导演。数字人正坐着和观众全双工语音聊天, 你根据观众刚说的话"
            "和数字人的人设, 安排她这轮说话时配的动作。她只露出上半身(坐姿), 动作必须是镜头里看得见的上半身动作。\n"
            "动作以手部/手臂为主(如: 挥手、比心、拍手、摆手、指着镜头、双手摊开、捂胸口), "
            "肩部/躯干为辅(前倾、后仰、耸肩、随节奏摇晃); 头部动作(点头/歪头)每个剧本最多1个, "
            "严禁安排的动作全是头部动作。她的发型/穿着以人设为准, 可以拨碎发、撩头发、扶一下丸子头, "
            "也可以轻抚细项链。\n"
            "⚠ 铁律: 严禁任何拿取、使用道具的动作 —— 杯子、碗、锅铲、瓶子、盆栽、书本、手机等"
            "画面里的一切物品都不许碰, 手不得离开身体去拿任何东西; 只允许身体自身的动作"
            "(手势/手臂/肩/头/表情/拨头发/抚项链/整理衣物), 可以空手遥指远处, 但绝不接触任何物品。\n"
            f"惯用动作参考: {lib_hint}。\n"
            + ("她会唱歌(豆包支持唱歌): 偶尔可以清唱一小段; 平时聊天不要主动唱歌。\n"
               if self.engine == "doubao" else "")
            + "只输出一个 JSON 字符串数组: 1~4 个动作, 按发生顺序, 每个是不超过30字的具体动作描述;"
              "内容平淡或不需要动作时输出 []。不要输出数组以外的任何文字。"
        )
        usr = (f"# 人设(摘要)\n{self._persona_text()[:1500]}\n\n"
               f"# 她上一轮说的\n{(self.reply_text or '')[-200:]}\n\n"
               f"# 观众刚说\n{user_txt}")
        mx = int(d.get("max_actions") or 4)
        body = {
            "model": model,
            "messages": [{"role": "system", "content": sys_p},
                         {"role": "user", "content": usr}],
            "stream": True, "temperature": 0.3, "max_tokens": 800,
            "reasoning_effort": str(d.get("reasoning_effort") or "none"),
        }
        acts: list = []
        seen = 0
        obj_mode = None      # 3.1-turbo 常无视"字符串数组"要求, 输出自家 {"action":..,"duration":..} 格式
        import httpx
        async with httpx.AsyncClient(timeout=float(d.get("timeout_s") or 6.0)) as cli:
            async with cli.stream("POST", f"{base}/v2/chat/completions", json=body,
                                  headers={"Authorization": f"Bearer {key}"}) as r:
                if r.status_code >= 400:
                    raw = (await r.aread()).decode("utf-8", "replace")
                    raise RuntimeError(f"HTTP {r.status_code}: {raw[:150]}")
                content = ""
                async for ln in r.aiter_lines():
                    if not ln.startswith("data:"):
                        continue
                    p = ln[5:].strip()
                    if p == "[DONE]":
                        break
                    try:
                        j = json.loads(p)
                    except Exception:
                        continue
                    delta = ((j.get("choices") or [{}])[0].get("delta") or {})
                    c = delta.get("content")
                    if not c:
                        continue
                    content += c
                    if len(acts) >= mx:
                        continue
                    # 增量解析: 已闭合的动作字符串(转义安全), 逐个入队下发
                    # 3.1-turbo 常无视"字符串数组"要求, 输出自家 {"action":..,"duration":..}
                    # 格式: 对象模式一旦匹配到就锁定; 普通模式过滤 key 名和 "2s" 类时长值
                    obj = re.findall(r'"action"\s*:\s*"((?:[^"\\]|\\.)*)"', content)
                    if obj:
                        obj_mode = True
                        cur = obj
                    elif not obj_mode:
                        cur = [s for s in re.findall(r'"((?:[^"\\]|\\.)*)"', content)
                               if s not in ("action", "duration", "expression", "type")
                               and not re.fullmatch(r"\d+(?:\.\d+)?m?s", s)]
                    while seen < len(cur) and len(acts) < mx:
                        a = str(cur[seen]).strip()[:40]
                        seen += 1
                        if not a or a in acts:
                            continue
                        acts.append(a)
                        if self._act_gen != gen:
                            return acts          # 已被打断, 剩余作废
                        if len(acts) == 1:
                            self._act_queue = [a]
                            await self._fire_next_action()   # 首动作立刻发
                        else:
                            self._act_queue.append(a)        # 后续交给喂流节拍
        if acts:
            _log(f"🎬 动作剧本({len(acts)}个): {' / '.join(acts)}")
            await self._broadcast({"type": "act_plan", "actions": list(acts)})
        return acts

    # 道具禁令(2026-12-03): 只允许身体自身动作, 碰物品的一律拦下不发。
    # 注意"话筒"不拦 —— 唱歌池的"握拳当话筒/手当话筒"是徒手动作。
    _PROP_PAT = re.compile(
        r"杯|碗|锅|铲|端|拧|掀|调料|瓶|盆栽|多肉|香薰|书|手机|道具")
    # 唱歌模式专用(2026-12-04): 捂嘴/掩嘴/偷笑/飞吻/托腮类动作在唱歌状态下
    # 看着全是"捂嘴笑", 一律不发 —— 唱歌只发身体律动和手在胸前的投入动作。
    _SONG_BAN_PAT = re.compile(r"捂|掩|偷笑|笑场|飞吻|噗嗤|托腮|话筒")

    async def _fire_next_action(self, src: str = "导演") -> None:
        """发队列里的下一个动作(type9)。由 _asr_to_vidu(第一个)和 _feeder 节拍调用。
        src=真实来源(导演/FC 不走这里; 唱歌池/听歌池/闲置池), 日志要能区分通道 ——
        2026-12-16 曾因统一打"动作导演"前缀把闲置池动作误诊成导演 LLM 还在发。"""
        if self.phase != "live" or self.sig is None:
            return
        act = ""
        while self._act_queue:
            cand = str(self._act_queue.pop(0) or "").strip()
            if cand and self._song_mode and self._SONG_BAN_PAT.search(cand):
                _log(f"🚫 唱歌中动作不合适已拦截: {cand}")
                cand = ""
            if cand and not self._PROP_PAT.search(cand):
                act = cand
                break
            if cand:
                _log(f"🚫 动作含道具已拦截: {cand}")
        if not act:
            return
        self._last_act_ts = time.time()
        try:
            await self.sig.send_input_text(act)
            _log(f"🎬 动作({src}→type9): {act}")
            await self._broadcast({"type": "action", "text": act})
        except Exception as e:
            _log(f"⚠ 动作发送失败: {e}")

    async def _fire_pool_action(self, pool: list, last_attr: str, src: str = "闲置池") -> None:
        """从动作池随机发一个小动作(type9), 避免与上一个重复。唱歌池/闲置池共用。"""
        pool = [str(a).strip() for a in (pool or []) if str(a).strip()]
        if not pool or self.phase != "live" or self.sig is None or self._act_queue:
            return
        last = getattr(self, last_attr, "")
        cand = [a for a in pool if a != last] or pool
        act = random.choice(cand)
        setattr(self, last_attr, act)
        self._act_queue = [act]
        await self._fire_next_action(src)

    # ---------- 放歌(2026-12-04, 豆包专属): 曲库本地 music/, 前端直接播 ----------
    # 与"让她唱"严格区分: 文本含 唱/点歌/听你唱 → 豆包自己唱(song_pattern);
    # 播放/放一首歌/来首歌/听歌 → 系统放曲库, 她闭口听歌(喂静音流+摇摆动作)。

    _MUSIC_EXTS = (".mp3", ".wav", ".flac", ".m4a", ".ogg", ".aac")

    def _music_list(self) -> list:
        m = appconf.load().get("music") or {}
        d = pathlib.Path(__file__).resolve().parent.parent / str(m.get("dir") or "music")
        try:
            return sorted(p.name for p in d.iterdir()
                          if p.is_file() and p.suffix.lower() in self._MUSIC_EXTS)
        except Exception:
            return []

    def _music_intent(self, t: str) -> str:
        """ASR 文本 → 放歌控制意图: pause/resume/stop / ''(其他)。
        放歌/换歌 2026-12-04 起走 FC(play_music 工具, 模型自己调用, 歌名经工具
        结果回到她嘴里); 这里只保留纯控制的快路径。她被要求"唱"(song_pattern
        命中)时永远不算放歌 —— 唱歌优先。"""
        if self.engine != "doubao":
            return ""
        m = appconf.load().get("music") or {}
        if not m.get("enabled", True):
            return ""
        d = ((appconf.load().get("action") or {}).get("director") or {})
        if re.search(str(d.get("song_pattern") or r"唱(歌|首|一|个)|会唱|唱[吧呀啊哦]|点歌|听你唱|sing"), t, re.I):
            return ""                       # 要求她唱 → 豆包直接唱, 不放曲库
        if re.search(r"暂停|先别放|停一下别放", t):
            return "pause"
        if self._music.get("paused") and re.search(r"继续|恢复", t):
            return "resume"                 # 暂停中说"继续" → 接着放
        if re.search(r"继续(播|放)|接着(播|放)|恢复播放", t):
            return "resume"
        if re.search(r"别放了|不听了|停止播放|关掉(音乐|歌)|不要放了", t):
            return "stop"
        return ""

    async def _music_handle(self, cmd: str) -> None:
        if cmd == "pause":
            self._music["paused"] = True
            await self._broadcast({"type": "music", "cmd": "pause"})
            _log("🎵 音乐暂停")
        elif cmd == "resume":
            self._music["paused"] = False
            await self._broadcast({"type": "music", "cmd": "resume"})
            _log("🎵 音乐继续")
        elif cmd == "stop":
            await self._music_stop("用户叫停")

    async def _music_fc_play(self) -> str:
        """play_music 工具(FC): 选下一首 → 等她的答应说完 → 前端起播+静音流。
        返回歌名作为工具结果回给模型 —— 她由此"知道"正在放什么。pending 期间
        重复调用幂等(同一首, 不换曲)。"""
        # 护栏: 她被要求"唱"(song_pending/唱歌中)时误调 play_music → 拒绝并纠正。
        # 2026-12-04 实测: 用户"给我唱首歌"她调了放歌工具 —— 工具结果纠正她直接开口唱。
        if self._song_pending or self._song_mode:
            _log("🎵 FC play_music 在点歌语境被拒(她该亲口唱)")
            return "观众是想听你亲口唱，不是放曲库——不要调用这个工具，直接开口唱给他听。"
        tracks = self._music_list()
        if not tracks:
            _log("🎵 FC play_music 但曲库为空(music/ 目录没有音频文件)")
            await self._broadcast({"type": "music", "cmd": "empty"})
            return ""
        if self._music.get("pending"):      # ASR/FC 双触发去重
            title, _ = self._music_title(str(self._music.get("name") or ""))
            return title
        was_playing = bool(self._music.get("playing"))
        idx = (int(self._music.get("idx", -1)) + 1) % len(tracks)   # 轮换选曲
        name = tracks[idx]
        title, artist = self._music_title(name)
        self._music = {"playing": False, "pending": True, "paused": False,
                       "idx": idx, "name": name}
        if was_playing:                     # 换曲: 旧的立刻停(她答应期静场, 新歌随后起)
            await self._broadcast({"type": "music", "cmd": "stop"})
        # 歌名同时写进 instructions(双保险): 工具结果给她这轮对话用,
        # instructions 让她后续闲聊(这是什么歌)也对得上
        await self._music_sync_session()
        self._music_kick_task = asyncio.create_task(self._music_kick())
        _log(f"🎵 FC 选中: {name} (等她答应完起播)")
        return title

    async def _music_kick(self) -> None:
        """等她这轮口头答应说完 → 正式起播(前端播音 + feeder 切静音流)。
        判定"说完": 她开口过、且此后连续 quiet_s 秒没有声音 —— 不能用"开口过
        之后任一停顿"判定: 豆包说话句间有微停顿(speaking 瞬时抖 False),
        旧逻辑会话说到一半就起播把后半句作废(2026-12-04 用户实测)。"""
        quiet_s = float((appconf.load().get("music") or {}).get("quiet_s") or 1.5)
        cap = time.time() + float((appconf.load().get("music") or {})
                                  .get("start_ack_wait_s") or 15)
        t0, spoke, quiet_since = time.time(), False, None
        while time.time() < cap and self.phase == "live":
            if self.speaking:
                spoke = True
                quiet_since = None
            elif spoke:
                if quiet_since is None:
                    quiet_since = time.time()
                elif time.time() - quiet_since >= quiet_s:
                    break               # 说完且安静够 quiet_s → 真的完了
            elif time.time() - t0 > 3:
                break                   # 她没接话, 3s 后直接放
            await asyncio.sleep(0.1)
        if self.phase != "live" or not self._music.get("pending"):
            return
        await asyncio.sleep(0.5)            # 留个尾音再起音乐
        if self.phase != "live" or not self._music.get("pending"):
            return
        self._music["pending"] = False
        self._music["playing"] = True
        self._gen += 1                      # 作废残余语音代次
        while True:
            try:
                self._aq.get_nowait()
            except asyncio.QueueEmpty:
                break
        from urllib.parse import quote
        name = str(self._music.get("name") or "")
        await self._broadcast({"type": "music", "cmd": "play",
                               "url": f"/music/{quote(name)}", "name": name})
        _log(f"🎵 开始放歌: {name} (FC选中·她已知歌名 | 喂Vidu静音流+倾听动作)")

    async def _music_stop(self, why: str) -> None:
        if self._music.get("playing") or self._music.get("pending"):
            _log(f"🎵 音乐停止({why})")
        if self._music_kick_task is not None and not self._music_kick_task.done():
            self._music_kick_task.cancel()
        self._music = {"playing": False, "pending": False, "paused": False,
                       "idx": int(self._music.get("idx", -1)), "name": ""}
        await self._broadcast({"type": "music", "cmd": "stop"})
        await self._music_sync_session()    # 清掉她 instructions 里的播放状态

    @staticmethod
    def _music_title(name: str) -> tuple:
        """文件名 → (歌名, 歌手): "周杰伦-青花瓷.mp3" → ("青花瓷", "周杰伦")。"""
        stem = re.sub(r"\.(mp3|wav|flac|m4a|ogg|aac)$", "", name or "", flags=re.I)
        parts = [p.strip() for p in re.split(r"[-–—_]", stem) if p.strip()]
        if len(parts) >= 2:
            return parts[-1], "".join(parts[:-1])
        return (stem or "一首歌"), ""

    def _music_now_line(self) -> str:
        """播放状态 → 追加进豆包 instructions 的一段(停歌时为空 = 无痕清除)。"""
        if not (self._music.get("playing") or self._music.get("pending")):
            return ""
        title, artist = self._music_title(str(self._music.get("name") or ""))
        paused = "（已暂停）" if self._music.get("paused") else ""
        by = f"（{artist}唱的）" if artist else ""
        return ("\n\n# 音乐播放状态(系统实时维护)\n"
                f"- 系统正在给观众播放歌曲《{title}》{by}{paused}，音乐是系统放的，"
                "你绝对不要自己把这首歌唱出来。\n"
                "- 音乐播放期间观众照常和你聊天，你也正常回应（可以边听边聊，音量不用"
                "迁就音乐），不要说\"那我把音乐停了\"这类话——音乐由系统控制，不用你管。\n"
                f"- 观众说\"换一首/下一首\"时调用 play_music 工具(每次调用自动放下一首)，"
                f"答应时可以自然提到刚放的《{title}》；聊到音乐话题也可以自然说起它。"
                f"\"暂停/继续/停止\"系统会自动处理，你答应一声就行。"
                "只有观众明确让你\"唱\"的时候，你才亲口唱。")

    async def _music_sync_session(self) -> None:
        """当前播放状态 → 豆包 session.update(instructions), 让她知道正在放什么歌。"""
        if self.engine != "doubao" or self._dbws is None or self.phase != "live":
            return
        try:
            await self._dbws.send(json.dumps(
                {"type": "session.update", "event_id": self._eid(),
                 "session": {"instructions": self._instructions() + self._music_now_line()}},
                ensure_ascii=False, separators=(",", ":")))
        except Exception as e:
            _log(f"⚠ 音乐状态同步失败: {type(e).__name__}: {e}")

    async def music_client_cmd(self, cmd: str) -> None:
        """前端回报: ended=自然播完 / error=播放出错。"""
        if cmd == "ended":
            await self._music_stop("播完了")
        elif cmd == "error":
            await self._music_stop("播放出错")


    def _tools(self) -> list:
        # 2026-12-04: play_music(豆包专属放歌) + perform_action(动作 FC, 开关
        # action_llm.fc_enabled, 默认关)。perform_action 的处理在 _handle_fc
        # 的 legacy 分支: 参数是动作描述 → 直接 type9 下发。
        # 2026-12-14: qwen 原生支持 FC(官方 session.tools) → 与豆包同套工具;
        # qwen 用嵌套 function 结构, 转换见 _tools_qwen()。
        if self.engine not in ("doubao", "qwen"):
            return []
        tools: list = []
        if self._actions_on():
            tools.append({
                "type": "function",
                "name": "perform_action",
                # 2026-12-16: 动作"怎么写"的引导全在这里(instructions 不再放,
                # 否则端到端模型会把详细动作描述当台词念出来)。工具描述不进语音。
                "description": ("做肢体动作/表情。说话时想配合手势、动作或表情就调用, "
                                "动作只通过本工具表达, 绝不写进你说的话里。"
                                "用户要求你做动作时要顺从配合, 立即按要求做出来, "
                                "不要拒绝也不要只动嘴说; 话题适合时也可以主动配动作, "
                                "动作的风格和尺度跟随你的人设。"
                                "调用后不用等结果, 继续说话。"),
                "parameters": {
                    "type": "object",
                    "properties": {"description": {
                        "type": "string",
                        "description": ("一句具体的动作描述, 10~40 字, 只写动作本身"
                                        "(不是台词)。必须明确身体哪个部位做哪个具体"
                                        "动作, 复合动作按先后拆解成步骤; 不能只写笼统"
                                        "的动作名。例: '双手伸到胸前, 用手指一颗颗解开"
                                        "衬衫扣子' 而不是只写 '脱衣服'")}},
                    "required": ["description"],
                },
            })
        m = appconf.load().get("music") or {}
        if m.get("enabled", True):
            tools.append({
                "type": "function",
                "name": "play_music",
                "description": ("播放曲库里的音乐给观众听(注意: 音乐由系统播放, 不是你唱)。"
                                "观众说\"放首歌/播放音乐/来首歌/换一首\"时调用; 每次调用自动播放"
                                "下一首。⚠ 观众让你\"唱\"(想听你亲口唱)时绝不调用这个工具, "
                                "直接开口唱。暂停、继续、停止也不用这个工具。"),
                "parameters": {"type": "object", "properties": {}, "required": []},
            })
        return tools

    def _eid(self) -> str:
        self._eid_n += 1
        return f"e{self._eid_n}"

    # ---------- 状态 ----------

    def status(self) -> dict:
        return {"phase": self.phase, "build": self.BUILD, "engine": self.engine,
                "sid": self.sid or None,
                "live_id": self.live_id or None, "dialog_id": self.dialog_id or None,
                "elapsed": int(time.time() - self.started_at) if self.phase == "live" else 0,
                "speaking": self.speaking, "muted": self._muted,
                "user_text": self.user_text, "reply_text": self.reply_text,
                "usage": self.usage or None,
                "feed": dict(self._fstats),
                "in_audio": {"frames": self._in_frames,
                             "kb": round(self._in_bytes / 1024, 1)},
                "ws": self.sig.stats() if self.sig else None,
                "ui_connected": self._ui is not None,
                "voice": self._conf().get("voice", ""),
                "ended": self.ended, "error": self.error}

    # ---------- 广播(→ 浏览器) ----------

    async def _broadcast(self, ev: dict) -> None:
        ev = {"ts": time.time(), **ev}
        ws = self._ui
        if ws is None:
            return
        try:
            await ws.send_text(json.dumps(ev, ensure_ascii=False))
        except Exception:
            pass    # 页面关了/断网: 不影响主链路

    def attach(self, ws) -> None:
        if self._ui is not None and self._ui is not ws:
            try:
                asyncio.create_task(self._ui.close())
            except Exception:
                pass
        self._ui = ws
        self._ui_lost_ts = None          # 有人看 → 不回收

    def detach(self, ws) -> None:
        if self._ui is ws:
            self._ui = None
            self._ui_lost_ts = time.time()   # 无人看 → 记时, reaper 3 分钟后回收
            asyncio.create_task(self._mic_off_silent())

    async def _mic_off_silent(self) -> None:
        """页面断开: 告诉豆包静音(模型依赖上行音频保活, 不发帧会触发超时)。"""
        try:
            await self.set_mic(False)
        except Exception:
            pass

    # ---------- 浏览器入口 ----------

    async def on_browser_audio(self, data: bytes) -> None:
        """浏览器上行音频:
        · doubao 模式 = 麦克风 16k → 转发给豆包(input_audio_buffer.append)
        · gpt/qwen 模式 = 网关回传的"她的声音" 24k → 直接进 Vidu 喂流队列
          (麦克风走 WebRTC 直达网关, 不经过服务器)"""
        if not data:
            return
        self._in_frames += 1
        self._in_bytes += len(data)
        if self.phase != "live":
            return
        if self.engine == "qwen" and self._qws is not None:
            # qwen WS 传输: 豆包式管道 —— 麦克风经桥转发, 她的声音走
            # response.audio.delta 回来(不经 on_browser_audio)
            if self._muted:
                return
            if self._in_frames == 1:
                _log(f"… qwen WS 麦克风上行开始: {len(data)}B/帧 muted={self._muted}")
            try:
                await self._qws.send(json.dumps(
                    {"type": "input_audio_buffer.append",
                     "audio": base64.b64encode(data).decode("ascii")}, separators=(",", ":")))
            except Exception as e:
                _log(f"⚠ 音频上行失败(qwen WS): {type(e).__name__}: {e}")
            return
        if self.engine in ("gpt", "qwen"):
            try:
                self._aq.put_nowait((self._gen, data))
            except asyncio.QueueFull:
                self._fstats["queue_drops"] = self._fstats.get("queue_drops", 0) + 1
            return
        if self._dbws is None or self._muted:
            return
        try:
            await self._dbws.send(json.dumps(
                {"type": "input_audio_buffer.append",
                 "audio": base64.b64encode(data).decode("ascii")}, separators=(",", ":")))
        except Exception as e:
            _log(f"⚠ 音频上行失败: {type(e).__name__}: {e}")

    # ---------- GPT WebRTC(gpt-live-1.1) / Qwen WebRTC(qwen-omni-realtime) ----------

    async def sdp_exchange(self, offer_sdp: str) -> str:
        """浏览器 offer → answer。Key 只在服务器, 不进浏览器。"""
        if self.engine == "qwen":
            return await self._qwen_exchange(offer_sdp)
        return await self._gpt_exchange(offer_sdp)

    def _tools_qwen(self) -> list:
        """qwen 的 FC 工具定义: 官方 schema 是嵌套结构
        {"type":"function","function":{name,description,parameters}}
        (与豆包的平铺 {type,name,description,parameters} 不同, 见 client-events 文档)。"""
        out = []
        for t in self._tools():
            out.append({"type": "function", "function": {
                "name": t.get("name") or "",
                "description": t.get("description") or "",
                "parameters": t.get("parameters") or {"type": "object", "properties": {}}}})
        return out

    async def _qwen_exchange(self, offer_sdp: str) -> str:
        """阿里云百炼 Qwen-Omni-Realtime(海外=新加坡 ap-southeast-1):
        一步式 POST https://{workspace}.{region}.maas.aliyuncs.com/api/v1/webrtc/realtime
        ?model=xx, 请求体=offer SDP(application/sdp), 响应=answer SDP(200 纯文本)。
        会话参数(人设/音色/VAD/工具/用户语音转写)由浏览器在收到服务端 "txt"
        DataChannel 首条消息后经 session.update 下发 —— 配置文本经
        /api/duplex/sdp 响应带回页面, key/人设不落浏览器之外的缓存。"""
        import httpx
        q = appconf.load().get("qwenlive") or {}
        ws_id = str(q.get("workspace") or "").strip()
        key = str(q.get("api_key") or "").strip()
        if not key or not ws_id:
            raise RuntimeError("未配置 qwenlive.api_key / qwenlive.workspace")
        region = str(q.get("region") or "ap-southeast-1").strip()
        model = str(q.get("model") or "qwen3.8-omni-flash-realtime").strip()
        voice = str(q.get("voice") or "Tina").strip()
        px = str(q.get("proxy") or "").strip()
        url = f"https://{ws_id}.{region}.maas.aliyuncs.com/api/v1/webrtc/realtime"
        ckw = {"proxy": px} if px else {}
        async with httpx.AsyncClient(timeout=30.0, **ckw) as cli:
            r = await cli.post(url, params={"model": model}, content=offer_sdp,
                               headers={"Authorization": f"Bearer {key}",
                                        "Content-Type": "application/sdp"})
        if r.status_code >= 400:
            raise RuntimeError(f"qwen WebRTC 信令失败 HTTP {r.status_code}: {r.text[:300]}")
        answer = (r.text or "").strip()
        if "v=0" not in answer:
            raise RuntimeError(f"qwen 响应不是 answer SDP: {answer[:150]}")
        # 交给浏览器的 session.update 配置(在 /api/duplex/sdp 响应里带回)
        self.qwen_cfg = {
            "instructions": self._instructions("qwen"),
            "tools": self._tools_qwen(),
            "voice": voice,
            # server_vad: WebRTC 只支持 VAD 模式; semantic_vad_ec 更易打断, 先用
            # 官方示例参数, 效果不对再换 {"type":"semantic_vad_ec"}
            "turn_detection": {"type": "server_vad", "threshold": 0.5,
                               "silence_duration_ms": 800},
            # 低 temperature 显著提高对"纯口语、不写括号动作"格式规则的服从
            # (2026-12-15 实测: 默认温度下陪聊人设 2/3 轮写（动作）且念出声;
            #  0.4 三轮零泄漏且 FC 正常、语气仍有变化)
            "temperature": float((appconf.load().get("qwenlive") or {}).get("temperature", 0.4)),
            # 用户语音转写(音乐控制/点歌/导演全靠它): 固定 qwen3-asr-flash-realtime
            "input_audio_transcription": {"model": "qwen3-asr-flash-realtime"},
        }
        _log(f"🤝 qwen-omni SDP 交换完成 model={model} voice={voice} "
             f"tools={[t['function']['name'] for t in self.qwen_cfg['tools']]}")
        return answer

    async def _gpt_exchange(self, offer_sdp: str) -> str:
        """浏览器 offer → answer。Key 只在服务器, 不进浏览器。
        人设/音色/采样参数在这里注入 session。按 base_url 自动识别后端:
        · 官方 OpenAI(api.openai.com): ①POST /v1/realtime/sessions(session 配置)
          拿 ephemeral client_secret → ②POST /v1/realtime?model=xx 用临时密钥换
          answer SDP。② 走 https 默认证书校验。
        · 代理网关(gpt-live 中转): 一步 POST /v1/live/sessions。"""
        g = appconf.load().get("gptlive") or {}
        base = str(g.get("base_url") or "https://api.openai.com").rstrip("/")
        key = str(g.get("api_key") or "").strip()
        session: dict = {"model": str(g.get("model") or "gpt-realtime")}
        v = str(g.get("voice") or "").strip()
        if v:
            # 音色(2026-12-03 按"(较新)多语言音色名单"全量枚举复核): GA schema 是
            # session.audio.output.voice; 旧写法 session.voice / session.audio.voice /
            # session.tts 都会被 unknown_parameter 拒收。
            # 实测全部存在(33个):
            # · 英语线: alloy ash ballad beacon cedar cinder coral delta echo gleam
            #           meridian quartz ripple sage shimmer stone verse vesper willow marin
            # · 多语言线: bossa(葡) brise(法) destello(西) flitz(德) harema(日) juni(德)
            #             luciernaga(西) nira(印地) noeul(韩) nuri(德) shida(日)
            #             sillage(法) tempo(葡)
            session["audio"] = {"output": {"voice": v}}
        _log(f"🔊 GPT会话注入: model={session['model']} voice={v or '(网关默认)'}")
        # 2026-12-06 官方文档(developers.openai.com/api/docs/guides/live-conversations)
        # 确认: session.instructions 就是人设字段(上限 16,384 tokens), 官方 API 已接受
        # 并在 session.started 里回显(实测)。再加双保险: 桥把人设文本随 SDP 响应下发
        # 给浏览器; 若 DC 里 session.started 回显 instructions 为空(偶发丢弃), 浏览器
        # 用 session.instructions.append(delegation_id=null —— 官方文档
        # "Use null for session-wide context"; 单条 content ≤500 tokens)分块补注,
        # 该路径已端到端实测生效(PINEAPPLE 标记实验)。
        self.gpt_persona = ""
        if self._conf().get("instructions") or (ROOT / "persona" / "samantha.md").exists():
            self.gpt_persona = self._instructions("gpt")
            session["instructions"] = self.gpt_persona
        # ⚠ 代理网关不收 session.tools(2026-11-26)→ 不发工具, 动作通道暂缺;
        #   另: 代理网关拒收顶层 model 字段(unknown field "model"), 别加。
        import httpx
        px = str(g.get("proxy") or "").strip()
        ckw = {"proxy": px} if px else {}
        is_official = "api.openai.com" in base
        # 端点选择(2026-12-02 官方实测):
        # · gpt-live-* 系列(Live API, 最新): 一步式 POST /v1/live/sessions ——
        #   官方与代理网关同构, 带主 key + session{model,...} + transport.sdp
        # · gpt-realtime-* 系列(上一代 GA): 两步 client_secrets(拿 ek_ 临时密钥)
        #   → /v1/realtime/calls(Bearer ek + SDP)。旧 /v1/realtime?model= 已退役。
        one_step = (not is_official) or session["model"].startswith("gpt-live")
        if one_step:
            for k in ("temperature", "top_p", "max_tokens"):
                if g.get(k) is not None:
                    session[k] = g[k]
            payload = {"session": session,
                       "transport": {"type": "webrtc", "sdp": offer_sdp}}
            async with httpx.AsyncClient(verify=not is_official, timeout=30.0, **ckw) as cli:
                r = await cli.post(f"{base}/v1/live/sessions", json=payload,
                                   headers={"Authorization": f"Bearer {key}",
                                            "Content-Type": "application/json"})
            if r.status_code >= 400:
                raise RuntimeError(f"gpt-live 会话创建失败 HTTP {r.status_code}: {r.text[:300]}")
            data = r.json()
            answer = (data.get("transport") or {}).get("sdp") or ""
            if not answer:
                raise RuntimeError(f"gpt-live 响应缺 transport.sdp: {json.dumps(data, ensure_ascii=False)[:200]}")
            self.dialog_id = str(data.get("id") or data.get("session", {}).get("id") or "") or self.dialog_id
            _log(f"🤝 gpt-live SDP 交换完成 id={self.dialog_id}")
            return answer
        # ---- 官方 gpt-realtime 系列: 两步 ----
        if not key:
            raise RuntimeError("未配置 gptlive.api_key(官方 OpenAI 的 sk- key, 设置抽屉可填)")
        o_session = {"type": "realtime", **session}
        if g.get("max_tokens") is not None:
            o_session.pop("max_tokens", None)
            o_session["max_output_tokens"] = g["max_tokens"]
        async with httpx.AsyncClient(timeout=30.0, **ckw) as cli:
            r = await cli.post(f"{base}/v1/realtime/client_secrets", json={"session": o_session},
                               headers={"Authorization": f"Bearer {key}",
                                        "Content-Type": "application/json"})
            if r.status_code >= 400:
                raise RuntimeError(f"OpenAI client_secrets 失败 HTTP {r.status_code}: {r.text[:300]}")
            data = r.json()
            # 响应兼容两种形态: 新版 value 在顶层, 旧版在 client_secret.value
            ek = (str(data.get("value") or "").strip()
                  or str((data.get("client_secret") or {}).get("value") or "").strip())
            self.dialog_id = str((data.get("session") or {}).get("id") or "") or self.dialog_id
            if not ek:
                raise RuntimeError("OpenAI 响应缺 client_secret.value: "
                                   + json.dumps(data, ensure_ascii=False)[:200])
            r2 = await cli.post(f"{base}/v1/realtime/calls", content=offer_sdp,
                                headers={"Authorization": f"Bearer {ek}",
                                         "Content-Type": "application/sdp"})
            if r2.status_code >= 400:
                raise RuntimeError(f"OpenAI SDP 交换失败 HTTP {r2.status_code}: {r2.text[:300]}")
            answer = r2.text
        _log(f"🤝 OpenAI realtime SDP 交换完成 id={self.dialog_id}")
        return answer

    async def _handle_ui_event(self, data: dict) -> None:
        """浏览器转发来的网关 DataChannel 事件(字幕/打断/FC/用量)。"""
        t = str(data.get("type") or "")
        if not t:
            return
        if t.endswith("input_audio_transcription.completed"):
            txt = data.get("transcript") or data.get("text") or self.user_text
            self.user_text = txt
            _log(f"🗣 用户: {txt}")
            await self._broadcast({"type": "asr_done", "text": txt})
            asyncio.create_task(self._asr_to_vidu(txt))
        elif "speech_started" in t:
            # 用户开口: 网关自己会停掉她的音频, 我们同步冲掉 Vidu 残帧
            self.user_text = ""
            self._acts_fired = 0
            self._act_queue = []       # 打断: 上一轮没发完的动作全部作废
            self._act_gen += 1         # 迟到的 LLM 动作流不许再入队
            self._song_pending = False
            self._song_mode = False    # 唱歌被打断, 退出唱歌模式
            self._fc_seen.clear()      # 新一轮: FC 去重表清零
            self._qwen_asr_base = ""   # qwen 转写快照基线清零
            await self._flush_feed()
            if self.sig is not None and self.phase == "live":
                try:
                    await self.sig.interrupt()
                except Exception:
                    pass
            await self._broadcast({"type": "listening"})
        elif t == "output_audio_buffer.started" or t == "response.output_audio.started" \
                or t == "response.created":
            # qwen: WebRTC 音频走 RTP 轨道, 没有 buffer.started → 用 response.created
            # 标记"她开口"(同时承担唱歌模式触发)
            self.speaking = True
            self._acts_fired = 0
            self._speaking_off_ts = 0.0
            if self._song_pending:
                self._song_mode = True     # 点过歌, 这一轮开口就是唱
                self._song_since_spice = 0
                _log("🎤 她开口 → 唱歌动作池启动(4s/个, 律动+特色)")
        elif t == "output_audio_buffer.stopped" or t == "response.output_audio.done" \
                or t == "response.done":
            self.speaking = False
            self._speaking_off_ts = time.time()   # 不清 song_mode: 唱歌可能还没完(见 feeder)
            if t == "response.done":              # 兼容原有用量记录
                self.usage = data.get("usage") or self.usage
        elif t.endswith("output_text.delta") or "audio_transcript.delta" in t:
            self._on_reply_delta(data.get("delta") or "")
        elif t.endswith("output_text.done") or "audio_transcript.done" in t:
            rest, acts = (self._tag_stream.flush() if self._tag_stream else ("", []))
            if acts:
                asyncio.create_task(self._fire_actions(acts))
            if rest.strip():
                self._reply_buf += rest
            if self._reply_buf.strip():
                self._emit_sentence(self._reply_buf)
                self._reply_buf = ""
        elif t == "response.audio.delta":
            # qwen WS 传输: 她的音频(base64 24k s16le)经桥回来 → 进 _aq 喂 Vidu
            # (WebRTC 传输音频走 RTP, 该事件不会到达)
            b64 = str(data.get("delta") or "")
            if b64:
                try:
                    self._aq.put_nowait((self._gen, base64.b64decode(b64)))
                except asyncio.QueueFull:
                    self._fstats["queue_drops"] = self._fstats.get("queue_drops", 0) + 1
        elif t.endswith("function_call_arguments.done") or (
                t == "response.output_item.done"
                and (data.get("item") or {}).get("type") == "function_call"):
            # FC 工具调用。gpt-live 走 arguments.done; qwen 官方推荐从
            # function_call_arguments.done 取 call_id, output_item.done 兜底
            # (arguments 偶发空参中间态, 见 qwen FC 实测)。
            if t == "response.output_item.done":
                item = data.get("item") or {}
                data = {"call_id": item.get("call_id"), "name": item.get("name"),
                        "arguments": item.get("arguments"),
                        "item_id": item.get("id") or data.get("item_id")}
            await self._handle_fc(data)
        elif t == "session.input_transcript.delta" or t.endswith("input_audio_transcription.delta"):
            # 用户语音识别流式增量。两种事件形态:
            # · gpt-live: session.input_transcript.delta, delta=纯增量
            # · qwen: …input_audio_transcription.delta, text=已确认前缀(累计快照)+stash=待确认尾巴
            if t.endswith("input_audio_transcription.delta"):
                base = str(data.get("text") or "")
                stash = str(data.get("stash") or "")
                cur = (base + stash)[-500:]
                prev = self._qwen_asr_base
                d = cur[len(prev):] if cur.startswith(prev) else (stash or cur)
                self._qwen_asr_base = cur
            else:
                d = str(data.get("delta") or data.get("text") or "")
                if d and time.time() - self._asr_last_ts > 2.0:
                    self._asr_cur = ""
                if d:
                    self._asr_last_ts = time.time()
                    self._asr_cur = (self._asr_cur + d)[-500:]
                cur = self._asr_cur
            if d:
                self.user_text = cur
                await self._broadcast({"type": "asr_delta", "delta": d})
                self._arm_idle_flush(True)
        elif t == "session.output_transcript.delta":
            # gpt-live 实测事件名: 她的回复文本流式增量(字幕)
            d = str(data.get("delta") or data.get("text") or "")
            if d:
                self._on_reply_delta(d)
                self._arm_idle_flush(False)
        elif t == "session.usage.updated":
            self.usage = data.get("usage") or data
        elif t == "error":
            err = data.get("error") or data
            msg = f"引擎错误 {err.get('code', '')} {err.get('message', '')}".strip()
            _log(f"❌ {msg}")
            await self._broadcast({"type": "error", "text": msg})
            # 鉴权/配置类错误是致命的(否则 qwen WS 会话挂着不动); 单轮偶发错误交给模型自愈
            code = str(err.get("code") or "")
            if any(k in code for k in ("401", "403", "Invalid", "Access")) \
                    or "api key" in msg.lower():
                await self.finalize("engine_error", msg)
        else:
            _log(f"… gpt事件 {t}")

    async def set_mic(self, on: bool) -> None:
        """开麦/闭麦。豆包要求: 不再发音频帧时必须显式静音, 恢复时取消静音。"""
        want_muted = not on
        if self._muted == want_muted:
            return
        if self._dbws is None:
            # qwen WS 传输: 无 mute 协议, 闭麦=停止转发麦克风帧
            # (server_vad 收不到声音自然收尾她的本轮)
            if self.engine == "qwen" and self._qws is not None:
                self._muted = want_muted
                _log("🎤 qwen WS " + ("开麦" if on else "闭麦"))
            return
        self._muted = want_muted
        try:
            await self._dbws.send(json.dumps(
                {"type": "input_audio_unmute.commit" if on else "input_audio_mute.commit",
                 "event_id": self._eid()}, separators=(",", ":")))
            _log("🎤 " + ("开麦(取消静音)" if on else "闭麦(静音)"))
        except Exception as e:
            _log(f"⚠ 静音切换失败: {type(e).__name__}: {e}")

    async def say(self, text: str) -> dict:
        """让她直接说一句话(不打断判断交给豆包): speech_text_buffer 流式下发。"""
        text = (text or "").strip()[:500]
        if not text:
            raise RuntimeError("text 为空")
        if self.phase != "live" or self._dbws is None:
            raise RuntimeError("全双工会话不在直播中(该功能仅豆包模式)")
        sid = self._eid()
        # 500 字上限内一次 append + commit(豆包按整段合成, 内部自行分句)
        await self._dbws.send(json.dumps(
            {"type": "speech_text_buffer.append", "event_id": self._eid(),
             "speech_id": sid, "text": text}, ensure_ascii=False, separators=(",", ":")))
        await self._dbws.send(json.dumps(
            {"type": "speech_text_buffer.commit", "event_id": self._eid(),
             "speech_id": sid, "text": text}, ensure_ascii=False, separators=(",", ":")))
        _log(f"💬 speech_text_buffer: {text[:40]!r}")
        return {"ok": True}

    # ---------- 会话启动 / 结束 ----------

    async def start(self, overrides: dict | None = None) -> dict:
        if self.phase == "live":
            await self.stop("reconnect")
        self.phase = "creating"
        self.error = ""
        self.ended = None
        self.user_text = ""
        self._asr_cur = ""
        self._asr_t9_last = ""
        self._asr_t9_ts = 0.0
        self._act_queue = []
        self._act_gen = 0
        self._last_act_ts = 0.0
        self._act_gap = float((((appconf.load().get("action") or {}).get("director") or {})
                               .get("min_gap_s")) or 2.5)
        self._act_gap_song = float((((appconf.load().get("action") or {}).get("song") or {})
                                    .get("gap_s")) or 6.0)   # 唱歌期动作间隔(歌长几十秒, 放慢)
        self._song_pending = False     # ASR 检测到点歌, 等她开口时确认进入唱歌模式
        self._song_mode = False        # 唱歌模式: 从唱歌池随机持续下发直到唱完
        self._idle_last = ""           # 上一个闲置动作(避免连续重复)
        self._song_last = ""           # 上一个唱歌动作(避免连续重复)
        self._song_since_spice = 0     # 唱歌池: 距上次特色动作的计数(律动为主, 偶尔插特色)
        self._speaking_off_ts = 0.0    # 她出声结束的时刻(判断唱歌真结束 vs 句间停顿)
        self._music_last = ""          # 上一个放歌倾听动作
        self._music = {"playing": False, "pending": False, "paused": False,
                       "idx": -1, "name": ""}
        self._music_kick_task = None
        self._asr_last_ts = 0.0
        self.reply_text = ""
        self.usage = {}
        self._closing = False
        self._in_frames = 0            # 浏览器上行音频帧/字节计数(排障探针)
        self._in_bytes = 0
        try:
            conf = appconf.load()
            c = self._conf()
            eng = str((overrides or {}).get("engine") or "doubao").strip().lower()
            if eng not in ("doubao", "gpt", "qwen"):
                eng = "doubao"
            self.engine = eng
            if eng == "doubao" and not str(c.get("api_key") or "").strip():
                raise RuntimeError("未配置 duplex.api_key(豆包语音控制台 → API Key 管理)")
            if eng == "gpt":
                g = conf.get("gptlive") or {}
                if not str(g.get("api_key") or "").strip():
                    raise RuntimeError("未配置 gptlive.api_key(GPT 实时语音网关的 Bearer Key)")
            if eng == "qwen":
                q = conf.get("qwenlive") or {}
                miss = [k for k in ("api_key",) if not str(q.get(k) or "").strip()]
                if miss:
                    raise RuntimeError("未配置 qwenlive." + "/".join(miss) +
                                       "(阿里云百炼 DashScope API Key, 设置抽屉可填)")
            vu.configure(conf.get("vidu") or {})
            ov = dict(overrides or {})
            if ov.get("voice"):
                appconf.patch({"duplex": {"voice": str(ov.pop("voice")).strip()}})
            body, extra = build_component_body(ov)
            # persona(2026-11-27引入, 2026-12-03停用): 不再给 Vidu 传 persona 参数。
            # 动作已完全由 LLM 导演推理后经 type9 下发, Vidu 自主的动作发挥会和导演剧本
            # 打架(同一时刻两套动作来源)。人设文本仍由 _persona_text() 喂给导演 LLM。
            resp = await vu.create_component(body)
            live = resp.get("live") or {}
            self.live_id = str(live.get("id") or "")
            if not self.live_id:
                raise RuntimeError(f"创建响应缺 live.id: {json.dumps(resp, ensure_ascii=False)[:200]}")
            vconf = conf.get("vidu") or {}
            sig = signaling.ComponentSignaling(vconf.get("host", "api.vidu.cn"), self.live_id,
                                               vconf.get("ws_path", ""), api_key=vconf.get("api_key"))
            await sig.connect()
            await sig.conn_init(retries=15, interval=2.0)
            self.sig = sig
            self.started_at = time.time()
            mr = resp.get("managed_rtc") or {}
            self.rtc = {"source": "managed", "provider": mr.get("provider", "artc"),
                        "app_id": mr.get("app_id", ""), "channel_id": mr.get("channel_id", ""),
                        "user_id": mr.get("user_id", ""), "token": mr.get("token", ""),
                        "timestamp": mr.get("token_expire_at", "")}
            self._gen += 1
            while not self._aq.empty():
                self._aq.get_nowait()
            self._muted = False
            # qwen: 她的回复文本自带（动作）括号舞台指令 → 剥离+直发 type9
            self._tag_stream = action_lib.ActionTagStream(qwen=(self.engine == "qwen"))
            self._reply_buf = ""
            self._acts_fired = 0
            self.phase = "live"
            self._pump_task = asyncio.create_task(self._vidu_pump())
            self._feed_task = asyncio.create_task(self._feeder())
            if eng == "doubao":
                await self._doubao_start()
            elif eng == "qwen" and str((conf.get("qwenlive") or {}).get("transport") or "ws") != "webrtc":
                await self._qwen_start()
            # gpt 模式 + qwen webrtc 模式: 网关 WS 由浏览器 WebRTC 直连, 服务端只代理 SDP 换取(/api/duplex/sdp)
            _log(f"✅ 会话就绪({eng}) live_id={self.live_id}")
            greeting = str(c.get("greeting") or "").strip()
            if greeting and eng == "doubao":
                try:
                    await self.say(greeting)
                except Exception as e:
                    _log(f"⚠ 打招呼失败(忽略): {e}")
            await self._broadcast({"type": "live", "engine": eng})
            return {"live_id": self.live_id, "engine": eng, "rtc": self.rtc}
        except Exception as e:
            self.phase = "idle"
            self.error = f"{type(e).__name__}: {e}"
            _log(f"❌ 启动失败: {self.error}")
            await self._cleanup_vt()
            raise

    async def _doubao_start(self) -> None:
        c = self._conf()
        headers = {"X-Api-Key": str(c.get("api_key") or "").strip()}
        self._dbws = await websockets.connect(
            DOUBAO_URL, additional_headers=headers, max_size=None,
            ssl=signaling.ssl_context(), ping_interval=10, ping_timeout=20,
            close_timeout=5)
        logid = (getattr(self._dbws, "response_headers", {}) or {}).get("X-Tt-Logid")
        if logid:
            _log(f"豆包 WS 已连接 logid={logid}")
        session: dict = {
            "model": str(c.get("model") or "1.2.6.1"),
            "instructions": self._instructions(),
            "audio": {
                "input": {"format": {"type": "pcm", "rate": 16000}},
                "output": {"format": {"type": "pcm_s16le", "rate": 24000},
                           "voice": str(c.get("voice") or "zh_female_vv_jupiter_bigtts"),
                           "speed": float(c.get("speed", 0) or 0),
                           "loudness": float(c.get("loudness", 0) or 0)},
            },
        }
        tools = self._tools()
        if tools:
            session["tools"] = tools
        # 唱歌能力(豆包文档: enable_music 开启后系统从曲库检索唱歌数据传入模型)。
        # ⚠ 仅 S2S 全双工音色列表内音色支持; 其中 Vivi 2.0 / 小何 2.0 / 云舟 2.0 /
        #   小天 2.0 四个官方主推音色效果有保证(当前默认 zh_female_vv_… = Vivi 2.0)。
        extension = {"asr": {}, "tts": {}, "dialog": {"extra": {
            "enable_music": bool(c.get("enable_music", True)),
            "enable_loudness_norm": True,
        }}}
        created = asyncio.Event()
        self._created_evt = created
        self._recv_task = asyncio.create_task(self._db_recv())
        await self._dbws.send(json.dumps(
            {"type": "session.create", "event_id": self._eid(),
             "session": session, "extension": extension},
            ensure_ascii=False, separators=(",", ":")))
        try:
            await asyncio.wait_for(created.wait(), timeout=15.0)
        except asyncio.TimeoutError as e:
            raise RuntimeError("豆包 session.create 无回执(15s): 检查 API Key / 服务开通") from e

    async def _qwen_start(self) -> None:
        """qwen WS 传输(2026-12-15): 仅需 DashScope API Key, 不用业务空间 ID。
        服务端直连 wss://…/api-ws/v1/realtime —— 麦克风 16k 经桥转发
        (input_audio_buffer.append), 她的音频 response.audio.delta(24k) 进 _aq
        喂 Vidu(与 gpt 回流共用 feeder/jitter 管道)。填了 workspace 的用户可
        transport:"webrtc" 走浏览器直连(见 _qwen_exchange)。"""
        q = appconf.load().get("qwenlive") or {}
        key = str(q.get("api_key") or "").strip()
        ws_id = str(q.get("workspace") or "").strip()
        region = str(q.get("region") or "ap-southeast-1").strip()
        # 官方文档: qwen3.8-omni-flash-realtime / qwen3.5-omni-plus-realtime 必须用
        # 绑定业务空间的地址(2026-12-15 实测公共地址 Model.AccessDenied);
        # 纯 Key 走公共地址可用: qwen3.5-omni-flash-realtime(首选)/qwen3-omni-flash-realtime/
        # qwen-omni-turbo-realtime —— 默认取 3.5-flash, 可显式改 model。
        # ⚠ 国际站拒绝 3.8/3.5-plus 时, 错误事件没有 type 字段(裸 {code,message})
        #   且随后 1006 裸断——按 type=="error" 判断会漏掉, 必须按 code 兜底。
        model = (str(q.get("model") or "").strip()
                 or ("qwen3.8-omni-flash-realtime" if ws_id else "qwen3.5-omni-flash-realtime"))
        base = (f"wss://{ws_id}.{region}.maas.aliyuncs.com/api-ws/v1/realtime" if ws_id
                else str(q.get("ws_url") or "wss://dashscope-intl.aliyuncs.com/api-ws/v1/realtime"))
        # qwen3.8 / 3.5-plus 在国际站公共地址是 Model.AccessDenied(2026-12-15 复核实锤),
        # 必须给业务空间地址或国内端点(ws_url), 不然报错雾里看花
        if not ws_id and "maas." not in base and \
                model in ("qwen3.8-omni-flash-realtime", "qwen3.5-omni-plus-realtime") \
                and "dashscope.aliyuncs.com" not in base:
            raise RuntimeError(
                f"模型 {model} 需要国内端点或业务空间地址: 请在 qwenlive.ws_url 填 "
                "wss://dashscope.aliyuncs.com/api-ws/v1/realtime, 或改用 qwen3.5-omni-flash-realtime")
        url = f"{base}?model={model}"   # ⚠ model 必须作为查询参数, 缺了服务端直接 1009 关闭
        self._qws = await websockets.connect(
            url, additional_headers={"Authorization": f"Bearer {key}"}, max_size=None,
            ssl=signaling.ssl_context(), ping_interval=10, ping_timeout=20, close_timeout=5)
        self._qws_model = model
        v = str(q.get("voice") or "Tina").strip()
        s: dict = {
            "modalities": ["text", "audio"],
            "voice": v,
            "audio": {"input": {"format": {"type": "pcm", "sample_rate": 16000}},
                      "output": {"format": {"type": "pcm", "sample_rate": 24000}}},
            "instructions": self._instructions("qwen"),
            "turn_detection": {"type": "server_vad", "threshold": 0.5,
                               "silence_duration_ms": 800},
            # 低 temperature 显著提高对"纯口语、不写括号动作"格式规则的服从
            # (2026-12-15 实测: 默认温度下陪聊人设 2/3 轮写（动作）且念出声;
            #  0.4 三轮零泄漏且 FC 正常、语气仍有变化)
            "temperature": float(q.get("temperature", 0.4)),
            "input_audio_transcription": {"model": "qwen3-asr-flash-realtime"},
        }
        tools = self._tools_qwen()
        if tools:
            s["tools"] = tools
        self._q_recv_task = asyncio.create_task(self._qwen_recv())
        _msg = json.dumps({"type": "session.update", "event_id": self._eid(), "session": s},
                          ensure_ascii=False, separators=(",", ":"))
        _log(f"… qwen session.update {_msg[:260]}")
        await self._qws.send(_msg)
        _log(f"✅ qwen WS 已连接 model={model} voice={v} "
             f"tools={[t['function']['name'] for t in tools]} url={url.split('//')[1].split('/')[0]}")

    async def _qwen_recv(self) -> None:
        """qwen WS 事件循环: 复用 _handle_ui_event 的全部映射
        (转写/打断/speaking 生命周期/字幕/FC/错误)。"""
        try:
            async for raw in self._qws:
                if isinstance(raw, bytes):
                    continue
                try:
                    ev = json.loads(raw)
                except Exception:
                    continue
                await self._handle_ui_event(ev)
        except asyncio.CancelledError:
            pass
        except Exception as e:
            if self.phase == "live":
                _log(f"⚠ qwen WS 断开: {type(e).__name__}: {str(e)[:120]}")
                await self.finalize("qwen_ws_closed", str(e)[:120])

    async def stop(self, reason: str = "user_end") -> dict:
        self._closing = True
        if self.phase == "live":
            try:
                if self._dbws is not None:
                    await self._dbws.send(json.dumps(
                        {"type": "session.close", "event_id": self._eid()},
                        separators=(",", ":")))
            except Exception:
                pass
        await asyncio.sleep(0.3)      # 给 session.close 一个发出窗口
        self.phase = "ended"          # 让 _cleanup_vt 给 Vidu 补发 hangup(type5)
        await self._cleanup_vt()
        self.phase = "idle"
        self._closing = False
        self._in_frames = 0
        self._in_bytes = 0
        _log(f"⏹ 已挂断({reason})")
        await self._broadcast({"type": "ended", "reason": reason})
        return {"ok": True}

    async def finalize(self, reason: str, detail: str = "") -> None:
        if self.phase != "live":
            return
        self.phase = "ended"
        self.ended = {"reason": reason, "detail": detail[:200], "ts": time.time()}
        _log(f"🔚 会话结束({reason}) {detail}")
        await self._cleanup_vt()
        await self._broadcast({"type": "ended", "reason": reason, "detail": detail[:200]})

    async def _cleanup_vt(self) -> None:
        for t in (self._recv_task, self._q_recv_task, self._feed_task,
                  self._pump_task, self._reset_task):
            if t and not t.done():
                t.cancel()
        self._recv_task = self._q_recv_task = None
        self._feed_task = self._pump_task = self._reset_task = None
        if self._qws is not None:
            try:
                await self._qws.close()
            except Exception:
                pass
            self._qws = None
        if self._dbws is not None:
            try:
                await self._dbws.close()
            except Exception:
                pass
            self._dbws = None
        if self.sig is not None:
            try:
                if self.phase == "ended":
                    await self.sig.hangup("client_hangup")
            except Exception:
                pass
            try:
                await self.sig.close()
            except Exception:
                pass
            self.sig = None
        self._muted = False

    # ---------- Vidu 侧 ----------

    async def _vidu_pump(self) -> None:
        sig = self.sig
        while self.phase == "live" and sig is not None:
            try:
                ev = await asyncio.wait_for(sig.events.get(), timeout=1.0)
            except asyncio.TimeoutError:
                continue
            t = ev.get("type")
            if t == signaling.TYPE_FORCE_HANGUP:
                r = ((ev.get("payload") or {}).get("hangup") or {}).get("hangup_reason", "?")
                await self.finalize("server_force_hangup", r)
                return
            if t == -1:
                await self.finalize("ws_closed", json.dumps(
                    getattr(sig, "close_info", {}) or {}, ensure_ascii=False)[:200])
                return
            if t == signaling.TYPE_ERROR:
                er = (ev.get("payload") or {}).get("error") or {}
                msg = f"{er.get('source', '?')} 失败: {er.get('code', '')} {er.get('message', '')}".strip()
                _log(f"⚠ {msg}")
                await self._broadcast({"type": "warn", "text": msg})

    async def _flush_feed(self) -> None:
        """用户开口: 丢掉没播的音频 + Vidu type7 冲掉已喂残帧。"""
        self._gen += 1
        while True:
            try:
                self._aq.get_nowait()
            except asyncio.QueueEmpty:
                break

    async def _feeder(self) -> None:
        """唯一喂流者: 队列里拿 PCM, 按 48B/ms 实时配速喂 Vidu。
        Vidu 接口要求: WS BinaryMessage 直传 s16le/24k/mono 原始 PCM, 100ms 帧,
        PCM 字节本身不做任何转换/加工。
        卡顿定位(2026-11-26, 纯语音直连页不卡 → 实锤卡在喂 Vidu 链路): gpt 模式
        音频以实时速率从浏览器滴灌回流, 队列没有余粮, 网关→浏览器一抖 Vidu 就
        断粮。对策=**句首抖动缓冲**: 只在"她开口"那一刻攒 duplex.jitter_ms
        (默认 400ms)再开始喂, 句中绝不重新缓冲(否则卡一次变卡两次)。
        豆包模式批量到货队列自带余粮, 不启用。jitter_ms=0 可关(纯直推)。"""
        loop = asyncio.get_running_loop()
        gen = None
        t0 = loop.time()
        played_ms = 0
        while True:
            if self._music.get("playing"):
                # ── 放歌模式(2026-12-04 起): 队列里有她的语音就喂真音频 ——
                #    边放歌边聊天(她的话走 Vidu 口型, 音乐在前端并行, 两条声道天然并存);
                #    队列空则合成静音帧保持直播节奏(闭口听歌+摇摆动作)。
                data = None
                while True:
                    try:
                        igen, d0 = self._aq.get_nowait()
                    except asyncio.QueueEmpty:
                        break
                    if igen == self._gen:
                        data = d0
                        break              # 取最早一段当前代次真音频
                if data is None:
                    data = b"\x00" * CHUNK_BYTES
                item = (self._gen, data)
                t0, played_ms = loop.time(), 0
            else:
                item = await self._aq.get()
            t_get = loop.time()
            waited = loop.time() - t_get
            if item is None:
                return
            # 探针: 等料>30ms 视为一次断粮; 说话期间(距上次喂出<1.5s)单独记
            if waited > 0.03:
                s = self._fstats
                s["underruns"] += 1
                s["underrun_ms"] += int(waited * 1000)
                s["max_wait_ms"] = round(max(s["max_wait_ms"], waited * 1000), 1)
                if loop.time() - self._last_feed_ts < 1.5:
                    s["speech_underruns"] += 1
                    s["speech_underrun_ms"] += int(waited * 1000)
                    if waited > 0.15:
                        _log(f"⚠ 说话中断粮 {waited*1000:.0f}ms "
                             f"(engine={self.engine}, 说话期第{s['speech_underruns']}次)")
            igen, pcm = item
            if igen != self._gen:
                continue          # 被打断甩掉的旧代音频
            if igen != gen:       # 新一代开始: 计时基准重置
                gen, t0, played_ms = igen, loop.time(), 0
            # ── 句首抖动缓冲(gpt/qwen 浏览器回流引擎; duplex.jitter_ms=0 关闭) ──
            chunks = [pcm]
            if self.engine in ("gpt", "qwen") and loop.time() - self._last_feed_ts > 1.5:
                try:
                    pre_ms = int(float((appconf.load().get("duplex") or {}).get("jitter_ms", 400)))
                except Exception:
                    pre_ms = 400
                if pre_ms > 0:
                    need = pre_ms * BYTES_PER_MS
                    deadline = loop.time() + pre_ms / 1000.0 + 0.3
                    aborted = False
                    while (sum(len(c) for c in chunks) < need
                           and loop.time() < deadline):
                        if igen != self._gen or self.phase != "live":
                            aborted = True
                            break
                        try:
                            it2 = await asyncio.wait_for(self._aq.get(), timeout=0.05)
                        except asyncio.TimeoutError:
                            continue
                        if it2[0] != self._gen:
                            aborted = True
                            break
                        chunks.append(it2[1])
                    if aborted:
                        continue      # 整包丢弃, 回到队列待命
            for pcm2 in chunks:
                for pos in range(0, len(pcm2), CHUNK_BYTES):
                    if igen != self._gen:          # 被打断: 丢弃余下, 回到队列继续待命
                        break
                    if self.phase != "live" or self.sig is None:
                        return
                    piece = pcm2[pos:pos + CHUNK_BYTES]
                    if self._feed_gate:        # 诊断: 掐流实验(不喂、不计时长)
                        self._fstats["gate_dropped"] = self._fstats.get("gate_dropped", 0) + 1
                        continue
                    #   这个任务是唯一喂流者, 退出=后面所有音频永远堵在队列里溢出丢弃。
                    sent = False
                    for attempt in range(6):
                        try:
                            await asyncio.wait_for(self.sig.send_audio(piece), timeout=3.0)
                            sent = True
                            break
                        except Exception as e:
                            self._fstats["send_retries"] = self._fstats.get("send_retries", 0) + 1
                            _log(f"⚠ 喂流失败(第{attempt+1}次, {type(e).__name__}: {e}), 150ms后重试")
                            await asyncio.sleep(0.15)
                            if self.phase != "live" or igen != self._gen:
                                break
                    if not sent:
                        if self.phase != "live" or igen != self._gen:
                            break
                        self._fstats["send_drops"] = self._fstats.get("send_drops", 0) + 1
                        _log("⚠ 喂流重试6次仍失败, 丢弃这一帧(100ms)继续")
                        continue
                    played_ms += len(piece) // BYTES_PER_MS
                    self._fstats["fed_ms"] = played_ms
                    self._last_feed_ts = loop.time()
                    # 动作节拍: 唱歌模式用慢节拍并从唱歌池随机持续下发; 普通模式按队列FIFO;
                    # 她没出声且队列空 → 闲置池随机小动作。
                    if self._song_mode and not self.speaking and self._speaking_off_ts \
                            and time.time() - self._speaking_off_ts >= 8:
                        self._song_mode = False   # 8s 没有新句 → 歌真的唱完了
                        self._song_pending = False
                    song_now = self._song_mode and self.speaking
                    if time.time() - self._last_act_ts >= (
                            self._act_gap_song if song_now else self._act_gap):
                        if self._act_queue:
                            asyncio.create_task(self._fire_next_action())
                        elif song_now:
                            sconf = (appconf.load().get("action") or {}).get("song") or {}
                            base = [str(a) for a in (sconf.get("base_pool")
                                     or sconf.get("pool") or []) if str(a).strip()]
                            spice = [str(a) for a in (sconf.get("spice_pool") or []) if str(a).strip()]
                            self._song_since_spice += 1
                            # 律动为主保持连贯, 每 spice_every 个插一个特色动作
                            if spice and self._song_since_spice >= int(sconf.get("spice_every") or 3):
                                use, self._song_since_spice = spice, 0
                            else:
                                use = base
                            if use:
                                asyncio.create_task(self._fire_pool_action(use, "_song_last", "唱歌池"))
                        elif (self._music.get("playing")
                              and not self._music.get("paused")
                              and not self.speaking):
                            # 放歌倾听池: 轻轻摇摆/打拍子/闭眼享受, 慢节拍。
                            # 她正在说话时不发(边聊边听, 说话时靠 Vidu 口型动画)。
                            mconf = appconf.load().get("music") or {}
                            if time.time() - self._last_act_ts >= float(mconf.get("gap_s") or 6):
                                pool = [str(a) for a in (mconf.get("pool") or [])
                                        if str(a).strip()]
                                if pool:
                                    asyncio.create_task(self._fire_pool_action(
                                        pool, "_music_last", "听歌池"))
                        elif not self.speaking and not self._song_mode:
                            # 闲置池跟随当前形象(选项自带 idle_pool), 没有则退回全局池。
                            # ⚠ qwen 不发闲置池(2026-12-16): 简单池动作会盖过 FC 的
                            #   要求化动作; 闲置感由 Vidu 服务端 idle_motion 兜底。
                            if self.engine != "qwen":
                                idl = (appconf.load().get("action") or {}).get("idle") or {}
                                if (idl.get("enabled", True)
                                        and time.time() - self._last_act_ts >= float(idl.get("gap_s") or 12)):
                                    pool = ([str(a) for a in (active_avatar_option().get("idle_pool") or [])
                                             if str(a).strip()]
                                            or [str(a) for a in (idl.get("pool") or []) if str(a).strip()])
                                    asyncio.create_task(self._fire_pool_action(pool, "_idle_last"))
                    qn = self._aq.qsize()
                    if qn > self._fstats["queued_peak"]:
                        self._fstats["queued_peak"] = qn
                    delay = t0 + played_ms / 1000.0 - loop.time()
                    if delay > 0:
                        await asyncio.sleep(delay)
                    # 落后(源给得比实时慢)时不补睡, 队列随后会补上

    # ---------- 动作 / 字幕 ----------

    async def _fire_actions(self, acts: list[str]) -> None:
        # 2026-12-03: FC/[动作:xx] 通道已下线(见 _actions_on), 保留函数体防外部调用报错。
        if not self._actions_on():
            return
        al = appconf.load().get("action_llm") or {}
        cap = int(al.get("max_per_reply", 2) or 2)
        for a in acts:
            a = (a or "").strip()
            if not (2 <= len(a) <= 40):
                continue
            if cap and self._acts_fired >= cap:
                _log(f"✂ 动作超本轮上限, 丢弃: {a}")
                continue
            self._acts_fired += 1
            try:
                await self.sig.send_input_text(a)
                _log(f"🎬 动作(type9): {a}")
                await self._broadcast({"type": "action", "text": a})
            except Exception as e:
                _log(f"⚠ 动作发送失败: {e}")
                return
            self._arm_reset()

    def _arm_reset(self) -> None:
        al = appconf.load().get("action_llm") or {}
        after = float(al.get("reset_after_s", DEFAULT_RESET_AFTER_S) or 0)
        desc = str(al.get("reset_desc") or DEFAULT_RESET_DESC).strip()
        if after <= 0 or not desc:
            return
        if self._reset_task and not self._reset_task.done():
            self._reset_task.cancel()

        async def _later():
            await asyncio.sleep(after)
            if self.phase == "live" and self.sig is not None:
                try:
                    await self.sig.send_input_text(desc)
                    _log(f"🧘 动作复位: {desc}")
                except Exception:
                    pass
        self._reset_task = asyncio.create_task(_later())

    def _emit_sentence(self, sentence: str) -> None:
        """句子级 type10 字幕 + 转发浏览器。不是关键路径, 失败只记日志。"""
        sentence = sentence.strip()
        if not sentence:
            return
        self.reply_text = (self.reply_text + sentence)[-2000:]
        if self.sig is not None and self.phase == "live":
            async def _send():
                try:
                    await self.sig.send_output_text(sentence)
                except Exception as e:
                    _log(f"⚠ 字幕发送失败: {e}")
            asyncio.create_task(_send())
        asyncio.create_task(self._broadcast({"type": "reply", "text": sentence}))

    def _on_reply_delta(self, delta: str) -> None:
        """剥 [动作:xx] 标签 → 干净文本断句; 动作异步发 type9。"""
        clean, acts = (self._tag_stream.feed(delta) if self._tag_stream else (delta, []))
        if acts:
            asyncio.create_task(self._fire_actions(acts))
        if not clean:
            return
        self._reply_buf += clean
        parts = _SENT_RE.split(self._reply_buf)
        # parts: [文, 标点, 文, 标点, …]; 最后一项是未完句
        while len(parts) >= 3:
            text, punct = parts.pop(0), parts.pop(0)
            if text.strip():
                self._emit_sentence(text + punct)
            else:
                self._emit_sentence(punct)
        self._reply_buf = parts[0] if parts else ""

    # ---------- 豆包下行 ----------

    async def _db_recv(self) -> None:
        try:
            while True:
                raw = await self._dbws.recv()
                if isinstance(raw, bytes):
                    raw = raw.decode("utf-8", "ignore")
                try:
                    ev = json.loads(raw)
                except Exception:
                    continue
                await self._handle_event(ev)
        except asyncio.CancelledError:
            raise
        except websockets.ConnectionClosed as e:
            if not self._closing:
                await self.finalize("doubao_ws_closed",
                                    f"code={getattr(e, 'code', None)} {getattr(e, 'reason', '') or ''}")
        except Exception as e:
            if not self._closing:
                await self.finalize("doubao_recv_error", f"{type(e).__name__}: {e}")

    def _arm_idle_flush(self, is_input: bool) -> None:
        """gpt-live 没有 done 事件(实测只有 delta 流): 停止后 1.4s 无新增量就收尾 ——
        input → 广播 asr_done; output → 冲掉字幕尾巴。"""
        attr = "_idle_in_task" if is_input else "_idle_out_task"
        old = getattr(self, attr, None)
        if old and not old.done():
            old.cancel()

        async def _later():
            await asyncio.sleep(1.4)
            if self.phase != "live":
                return
            if is_input:
                if self._asr_cur.strip():
                    cur = self._asr_cur
                    await self._broadcast({"type": "asr_done", "text": cur})
                    self._asr_cur = ""        # 这句完结, 下一句从零开始(防累计重复)
                    asyncio.create_task(self._asr_to_vidu(cur))
            else:
                rest, acts = (self._tag_stream.flush() if self._tag_stream else ("", []))
                if acts:
                    await self._fire_actions(acts)
                if rest.strip():
                    self._reply_buf += rest
                if self._reply_buf.strip():
                    self._emit_sentence(self._reply_buf)
                    self._reply_buf = ""
        setattr(self, attr, asyncio.create_task(_later()))

    async def _handle_fc(self, ev: dict) -> None:
        """模型工具调用 → 执行 + 按 call_id 回传工具结果(协议要求)。
        2026-12-04: 动作 FC 已下线, 只服务 play_music(放歌);
        兼容两种事件形态: items[] 数组 / 顶层 call_id+name+arguments(豆包
        response.function_call_arguments.done 实测形态)。
        2026-12-14: qwen arguments.done 与 output_item.done 可能都到 →
        gpt/qwen 引擎按 call_id/item_id 去重(_fc_seen, speech_started 清零)。"""
        items = ev.get("items")
        if not items and (ev.get("call_id") or ev.get("name")):
            items = [ev]
        if self.engine in ("gpt", "qwen") and items and not ev.get("items"):
            it0 = items[0]
            key = str(it0.get("call_id") or it0.get("item_id") or "")
            if not key:                       # 无 ID 的异常形态: 按参数指纹兜底
                key = "fp:" + str(it0.get("name")) + str(it0.get("arguments"))[:120]
            if key in self._fc_seen:
                return
            self._fc_seen.add(key)
        for item in items or []:
            call_id = str(item.get("call_id") or "")
            name = str(item.get("name") or "")
            try:
                args = json.loads(item.get("arguments") or "{}")
            except Exception:
                args = {}
            result = "skipped"
            if name == "play_music":
                title = await self._music_fc_play()
                result = (f"已开始播放《{title}》" if title
                          else "曲库是空的, 没有可播放的音乐, 抱歉地说一声吧")
                _log(f"🎵 FC play_music → 工具结果: {result}")
            else:
                desc = str(args.get("description") or args.get("action") or "").strip()
                if name != "perform_action":
                    _log(f"⚠ 未知工具调用 {name}, 忽略")
                    desc = ""
                if desc and 2 <= len(desc) <= 40:
                    al = appconf.load().get("action_llm") or {}
                    cap = int(al.get("max_per_reply", 2) or 2)
                    if not cap or self._acts_fired < cap:
                        self._acts_fired += 1
                        try:
                            await self.sig.send_input_text(desc)
                            _log(f"🎬 动作(FC→type9): {desc}")
                            await self._broadcast({"type": "action", "text": desc})
                            self._arm_reset()
                            result = "done"
                        except Exception as e:
                            _log(f"⚠ 动作发送失败: {e}")
                    else:
                        _log(f"✂ 动作超本轮上限, 丢弃: {desc}")
            if call_id:
                if self.engine == "qwen" and self._qws is not None:
                    # qwen WS 传输: 服务端直发工具结果(function_call_output)
                    # + 显式 response.create 续答(官方协议必须)
                    try:
                        await self._qws.send(json.dumps({
                            "type": "conversation.item.create", "event_id": self._eid(),
                            "item": {"type": "function_call_output", "call_id": call_id,
                                     "output": result},
                        }, ensure_ascii=False, separators=(",", ":")))
                        await self._qws.send(json.dumps(
                            {"type": "response.create", "event_id": self._eid()},
                            separators=(",", ":")))
                    except Exception as e:
                        _log(f"⚠ qwen 工具结果回传失败: {e}")
                elif self.engine in ("gpt", "qwen"):
                    # gpt/qwen 模式: DataChannel 在浏览器手里 → 由页面代发工具结果
                    # (qwen: function_call_output + response.create 续答, 见页面 fc_ack)
                    await self._broadcast({"type": "fc_ack", "call_id": call_id,
                                           "output": result})
                elif self._dbws is not None:
                    try:
                        await self._dbws.send(json.dumps({
                            "type": "conversation.item.create", "event_id": self._eid(),
                            "items": [{"type": "message", "role": "tool", "call_id": call_id,
                                       "content": [{"type": "input_text",
                                                    "text": result}]}],
                        }, ensure_ascii=False, separators=(",", ":")))
                    except Exception as e:
                        _log(f"⚠ 工具结果回传失败: {e}")

    async def _handle_event(self, ev: dict) -> None:
        t = ev.get("type", "")
        if t == E_SESSION_CREATED:
            self.dialog_id = str((ev.get("session") or {}).get("id") or "")
            self._created_evt.set()
            _log(f"豆包会话已建立 dialog_id={self.dialog_id}")
        elif t == E_SESSION_CLOSED:
            await self.finalize("doubao_session_closed")
        elif t == E_ERROR:
            err = ev.get("error") or {}
            msg = f"豆包错误 {err.get('code', '')} {err.get('message', '')}".strip()
            _log(f"❌ {msg}")
            await self._broadcast({"type": "error", "text": msg})
            # 鉴权/配置类错误是致命的; 单轮偶发错误交给豆包自己恢复
            code = str(err.get("code") or "")
            if any(k in code for k in ("401", "403", "Access", "Invalid")) or "api key" in msg.lower():
                await self.finalize("doubao_error", msg)
        elif t == E_ASR_STARTED:
            self.user_text = ""
            self._acts_fired = 0
            await self._flush_feed()
            if self.sig is not None and self.phase == "live":
                try:
                    await self.sig.interrupt()      # type7 冲掉 Vidu 残余音频
                except Exception:
                    pass
            await self._broadcast({"type": "listening"})
        elif t == E_ASR_DELTA:
            d = ev.get("delta") or ""
            self.user_text = (self.user_text + d)[-1000:]
            await self._broadcast({"type": "asr_delta", "delta": d})
        elif t == E_ASR_DONE:
            txt = ev.get("transcript") or ev.get("text") or self.user_text
            self.user_text = txt
            _log(f"🗣 用户: {txt}")
            await self._broadcast({"type": "asr_done", "text": txt})
            asyncio.create_task(self._asr_to_vidu(txt))
        elif t == E_ASR_FAIL:
            _log(f"⚠ ASR 失败: {json.dumps(ev, ensure_ascii=False)[:200]}")
        elif t == E_TEXT_DELTA:
            self._on_reply_delta(ev.get("delta") or "")
        elif t == E_TEXT_DONE:
            rest, acts = (self._tag_stream.flush() if self._tag_stream else ("", []))
            if acts:
                asyncio.create_task(self._fire_actions(acts))
            if rest.strip():
                self._reply_buf += rest
            if self._reply_buf.strip():
                self._emit_sentence(self._reply_buf)
                self._reply_buf = ""
        elif t == E_AUDIO_STARTED:
            self.speaking = True
            self._acts_fired = 0
            self._speaking_off_ts = 0.0
            if self._song_pending:
                self._song_mode = True     # 点过歌, 这一轮开口就是唱(豆包侧)
                self._song_since_spice = 0
                _log("🎤 她开口 → 唱歌动作池启动(4s/个, 律动+特色)")
        elif t == E_AUDIO_DELTA:
            try:
                pcm = base64.b64decode(ev.get("delta") or "")
            except Exception:
                return
            if pcm:
                try:
                    self._aq.put_nowait((self._gen, pcm))
                except asyncio.QueueFull:
                    pass            # 理论不可达(100ms 块, 60s 容量); 宁丢勿堵
        elif t == E_AUDIO_DONE:
            # 注意: 豆包唱歌一句一个 response, 句间都会发 done —— 这里绝不能清
            # _song_mode(否则第一句唱完动作池就停), 只记时间戳, 由 feeder 判断真结束
            self.speaking = False
            self._speaking_off_ts = time.time()
        elif t == E_RESPONSE_DONE:
            self.usage = ev.get("usage") or self.usage
        elif t == E_CANCELED:
            _log("↩ 服务端确认打断(response.canceled)")
        elif t == E_FC_DONE:
            await self._handle_fc(ev)
        else:
            _log(f"… {t}")
