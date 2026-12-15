"""自定义动作库: 由 LLM 在回复里选动作, 而不是让 Vidu 按用户原话匹配。

背景(2026-10-29 用户拍板): Vidu 内置动作库按 type9(用户原话) 触发 —— 观众说"挥手"她就挥手,
和她自己说了什么无关。改为: LLM 回复时在文本里插 [动作:名称] 标记, 桥把标记剥掉(不进 TTS/字幕),
名称在本库白名单里才通过 type9 发给 Vidu。观众原话不再发 type9。

- 库文件: tools/action-lib.json, 名称原样作为 type9 指令(与快捷指令同名同通道)
- 标记: [动作:名称] / 【动作：名称】(全/半角括号和冒号都认), 放句首, 可选, 一次回复最多 max_per_reply 个
- 名称不在库里 → 丢弃(绝不把 LLM 编的动作发出去), 只记日志
"""
from __future__ import annotations

import json
import pathlib
import re

ROOT = pathlib.Path(__file__).resolve().parent.parent
LIB_PATH = ROOT / "tools" / "action-lib.json"

_cache: dict = {"mtime": -1.0, "names": []}

# 完整标记; 名称里不允许括号/换行, 长度上限防止吞掉整段话
TAG_RE = re.compile(r"[\[【]\s*动作\s*[:：]\s*([^\[\]【】\n]{1,40}?)\s*[\]】]")
# 尚未闭合的标记前缀(流式时要先扣住, 等闭合再判断)
_OPEN_RE = re.compile(r"[\[【][^\[\]【】\n]{0,46}$")
# qwen(端到端语音模型)的动作标记: 回复文本里自带全角括号舞台指令, 如（挥手）（眨眼）
# (2026-12-15 实测: response.audio_transcript 增量流逐字送出, 括号内容不念出声);
# 同时兼容旧 [动作:xx] 写法。动作短语 1~40 字, 不含括号/换行。
TAG_RE_QWEN = re.compile(
    r"[\[【]\s*动作\s*[:：]\s*(?P<a>[^\[\]【】\n]{1,40}?)\s*[\]】]"
    r"|[（(](?P<b>[^（）()\[\]【】\n]{1,40}?)\s*[)）]")
_OPEN_RE_QWEN = re.compile(r"[\[【（(][^\[\]【】（）\n]{0,46}$")


def load_names() -> list[str]:
    """启用的动作名(按文件顺序)。按 mtime 热读, 改文件不用重启。"""
    try:
        m = LIB_PATH.stat().st_mtime
    except OSError:
        return []
    if _cache["mtime"] != m:
        try:
            d = json.loads(LIB_PATH.read_text(encoding="utf-8"))
            names = [str(a.get("name", "")).strip() for a in d.get("actions", [])
                     if a.get("enabled", True) and str(a.get("name", "")).strip()]
        except Exception:  # noqa: BLE001
            names = []
        _cache.update(mtime=m, names=names)
    return list(_cache["names"])


def save_names(items: list[dict]) -> list[str]:
    """整体保存 [{name, enabled}]; 去重、去空、限长。返回启用的名称。"""
    seen, out = set(), []
    for it in items:
        n = str(it.get("name", "")).strip()[:30]
        if n and n not in seen and not re.search(r"[\[\]【】\n]", n):
            seen.add(n)
            out.append({"name": n, "enabled": bool(it.get("enabled", True))})
    doc = {"version": 1, "note": "自定义动作库: LLM 回复里用 [动作:名称] 选这里的动作; 名称原样作为 type9 指令发给 Vidu",
           "actions": out}
    tmp = LIB_PATH.with_suffix(".json.tmp")
    tmp.write_text(json.dumps(doc, ensure_ascii=False, indent=1), encoding="utf-8")
    tmp.replace(LIB_PATH)
    return [a["name"] for a in out if a["enabled"]]


def prompt_block(names: list[str], max_per_reply: int = 1, free: bool = True,
                 chars_per_action: int = 25) -> str:
    """拼到 system prompt 末尾的动作说明。

    free=True(默认): 动作由她**自己编**, 名单只作参考写法; 核心是动作配她自己正在说的话。
    free=False: 只许从名单原样选(旧行为)。名单为空且不自由时返回空串(=不启用动作)。"""
    if not free and not names:
        return ""
    head = (
        "\n\n## 动作\n\n"
        "你说话时可以配一个肢体动作, 让表达更生动。规则:\n"
        "1. 动作是**你自己说这句话时**自然会做的动作, 用来表达**你**的情绪和语气, "
        "必须和你这句话的内容对得上。不是去照顾观众的身体, 也不是演观众说的事。\n"
        "   例: 观众说累 → 你安慰他时可以「双手握拳在胸前做加油的手势」, 而不是「揉自己的肩颈」;\n"
        "   你说谢谢 → 「双手合十微微点头」; 你被夸害羞 → 「捂嘴偷笑」; 你问问题 → 「歪头眨眼」。\n"
        "2. 写法: 在对应那段话**最前面**写 [动作:描述]。动作会在你说到那里时才做。"
        f"按字数配: 大约**每 {chars_per_action} 个字配 1 个动作**。"
        f"不到 {chars_per_action} 字的回复配 1 个; 超过 {chars_per_action} 字的, "
        f"在大约第 {chars_per_action} 字之后的那个逗号或句号后面再插一个新动作, 以此类推, "
        f"整段最多 {max_per_reply} 个; 相邻两个动作要不一样。\n"
        "   (格式示意, 内容别照抄): [动作:A]第一段话，……，[动作:B]第二段话……\n"
    )
    if free:
        body = (
            "3. 描述用 4~16 个字的具体肢体动作(做什么 + 怎么做), 不要写表情以外的情绪词。\n"
        )
        if names:
            body += "可以参考这些已验证好用的动作(也可以自己编): " + "、".join(names[:20]) + "\n"
    else:
        body = "3. 动作只能从下面列表里**原样**选, 不能自己编:\n" + "、".join(names) + "\n"
    tail = (
        "\n"
        "标记不会被念出来, 正文里不要再用括号或旁白描述动作。"
    )
    return head + body + tail


class ActionTagStream:
    """流式剥离动作标记。feed(增量) → (可安全送去分句/TTS 的文本, 本次解析出的动作名列表)。

    关键: 一个标记可能被拆在多个 delta 里("[动", "作:飞", "吻]"), 所以末尾未闭合的
    "[..." 要先扣住不放出, 等闭合或确认不是标记再放。否则 TTS 会把半个标记念出来。"""

    def __init__(self, qwen: bool = False):
        self.buf = ""
        # qwen 引擎用扩展正则: 除 [动作:xx] 外还剥她自带的（动作）括号舞台指令
        self._tag = TAG_RE_QWEN if qwen else TAG_RE
        self._open = _OPEN_RE_QWEN if qwen else _OPEN_RE

    def feed(self, delta: str) -> tuple[str, list[str]]:
        self.buf += delta or ""
        acts = [((m.group("a") or m.group("b") or "") if self._tag is TAG_RE_QWEN
                 else m.group(1)).strip()
                for m in self._tag.finditer(self.buf)]
        text = self._tag.sub("", self.buf)
        m = self._open.search(text)
        if m:                                    # 末尾疑似没写完的标记: 扣住
            self.buf, out = text[m.start():], text[:m.start()]
        else:
            self.buf, out = "", text
        return out, acts

    def flush(self) -> tuple[str, list[str]]:
        """收尾: 剩下的若还是半截标记就丢掉(宁可少一个字也不念出"[动作:"), 否则原样放出。"""
        out, acts = self.feed("")
        rest, self.buf = self.buf, ""
        if re.match(r"[\[【]\s*动", rest) or (self._tag is TAG_RE_QWEN
                                             and re.match(r"[（(]", rest)):
            rest = ""
        return out + rest, acts
