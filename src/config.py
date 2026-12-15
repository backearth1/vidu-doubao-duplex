"""config.json 读写 —— 明文配置(DEV 版不加密), 带原子写与深合并 patch。

约定:
- load() 每次都从磁盘读? 不 —— 进程内驻留一份, 写操作经 save_conf() 同步落盘,
  外部手改文件时可用 reload() 强制重读(桥也提供 /api/settings/reload)。
- patch() 做深合并: {"rtc": {"mode": "customer"}} 只改 rtc.mode, 其他键不动。
"""
from __future__ import annotations

import copy
import json
import os
import pathlib
import threading

ROOT = pathlib.Path(__file__).resolve().parent.parent
# 可用环境变量 VIDU_CONF 指向别的配置文件 —— 用于"不动线上桥、另起一个实例自检"
# (例如临时把 bridge.port 改成 8796 验证启动链路, 见 src/selfcheck_boot.py)。
CONF_PATH = pathlib.Path(os.environ.get("VIDU_CONF") or (ROOT / "config.json"))

# ── 密钥环境变量映射(2026-11-26)─────────────────────────────────────────
# key 统一写在项目根 .env(600, systemd EnvironmentFile 注入, 手动启动也会被
# 下面的 _load_dotenv 读进环境), config.json 里不再落盘明文 key:
# · env 有值  → 覆盖磁盘值(读) / 写盘前剔除(写, 磁盘永远干净)
# · env 未设  → 维持原行为, 直接用 config.json 里的值(向后兼容)
_ENV_SECRETS: dict[tuple, str] = {
    ("vidu", "api_key"): "VIDU_API_KEY",
    ("vidu", "api_keys"): "VIDU_API_KEYS",       # 逗号分隔多个备用 key
    ("tts", "volc_api_key"): "TTS_VOLC_API_KEY",
    ("tts", "minimax_api_key"): "TTS_MINIMAX_API_KEY",
    ("cos", "secret_id"): "COS_SECRET_ID",
    ("cos", "secret_key"): "COS_SECRET_KEY",
    ("duplex", "api_key"): "DUPLEX_API_KEY",
    ("gptlive", "api_key"): "GPTLIVE_API_KEY",
    ("qwenlive", "api_key"): "QWENLIVE_API_KEY",
    ("bridge", "password"): "BRIDGE_PASSWORD",
    ("bridge", "auth"): "BRIDGE_AUTH",           # "用户名:密码" 整体校验(优先于 password)
    ("rtc", "artc", "app_key"): "ARTC_APP_KEY",
    ("rtc", "trtc", "secret_key"): "TRTC_SECRET_KEY",
}


def _load_dotenv() -> None:
    """极简 .env 加载(KEY=VALUE, # 注释); 已存在的环境变量不覆盖。"""
    env_file = ROOT / ".env"
    try:
        for line in env_file.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            k, _, v = line.partition("=")
            k, v = k.strip(), v.strip().strip("'\"")
            if k and v and k not in os.environ:
                os.environ[k] = v
    except FileNotFoundError:
        pass
    except Exception:
        pass    # .env 坏了不让整个服务起不来


def _walk_to(conf: dict, path: tuple) -> dict | None:
    node = conf
    for k in path[:-1]:
        if not isinstance(node, dict):
            return None
        node = node.setdefault(k, {})
    return node if isinstance(node, dict) else None


def _apply_env_secrets(conf: dict) -> dict:
    """env 里的密钥覆盖到内存 conf(读方向)。"""
    for path, env in _ENV_SECRETS.items():
        val = os.environ.get(env, "")
        if not val:
            continue
        node = _walk_to(conf, path)
        if node is None:
            continue
        leaf = path[-1]
        if leaf == "api_keys" or isinstance(node.get(leaf), list):
            node[leaf] = [x.strip() for x in val.split(",") if x.strip()]
        else:
            node[leaf] = val
    return conf


def _strip_env_secrets(conf: dict) -> dict:
    """返回剔除"由 env 提供的密钥"后的副本(写方向, 保证 config.json 无明文 key)。"""
    out = copy.deepcopy(conf)
    for path, env in _ENV_SECRETS.items():
        if not os.environ.get(env, ""):
            continue
        node = out
        for k in path[:-1]:
            node = node.get(k) if isinstance(node, dict) else None
        if isinstance(node, dict):
            node.pop(path[-1], None)
    return out


_load_dotenv()

_lock = threading.Lock()
_conf: dict | None = None


def load() -> dict:
    global _conf
    with _lock:
        if _conf is None:
            _conf = _apply_env_secrets(
                json.loads(CONF_PATH.read_text(encoding="utf-8")))
        return _conf


def reload() -> dict:
    global _conf
    with _lock:
        _conf = _apply_env_secrets(
            json.loads(CONF_PATH.read_text(encoding="utf-8")))
        return _conf


def save_conf(conf: dict) -> None:
    """原子写 + 上一版留 .bak。env 提供的密钥不会写进磁盘。"""
    global _conf
    with _lock:
        bak = CONF_PATH.with_suffix(".json.bak")
        try:
            if CONF_PATH.exists():
                bak.write_text(CONF_PATH.read_text(encoding="utf-8"), encoding="utf-8")
                bak.chmod(0o600)
        except Exception:
            pass
        tmp = CONF_PATH.with_suffix(".json.tmp")
        # 配置可能含明文 key: 替换会带上新文件的权限, 所以写入前先收紧, 不能留默认的 644
        tmp.touch(mode=0o600, exist_ok=True)
        tmp.chmod(0o600)
        tmp.write_text(json.dumps(_strip_env_secrets(conf),
                                  ensure_ascii=False, indent=2), encoding="utf-8")
        tmp.replace(CONF_PATH)
        _conf = conf


def deep_merge(base: dict, updates: dict) -> dict:
    """把 updates 深合并进 base 的副本并返回新 dict(dict/list 覆盖语义: dict 递归, 其余替换)。"""
    out = copy.deepcopy(base)
    for k, v in (updates or {}).items():
        if isinstance(v, dict) and isinstance(out.get(k), dict):
            out[k] = deep_merge(out[k], v)
        else:
            out[k] = copy.deepcopy(v)
    return out


def patch(updates: dict) -> dict:
    """深合并更新并落盘, 返回合并后的完整配置。"""
    merged = deep_merge(load(), updates or {})
    save_conf(merged)
    return merged


def public() -> dict:
    """脱敏视图(给前端): api_key / app_key / secret_key 只回是否已填 + 掩码。"""
    conf = copy.deepcopy(load())

    def mask(v: str) -> str:
        if not v:
            return ""
        return (v[:6] + "…" + v[-4:]) if len(v) > 12 else "…"

    vidu = conf.get("vidu") or {}
    if vidu.get("api_key"):
        vidu["api_key_masked"] = mask(vidu["api_key"])
        vidu["api_key_set"] = True
        del vidu["api_key"]
    else:
        vidu["api_key_set"] = False
    if vidu.get("api_keys") is not None:          # 备用 key 列表绝不回传明文
        vidu["api_keys_count"] = len(vidu["api_keys"])
        del vidu["api_keys"]
    artc = ((conf.get("rtc") or {}).get("artc") or {})
    if artc.get("app_key"):
        artc["app_key_masked"] = mask(artc["app_key"])
        artc["app_key_set"] = True
        del artc["app_key"]
    else:
        artc["app_key_set"] = False
    trtc = ((conf.get("rtc") or {}).get("trtc") or {})
    if trtc.get("secret_key"):
        trtc["secret_key_masked"] = mask(trtc["secret_key"])
        trtc["secret_key_set"] = True
        del trtc["secret_key"]
    else:
        trtc["secret_key_set"] = False
    dup = conf.get("duplex") or {}
    if dup.get("api_key"):
        dup["api_key_masked"] = mask(dup["api_key"])
        dup["api_key_set"] = True
        del dup["api_key"]
    else:
        dup["api_key_set"] = False
    gpt = conf.get("gptlive") or {}
    if gpt.get("api_key"):
        gpt["api_key_masked"] = mask(gpt["api_key"])
        gpt["api_key_set"] = True
        del gpt["api_key"]
    else:
        gpt["api_key_set"] = False
    qw = conf.get("qwenlive") or {}
    if qw.get("api_key"):
        qw["api_key_masked"] = mask(qw["api_key"])
        qw["api_key_set"] = True
        del qw["api_key"]
    else:
        qw["api_key_set"] = False
    # qwen 人设回显: 优先人工覆盖(qwenlive.persona), 空则回显 persona/qwen.md 原文,
    # 前端设置抽屉据此展示并可编辑保存
    qw.setdefault("persona", "")
    ptext = str(qw.get("persona") or "").strip()
    if not ptext:
        pf = CONF_PATH.parent / "persona" / "qwen.md"
        if not pf.exists():
            pf = CONF_PATH.parent / "persona" / "girlfriend.md"
        try:
            ptext = pf.read_text(encoding="utf-8")
        except Exception:
            ptext = ""
    qw["persona_effective"] = ptext
    return conf
