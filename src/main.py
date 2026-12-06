r"""启动器: 起 uvicorn(默认 127.0.0.1:8795) + 自动开浏览器。

用法(见根目录 启动-组件版DEV.cmd, 在项目根目录):
  .venv\Scripts\python.exe -m src.main [--port 8795] [--host 127.0.0.1] [--no-browser]
"""
from __future__ import annotations

import argparse
import threading
import time
import webbrowser


def main() -> int:
    ap = argparse.ArgumentParser(description="Vidu S2 组件版数字人 · 桥")
    ap.add_argument("--host", default="")
    ap.add_argument("--port", type=int, default=0)
    ap.add_argument("--no-browser", action="store_true")
    args = ap.parse_args()

    from . import config as appconf
    conf = appconf.load()
    port = args.port or int((conf.get("bridge") or {}).get("port", 8795))
    host = args.host or (conf.get("bridge") or {}).get("host") or "127.0.0.1"
    if host not in ("127.0.0.1", "localhost", "::1") and not (
            (conf.get("bridge") or {}).get("password")
            or (conf.get("bridge") or {}).get("auth")):
        raise SystemExit("拒绝启动: 监听非本机地址必须设置 bridge.auth 或 bridge.password")
    args.host = host
    b = conf.get("bridge") or {}
    ssl_kw = {}
    if b.get("ssl_cert") and b.get("ssl_key"):
        ssl_kw = {"ssl_certfile": b["ssl_cert"], "ssl_keyfile": b["ssl_key"]}
    url = f"{'https' if ssl_kw else 'http'}://{args.host}:{port}/stage"

    print()
    print("  Vidu S2 组件版数字人(源码 DEV)")
    print(f"  → {url}")
    print(f"  豆包全双工: {'https' if ssl_kw else 'http'}://{args.host}:{port}/duplex")
    print(f"  纯语音对照: {'https' if ssl_kw else 'http'}://{args.host}:{port}/voicechat  (GPT 直连, 不经 Vidu)")
    print(f"  会话端点: https://{(conf.get('vidu') or {}).get('host')}  (组件版 /live/s_avatar/component)")
    print(f"  LLM    : {(conf.get('llm') or {}).get('base_url')}  {(conf.get('llm') or {}).get('model')}")
    print(f"  TTS    : {(conf.get('tts') or {}).get('omnivoice_base')}  音色={(conf.get('tts') or {}).get('voice')}")
    print()

    if not args.no_browser:
        threading.Timer(1.2, lambda: webbrowser.open(url)).start()

    import uvicorn
    from .bridge import app
    uvicorn.run(app, host=args.host, port=port, log_level="info", **ssl_kw)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
