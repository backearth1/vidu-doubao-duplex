"""火山引擎豆包语音合成(HTTP 单向流式 v3) 适配。

- 接口: POST https://openspeech.bytedance.com/api/v3/tts/unidirectional
- 鉴权: X-Api-Key(新版控制台 API Key) + X-Api-Resource-Id(如 seed-tts-2.0)
- 响应: 逐行 JSON, data 字段是 base64 音频; code=20000000 表示结束
- 直接请求 pcm/24k, 与 Vidu 要求的 s16le/24kHz/mono 一致, 无需 ffmpeg
"""
from __future__ import annotations

import asyncio
import base64
import json
import uuid

import httpx

from . import audio

URL = "https://openspeech.bytedance.com/api/v3/tts/unidirectional"


class VolcTTS:
    def __init__(self, api_key: str, resource_id: str = "seed-tts-2.0",
                 speaker: str = "", timeout_sec: float = 60):
        self.api_key = api_key
        self.resource_id = resource_id
        self.speaker = speaker
        self.timeout_sec = float(timeout_sec)
        self._loop_lock = asyncio.Lock()
        self._http: httpx.AsyncClient | None = None

    def _client(self) -> httpx.AsyncClient:
        if self._http is None:
            self._http = httpx.AsyncClient(timeout=self.timeout_sec, trust_env=False)
        return self._http

    async def synth_pcm(self, text: str, preset: dict) -> bytes:
        """文本 → PCM s16le/24kHz/mono。异常向上抛, 由引擎决定如何收尾。"""
        if not text.strip():
            return b""
        speaker = preset.get("speaker") or self.speaker
        body = {
            "user": {"uid": "cyber-xiaoya"},
            "req_params": {
                "text": text,
                "speaker": speaker,
                "audio_params": {"format": "pcm", "sample_rate": audio.SAMPLE_RATE},
            },
        }
        headers = {
            "X-Api-Key": self.api_key,
            "X-Api-Resource-Id": self.resource_id,
            "X-Api-Request-Id": str(uuid.uuid4()),
            "Content-Type": "application/json",
        }
        out = bytearray()
        async with self._loop_lock:
            try:
                async with self._client().stream("POST", URL, headers=headers, json=body) as r:
                    if r.status_code != 200:
                        raise RuntimeError(f"HTTP {r.status_code}: {(await r.aread())[:200]!r}")
                    async for line in r.aiter_lines():
                        line = line.strip()
                        if not line:
                            continue
                        j = json.loads(line)
                        code = j.get("code", 0)
                        if code == 0 and j.get("data"):
                            out += base64.b64decode(j["data"])
                        elif code == 20000000:
                            break
                        elif code not in (0, None):
                            raise RuntimeError(f"code={code} {j.get('message', '')}")
                        elif (j.get("header") or {}).get("code"):
                            h = j["header"]
                            raise RuntimeError(f"code={h['code']} {h.get('message', '')}")
            except RuntimeError as exc:
                raise RuntimeError(f"火山 TTS 合成失败: {exc}") from exc
            except httpx.HTTPError as exc:
                raise RuntimeError(f"火山 TTS 合成失败: {type(exc).__name__}: {exc}") from exc
        return bytes(out)

    def active_base(self) -> str:
        return "volcengine:" + self.resource_id
