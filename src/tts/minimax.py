"""MiniMax 语音合成(T2A v2, 非流式) 适配。

- 接口: POST https://api.minimaxi.com/v1/t2a_v2 (国内站; 海外站 api.minimax.io 的 key 不通用)
- 鉴权: Authorization: Bearer <key>
- 响应: JSON, data.audio 是 **hex** 编码音频; base_resp.status_code=0 表示成功
- 直接请求 pcm/24k/mono, 与 Vidu 要求的 s16le/24kHz/mono 一致, 无需 ffmpeg
"""
from __future__ import annotations

import asyncio

import httpx

from . import audio


class MiniMaxTTS:
    def __init__(self, api_key: str, model: str = "speech-2.8-turbo", voice: str = "",
                 base_url: str = "https://api.minimaxi.com", speed: float = 1.0,
                 timeout_sec: float = 60):
        self.api_key = api_key
        self.model = model
        self.voice = voice
        self.base_url = base_url.rstrip("/")
        self.speed = float(speed)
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
        body = {
            "model": self.model,
            "text": text,
            "stream": False,
            "voice_setting": {"voice_id": preset.get("speaker") or self.voice,
                              "speed": self.speed, "vol": 1, "pitch": 0},
            "audio_setting": {"sample_rate": audio.SAMPLE_RATE, "format": "pcm", "channel": 1},
        }
        headers = {"Authorization": f"Bearer {self.api_key}"}
        async with self._loop_lock:
            try:
                r = await self._client().post(self.base_url + "/v1/t2a_v2",
                                              headers=headers, json=body)
                j = r.json()
            except (httpx.HTTPError, ValueError) as exc:
                raise RuntimeError(f"MiniMax TTS 合成失败: {type(exc).__name__}: {exc}") from exc
        br = j.get("base_resp") or {}
        if r.status_code != 200 or br.get("status_code", 0) != 0:
            raise RuntimeError(f"MiniMax TTS 合成失败: HTTP {r.status_code} "
                               f"code={br.get('status_code')} {br.get('status_msg', '')}")
        hexs = (j.get("data") or {}).get("audio") or ""
        if not hexs:
            raise RuntimeError("MiniMax TTS 合成失败: 返回无音频")
        return bytes.fromhex(hexs)

    def active_base(self) -> str:
        return "minimax:" + self.model
