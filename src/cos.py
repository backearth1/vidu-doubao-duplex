"""腾讯云 COS: 把本地视频传到桶里, 生成带签名的临时下载 URL(给 Vidu type=16 云端取视频用)。

密钥只从 config.json 的 cos 段读(secret_id / secret_key / bucket / region), 不写进代码。
对象默认私有, 只靠签名 URL 临时可读(默认 2 小时), 不需要把桶设成公有读。
"""
from __future__ import annotations

import asyncio
import pathlib

from . import config as appconf


def _conf() -> dict:
    c = appconf.load().get("cos") or {}
    miss = [k for k in ("secret_id", "secret_key", "bucket", "region") if not c.get(k)]
    if miss:
        raise RuntimeError("COS 未配置: 缺 cos." + " / cos.".join(miss))
    return c


def _client(c: dict):
    from qcloud_cos import CosConfig, CosS3Client
    return CosS3Client(CosConfig(Region=c["region"], SecretId=c["secret_id"],
                                 SecretKey=c["secret_key"], Scheme="https"))


def _key(name: str) -> str:
    return (_conf().get("prefix") or "cyber-xiaoya/clips/").rstrip("/") + "/" + name


def _upload_sync(path: pathlib.Path, name: str) -> str:
    c = _conf()
    cli = _client(c)
    key = _key(name)
    # upload_file 自带分块/断点续传, 大视频也稳
    cli.upload_file(Bucket=c["bucket"], Key=key, LocalFilePath=str(path),
                    PartSize=8, MAXThread=4, EnableMD5=False)
    return key


def _sign_sync(key: str, expired: int) -> str:
    c = _conf()
    return _client(c).get_presigned_download_url(Bucket=c["bucket"], Key=key, Expired=expired)


def _exists_sync(key: str, size: int) -> bool:
    c = _conf()
    try:
        h = _client(c).head_object(Bucket=c["bucket"], Key=key)
        return int(h.get("Content-Length", -1)) == size
    except Exception:  # noqa: BLE001
        return False


async def ensure_uploaded(path: pathlib.Path, name: str) -> str:
    """已经传过(同名且大小一致)就跳过, 返回对象 key。"""
    key = _key(name)
    if await asyncio.to_thread(_exists_sync, key, path.stat().st_size):
        return key
    try:
        return await asyncio.to_thread(_upload_sync, path, name)
    except Exception as e:  # noqa: BLE001
        raise RuntimeError(f"COS 上传失败: {type(e).__name__}: {str(e)[:200]}") from e


async def signed_url(key: str, expired: int = 7200) -> str:
    return await asyncio.to_thread(_sign_sync, key, expired)


async def delete(name: str) -> None:
    c = _conf()
    await asyncio.to_thread(lambda: _client(c).delete_object(Bucket=c["bucket"], Key=_key(name)))
