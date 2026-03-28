"""
workers/audio_worker.py — WebSocket Audio Receiver
====================================================
Accepts WebSocket connections from the ESP32.
Strips WAV headers from each binary frame.
Feeds raw PCM into the session.
Drains STT buffer every 30 seconds (non-blocking).
"""

import asyncio
import struct
import time
from typing import Optional

import websockets
from websockets.server import WebSocketServerProtocol

from config import WS_PORT, WAV_HEADER_BYTES, DEBUG_AUDIO, STT_CHUNK_SECONDS
from core.session import get_session, Session
from services.stt_service import get_stt


class AudioWorker:
    def __init__(self):
        self._server    = None
        self._stt       = get_stt()
        self._connected = False

    async def start(self):
        print(f"[AudioWorker] WebSocket server starting on ws://0.0.0.0:{WS_PORT}")
        self._server = await websockets.serve(
            self._handle_client,
            "0.0.0.0",
            WS_PORT,
            max_size = 64 * 1024,      # 64KB max frame
            ping_interval = 20,
            ping_timeout  = 30,
        )
        print(f"[AudioWorker] Listening on ws://0.0.0.0:{WS_PORT}")

    async def _handle_client(self, ws: WebSocketServerProtocol, path: str):
        addr = ws.remote_address
        print(f"[AudioWorker] ESP32 connected from {addr}")
        self._connected = True

        session = get_session()
        chunks_rx   = 0
        bytes_rx    = 0
        last_stats  = time.time()
        last_stt    = time.time()

        try:
            async for message in ws:

                # ── Text message: JSON command/status from ESP32 ──
                if isinstance(message, str):
                    print(f"[AudioWorker] ESP32 msg: {message[:120]}")
                    continue

                # ── Binary message: WAV chunk ─────────────────────
                if len(message) <= WAV_HEADER_BYTES:
                    continue

                # Validate RIFF header
                if message[:4] != b'RIFF':
                    if DEBUG_AUDIO:
                        print(f"[AudioWorker] Non-RIFF frame ({len(message)}B) — skipping")
                    continue

                # Strip 44-byte WAV header, get raw PCM
                pcm = message[WAV_HEADER_BYTES:]
                session.add_pcm(pcm)

                chunks_rx += 1
                bytes_rx  += len(pcm)

                # ── Stats every 10s ───────────────────────────────
                if time.time() - last_stats >= 10:
                    last_stats = time.time()
                    mb = bytes_rx / 1048576
                    print(f"[AudioWorker] Rx: {chunks_rx} chunks | "
                          f"{mb:.1f} MB | {session.audio_seconds():.0f}s audio")

                # ── Drain STT buffer every 30s ────────────────────
                if time.time() - last_stt >= STT_CHUNK_SECONDS:
                    last_stt = time.time()
                    await self._flush_stt(session)

        except websockets.exceptions.ConnectionClosedOK:
            print(f"[AudioWorker] ESP32 disconnected normally")
        except websockets.exceptions.ConnectionClosedError as e:
            print(f"[AudioWorker] ESP32 connection error: {e}")
        except Exception as e:
            print(f"[AudioWorker] Unexpected error: {e}")
        finally:
            self._connected = False
            # Final STT flush on disconnect
            await self._flush_stt(session, force=True)
            print(f"[AudioWorker] Session {session.session_id}: "
                  f"{chunks_rx} chunks, {session.audio_seconds():.0f}s audio")

    async def _flush_stt(self, session: Session, force: bool = False):
        """Send buffered PCM to STT service."""
        if force:
            pcm = session.force_drain_stt_buffer()
        else:
            pcm = session.drain_stt_buffer(threshold_ms=STT_CHUNK_SECONDS * 1000)

        if pcm and len(pcm) > 3200:  # at least 100ms
            start_byte = session.audio_bytes_rx - len(pcm)
            
            # 🔥 CRITICAL FIX: We must define a quick async wrapper to handle the blocking thread
            async def run_stt_task():
                loop = asyncio.get_event_loop()
                await loop.run_in_executor(
                    None,
                    self._stt.transcribe_chunk,
                    pcm, session, start_byte
                )

            # Now create_task will be happy because it is receiving a coroutine!
            asyncio.create_task(run_stt_task())

    def is_connected(self) -> bool:
        return self._connected


# ── Module-level singleton ────────────────────────────────────────────────────
_worker: Optional[AudioWorker] = None

def get_audio_worker() -> AudioWorker:
    global _worker
    if _worker is None:
        _worker = AudioWorker()
    return _worker