"""
services/stt_service.py — Groq Whisper STT
================================================
Replaces Google STT with Groq's whisper-large-v3.
Insanely fast, generous free tier, handles overlap perfectly.
"""

import os
import time
import struct
import tempfile
from typing import Optional
from groq import Groq

from config import STT_SAMPLE_RATE, DEBUG_STT
from core.session import Session, TranscriptSegment

def _pcm_to_wav_bytes(pcm: bytes) -> bytes:
    """Wrap raw PCM bytes in a WAV container."""
    num_channels = 1
    sampwidth    = 2
    framerate    = STT_SAMPLE_RATE
    data_size    = len(pcm)
    header = struct.pack(
        '<4sI4s4sIHHIIHH4sI',
        b'RIFF', 36 + data_size, b'WAVE',
        b'fmt ', 16, 1, num_channels, framerate,
        framerate * num_channels * sampwidth,
        num_channels * sampwidth, sampwidth * 8,
        b'data', data_size
    )
    return header + pcm

class STTService:
    def __init__(self):
        self._client = None
        self._ready  = False
        self._init()

    def _init(self):
        api_key = os.environ.get("GROQ_API_KEY")
        if api_key:
            self._client = Groq(api_key=api_key)
            self._ready = True
            print("[STT] Groq Whisper initialised OK")
        else:
            print("[STT] WARNING: GROQ_API_KEY not found. Running in MOCK mode.")

    def transcribe_chunk(self, pcm_bytes: bytes, session: Session, start_byte: int = 0) -> Optional[str]:
        if len(pcm_bytes) < 32000:   # Require at least 1 second of audio
            return None

        if not self._ready:
            return "[Mock Transcript] Missing Groq API Key."

        try:
            wav_bytes = _pcm_to_wav_bytes(pcm_bytes)
            
            # Groq requires a file-like object with a filename
            with tempfile.NamedTemporaryFile(suffix=".wav", delete=False) as tmp:
                tmp.write(wav_bytes)
                tmp_path = tmp.name

            t0 = time.time()
            
            with open(tmp_path, "rb") as audio_file:
                transcription = self._client.audio.transcriptions.create(
                    file=(tmp_path, audio_file.read()),
                    model="whisper-large-v3",
                    prompt="Lecture notes covering important definitions, theorems, and exam questions.",
                    response_format="json",
                    language="en"
                )

            os.remove(tmp_path) # Cleanup

            elapsed = (time.time() - t0) * 1000
            if DEBUG_STT:
                print(f"[STT] Groq transcribed {len(pcm_bytes)/32000:.1f}s in {elapsed:.0f}ms")

            text = transcription.text.strip()
            
            if text:
                seg = TranscriptSegment(
                    text         = text,
                    start_byte   = start_byte,
                    end_byte     = start_byte + len(pcm_bytes),
                    timestamp_ms = int(session.duration_seconds() * 1000),
                    confidence   = 0.95, 
                    is_final     = True,
                )
                session.add_transcript(seg)

                # 🔥 HYBRID APPROACH: Server-Side Natural Language Scanner
                lower_text = text.lower()
                natural_triggers = {
                    "exam": [
                        "on the exam", "for the test", "midterm", 
                        "will be graded", "exam question", "testable"
                    ],
                    "important": [
                        "crucial point", "write this down", "most importantly", 
                        "pay attention to", "key concept", "remember this"
                    ]
                }

                for evt_type, phrases in natural_triggers.items():
                    for phrase in phrases:
                        if phrase in lower_text:
                            # Create an event automatically!
                            evt = EdgeEvent(
                                event_type   = evt_type,
                                phrase       = f"Auto-detected: '{phrase}'",
                                confidence   = 1.0, # 100% confidence because it's an exact text match
                                timestamp_ms = int(session.duration_seconds() * 1000),
                                audio_offset = start_byte,
                                wall_time    = time.strftime("%H:%M:%S")
                            )
                            session.add_event(evt)
                            if DEBUG_STT:
                                print(f"[STT-NLP] Caught natural trigger: {evt_type} ('{phrase}')")
                            break # Prevent spamming multiple of the same event in one chunk

            return text

        except Exception as e:
            print(f"[STT] Groq Error: {e}")
            return None

# ── Module-level singleton ────────────────────────────────────────────────────
_stt: Optional[STTService] = None

def get_stt() -> STTService:
    global _stt
    if _stt is None:
        _stt = STTService()
    return _stt