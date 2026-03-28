"""
core/session.py — ClassTrack Session State
==========================================
One Session object lives for the duration of a lecture.
All workers read/write to the shared Session via thread-safe methods.

Session lifecycle:
  IDLE → ACTIVE (first audio received) → SAVING (session end) → IDLE
"""

import asyncio
import uuid
import time
import wave
import io
from dataclasses import dataclass, field
from typing import List, Optional, Dict
from pathlib import Path
from datetime import datetime
from threading import Lock

from config import AUDIO_DIR, AUDIO_SAMPLE_RATE, AUDIO_CHANNELS, AUDIO_BITS


# ── Event from edge AI ────────────────────────────────────────────────────────
@dataclass
class EdgeEvent:
    event_type:   str        # "note", "important", "exam", "camera", "start", "stop"
    phrase:       str        # what was heard
    confidence:   float
    timestamp_ms: int        # millis since session start
    audio_offset: int        # byte offset in audio stream
    wall_time:    str = ""   # real clock time e.g. "14:23:05"

    def to_dict(self):
        return self.__dict__


# ── Transcript segment ────────────────────────────────────────────────────────
@dataclass
class TranscriptSegment:
    text:         str
    start_byte:   int        # audio byte offset where this segment starts
    end_byte:     int
    timestamp_ms: int
    is_final:     bool = True
    confidence:   float = 0.0

    def to_dict(self):
        return self.__dict__


# ── Summary chunk ─────────────────────────────────────────────────────────────
@dataclass
class SummaryChunk:
    text:         str
    start_ms:     int
    end_ms:       int
    key_points:   List[str] = field(default_factory=list)
    exam_items:   List[str] = field(default_factory=list)


# ── Main Session ──────────────────────────────────────────────────────────────
class Session:
    def __init__(self):
        self.session_id    = str(uuid.uuid4())[:8].upper()
        self.started_at    = datetime.now()
        self.started_ts    = time.time()
        self.is_active     = False
        self._lock         = Lock()

        # Audio
        self.audio_chunks:    List[bytes] = []   # raw PCM bytes
        self.audio_bytes_rx:  int = 0
        self.last_audio_ts:   float = 0

        # Transcript
        self.transcript:      List[TranscriptSegment] = []
        self.full_transcript: str = ""           # running concatenation

        # STT buffer — PCM accumulates here until threshold, then sent to STT
        self.stt_buffer:      bytearray = bytearray()
        self.stt_buffer_ms:   float = 0          # milliseconds in buffer

        # Summaries
        self.summaries:       List[SummaryChunk] = []
        self.last_summary_ms: float = 0

        # Edge AI events
        self.events:          List[EdgeEvent] = []

        # Images
        self.image_paths:     List[Path] = []

        # Google Drive / Sheets / Docs
        self.drive_folder_id: Optional[str] = None
        self.sheets_id:       Optional[str] = None
        self.doc_id:          Optional[str] = None

        # Output paths
        self.wav_path:        Optional[Path] = None

        print(f"[Session] Created — ID: {self.session_id}")

    # ── Audio ─────────────────────────────────────────────────────
    def add_pcm(self, pcm_bytes: bytes):
        """Add raw PCM bytes (no WAV header). Thread-safe."""
        with self._lock:
            self.audio_chunks.append(pcm_bytes)
            self.audio_bytes_rx += len(pcm_bytes)
            self.last_audio_ts   = time.time()
            self.stt_buffer     += pcm_bytes
            
            # Track ms in STT buffer
            self.stt_buffer_ms  += len(pcm_bytes) / (AUDIO_SAMPLE_RATE * AUDIO_CHANNELS * (AUDIO_BITS // 8)) * 1000
            
            if not self.is_active:
                self.is_active = True
                print(f"[Session] {self.session_id} — ACTIVE (first audio)")

    def drain_stt_buffer(self, threshold_ms: float = 30000) -> Optional[bytes]:
        """
        Returns PCM bytes from STT buffer if >= threshold_ms accumulated.
        Drains the buffer, but KEEPS the last 2 seconds to overlap speech boundaries.
        Returns None if not enough yet.
        """
        # Calculate bytes for 2 seconds of overlap:
        # 16000 Hz * 1 channel * 2 bytes (16-bit) = 32000 bytes per second
        OVERLAP_BYTES = 64000
        OVERLAP_MS    = 2000.0

        with self._lock:
            if self.stt_buffer_ms >= threshold_ms:
                data = bytes(self.stt_buffer)
                
                # Slice the buffer, keeping ONLY the last OVERLAP_BYTES
                if len(self.stt_buffer) > OVERLAP_BYTES:
                    self.stt_buffer = self.stt_buffer[-OVERLAP_BYTES:]
                    self.stt_buffer_ms = OVERLAP_MS
                else:
                    self.stt_buffer    = bytearray()
                    self.stt_buffer_ms = 0
                    
                return data
        return None

    def force_drain_stt_buffer(self) -> Optional[bytes]:
        """
        Force drain whatever is in STT buffer regardless of size.
        Used when the session ends to flush the final words.
        """
        with self._lock:
            if len(self.stt_buffer) > 0:
                data = bytes(self.stt_buffer)
                # On force drain, we completely clear it (no overlap needed)
                self.stt_buffer    = bytearray()
                self.stt_buffer_ms = 0
                return data
        return None

    # ── Transcript ────────────────────────────────────────────────
    def add_transcript(self, seg: TranscriptSegment):
        with self._lock:
            self.transcript.append(seg)
            self.full_transcript += " " + seg.text
            self.full_transcript  = self.full_transcript.strip()
        if True:  # DEBUG_STT equivalent
            print(f"[Transcript] {seg.text[:80]}{'...' if len(seg.text)>80 else ''}")

    def get_transcript_since(self, since_ms: float) -> str:
        """Get transcript text after a given timestamp."""
        with self._lock:
            parts = [s.text for s in self.transcript if s.timestamp_ms >= since_ms]
        return " ".join(parts)

    # ── Events ───────────────────────────────────────────────────
    def add_event(self, evt: EdgeEvent):
        with self._lock:
            self.events.append(evt)
        print(f"[Session] Event: {evt.event_type} | '{evt.phrase}' | conf:{evt.confidence:.2f}")

    def get_events_since(self, since_ms: float) -> List[EdgeEvent]:
        with self._lock:
            return [e for e in self.events if e.timestamp_ms >= since_ms]

    # ── Summaries ─────────────────────────────────────────────────
    def add_summary(self, chunk: SummaryChunk):
        with self._lock:
            self.summaries.append(chunk)
        print(f"[Session] Summary added: {len(chunk.key_points)} key points")

    # ── Images ───────────────────────────────────────────────────
    def add_image(self, path: Path):
        with self._lock:
            self.image_paths.append(path)

    # ── Stats ─────────────────────────────────────────────────────
    def duration_seconds(self) -> float:
        return time.time() - self.started_ts

    def audio_seconds(self) -> float:
        return self.audio_bytes_rx / (AUDIO_SAMPLE_RATE * AUDIO_CHANNELS * (AUDIO_BITS // 8))

    def stats(self) -> dict:
        return {
            "session_id":     self.session_id,
            "duration_s":     round(self.duration_seconds(), 1),
            "audio_s":        round(self.audio_seconds(), 1),
            "audio_bytes":    self.audio_bytes_rx,
            "transcript_len": len(self.full_transcript),
            "segments":       len(self.transcript),
            "events":         len(self.events),
            "summaries":      len(self.summaries),
            "images":         len(self.image_paths),
        }

    # ── Save full WAV ─────────────────────────────────────────────
    def save_wav(self) -> Path:
        ts  = self.started_at.strftime("%Y%m%d_%H%M%S")
        out = AUDIO_DIR / f"session_{self.session_id}_{ts}.wav"
        with wave.open(str(out), 'wb') as wf:
            wf.setnchannels(AUDIO_CHANNELS)
            wf.setsampwidth(AUDIO_BITS // 8)
            wf.setframerate(AUDIO_SAMPLE_RATE)
            with self._lock:
                for chunk in self.audio_chunks:
                    wf.writeframes(chunk)
        self.wav_path = out
        print(f"[Session] WAV saved: {out} ({self.audio_seconds():.1f}s)")
        return out

    def __repr__(self):
        return (f"<Session {self.session_id} "
                f"active={self.is_active} "
                f"audio={self.audio_seconds():.0f}s "
                f"events={len(self.events)}>")


# ── Global session registry ───────────────────────────────────────────────────
# Simple single-session model for ClassTrack
# (one lecturer, one device, one session at a time)

_current_session: Optional[Session] = None
_session_lock = Lock()


def get_session() -> Session:
    """Get or create the current active session."""
    global _current_session
    with _session_lock:
        if _current_session is None:
            _current_session = Session()
        return _current_session


def new_session() -> Session:
    """Close current session (if any) and start a new one."""
    global _current_session
    with _session_lock:
        _current_session = Session()
        return _current_session


def close_session() -> Optional[Session]:
    """Mark current session as closed. Returns it for final processing."""
    global _current_session
    with _session_lock:
        s = _current_session
        _current_session = None
        return s