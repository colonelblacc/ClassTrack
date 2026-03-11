"""
services/stt_service.py — Google Speech-to-Text
================================================
Receives PCM audio chunks from the session STT buffer.
Sends to Google STT free tier (LINEAR16, 16kHz, en-IN).
Appends TranscriptSegment results back to the session.

Free tier: 60 min/month — more than enough for demo.
"""

import time
import struct
import io
from typing import Optional

from config import (
    GOOGLE_CREDENTIALS_JSON, STT_LANGUAGE,
    STT_SAMPLE_RATE, STT_ENCODING, DEBUG_STT
)
from core.session import Session, TranscriptSegment


def _pcm_to_wav_bytes(pcm: bytes) -> bytes:
    """Wrap raw PCM bytes in a WAV container for Google STT."""
    num_frames   = len(pcm) // 2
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
    """
    Wraps Google Cloud Speech-to-Text v1.
    Call transcribe_chunk() with raw PCM bytes.
    """

    def __init__(self):
        self._client = None
        self._config = None
        self._ready  = False
        self._init()

    def _init(self):
        try:
            from google.cloud import speech
            from google.oauth2 import service_account

            creds = service_account.Credentials.from_service_account_file(
                str(GOOGLE_CREDENTIALS_JSON),
                scopes=["https://www.googleapis.com/auth/cloud-platform"]
            )
            self._client = speech.SpeechClient(credentials=creds)

            self._config = speech.RecognitionConfig(
                encoding            = speech.RecognitionConfig.AudioEncoding.LINEAR16,
                sample_rate_hertz   = STT_SAMPLE_RATE,
                language_code       = STT_LANGUAGE,
                # Additional language hints for Indian classroom context
                alternative_language_codes = ["en-US", "en-GB"],
                enable_automatic_punctuation = True,
                # Free tier supports standard model
                model               = "latest_long",
                use_enhanced        = False,   # enhanced = paid tier
                # Boost domain-specific words
                speech_contexts     = [
                    speech.SpeechContext(
                        phrases = [
                            "note this", "important", "exam question",
                            "theorem", "formula", "derivation",
                            "chapter", "definition", "example",
                        ],
                        boost = 15.0
                    )
                ],
                enable_word_time_offsets = True,
            )
            self._ready = True
            print("[STT] Google Speech-to-Text initialised OK")

        except FileNotFoundError:
            print(f"[STT] WARNING: credentials.json not found at {GOOGLE_CREDENTIALS_JSON}")
            print("[STT] Running in MOCK mode — transcripts will be placeholder text")
        except Exception as e:
            print(f"[STT] WARNING: Init failed ({e}) — running in MOCK mode")

    def transcribe_chunk(
        self,
        pcm_bytes: bytes,
        session:   Session,
        start_byte: int = 0
    ) -> Optional[str]:
        """
        Transcribe a PCM chunk.
        Appends TranscriptSegment to session.
        Returns the transcript text or None.
        """
        if len(pcm_bytes) < 3200:   # less than 100ms — skip
            return None

        if not self._ready:
            return self._mock_transcribe(pcm_bytes, session, start_byte)

        try:
            from google.cloud import speech

            wav_bytes = _pcm_to_wav_bytes(pcm_bytes)
            audio     = speech.RecognitionAudio(content=wav_bytes)
            t0        = time.time()

            response = self._client.recognize(
                config=self._config,
                audio=audio
            )

            elapsed = (time.time() - t0) * 1000
            if DEBUG_STT:
                print(f"[STT] Google responded in {elapsed:.0f}ms")

            texts = []
            for result in response.results:
                alt = result.alternatives[0]
                texts.append(alt.transcript)

                seg = TranscriptSegment(
                    text         = alt.transcript.strip(),
                    start_byte   = start_byte,
                    end_byte     = start_byte + len(pcm_bytes),
                    timestamp_ms = int(session.duration_seconds() * 1000),
                    confidence   = alt.confidence,
                    is_final     = True,
                )
                session.add_transcript(seg)

            return " ".join(texts) if texts else None

        except Exception as e:
            print(f"[STT] Error: {e}")
            return None

    def _mock_transcribe(
        self, pcm_bytes: bytes, session: Session, start_byte: int
    ) -> str:
        """
        Mock transcription when credentials not available.
        Used for development / testing.
        """
        duration_s = len(pcm_bytes) / (STT_SAMPLE_RATE * 2)
        mock_text  = f"[Mock transcript — {duration_s:.1f}s of audio at byte {start_byte}]"

        seg = TranscriptSegment(
            text         = mock_text,
            start_byte   = start_byte,
            end_byte     = start_byte + len(pcm_bytes),
            timestamp_ms = int(session.duration_seconds() * 1000),
            confidence   = 1.0,
            is_final     = True,
        )
        session.add_transcript(seg)
        return mock_text


# ── Module-level singleton ────────────────────────────────────────────────────
_stt: Optional[STTService] = None

def get_stt() -> STTService:
    global _stt
    if _stt is None:
        _stt = STTService()
    return _stt
