"""
services/gemini_service.py — Gemini 1.5 Flash Summarisation
=============================================================
Every 5 minutes, takes the latest transcript chunk + events
and generates structured Cornell Notes output:
  - Key concepts
  - Detailed notes
  - Exam items (flagged by edge AI or detected from content)
  - Summary paragraph
  - Questions for review

Free tier: 15 req/min, 1M tokens/day — plenty for a lecture.
"""

import json
import time
from typing import Optional, List
from dataclasses import dataclass, field

from config import (
    GOOGLE_CREDENTIALS_JSON, GEMINI_MODEL,
    GEMINI_MAX_TOKENS, DEBUG_GEMINI
)
from core.session import Session, SummaryChunk, EdgeEvent


# ── Structured output from Gemini ────────────────────────────────────────────
@dataclass
class LectureNotes:
    topic:        str
    summary:      str
    key_points:   List[str]    = field(default_factory=list)
    detailed:     List[dict]   = field(default_factory=list)  # [{heading, content}]
    exam_items:   List[str]    = field(default_factory=list)
    definitions:  List[dict]   = field(default_factory=list)  # [{term, definition}]
    questions:    List[str]    = field(default_factory=list)
    diagram_desc: List[str]    = field(default_factory=list)

    def to_dict(self):
        return self.__dict__


# ── Gemini prompt builder ─────────────────────────────────────────────────────
def _build_prompt(
    transcript:  str,
    events:      List[EdgeEvent],
    session_min: float
) -> str:

    # Format events for context
    event_lines = []
    for e in events:
        ts_min = e.timestamp_ms / 60000
        event_lines.append(f"  [{ts_min:.1f}min] {e.event_type.upper()}: '{e.phrase}'")
    events_str = "\n".join(event_lines) if event_lines else "  (none)"

    return f"""You are an expert academic note-taker analysing a university lecture transcript.

LECTURE TRANSCRIPT (last 5 minutes, starting at {session_min:.1f} min):
---
{transcript}
---

TEACHER SIGNALS (detected by edge AI during this segment):
{events_str}

Generate structured Cornell-style lecture notes. Respond ONLY with valid JSON, no markdown, no explanation.

JSON schema:
{{
  "topic": "string — main topic of this segment",
  "summary": "string — 2-3 sentence summary of this segment",
  "key_points": ["string", ...],
  "detailed": [
    {{"heading": "string", "content": "string — detailed explanation"}}
  ],
  "exam_items": ["string — things teacher flagged for exam or that are likely exam content"],
  "definitions": [
    {{"term": "string", "definition": "string"}}
  ],
  "questions": ["string — review questions a student should be able to answer"],
  "diagram_desc": ["string — descriptions of any diagrams/figures mentioned"]
}}

Rules:
- exam_items: include ANYTHING the teacher flagged as "exam" AND anything that looks like it could be tested
- key_points: 3-7 bullet points, each max 15 words
- questions: 3-5 questions, progressively harder
- If transcript is unclear or very short, still produce valid JSON with best-effort content
- Preserve technical terms, formulas, and proper nouns exactly as spoken"""


class GeminiService:
    """
    Wraps Google Gemini 1.5 Flash API for lecture summarisation.
    """

    def __init__(self):
        self._model  = None
        self._ready  = False
        self._init()

    def _init(self):
        try:
            import google.generativeai as genai
            from google.oauth2 import service_account

            # Gemini uses API key OR service account
            # Try service account first (same credentials.json)
            creds = service_account.Credentials.from_service_account_file(
                str(GOOGLE_CREDENTIALS_JSON),
                scopes=["https://www.googleapis.com/auth/generative-language"]
            )
            genai.configure(credentials=creds)
            self._model = genai.GenerativeModel(GEMINI_MODEL)
            self._ready = True
            print(f"[Gemini] Initialised — model: {GEMINI_MODEL}")

        except FileNotFoundError:
            print(f"[Gemini] WARNING: credentials.json not found — using MOCK mode")
        except Exception as e:
            print(f"[Gemini] WARNING: Init failed ({e}) — using MOCK mode")

    def summarise(
        self,
        session:    Session,
        since_ms:   float,
        until_ms:   float
    ) -> Optional[LectureNotes]:
        """
        Summarise the transcript from since_ms to until_ms.
        Adds SummaryChunk to session.
        Returns LectureNotes or None.
        """
        transcript = session.get_transcript_since(since_ms)
        events     = session.get_events_since(since_ms)
        session_min = since_ms / 60000

        if len(transcript.strip()) < 50:
            if DEBUG_GEMINI:
                print(f"[Gemini] Skipping — transcript too short ({len(transcript)} chars)")
            return None

        if not self._ready:
            return self._mock_summarise(session, since_ms, until_ms, transcript)

        try:
            prompt = _build_prompt(transcript, events, session_min)
            t0     = time.time()

            if DEBUG_GEMINI:
                print(f"[Gemini] Sending {len(transcript)} chars to {GEMINI_MODEL}...")

            response = self._model.generate_content(
                prompt,
                generation_config={
                    "response_mime_type": "application/json", # 🔥 Forces native JSON output
                    "max_output_tokens": GEMINI_MAX_TOKENS,
                    "temperature":       0.2,   # low temp = factual, consistent
                    "top_p":             0.8,
                }
            )

            elapsed = (time.time() - t0) * 1000
            if DEBUG_GEMINI:
                print(f"[Gemini] Response in {elapsed:.0f}ms")

            # Parse pure JSON from response
            raw = response.text.strip()
            data  = json.loads(raw)
            notes = LectureNotes(**{k: data.get(k, v)
                                   for k, v in LectureNotes.__dataclass_fields__.items()
                                   if k in data})

            # Save to session
            chunk = SummaryChunk(
                text       = notes.summary,
                start_ms   = int(since_ms),
                end_ms     = int(until_ms),
                key_points = notes.key_points,
                exam_items = notes.exam_items,
            )
            
            # Note: The worker already called session.add_summary(chunk) in my previous misdirection,
            # but since we fixed that, we keep the add_summary call here where it belongs!
            session.add_summary(chunk)

            if DEBUG_GEMINI:
                print(f"[Gemini] Topic: {notes.topic}")
                print(f"[Gemini] Key points: {len(notes.key_points)}")
                print(f"[Gemini] Exam items: {len(notes.exam_items)}")

            return notes

        except json.JSONDecodeError as e:
            print(f"[Gemini] JSON parse error: {e}")
            print(f"[Gemini] Raw response: {response.text[:200]}")
            return None
        except Exception as e:
            print(f"[Gemini] Error: {e}")
            return None

    def _mock_summarise(
        self, session: Session, since_ms: float, until_ms: float, transcript: str
    ) -> LectureNotes:
        """Mock notes for development."""
        notes = LectureNotes(
            topic       = f"Mock Topic at {since_ms/60000:.1f} min",
            summary     = f"[Mock] {transcript[:120]}...",
            key_points  = ["Key point 1 (mock)", "Key point 2 (mock)", "Key point 3 (mock)"],
            detailed    = [{"heading": "Main Content", "content": transcript[:300]}],
            exam_items  = ["Mock exam item — configure credentials.json for real content"],
            definitions = [{"term": "Mock", "definition": "Placeholder content"}],
            questions   = ["What is the main topic? (mock)", "How does it work? (mock)"],
            diagram_desc= [],
        )
        chunk = SummaryChunk(
            text       = notes.summary,
            start_ms   = int(since_ms),
            end_ms     = int(until_ms),
            key_points = notes.key_points,
            exam_items = notes.exam_items,
        )
        session.add_summary(chunk)
        return notes

    def generate_final_notes(self, session: Session) -> Optional[LectureNotes]:
        """
        Generate final comprehensive notes from full session transcript.
        Called once at session end.
        """
        transcript = session.full_transcript
        events     = session.events

        if len(transcript.strip()) < 100:
            return None

        # 🔥 Fix: Removed [:8000] truncation to allow full 1M token context window
        prompt = f"""You are an expert academic note-taker. 
Generate COMPREHENSIVE final Cornell Notes for this complete lecture.

FULL TRANSCRIPT:
---
{transcript}  
---

TEACHER SIGNALS (all detected during lecture):
{chr(10).join(f"  [{e.event_type}] {e.phrase}" for e in events)}

Generate complete final notes. Respond ONLY with valid JSON matching this schema:
{{
  "topic": "string — overall lecture topic",
  "summary": "string — comprehensive 4-5 sentence summary",
  "key_points": ["string", ...],
  "detailed": [{{"heading": "string", "content": "string"}}],
  "exam_items": ["string", ...],
  "definitions": [{{"term": "string", "definition": "string"}}],
  "questions": ["string", ...],
  "diagram_desc": ["string", ...]
}}"""

        if not self._ready:
            return self._mock_summarise(session, 0, session.duration_seconds()*1000, transcript)

        try:
            response = self._model.generate_content(
                prompt,
                generation_config={
                    "response_mime_type": "application/json", # 🔥 Forces native JSON output
                    "max_output_tokens": 8192,
                    "temperature": 0.1
                }
            )
            raw  = response.text.strip()
            data = json.loads(raw)
            return LectureNotes(**{k: data.get(k, v)
                                  for k, v in LectureNotes.__dataclass_fields__.items()
                                  if k in data})
        except Exception as e:
            print(f"[Gemini] Final notes error: {e}")
            return None


# ── Singleton ─────────────────────────────────────────────────────────────────
_gemini: Optional[GeminiService] = None

def get_gemini() -> GeminiService:
    global _gemini
    if _gemini is None:
        _gemini = GeminiService()
    return _gemini