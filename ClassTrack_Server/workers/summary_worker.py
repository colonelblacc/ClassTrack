"""
workers/summary_worker.py — Gemini Summarisation Worker
=========================================================
Background asyncio task that wakes every 5 minutes,
takes the latest transcript chunk, sends to Gemini,
and stores the structured LectureNotes in the session.

Also triggers Drive/Sheets updates after each summary.
"""

import asyncio
import time
from typing import List, Optional

from config import GEMINI_SUMMARY_INTERVAL, DEBUG_GEMINI
from core.session import get_session, Session
from services.gemini_service import get_gemini, LectureNotes
from services.drive_service import get_drive


class SummaryWorker:
    """
    Runs as a background asyncio task.
    Every GEMINI_SUMMARY_INTERVAL seconds (default 300s = 5min),
    summarises the latest transcript chunk via Gemini.
    """

    def __init__(self):
        self._gemini     = get_gemini()
        self._drive      = get_drive()
        self._running    = False
        self.notes_cache: List[LectureNotes] = []   # all summaries this session

    async def run(self):
        """Main loop — call with asyncio.create_task()"""
        self._running = True
        print(f"[SummaryWorker] Started — interval: {GEMINI_SUMMARY_INTERVAL}s")

        last_summary_ms = 0.0

        while self._running:
            await asyncio.sleep(10)   # check every 10s

            session = get_session()
            if not session.is_active:
                continue

            duration_ms = session.duration_seconds() * 1000

            # Check if it's time to summarise
            time_since_last = duration_ms - last_summary_ms
            if time_since_last < GEMINI_SUMMARY_INTERVAL * 1000:
                continue

            # Check if there's enough new transcript
            new_transcript = session.get_transcript_since(last_summary_ms)
            if len(new_transcript.strip()) < 100:
                if DEBUG_GEMINI:
                    print(f"[SummaryWorker] Waiting — only {len(new_transcript)} chars since last summary")
                continue

            since_ms = last_summary_ms
            until_ms = duration_ms
            last_summary_ms = duration_ms

            print(f"[SummaryWorker] Summarising {since_ms/60000:.1f}–{until_ms/60000:.1f} min...")

            # Run Gemini in thread pool (blocking)
            loop = asyncio.get_event_loop()
            notes = await loop.run_in_executor(
                None,
                self._gemini.summarise,
                session, since_ms, until_ms
            )

            if notes:
                self.notes_cache.append(notes)
                
                # 🔥 THE FIX: Push the summary back to the shared Session state
                session.add_summary(notes)
                
                print(f"[SummaryWorker] Summary #{len(self.notes_cache)}: '{notes.topic}'")

                # Update Google Sheets with summary
                if session.sheets_id:
                    await loop.run_in_executor(
                        None,
                        self._drive.log_summary_to_sheet,
                        session.sheets_id,
                        notes.topic,
                        notes.key_points,
                        since_ms / 60000,
                        until_ms / 60000
                    )

    def stop(self):
        self._running = False

    async def force_summarise(self, session: Session) -> Optional[LectureNotes]:
        """
        Force a summary of remaining transcript.
        Called at session end before PDF generation.
        """
        duration_ms     = session.duration_seconds() * 1000
        last_summary_ms = session.summaries[-1].end_ms if session.summaries else 0

        remaining = session.get_transcript_since(last_summary_ms)
        if len(remaining.strip()) < 50:
            return None

        print("[SummaryWorker] Force summarising remaining transcript...")
        loop = asyncio.get_event_loop()
        notes = await loop.run_in_executor(
            None,
            self._gemini.summarise,
            session, last_summary_ms, duration_ms
        )
        if notes:
            self.notes_cache.append(notes)
            # Ensure the final summary also makes it into the session state
            session.add_summary(notes) 
            
        return notes

    async def generate_final(self, session: Session) -> Optional[LectureNotes]:
        """Generate comprehensive final notes from complete session."""
        loop = asyncio.get_event_loop()
        return await loop.run_in_executor(
            None,
            self._gemini.generate_final_notes,
            session
        )


# ── Singleton ─────────────────────────────────────────────────────────────────
_worker: Optional[SummaryWorker] = None

def get_summary_worker() -> SummaryWorker:
    global _worker
    if _worker is None:
        _worker = SummaryWorker()
    return _worker