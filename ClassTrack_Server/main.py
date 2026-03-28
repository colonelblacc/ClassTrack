"""
╔══════════════════════════════════════════════════════════════════╗
║  ClassTrack Server — main.py                                     ║
║  FastAPI + WebSocket audio receiver + REST API                   ║
╠══════════════════════════════════════════════════════════════════╣
║  Endpoints:                                                      ║
║                                                                  ║
║  WebSocket:                                                      ║
║    ws://HOST:8765          ← ESP32 audio stream (WAV chunks)     ║
║                                                                  ║
║  HTTP (FastAPI on port 8000):                                    ║
║    POST /upload_image      ← ESP32 JPEG frames                   ║
║    POST /event             ← ESP32 edge AI events                ║
║    GET  /status            ← current session stats               ║
║    GET  /transcript        ← live transcript text                ║
║    POST /end_session       ← finalise, generate PDF + upload     ║
║    GET  /health            ← server health check                 ║
╚══════════════════════════════════════════════════════════════════╝
"""

import asyncio
import time
import io
import os
from datetime import datetime
from pathlib import Path
from typing import Optional

import uvicorn
from fastapi import FastAPI, Request, HTTPException, BackgroundTasks
from fastapi.responses import JSONResponse, FileResponse
from fastapi.middleware.cors import CORSMiddleware
from fastapi.staticfiles import StaticFiles

from config import (
    HOST, HTTP_PORT, WS_PORT,
    IMAGES_DIR, OUTPUTS_DIR, DEBUG_EVENTS
)
from core.session import get_session, new_session, close_session, EdgeEvent
from workers.audio_worker import get_audio_worker
from workers.summary_worker import get_summary_worker
from services.drive_service import get_drive
from services.pdf_service import generate_cornell_pdf


# ── App ───────────────────────────────────────────────────────────────────────
app = FastAPI(
    title       = "ClassTrack Server",
    description = "Autonomous lecture recording and note-taking system",
    version     = "1.0.0",
)

app.add_middleware(
    CORSMiddleware,
    allow_origins  = ["*"],
    allow_methods  = ["*"],
    allow_headers  = ["*"],
)

# ── Dashboard UI at http://localhost:8000 ─────────────────────────────────────
from fastapi.responses import HTMLResponse
from fastapi.staticfiles import StaticFiles
app.mount("/static", StaticFiles(directory=str(Path(__file__).parent / "static")), name="static")

@app.get("/", response_class=HTMLResponse)
async def dashboard():
    return HTMLResponse((Path(__file__).parent / "static" / "index.html").read_text(encoding="utf-8"))


# ── Startup ───────────────────────────────────────────────────────────────────
@app.on_event("startup")
async def startup():
    print("\n╔══════════════════════════════════════════════╗")
    print("║   ClassTrack Server v1.0 — Starting Up       ║")
    print("╚══════════════════════════════════════════════╝")

    # Start WebSocket audio server
    audio_worker = get_audio_worker()
    await audio_worker.start()

    # Start background summarisation loop
    summary_worker = get_summary_worker()
    asyncio.create_task(summary_worker.run())

    # Ensure session exists
    session = get_session()
    drive   = get_drive()

    # Create Drive folder for this session
    asyncio.create_task(_init_drive(session))

    print(f"\n[Server] HTTP  → http://{HOST}:{HTTP_PORT}")
    print(f"[Server] WS    → ws://{HOST}:{WS_PORT}")
    print(f"[Server] Session → {session.session_id}")
    print(f"[Server] Ready — waiting for ESP32...\n")


async def _init_drive(session):
    """Initialise Google Drive resources for the session."""
    drive = get_drive()
    loop  = asyncio.get_event_loop()
    await loop.run_in_executor(None, drive.create_session_folder, session)
    await loop.run_in_executor(None, drive.create_transcript_doc, session)
    await loop.run_in_executor(None, drive.create_event_sheet, session)


# ── Health check ──────────────────────────────────────────────────────────────
@app.get("/health")
async def health():
    return {"status": "ok", "time": datetime.now().isoformat()}


# ── Status ────────────────────────────────────────────────────────────────────
@app.get("/status")
async def status():
    session = get_session()
    audio_w = get_audio_worker()
    return {
        "session":         session.stats(),
        "esp32_connected": audio_w.is_connected(),
        "server_time":     datetime.now().isoformat(),
        
        # 🔥 ADD THESE TWO LINES so the dashboard can read the live data:
        "events":          [e.to_dict() for e in session.events],
        "summaries":       [{"text": s.text, "start_ms": s.start_ms, "end_ms": s.end_ms, "key_points": s.key_points, "exam_items": s.exam_items} for s in session.summaries]
    }

# ── Live transcript ───────────────────────────────────────────────────────────
@app.get("/transcript")
async def transcript(since_ms: float = 0):
    session = get_session()
    return {
        "transcript": session.get_transcript_since(since_ms),
        "full":       session.full_transcript,
        "segments":   len(session.transcript),
        "duration_s": session.duration_seconds(),
    }


# ── Image upload (from ESP32 camera) ─────────────────────────────────────────
@app.post("/upload_image")
async def upload_image(request: Request, background_tasks: BackgroundTasks):
    """
    Receives JPEG from ESP32 camera with metadata headers.
    Saves locally and uploads to Drive.
    """
    # Read metadata from custom headers
    session_uuid = request.headers.get("X-Session-UUID", "unknown")
    timestamp_ms = int(request.headers.get("X-Timestamp-Ms", "0"))
    frame_index  = int(request.headers.get("X-Frame-Index", "0"))
    mad_score    = float(request.headers.get("X-MAD-Score", "0"))
    audio_offset = int(request.headers.get("X-Audio-Offset", "0"))

    body = await request.body()
    if len(body) < 100:
        raise HTTPException(400, "Image too small")

    # Save JPEG locally
    ts       = datetime.now().strftime("%H%M%S")
    filename = f"frame_{frame_index:04d}_{ts}_mad{mad_score:.0f}.jpg"
    img_path = IMAGES_DIR / filename

    with open(img_path, "wb") as f:
        f.write(body)

    session = get_session()
    session.add_image(img_path)

    print(f"[ImageUpload] Frame #{frame_index} | MAD:{mad_score:.1f} | "
          f"{len(body)//1024}KB → {filename}")

    # Upload to Drive in background
    background_tasks.add_task(_upload_image_to_drive, img_path, session)

    return {"status": "ok", "frame": frame_index, "saved": filename}


async def _upload_image_to_drive(img_path: Path, session):
    drive = get_drive()
    loop  = asyncio.get_event_loop()
    if session.drive_folder_id:
        await loop.run_in_executor(
            None,
            drive.upload_file,
            img_path, "image/jpeg", session.drive_folder_id
        )


# ── Edge AI Event (from ESP32 or browser) ────────────────────────────────────
@app.post("/event")
async def receive_event(request: Request, background_tasks: BackgroundTasks):
    """
    Receives edge AI events from ESP32 WebSocket
    (re-posted by browser or directly from ESP32 HTTP).
    """
    try:
        data = await request.json()
    except Exception:
        raise HTTPException(400, "Invalid JSON")

    session = get_session()

    evt = EdgeEvent(
        event_type   = data.get("event", "note"),
        phrase       = data.get("phrase", ""),
        confidence   = float(data.get("confidence", 0.0)),
        timestamp_ms = int(data.get("timestampMs", session.duration_seconds() * 1000)),
        audio_offset = int(data.get("audioOffset", session.audio_bytes_rx)),
        wall_time    = datetime.now().strftime("%H:%M:%S"),
    )
    session.add_event(evt)

    # Get nearby transcript context for Sheets logging
    context = session.get_transcript_since(
        max(0, evt.timestamp_ms - 30000)
    )[:200]

    # Log to Sheets in background
    if session.sheets_id:
        background_tasks.add_task(
            _log_event_sheets, session.sheets_id, evt, context
        )

    return {"status": "ok", "event_id": len(session.events)}


async def _log_event_sheets(sheets_id, evt, context):
    drive = get_drive()
    loop  = asyncio.get_event_loop()
    await loop.run_in_executor(
        None, drive.log_event_to_sheet, sheets_id, evt, context
    )


# ── End session → generate PDF → upload everything ───────────────────────────
@app.post("/end_session")
async def end_session(background_tasks: BackgroundTasks):
    """
    Finalise the session:
    1. Force-flush STT buffer
    2. Force Gemini summarisation of remaining transcript
    3. Generate final comprehensive notes
    4. Generate Cornell Notes PDF
    5. Upload WAV + PDF to Drive
    6. Return download links
    """
    session = close_session()
    if not session:
        raise HTTPException(404, "No active session")

    print(f"\n[EndSession] Finalising session {session.session_id}...")
    result = {"session_id": session.session_id, "status": "processing"}

    # Run finalisation in background (takes 10-30s)
    background_tasks.add_task(_finalise_session, session)

    return result


async def _finalise_session(session):
    """Full session finalisation pipeline."""
    loop           = asyncio.get_event_loop()
    summary_worker = get_summary_worker()
    drive          = get_drive()

    # 1. Force final STT flush
    from workers.audio_worker import get_audio_worker
    audio_worker = get_audio_worker()
    from services.stt_service import get_stt
    stt = get_stt()
    pcm = session.force_drain_stt_buffer()
    if pcm and len(pcm) > 3200:
        await loop.run_in_executor(
            None, stt.transcribe_chunk, pcm, session, session.audio_bytes_rx
        )

    # 2. Force summarise remaining transcript
    await summary_worker.force_summarise(session)

    # 3. Generate final comprehensive notes
    final_notes = await summary_worker.generate_final(session)
    notes_list  = summary_worker.notes_cache
    if final_notes and final_notes not in notes_list:
        notes_list.append(final_notes)

    # 4. Save WAV
    wav_path = await loop.run_in_executor(None, session.save_wav)

    # 5. Generate Cornell Notes PDF
    try:
        pdf_path = await loop.run_in_executor(
            None, generate_cornell_pdf, session, notes_list
        )
        print(f"[EndSession] PDF: {pdf_path}")
    except Exception as e:
        print(f"[EndSession] PDF error: {e}")
        pdf_path = None

    # 6. Upload WAV + PDF to Drive
    if session.drive_folder_id:
        await loop.run_in_executor(
            None, drive.upload_file, wav_path, "audio/wav", session.drive_folder_id
        )
        if pdf_path and pdf_path.exists():
            await loop.run_in_executor(
                None, drive.upload_file, pdf_path, "application/pdf",
                session.drive_folder_id
            )

    print(f"\n[EndSession] ✓ Session {session.session_id} finalised")
    print(f"  Audio: {session.audio_seconds():.0f}s")
    print(f"  Transcript: {len(session.full_transcript)} chars")
    print(f"  Summaries: {len(session.summaries)}")
    print(f"  Events: {len(session.events)}")
    print(f"  Images: {len(session.image_paths)}")
    if pdf_path:
        print(f"  PDF: {pdf_path.name}")


# ── Download PDF ──────────────────────────────────────────────────────────────
@app.get("/download/{filename}")
async def download(filename: str):
    path = OUTPUTS_DIR / filename
    if not path.exists():
        raise HTTPException(404, "File not found")
    return FileResponse(path, filename=filename)


# ── List outputs ──────────────────────────────────────────────────────────────
@app.get("/outputs")
async def list_outputs():
    files = []
    for f in OUTPUTS_DIR.iterdir():
        if f.is_file():
            files.append({
                "name":     f.name,
                "size_kb":  f.stat().st_size // 1024,
                "modified": datetime.fromtimestamp(f.stat().st_mtime).isoformat()
            })
    return sorted(files, key=lambda x: x["modified"], reverse=True)


# ── Run ───────────────────────────────────────────────────────────────────────
if __name__ == "__main__":
    uvicorn.run(
        "main:app",
        host    = HOST,
        port    = HTTP_PORT,
        reload  = False,
        log_level = "info",
    )