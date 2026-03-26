"""
╔══════════════════════════════════════════════════════════════════╗
║  ClassTrack Server — main.py                                     ║
║  FastAPI + WebSocket audio receiver + REST API                   ║
╠══════════════════════════════════════════════════════════════════╣
║  Session folder layout:                                          ║
║                                                                  ║
║  outputs/                                                        ║
║  └── session_<id>/                                               ║
║      ├── images/      ← JPEG frames from ESP32                   ║
║      ├── audio/       ← raw WAV recording                        ║
║      └── summaries/   ← per-interval JSON + final PDF            ║
║                                                                  ║
║  Endpoints:                                                      ║
║  WebSocket:                                                      ║
║    ws://HOST:8765          ← ESP32 audio stream (WAV chunks)     ║
║  HTTP (FastAPI on port 8000):                                    ║
║    POST /upload_image      ← ESP32 JPEG frames                   ║
║    POST /event             ← ESP32 edge AI events                ║
║    GET  /status            ← current session stats               ║
║    GET  /transcript        ← live transcript text                ║
║    POST /end_session       ← finalise, generate PDF + upload     ║
║    GET  /health            ← server health check                 ║
║    GET  /sessions          ← list all session folders            ║
║    GET  /sessions/{id}     ← list files inside one session       ║
║    GET  /download/{id}/{f} ← download a file from a session      ║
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
from fastapi.responses import JSONResponse, FileResponse, HTMLResponse
from fastapi.middleware.cors import CORSMiddleware
from fastapi.staticfiles import StaticFiles

from config import (
    HOST, HTTP_PORT, WS_PORT,
    OUTPUTS_DIR, DEBUG_EVENTS
)
from core.session import get_session, new_session, close_session, EdgeEvent
from workers.audio_worker import get_audio_worker
from workers.summary_worker import get_summary_worker
from services.drive_service import get_drive
from services.pdf_service import generate_cornell_pdf


# ── Helpers: per-session directory layout ─────────────────────────────────────

def session_dir(session) -> Path:
    """Root folder for a session: outputs/session_<id>/"""
    d = OUTPUTS_DIR / f"session_{session.session_id}"
    d.mkdir(parents=True, exist_ok=True)
    return d

def session_images_dir(session) -> Path:
    d = session_dir(session) / "images"
    d.mkdir(parents=True, exist_ok=True)
    return d

def session_audio_dir(session) -> Path:
    d = session_dir(session) / "audio"
    d.mkdir(parents=True, exist_ok=True)
    return d

def session_summaries_dir(session) -> Path:
    d = session_dir(session) / "summaries"
    d.mkdir(parents=True, exist_ok=True)
    return d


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

# ── Dashboard UI ──────────────────────────────────────────────────────────────
app.mount(
    "/static",
    StaticFiles(directory=str(Path(__file__).parent / "static")),
    name="static",
)

@app.get("/", response_class=HTMLResponse)
async def dashboard():
    return HTMLResponse(
        (Path(__file__).parent / "static" / "index.html").read_text(encoding="utf-8")
    )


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

    # Ensure session exists and create its folder tree immediately
    session = get_session()
    _init_session_dirs(session)          # ← create folders right away

    asyncio.create_task(_init_drive(session))

    print(f"\n[Server] HTTP    → http://{HOST}:{HTTP_PORT}")
    print(f"[Server] WS      → ws://{HOST}:{WS_PORT}")
    print(f"[Server] Session → {session.session_id}")
    print(f"[Server] Folder  → {session_dir(session)}")
    print(f"[Server] Ready — waiting for ESP32...\n")


def _init_session_dirs(session):
    """Create all sub-folders for the session up front."""
    session_images_dir(session)
    session_audio_dir(session)
    session_summaries_dir(session)
    print(f"[Session] Folders created under: {session_dir(session)}")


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
        "session_folder":  str(session_dir(session)),   # ← handy for debugging
        "esp32_connected": audio_w.is_connected(),
        "server_time":     datetime.now().isoformat(),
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
    Receives JPEG from ESP32 camera.
    Saves to: outputs/session_<id>/images/frame_<n>_<ts>_mad<score>.jpg
    """
    session_uuid = request.headers.get("X-Session-UUID", "unknown")
    timestamp_ms = int(request.headers.get("X-Timestamp-Ms", "0"))
    frame_index  = int(request.headers.get("X-Frame-Index", "0"))
    mad_score    = float(request.headers.get("X-MAD-Score", "0"))
    audio_offset = int(request.headers.get("X-Audio-Offset", "0"))

    body = await request.body()
    if len(body) < 100:
        raise HTTPException(400, "Image too small")

    session  = get_session()
    ts       = datetime.now().strftime("%H%M%S")
    filename = f"frame_{frame_index:04d}_{ts}_mad{mad_score:.0f}.jpg"

    # ── Save into session-specific images folder ──────────────────────────────
    img_path = session_images_dir(session) / filename
    with open(img_path, "wb") as f:
        f.write(body)

    session.add_image(img_path)

    print(f"[ImageUpload] Frame #{frame_index} | MAD:{mad_score:.1f} | "
          f"{len(body)//1024}KB → {img_path}")

    background_tasks.add_task(_upload_image_to_drive, img_path, session)

    return {
        "status":  "ok",
        "frame":   frame_index,
        "saved":   str(img_path.relative_to(OUTPUTS_DIR)),
    }


async def _upload_image_to_drive(img_path: Path, session):
    drive = get_drive()
    loop  = asyncio.get_event_loop()
    if session.drive_folder_id:
        await loop.run_in_executor(
            None,
            drive.upload_file,
            img_path, "image/jpeg", session.drive_folder_id
        )


# ── Edge AI Event ─────────────────────────────────────────────────────────────
@app.post("/event")
async def receive_event(request: Request, background_tasks: BackgroundTasks):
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

    context = session.get_transcript_since(
        max(0, evt.timestamp_ms - 30000)
    )[:200]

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


# ── End session ───────────────────────────────────────────────────────────────
@app.post("/end_session")
async def end_session(background_tasks: BackgroundTasks):
    """
    Finalise the session:
    1. Force-flush STT buffer
    2. Force Gemini summarisation
    3. Generate final notes
    4. Generate Cornell Notes PDF  → session_<id>/summaries/
    5. Save WAV                    → session_<id>/audio/
    6. Upload everything to Drive
    """
    session = close_session()
    if not session:
        raise HTTPException(404, "No active session")

    print(f"\n[EndSession] Finalising session {session.session_id}...")
    background_tasks.add_task(_finalise_session, session)

    return {
        "session_id":     session.session_id,
        "status":         "processing",
        "session_folder": str(session_dir(session)),
    }


async def _finalise_session(session):
    """Full session finalisation pipeline with per-session folders."""
    loop           = asyncio.get_event_loop()
    summary_worker = get_summary_worker()
    drive          = get_drive()

    # 1. Force final STT flush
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

    # 4. Save WAV → outputs/session_<id>/audio/session_<id>.wav
    wav_dest = session_audio_dir(session) / f"session_{session.session_id}.wav"
    wav_path = await loop.run_in_executor(
        None, session.save_wav, wav_dest        # pass dest path to save_wav
    )
    print(f"[EndSession] WAV saved → {wav_path}")

    # 5. Save per-interval summary JSONs → outputs/session_<id>/summaries/
    summaries_dir = session_summaries_dir(session)
    for i, notes in enumerate(notes_list, start=1):
        if hasattr(notes, "to_dict"):
            import json
            summary_path = summaries_dir / f"summary_{i:02d}.json"
            summary_path.write_text(
                json.dumps(notes.to_dict(), indent=2, ensure_ascii=False),
                encoding="utf-8",
            )
            print(f"[EndSession] Summary JSON → {summary_path}")

    # 6. Generate Cornell Notes PDF → outputs/session_<id>/summaries/session_<id>.pdf
    pdf_path = None
    try:
        pdf_dest = summaries_dir / f"session_{session.session_id}.pdf"
        pdf_path = await loop.run_in_executor(
            None, generate_cornell_pdf, session, notes_list, pdf_dest
        )
        print(f"[EndSession] PDF → {pdf_path}")
    except Exception as e:
        print(f"[EndSession] PDF error: {e}")

    # 7. Upload to Drive
    if session.drive_folder_id:
        if wav_path and Path(wav_path).exists():
            await loop.run_in_executor(
                None, drive.upload_file, wav_path, "audio/wav",
                session.drive_folder_id
            )
        if pdf_path and Path(pdf_path).exists():
            await loop.run_in_executor(
                None, drive.upload_file, pdf_path, "application/pdf",
                session.drive_folder_id
            )

    print(f"\n[EndSession] ✓ Session {session.session_id} finalised")
    print(f"  Folder:     {session_dir(session)}")
    print(f"  Audio:      {session.audio_seconds():.0f}s")
    print(f"  Transcript: {len(session.full_transcript)} chars")
    print(f"  Summaries:  {len(session.summaries)}")
    print(f"  Events:     {len(session.events)}")
    print(f"  Images:     {len(session.image_paths)}")
    if pdf_path:
        print(f"  PDF:        {Path(pdf_path).name}")


# ── List all sessions ─────────────────────────────────────────────────────────
@app.get("/sessions")
async def list_sessions():
    """
    Returns all session folders under outputs/.
    Each entry shows counts of images, audio files, and summaries.
    """
    sessions = []
    for entry in sorted(OUTPUTS_DIR.iterdir()):
        if not entry.is_dir() or not entry.name.startswith("session_"):
            continue
        images    = list((entry / "images").glob("*.jpg"))    if (entry / "images").exists()    else []
        audios    = list((entry / "audio").glob("*.wav"))     if (entry / "audio").exists()      else []
        summaries = list((entry / "summaries").glob("*"))     if (entry / "summaries").exists()  else []
        sessions.append({
            "session_id":      entry.name.replace("session_", ""),
            "folder":          entry.name,
            "image_count":     len(images),
            "audio_count":     len(audios),
            "summary_count":   len(summaries),
            "modified":        datetime.fromtimestamp(entry.stat().st_mtime).isoformat(),
        })
    return sessions


# ── List files inside one session ─────────────────────────────────────────────
@app.get("/sessions/{session_id}")
async def session_files(session_id: str):
    """
    Returns all files inside outputs/session_<id>/, grouped by sub-folder.
    """
    folder = OUTPUTS_DIR / f"session_{session_id}"
    if not folder.exists():
        raise HTTPException(404, f"Session '{session_id}' not found")

    def _list(sub: str):
        d = folder / sub
        if not d.exists():
            return []
        return [
            {
                "name":     f.name,
                "path":     f"{session_id}/{sub}/{f.name}",
                "size_kb":  f.stat().st_size // 1024,
                "modified": datetime.fromtimestamp(f.stat().st_mtime).isoformat(),
            }
            for f in sorted(d.iterdir()) if f.is_file()
        ]

    return {
        "session_id": session_id,
        "images":     _list("images"),
        "audio":      _list("audio"),
        "summaries":  _list("summaries"),
    }


# ── Download a file from a session ────────────────────────────────────────────
@app.get("/download/{session_id}/{subfolder}/{filename}")
async def download(session_id: str, subfolder: str, filename: str):
    """
    Download any file from a session sub-folder.
    e.g. GET /download/abc123/audio/session_abc123.wav
         GET /download/abc123/summaries/session_abc123.pdf
         GET /download/abc123/images/frame_0001_120000_mad30.jpg
    """
    if subfolder not in ("images", "audio", "summaries"):
        raise HTTPException(400, "subfolder must be images | audio | summaries")

    path = OUTPUTS_DIR / f"session_{session_id}" / subfolder / filename
    if not path.exists():
        raise HTTPException(404, "File not found")

    return FileResponse(str(path), filename=filename)


# ── Run ───────────────────────────────────────────────────────────────────────
if __name__ == "__main__":
    uvicorn.run(
        "main:app",
        host      = HOST,
        port      = HTTP_PORT,
        reload    = False,
        log_level = "info",
    )