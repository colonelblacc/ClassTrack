# ╔══════════════════════════════════════════════════════════════╗
# ║  ClassTrack Server — config.py                               ║
# ║  All settings in one file. Edit this before running.         ║
# ╚══════════════════════════════════════════════════════════════╝

import os
from pathlib import Path
from dotenv import load_dotenv
import os
DRIVE_SHARE_EMAIL = os.getenv("DRIVE_SHARE_EMAIL")

# Load environment variables from .env file (for GROQ_API_KEY, etc.)
load_dotenv()

# ── Paths ─────────────────────────────────────────────────────────
BASE_DIR     = Path(__file__).parent
OUTPUTS_DIR  = BASE_DIR / "outputs"
IMAGES_DIR   = OUTPUTS_DIR / "images"
AUDIO_DIR    = OUTPUTS_DIR / "audio"
OUTPUTS_DIR.mkdir(exist_ok=True)
IMAGES_DIR.mkdir(exist_ok=True)
AUDIO_DIR.mkdir(exist_ok=True)

# ── Server ────────────────────────────────────────────────────────
HOST            = "0.0.0.0"       # listen on all interfaces
HTTP_PORT       = 8000            # FastAPI HTTP  (image upload, REST)
WS_PORT         = 8765            # WebSocket     (audio stream from ESP32)

# ── Google Cloud (Drive, Sheets, Docs, Gemini) ────────────────────
# Free tier limits (as of 2025):
#   Gemini 1.5 Flash: 15 req/min, 1M tokens/day free
#   Google Drive    : 15 GB free storage
#   Google Sheets   : free
#   Google Docs     : free
GOOGLE_CREDENTIALS_JSON = BASE_DIR / "credentials.json"  # ← your service account key

# ── Gemini ────────────────────────────────────────────────────────
GEMINI_MODEL            = "gemini-1.5-flash"   # free tier
GEMINI_SUMMARY_INTERVAL = 300                  # summarise every 5 minutes
GEMINI_MAX_TOKENS       = 4096                 # Bumped to ensure complex JSON structures don't truncate

# ── Groq STT (Whisper Large v3) ──────────────────────────────────
# Ensure GROQ_API_KEY is placed in your .env file
STT_LANGUAGE            = "en"                 
STT_SAMPLE_RATE         = 16000
STT_ENCODING            = "LINEAR16"
STT_CHUNK_SECONDS       = 30                   # send 30s chunks to STT

# ── Google Drive ──────────────────────────────────────────────────
DRIVE_FOLDER_NAME       = "ClassTrack Sessions"   # created automatically

# ── Google Sheets ─────────────────────────────────────────────────
SHEETS_NAME             = "ClassTrack Event Log"

# ── Telegram ─────────────────────────────────────────────────────
# Get bot token: message @BotFather on Telegram → /newbot
# Get chat ID  : message @userinfobot after adding bot to channel
TELEGRAM_BOT_TOKEN      = os.getenv("TELEGRAM_BOT_TOKEN", "YOUR_BOT_TOKEN") 
TELEGRAM_CHANNEL_ID     = os.getenv("TELEGRAM_CHANNEL_ID", "YOUR_CHANNEL_ID")
TELEGRAM_ENABLED        = False    # ← set True once token is configured

# ── Session ───────────────────────────────────────────────────────
SESSION_TIMEOUT_SECONDS = 3600     # auto-close session after 1hr of no audio

# ── Audio ─────────────────────────────────────────────────────────
AUDIO_SAMPLE_RATE       = 16000
AUDIO_CHANNELS          = 1
AUDIO_BITS              = 16
WAV_HEADER_BYTES        = 44

# ── Cornell Notes PDF ────────────────────────────────────────────
PDF_FONT                = "Helvetica"
PDF_PAGE_SIZE           = "A4"

# ── Debug ─────────────────────────────────────────────────────────
DEBUG_AUDIO             = False    # log every audio chunk received
DEBUG_STT               = True     # log STT results
DEBUG_GEMINI            = True     # log Gemini requests
DEBUG_EVENTS            = True     # log edge AI events