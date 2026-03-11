# ClassTrack Server
## Setup & Run Guide

---

## Folder Structure

```
ClassTrack_Server/
├── main.py                    ← Entry point — run this
├── config.py                  ← All settings (edit this first)
├── requirements.txt
├── credentials.json           ← Your Google service account key (you add this)
│
├── core/
│   └── session.py             ← Session state + data classes
│
├── services/
│   ├── stt_service.py         ← Google Speech-to-Text
│   ├── gemini_service.py      ← Gemini 1.5 Flash summarisation
│   ├── drive_service.py       ← Google Drive + Docs + Sheets
│   └── pdf_service.py         ← Cornell Notes PDF generator
│
├── workers/
│   ├── audio_worker.py        ← WebSocket server (ESP32 audio)
│   └── summary_worker.py      ← Background Gemini 5-min loop
│
└── outputs/                   ← Auto-created
    ├── audio/                 ← WAV recordings
    └── images/                ← JPEG frames from camera
```

---

## Step 1 — Install Python dependencies

```bash
pip install -r requirements.txt
```

Requires Python 3.10+

---

## Step 2 — Google Cloud Setup (free tier)

### 2a. Create project
1. Go to https://console.cloud.google.com
2. New Project → name it "ClassTrack"

### 2b. Enable APIs
In the project, go to "APIs & Services" → Enable:
- **Cloud Speech-to-Text API**
- **Generative Language API** (Gemini)
- **Google Drive API**
- **Google Sheets API**
- **Google Docs API**

### 2c. Create service account
1. IAM & Admin → Service Accounts → Create
2. Name: "classtrack-service"
3. Role: Editor (or individual API roles)
4. Keys → Add Key → JSON → Download
5. **Rename downloaded file to `credentials.json`**
6. **Place it in this folder** (same level as main.py)

### 2d. Free tier limits
| API | Free Limit |
|-----|-----------|
| Speech-to-Text | 60 min/month |
| Gemini 1.5 Flash | 15 req/min, 1M tokens/day |
| Drive | 15 GB storage |
| Sheets / Docs | Unlimited |

---

## Step 3 — Configure

Open `config.py` and verify:

```python
# Your laptop's IP — ESP32 connects to this
HOST = "0.0.0.0"   # listens on all interfaces, fine as-is

# STT language — Indian English
STT_LANGUAGE = "en-IN"

# Gemini summary interval (seconds)
GEMINI_SUMMARY_INTERVAL = 300   # every 5 minutes
```

---

## Step 4 — Run the server

```bash
python main.py
```

Expected output:
```
╔══════════════════════════════════════════════╗
║   ClassTrack Server v1.0 — Starting Up       ║
╚══════════════════════════════════════════════╝
[Drive] Google Drive/Sheets/Docs initialised OK
[STT] Google Speech-to-Text initialised OK
[Gemini] Initialised — model: gemini-1.5-flash
[AudioWorker] Listening on ws://0.0.0.0:8765
[Server] HTTP  → http://0.0.0.0:8000
[Server] WS    → ws://0.0.0.0:8765
[Server] Ready — waiting for ESP32...
```

---

## Step 5 — ESP32 Setup

In your ESP32 firmware (`config.h`):
```cpp
#define SERVER_IP     "192.168.1.x"   // your laptop IP
#define SERVER_WS_PORT  8765           // audio WebSocket
#define SERVER_HTTP_PORT 8000          // image POST + events
```

---

## API Reference

### GET /status
```json
{
  "session": {
    "session_id": "A3F9C2B1",
    "duration_s": 342.1,
    "audio_s": 340.0,
    "transcript_len": 4821,
    "events": 5
  },
  "esp32_connected": true
}
```

### GET /transcript
Returns live transcript text.

### POST /event
Send edge AI event from browser to server:
```json
{
  "event": "note",
  "phrase": "Note This",
  "confidence": 0.92,
  "timestampMs": 45231,
  "audioOffset": 720896
}
```

### POST /end_session
Triggers: final STT → final Gemini summary → PDF → Drive upload.
Returns immediately, processing happens in background (~30s).

### GET /outputs
Lists all generated files (PDFs, WAVs).

### GET /download/{filename}
Download any file from outputs/.

---

## Testing Without ESP32

You can test the server without hardware:

```bash
# Check server is running
curl http://localhost:8000/health

# Check session status
curl http://localhost:8000/status

# Send a test event
curl -X POST http://localhost:8000/event \
  -H "Content-Type: application/json" \
  -d '{"event":"note","phrase":"note this","confidence":0.9}'

# End session and generate PDF
curl -X POST http://localhost:8000/end_session

# List generated files
curl http://localhost:8000/outputs
```

---

## Without credentials.json (Mock Mode)

The server runs in **mock mode** if credentials.json is missing:
- STT returns placeholder transcript text
- Gemini returns placeholder notes
- Drive operations are skipped
- PDF is generated with mock content

This lets you test the full pipeline without Google API setup.

---

## Troubleshooting

| Problem | Fix |
|---------|-----|
| `ModuleNotFoundError: websockets` | `pip install -r requirements.txt` |
| `FileNotFoundError: credentials.json` | Server runs in mock mode — this is OK for testing |
| Port 8765 already in use | Kill other process: `netstat -ano | findstr 8765` |
| ESP32 can't connect | Check firewall — allow port 8765 inbound |
| Gemini quota exceeded | Wait 1 min (15 req/min limit) or reduce GEMINI_SUMMARY_INTERVAL |
