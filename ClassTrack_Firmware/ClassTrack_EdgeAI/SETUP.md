# ClassTrack Edge AI — ESP-SR Wake Phrase Detection
## Setup Guide

---

## What This Does

```
You say:  "Hi ESP" → pause → "note this"
ESP32:    WakeNet detects "Hi ESP" (on-device, <30ms)
          MultiNet recognises "note this" (on-device, <50ms)
          Fires JSON event over WebSocket → browser
Browser:  Toast notification pops up
          Event logged in sidebar with timestamp + audio offset
          LED blinks 2× on device
```

Everything runs **100% on-device**. No cloud. No internet needed for detection.

---

## Requirements

### Board Package — MUST be 3.x
```
Arduino IDE → Tools → Board Manager
→ search "esp32"
→ esp32 by Espressif Systems
→ select version 3.0.7 or higher → Install/Update
```
ESP-SR is bundled in the 3.x board package. It will NOT compile on 2.x.

### Board Settings
| Setting | Value |
|---------|-------|
| Board | XIAO_ESP32S3 Sense |
| Partition | Huge APP (3MB No OTA) |
| PSRAM | OPI PSRAM |
| Flash Size | 8MB (64Mb) |

### Libraries
Only one external library needed:
```
Tools → Manage Libraries → search "WebSockets" → WebSockets by Links2004 → Install
```
ESP-SR, WakeNet, MultiNet are all included in the 3.x board package.

---

## Wake Word

The default wake word is **"Hi ESP"** (built into ESP-SR WakeNet model).

Say it clearly, then pause 0.5s, then say your command phrase.

```
"Hi ESP" ............. "note this"
   ↑ wakes device         ↑ triggers NOTE event (6s window)
```

### Custom Wake Word (advanced)
Espressif provides a free online tool to train custom wake words:
https://wakenet.espressif.com/

You can train "Hey ClassTrack" or any phrase in ~10 minutes.
Download the model → place in your sketch folder → update `WAKENET_MODEL`.

---

## Command Phrases

| Say this (after "Hi ESP") | Event fired | LED |
|---------------------------|-------------|-----|
| "note this" / "note that" | NOTE | 2 blinks |
| "important" / "this is important" | IMPORTANT | 3 blinks |
| "this is for exam" / "exam question" | EXAM | 4 blinks |
| "take a photo" / "diagram" | CAMERA | 1 blink |
| "start recording" | START | — |
| "stop recording" | STOP | — |

---

## WebSocket Event Format

Every detected phrase sends this JSON to the browser:

```json
{
  "type": "event",
  "event": "note",
  "phrase": "Note This",
  "confidence": 0.92,
  "timestampMs": 45231,
  "audioOffset": 720896,
  "color": "#3b82f6",
  "icon": "📝"
}
```

`audioOffset` = byte position in the audio stream when the phrase was heard.
Your Python server can use this to sync the event with the transcript.

---

## Serial Output

```
[ESP-SR] AFE OK
[ESP-SR] MultiNet OK — 10 phrases registered
[ESP-SR] Registered phrase 0: 'note this'
...
[BOOT] All systems go
[BOOT] Say 'Hi ESP' then your command phrase

--- (lecturer says "Hi ESP note this") ---

[WakeNet] Wake word detected — listening for command...
[Event] WAKE    | phrase:'hi esp'   | conf:0.95 | t:12450ms
[Event] NOTE    | phrase:'Note This'| conf:0.89 | t:13120ms
```

---

## Troubleshooting

| Problem | Fix |
|---------|-----|
| `esp_wn_iface.h: No such file` | Board package not 3.x — update it |
| `AFE init FAILED` | PSRAM not enabled — Tools → PSRAM → OPI PSRAM |
| Wake word not detected | Speak clearly, reduce background noise, be within 3m |
| Command not detected | Pause after "Hi ESP", speak command slowly and clearly |
| Compile error on MultiNet | Flash size must be 8MB — check board settings |

---

## Architecture

```
Core 1 (ESP-SR pipeline):
  AFEFeed Task (Priority 5)
    ├── i2s_read() → raw PCM
    ├── Soft clip (prevent overload)
    ├── ring_write() → PSRAM ring buffer
    ├── afe_handle->feed() → AFE processes: NS + VAD
    └── audioQ → PCM chunks for streaming

  WakeNet Task (Priority 4)
    ├── afe_handle->fetch() → cleaned frames
    ├── WakeNet detects "Hi ESP"
    └── MultiNet recognises command phrase → fire_event()

Core 0 (Network):
  WSSender Task (Priority 3)
    ├── eventQ → JSON events sent first (priority)
    └── audioQ → WAV binary chunks
```
