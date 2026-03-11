/**
 * ╔══════════════════════════════════════════════════════════════════╗
 * ║  ClassTrack — Edge AI Wake Phrase Detection                      ║
 * ║  ESP-SR on XIAO ESP32S3 Sense                                    ║
 * ╠══════════════════════════════════════════════════════════════════╣
 * ║                                                                  ║
 * ║  DETECTED PHRASES:                                               ║
 * ║    "note this" / "note that"    → FLAG event                     ║
 * ║    "important"                  → IMPORTANT event                ║
 * ║    "this is for exam"           → EXAM event                     ║
 * ║    "take a photo" / "diagram"   → CAMERA event                   ║
 * ║    "start recording"            → SESSION START                  ║
 * ║    "stop recording"             → SESSION STOP                   ║
 * ║                                                                  ║
 * ║  ARCHITECTURE:                                                   ║
 * ║                                                                  ║
 * ║  Core 0:                        Core 1:                          ║
 * ║  ├─ WiFi Manager                ├─ AFE Task (ESP-SR preproc)     ║
 * ║  ├─ WSSender (audio + events)   ├─ WakeNet Task (phrase detect)  ║
 * ║  └─ SessionCtrl                 └─ MultiNet Task (cmd recognise) ║
 * ║                                                                  ║
 * ║  SHARED:                                                         ║
 * ║    audioQ    → PCM chunks  → WSSender                           ║
 * ║    eventQ    → EventMsg_t  → WSSender (JSON to browser)          ║
 * ║    afeQ      → AFE frames  → WakeNet                             ║
 * ║                                                                  ║
 * ╠══════════════════════════════════════════════════════════════════╣
 * ║  REQUIREMENTS:                                                   ║
 * ║  Board pkg : Espressif ESP32 3.x (REQUIRED for ESP-SR)           ║
 * ║  Board     : XIAO_ESP32S3 Sense                                  ║
 * ║  PSRAM     : OPI PSRAM                                           ║
 * ║  Partition : Huge APP (3MB No OTA)                               ║
 * ║                                                                  ║
 * ║  Libraries (Manage Libraries):                                   ║
 * ║    • WebSockets by Links2004                                     ║
 * ║    • ESP-SR  by Espressif  ← search "esp-sr"                    ║
 * ║      (bundled in ESP32 3.x board package)                        ║
 * ╚══════════════════════════════════════════════════════════════════╝
 */

#include <Arduino.h>
#include <WiFi.h>
#include <WebSocketsServer.h>
#include <driver/i2s.h>
#include <esp_heap_caps.h>
#include <freertos/FreeRTOS.h>
#include <freertos/task.h>
#include <freertos/queue.h>
#include <freertos/semphr.h>
#include <freertos/event_groups.h>

// ── ESP-SR headers ────────────────────────────────────────────────────────────
#include "esp_wn_iface.h"
#include "esp_wn_models.h"
#include "esp_afe_sr_iface.h"
#include "esp_afe_sr_models.h"
#include "esp_mn_iface.h"
#include "esp_mn_models.h"
#include "model_path.h"

// ═══════════════════════════════════════════════════════════════
//  CONFIG
// ═══════════════════════════════════════════════════════════════
#define WIFI_SSID        "GNXS-3b6b00"
#define WIFI_PASS        "200C863B6B00"
#define WS_PORT          8765

#define PDM_CLK_PIN      42
#define PDM_DATA_PIN     41
#define SESSION_LED_PIN  21

#define SAMPLE_RATE      16000
#define SAMPLE_BITS      16
#define CHANNELS         1

#define DMA_BUF_COUNT    8
#define DMA_BUF_SAMPLES  512
#define DMA_BUF_BYTES    (DMA_BUF_SAMPLES * 2)

#define PCM_PAYLOAD_BYTES  4096
#define WAV_HEADER_BYTES   44
#define CHUNK_TOTAL_BYTES  (WAV_HEADER_BYTES + PCM_PAYLOAD_BYTES)

#define AUDIO_QUEUE_DEPTH  4
#define EVENT_QUEUE_DEPTH  16

// Ring buffer
#define RING_TARGET_BYTES  ((uint32_t)300 * SAMPLE_RATE * 2)

// ── ESP-SR wake word ───────────────────────────────────────────
// "Hi ESP" is the default wake word in ESP-SR
// After wake word is detected, MultiNet listens for commands
#define WAKE_WORD_TIMEOUT_MS  6000   // listen for command for 6s after wake

// ═══════════════════════════════════════════════════════════════
//  EVENT TYPES — sent to browser as JSON over WebSocket
// ═══════════════════════════════════════════════════════════════
typedef enum {
  EVT_NOTE      = 0,   // "note this" / "note that"
  EVT_IMPORTANT = 1,   // "important" / "this is important"
  EVT_EXAM      = 2,   // "this is for exam" / "exam question"
  EVT_CAMERA    = 3,   // "take a photo" / "diagram"
  EVT_START     = 4,   // "start recording"
  EVT_STOP      = 5,   // "stop recording"
  EVT_WAKE      = 6,   // wake word detected ("Hi ESP")
} EventType_t;

typedef struct {
  EventType_t type;
  uint32_t    timestampMs;
  uint32_t    audioByteOffset;  // position in audio stream
  float       confidence;       // 0.0 – 1.0
  char        phrase[48];       // what was actually heard
} EventMsg_t;

// ═══════════════════════════════════════════════════════════════
//  CHUNK STRUCT
// ═══════════════════════════════════════════════════════════════
typedef struct {
  uint8_t* buf;
  uint32_t timestampMs;
  uint32_t seqNum;
} AudioChunk_t;

// ═══════════════════════════════════════════════════════════════
//  GLOBALS
// ═══════════════════════════════════════════════════════════════
static WebSocketsServer  wsServer(WS_PORT);
static QueueHandle_t     audioQ   = nullptr;
static QueueHandle_t     eventQ   = nullptr;
static SemaphoreHandle_t ringMutex = nullptr;

// Ring buffer
static uint8_t*          ringBuf      = nullptr;
static uint32_t          ringBufBytes = 0;
static volatile size_t   ringWrite    = 0;
static volatile bool     ringFull     = false;

// Session
static volatile bool     streaming    = false;
static volatile uint8_t  wsClient     = 255;
static volatile uint32_t seqNum       = 0;
static volatile uint64_t audioBytes   = 0;

// Stats
static volatile uint32_t chunksSent    = 0;
static volatile uint32_t chunksDropped = 0;
static volatile uint32_t eventsTotal   = 0;

// ESP-SR handles
static esp_afe_sr_iface_t*  afe_handle  = nullptr;
static esp_afe_sr_data_t*   afe_data    = nullptr;
static esp_mn_iface_t*      mn_handle   = nullptr;
static model_iface_data_t*  mn_model    = nullptr;
static volatile bool        wake_active = false;  // true = listening for command

// ── Command phrase table ───────────────────────────────────────
// These are the MultiNet command phrases we register
// MultiNet supports up to 200 custom phrases
struct PhraseEntry {
  const char*  text;      // phrase to register with MultiNet
  EventType_t  event;
  const char*  label;     // human-readable label for browser
};

static const PhraseEntry PHRASES[] = {
  { "note this",           EVT_NOTE,      "Note This"           },
  { "note that",           EVT_NOTE,      "Note That"           },
  { "important",           EVT_IMPORTANT, "Important"           },
  { "this is important",   EVT_IMPORTANT, "This Is Important"   },
  { "this is for exam",    EVT_EXAM,      "Exam Content"        },
  { "exam question",       EVT_EXAM,      "Exam Question"       },
  { "take a photo",        EVT_CAMERA,    "Take A Photo"        },
  { "diagram",             EVT_CAMERA,    "Diagram"             },
  { "start recording",     EVT_START,     "Start Recording"     },
  { "stop recording",      EVT_STOP,      "Stop Recording"      },
};
static const int NUM_PHRASES = sizeof(PHRASES) / sizeof(PHRASES[0]);

// ═══════════════════════════════════════════════════════════════
//  HELPERS
// ═══════════════════════════════════════════════════════════════
static uint8_t* best_alloc(uint32_t bytes) {
  uint8_t* p = (uint8_t*)heap_caps_malloc(bytes, MALLOC_CAP_SPIRAM | MALLOC_CAP_8BIT);
  if (p) return p;
  p = (uint8_t*)ps_malloc(bytes);
  if (p) return p;
  size_t free = heap_caps_get_free_size(MALLOC_CAP_SPIRAM);
  if (free > 0) {
    p = (uint8_t*)heap_caps_malloc((uint32_t)(free * 0.85f),
          MALLOC_CAP_SPIRAM | MALLOC_CAP_8BIT);
    if (p) return p;
  }
  return (uint8_t*)malloc(bytes);
}

static void ring_write(const uint8_t* data, size_t len) {
  if (!ringBuf || !len) return;
  if (xSemaphoreTake(ringMutex, pdMS_TO_TICKS(5)) == pdTRUE) {
    for (size_t i = 0; i < len; i++) {
      ringBuf[ringWrite] = data[i];
      ringWrite = (ringWrite + 1) % ringBufBytes;
      if (ringWrite == 0) ringFull = true;
    }
    xSemaphoreGive(ringMutex);
  }
}

static float ring_seconds() {
  if (!ringBuf || !ringBufBytes) return 0;
  size_t used = ringFull ? ringBufBytes : ringWrite;
  return used / (float)(SAMPLE_RATE * 2);
}

// LED blink pattern for event type
static void led_event_blink(EventType_t type) {
  int blinks = 1;
  switch (type) {
    case EVT_NOTE:      blinks = 2; break;
    case EVT_IMPORTANT: blinks = 3; break;
    case EVT_EXAM:      blinks = 4; break;
    case EVT_CAMERA:    blinks = 1; break;
    case EVT_WAKE:      blinks = 1; break;
    default:            blinks = 1; break;
  }
  for (int i = 0; i < blinks; i++) {
    digitalWrite(SESSION_LED_PIN, HIGH);
    vTaskDelay(pdMS_TO_TICKS(80));
    digitalWrite(SESSION_LED_PIN, LOW);
    vTaskDelay(pdMS_TO_TICKS(80));
  }
}

// ═══════════════════════════════════════════════════════════════
//  WAV HEADER
// ═══════════════════════════════════════════════════════════════
static void wav_write_header(uint8_t* d, uint32_t dataBytes,
                              uint32_t sr, uint16_t ch, uint16_t bits) {
  uint32_t br  = sr * ch * (bits / 8);
  uint16_t ba  = ch * (bits / 8);
  uint32_t cs  = 36 + dataBytes;
  d[ 0]='R';d[ 1]='I';d[ 2]='F';d[ 3]='F';
  d[ 4]=cs&0xFF;d[ 5]=(cs>>8)&0xFF;d[ 6]=(cs>>16)&0xFF;d[ 7]=(cs>>24)&0xFF;
  d[ 8]='W';d[ 9]='A';d[10]='V';d[11]='E';
  d[12]='f';d[13]='m';d[14]='t';d[15]=' ';
  d[16]=16;d[17]=0;d[18]=0;d[19]=0;
  d[20]=1;d[21]=0;
  d[22]=ch&0xFF;d[23]=(ch>>8)&0xFF;
  d[24]=sr&0xFF;d[25]=(sr>>8)&0xFF;d[26]=(sr>>16)&0xFF;d[27]=(sr>>24)&0xFF;
  d[28]=br&0xFF;d[29]=(br>>8)&0xFF;d[30]=(br>>16)&0xFF;d[31]=(br>>24)&0xFF;
  d[32]=ba&0xFF;d[33]=(ba>>8)&0xFF;
  d[34]=bits&0xFF;d[35]=(bits>>8)&0xFF;
  d[36]='d';d[37]='a';d[38]='t';d[39]='a';
  d[40]=dataBytes&0xFF;d[41]=(dataBytes>>8)&0xFF;
  d[42]=(dataBytes>>16)&0xFF;d[43]=(dataBytes>>24)&0xFF;
}

// ═══════════════════════════════════════════════════════════════
//  WEBSOCKET
// ═══════════════════════════════════════════════════════════════
static void ws_event(uint8_t num, WStype_t type,
                     uint8_t* payload, size_t len) {
  switch (type) {
    case WStype_CONNECTED: {
      IPAddress ip = wsServer.remoteIP(num);
      Serial.printf("[WS] Client #%u from %s\n", num, ip.toString().c_str());
      wsClient = num; streaming = true; seqNum = 0;
      chunksSent = 0; chunksDropped = 0; eventsTotal = 0;
      // Send init info
      char info[256];
      snprintf(info, sizeof(info),
        "{\"type\":\"format\",\"sampleRate\":%d,\"bits\":%d,"
        "\"channels\":%d,\"chunkPcmBytes\":%d,"
        "\"phrases\":[\"note this\",\"important\",\"exam\","
        "\"take a photo\",\"start recording\",\"stop recording\"]}",
        SAMPLE_RATE, SAMPLE_BITS, CHANNELS, PCM_PAYLOAD_BYTES);
      wsServer.sendTXT(num, info);
      break;
    }
    case WStype_DISCONNECTED:
      if (wsClient == num) { wsClient = 255; streaming = false; }
      Serial.printf("[WS] Client #%u disconnected\n", num);
      break;
    case WStype_TEXT:
      if (strcmp((char*)payload, "stop")  == 0) streaming = false;
      if (strcmp((char*)payload, "start") == 0) streaming = true;
      break;
    default: break;
  }
}

// ═══════════════════════════════════════════════════════════════
//  FIRE EVENT — creates EventMsg_t and queues it
// ═══════════════════════════════════════════════════════════════
static void fire_event(EventType_t type, const char* phrase, float confidence) {
  EventMsg_t evt;
  evt.type            = type;
  evt.timestampMs     = millis();
  evt.audioByteOffset = (uint32_t)audioBytes;
  evt.confidence      = confidence;
  strncpy(evt.phrase, phrase, sizeof(evt.phrase) - 1);

  xQueueSend(eventQ, &evt, pdMS_TO_TICKS(50));
  eventsTotal++;

  // LED feedback (non-blocking)
  led_event_blink(type);

  const char* labels[] = {"NOTE","IMPORTANT","EXAM","CAMERA","START","STOP","WAKE"};
  Serial.printf("[Event] %s | phrase:'%s' | conf:%.2f | t:%ums\n",
    labels[type], phrase, confidence, evt.timestampMs);
}

// ═══════════════════════════════════════════════════════════════
//  I2S INIT
// ═══════════════════════════════════════════════════════════════
static void i2s_init() {
  i2s_config_t cfg = {
    .mode                 = (i2s_mode_t)(I2S_MODE_MASTER | I2S_MODE_RX | I2S_MODE_PDM),
    .sample_rate          = SAMPLE_RATE,
    .bits_per_sample      = I2S_BITS_PER_SAMPLE_16BIT,
    .channel_format       = I2S_CHANNEL_FMT_ONLY_LEFT,
    .communication_format = I2S_COMM_FORMAT_STAND_PCM_SHORT,
    .intr_alloc_flags     = ESP_INTR_FLAG_LEVEL1,
    .dma_buf_count        = DMA_BUF_COUNT,
    .dma_buf_len          = DMA_BUF_SAMPLES,
    .use_apll             = false,
    .tx_desc_auto_clear   = false,
    .fixed_mclk           = 0
  };
  i2s_pin_config_t pins = {
    .mck_io_num   = I2S_PIN_NO_CHANGE,
    .bck_io_num   = I2S_PIN_NO_CHANGE,
    .ws_io_num    = PDM_CLK_PIN,
    .data_out_num = I2S_PIN_NO_CHANGE,
    .data_in_num  = PDM_DATA_PIN
  };
  ESP_ERROR_CHECK(i2s_driver_install(I2S_NUM_0, &cfg, 0, NULL));
  ESP_ERROR_CHECK(i2s_set_pin(I2S_NUM_0, &pins));
  ESP_ERROR_CHECK(i2s_zero_dma_buffer(I2S_NUM_0));
  Serial.printf("[I2S] PDM %dHz %d-bit mono\n", SAMPLE_RATE, SAMPLE_BITS);
}

// ═══════════════════════════════════════════════════════════════
//  ESP-SR INIT
//  AFE  = Audio Front End (noise reduction, VAD, AEC)
//  WakeNet = wake word engine ("Hi ESP" → activates MultiNet)
//  MultiNet = command recognition (our 10 phrases)
// ═══════════════════════════════════════════════════════════════
static bool espsr_init() {
  Serial.println("[ESP-SR] Initialising AFE...");

  // ── AFE config ────────────────────────────────────────────────
  // AFE does: Acoustic Echo Cancellation + Noise Suppression + VAD
  afe_config_t afe_config = AFE_CONFIG_DEFAULT();
  afe_config.wakenet_init        = true;
  afe_config.voice_communication_init = false;
  afe_config.aec_init            = false;  // no speaker → no echo
  afe_config.se_init             = true;   // speech enhancement ON
  afe_config.vad_init            = true;   // voice activity detection ON
  afe_config.vad_mode            = VAD_MODE_3;  // aggressive VAD
  afe_config.wakenet_model_name  = (char*)esp_get_wn_name_from_model(WAKENET_MODEL);
  afe_config.wakenet_mode        = DET_MODE_90;  // 90% confidence threshold
  afe_config.afe_mode            = SR_MODE_LOW_COST;  // balance quality vs CPU
  afe_config.afe_perferred_core  = 1;  // run AFE on Core 1
  afe_config.afe_ringbuf_size    = 50;
  afe_config.alloc_from_psram    = 1;  // use PSRAM for AFE buffers

  afe_handle = (esp_afe_sr_iface_t*)&ESP_AFE_SR_HANDLE;
  afe_data   = afe_handle->create_from_config(&afe_config);

  if (!afe_data) {
    Serial.println("[ESP-SR] AFE init FAILED");
    return false;
  }
  Serial.println("[ESP-SR] AFE OK");

  // ── MultiNet init ─────────────────────────────────────────────
  Serial.println("[ESP-SR] Initialising MultiNet command recogniser...");
  mn_handle = (esp_mn_iface_t*)esp_mn_handle_from_name(MULTINET_MODEL);
  mn_model  = mn_handle->create(MULTINET_MODEL, WAKE_WORD_TIMEOUT_MS / 1000);

  if (!mn_model) {
    Serial.println("[ESP-SR] MultiNet init FAILED");
    return false;
  }

  // ── Register custom command phrases ───────────────────────────
  esp_mn_commands_clear(mn_handle, mn_model);
  for (int i = 0; i < NUM_PHRASES; i++) {
    esp_mn_commands_add(mn_handle, mn_model, i, (char*)PHRASES[i].text);
    Serial.printf("[ESP-SR] Registered phrase %d: '%s'\n", i, PHRASES[i].text);
  }
  esp_mn_commands_update(mn_handle, mn_model);

  Serial.printf("[ESP-SR] MultiNet OK — %d phrases registered\n", NUM_PHRASES);
  return true;
}

// ═══════════════════════════════════════════════════════════════
//  TASK: AFEFeed — Core 1, Priority 5
//  Reads raw I2S PCM → feeds into AFE pipeline
//  AFE outputs cleaned frames → WakeNet processes them
//  This task owns the I2S reader so audio data goes to:
//    1. AFE (for speech recognition)
//    2. Ring buffer (for safety net)
//    3. audioQ (for WebSocket streaming)
// ═══════════════════════════════════════════════════════════════
static void task_afe_feed(void* pv) {
  Serial.printf("[AFEFeed] Core %d\n", xPortGetCoreID());

  int      chunkSamples = afe_handle->get_feed_chunksize(afe_data);
  int      chunkBytes   = chunkSamples * sizeof(int16_t);
  int16_t* feedBuf      = (int16_t*)heap_caps_malloc(
    chunkBytes, MALLOC_CAP_INTERNAL | MALLOC_CAP_8BIT);
  int      fillPos      = 0;

  // PCM accumulator for WAV chunks (separate from AFE feed)
  static uint8_t pcmAccum[PCM_PAYLOAD_BYTES];
  static size_t  pcmFill  = 0;
  static uint32_t localSeq = 0;

  Serial.printf("[AFEFeed] AFE chunk: %d samples (%d bytes)\n",
    chunkSamples, chunkBytes);

  while (true) {
    // Read from I2S
    size_t    bytesRead = 0;
    int16_t   dmaBuf[DMA_BUF_SAMPLES];
    esp_err_t err = i2s_read(I2S_NUM_0, dmaBuf, DMA_BUF_BYTES,
                              &bytesRead, pdMS_TO_TICKS(100));
    if (err != ESP_OK || bytesRead == 0) continue;

    int16_t* raw16 = dmaBuf;
    int      rawSamples = bytesRead / 2;

    // ── Soft clip to prevent overload ────────────────────────────
    for (int i = 0; i < rawSamples; i++) {
      if (raw16[i] >  28000) raw16[i] =  28000;
      if (raw16[i] < -28000) raw16[i] = -28000;
    }

    uint8_t* rawBytes = (uint8_t*)raw16;

    // ── 1. Always write to ring buffer ───────────────────────────
    ring_write(rawBytes, bytesRead);
    audioBytes += bytesRead;

    // ── 2. Feed into AFE chunk accumulator ───────────────────────
    int srcPos = 0;
    while (srcPos < rawSamples) {
      int space = chunkSamples - fillPos;
      int copy  = min(space, rawSamples - srcPos);
      memcpy(feedBuf + fillPos, raw16 + srcPos, copy * 2);
      fillPos  += copy;
      srcPos   += copy;

      if (fillPos >= chunkSamples) {
        // Feed full chunk to AFE — AFE runs NS, VAD, WakeNet internally
        afe_handle->feed(afe_data, feedBuf);
        fillPos = 0;
      }
    }

    // ── 3. Accumulate WAV chunks for streaming ────────────────────
    if (streaming && wsClient != 255) {
      size_t pos = 0;
      while (pos < bytesRead) {
        size_t copy = min(PCM_PAYLOAD_BYTES - pcmFill, bytesRead - pos);
        memcpy(pcmAccum + pcmFill, rawBytes + pos, copy);
        pcmFill += copy;
        pos     += copy;

        if (pcmFill >= PCM_PAYLOAD_BYTES) {
          uint8_t* cbuf = (uint8_t*)heap_caps_malloc(
            CHUNK_TOTAL_BYTES, MALLOC_CAP_SPIRAM | MALLOC_CAP_8BIT);
          if (!cbuf) cbuf = (uint8_t*)malloc(CHUNK_TOTAL_BYTES);
          if (cbuf) {
            wav_write_header(cbuf, PCM_PAYLOAD_BYTES,
                             SAMPLE_RATE, CHANNELS, SAMPLE_BITS);
            memcpy(cbuf + WAV_HEADER_BYTES, pcmAccum, PCM_PAYLOAD_BYTES);
            AudioChunk_t chunk = { cbuf, (uint32_t)millis(), localSeq++ };
            if (xQueueSend(audioQ, &chunk, 0) != pdTRUE) {
              free(cbuf);
              chunksDropped++;
            }
          }
          pcmFill = 0;
        }
      }
    }
  }
}

// ═══════════════════════════════════════════════════════════════
//  TASK: WakeNet — Core 1, Priority 4
//  Reads AFE output frames
//  Detects wake word "Hi ESP"
//  When detected → activates MultiNet for command window
// ═══════════════════════════════════════════════════════════════
static void task_wakenet(void* pv) {
  Serial.printf("[WakeNet] Core %d\n", xPortGetCoreID());

  static uint32_t wakeActivatedAt = 0;
  static bool     mnActive        = false;

  while (true) {
    // Fetch processed frame from AFE
    afe_fetch_result_t* res = afe_handle->fetch(afe_data);
    if (!res) { vTaskDelay(pdMS_TO_TICKS(1)); continue; }

    // ── Wake word detection ───────────────────────────────────────
    if (res->wakeup_state == WAKENET_DETECTED) {
      Serial.println("[WakeNet] Wake word detected — listening for command...");
      fire_event(EVT_WAKE, "hi esp", 0.95f);
      wake_active      = true;
      wakeActivatedAt  = millis();
      mnActive         = true;
      // Reset MultiNet to start fresh command window
      mn_handle->clean(mn_model);
      continue;
    }

    // ── Command recognition (active after wake word) ──────────────
    if (mnActive && res->vad_state == AFE_VAD_SPEECH) {
      // Feed speech frame to MultiNet
      esp_mn_state_t mn_state = mn_handle->detect(mn_model, res->data);

      if (mn_state == ESP_MN_STATE_DETECTED) {
        // Command recognised!
        esp_mn_results_t* mn_result = mn_handle->get_results(mn_model);

        if (mn_result && mn_result->num > 0) {
          int   cmd_id    = mn_result->command_id[0];
          float score     = mn_result->prob[0];

          if (cmd_id >= 0 && cmd_id < NUM_PHRASES) {
            const PhraseEntry& p = PHRASES[cmd_id];
            fire_event(p.event, p.label, score);

            // Special handling for start/stop
            if (p.event == EVT_START) { streaming = true;  }
            if (p.event == EVT_STOP)  { streaming = false; }
          }
        }
        mnActive    = false;
        wake_active = false;

      } else if (mn_state == ESP_MN_STATE_TIMEOUT) {
        // Command window expired
        Serial.println("[WakeNet] Command timeout — no phrase detected");
        mnActive    = false;
        wake_active = false;

      } else if (millis() - wakeActivatedAt > WAKE_WORD_TIMEOUT_MS + 1000) {
        // Safety timeout
        mnActive    = false;
        wake_active = false;
      }
    }
  }
}

// ═══════════════════════════════════════════════════════════════
//  TASK: WSSender — Core 0, Priority 3
//  Sends audio chunks AND event JSON over WebSocket
// ═══════════════════════════════════════════════════════════════
static void task_ws_sender(void* pv) {
  Serial.printf("[WSSender] Core %d\n", xPortGetCoreID());

  AudioChunk_t chunk;
  EventMsg_t   evt;
  static uint32_t lastStats = 0;

  // Event type names for JSON
  const char* evtNames[] = {
    "note", "important", "exam", "camera", "start", "stop", "wake"
  };
  const char* evtColors[] = {
    "#3b82f6","#f59e0b","#ef4444","#8b5cf6","#22c55e","#64748b","#06b6d4"
  };
  const char* evtIcons[] = {
    "📝","⭐","📋","📷","▶","⏹","🎙"
  };

  for (;;) {
    wsServer.loop();

    // ── Send pending events FIRST (priority over audio) ───────────
    if (wsClient != 255) {
      while (xQueueReceive(eventQ, &evt, 0) == pdTRUE) {
        char json[256];
        snprintf(json, sizeof(json),
          "{\"type\":\"event\","
          "\"event\":\"%s\","
          "\"phrase\":\"%s\","
          "\"confidence\":%.2f,"
          "\"timestampMs\":%u,"
          "\"audioOffset\":%u,"
          "\"color\":\"%s\","
          "\"icon\":\"%s\"}",
          evtNames[evt.type],
          evt.phrase,
          evt.confidence,
          evt.timestampMs,
          evt.audioByteOffset,
          evtColors[evt.type],
          evtIcons[evt.type]
        );
        wsServer.sendTXT(wsClient, json);
      }
    }

    // ── Send audio chunk ──────────────────────────────────────────
    if (wsClient != 255 && streaming) {
      if (xQueueReceive(audioQ, &chunk, pdMS_TO_TICKS(20)) == pdTRUE) {
        wsServer.sendBIN(wsClient, chunk.buf, CHUNK_TOTAL_BYTES);
        free(chunk.buf);
        chunk.buf = nullptr;
        chunksSent++;
      }
    } else {
      // Drain queues when no client
      while (xQueueReceive(audioQ, &chunk, 0) == pdTRUE) {
        if (chunk.buf) { free(chunk.buf); chunk.buf = nullptr; }
      }
      EventMsg_t discard;
      while (xQueueReceive(eventQ, &discard, 0) == pdTRUE) {}
      vTaskDelay(pdMS_TO_TICKS(50));
    }

    // ── Stats ─────────────────────────────────────────────────────
    if (millis() - lastStats >= 10000) {
      lastStats = millis();
      Serial.printf("[Stats] Audio:%u chunks (%.1fs) | Dropped:%u | "
                    "Events:%u | Wake:%s | Ring:%.0fs | PSRAMfree:%u\n",
        chunksSent,
        (float)chunksSent * PCM_PAYLOAD_BYTES / (SAMPLE_RATE * 2),
        chunksDropped, eventsTotal,
        wake_active ? "LISTENING" : "idle",
        ring_seconds(),
        heap_caps_get_free_size(MALLOC_CAP_SPIRAM));
    }
  }
}

// ═══════════════════════════════════════════════════════════════
//  SETUP
// ═══════════════════════════════════════════════════════════════
void setup() {
  Serial.begin(115200);
  delay(800);

  Serial.println("\n╔════════════════════════════════════════════╗");
  Serial.println("║  ClassTrack EdgeAI — Wake Phrase Detection  ║");
  Serial.println("╚════════════════════════════════════════════╝");

  // LED
  pinMode(SESSION_LED_PIN, OUTPUT);
  digitalWrite(SESSION_LED_PIN, LOW);

  // PSRAM ring buffer
  ringMutex    = xSemaphoreCreateMutex();
  ringBuf      = best_alloc(RING_TARGET_BYTES);
  ringBufBytes = ringBuf ? RING_TARGET_BYTES : 0;
  if (ringBuf) {
    memset(ringBuf, 0, ringBufBytes);
    Serial.printf("[Ring] %.1f MB PSRAM\n", ringBufBytes / 1048576.0f);
  } else {
    Serial.println("[Ring] WARNING: no ring buffer — PSRAM issue");
  }

  // Queues
  audioQ = xQueueCreate(AUDIO_QUEUE_DEPTH, sizeof(AudioChunk_t));
  eventQ = xQueueCreate(EVENT_QUEUE_DEPTH, sizeof(EventMsg_t));
  if (!audioQ || !eventQ) {
    Serial.println("[FATAL] Queue creation failed"); while (true) delay(1000);
  }

  // WiFi
  Serial.printf("[WiFi] Connecting to '%s'", WIFI_SSID);
  WiFi.mode(WIFI_STA);
  WiFi.begin(WIFI_SSID, WIFI_PASS);
  uint32_t t0 = millis();
  while (WiFi.status() != WL_CONNECTED && millis() - t0 < 20000) {
    delay(400); Serial.print(".");
  }
  if (WiFi.status() == WL_CONNECTED) {
    Serial.printf("\n[WiFi] IP: %s\n", WiFi.localIP().toString().c_str());
    Serial.printf("[WiFi] WebSocket → ws://%s:%d\n",
      WiFi.localIP().toString().c_str(), WS_PORT);
  } else {
    Serial.println("\n[WiFi] FAILED");
  }

  // WebSocket
  wsServer.begin();
  wsServer.onEvent(ws_event);

  // I2S
  i2s_init();

  // ESP-SR
  if (!espsr_init()) {
    Serial.println("[FATAL] ESP-SR init failed — check board package version (need 3.x)");
    while (true) delay(1000);
  }

  // Startup blink — 3 quick flashes = ready
  for (int i = 0; i < 3; i++) {
    digitalWrite(SESSION_LED_PIN, HIGH); delay(100);
    digitalWrite(SESSION_LED_PIN, LOW);  delay(100);
  }

  // Tasks
  // Core 1: AFE feed (highest priority — audio pipeline)
  xTaskCreatePinnedToCore(task_afe_feed,  "AFEFeed",   8192, NULL, 5, NULL, 1);
  // Core 1: WakeNet / MultiNet
  xTaskCreatePinnedToCore(task_wakenet,   "WakeNet",   8192, NULL, 4, NULL, 1);
  // Core 0: WebSocket sender
  xTaskCreatePinnedToCore(task_ws_sender, "WSSender",  8192, NULL, 3, NULL, 0);

  Serial.println("\n[BOOT] All systems go");
  Serial.println("[BOOT] Say 'Hi ESP' then your command phrase");
  Serial.println("[BOOT] Registered phrases:");
  for (int i = 0; i < NUM_PHRASES; i++) {
    Serial.printf("       [%d] '%s'\n", i, PHRASES[i].text);
  }
}

// ═══════════════════════════════════════════════════════════════
//  LOOP
// ═══════════════════════════════════════════════════════════════
void loop() {
  static uint32_t lastPrint = 0;
  if (millis() - lastPrint > 30000) {
    lastPrint = millis();
    Serial.printf("[Alive] ws://%s:%d | Client:%s | Ring:%.0fs\n",
      WiFi.localIP().toString().c_str(), WS_PORT,
      wsClient != 255 ? "connected" : "waiting",
      ring_seconds());
  }
  delay(200);
}
