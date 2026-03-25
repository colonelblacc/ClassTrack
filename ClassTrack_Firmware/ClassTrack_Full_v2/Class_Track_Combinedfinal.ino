/**
 * ╔══════════════════════════════════════════════════════════════════╗
 * ║  ClassTrack — Full v2                                            ║
 * ║  XIAO ESP32S3 Sense                                              ║
 * ║  Audio (AFE+ESP-SR) + Camera + SD + WebSocket → Python Server   ║
 * ╠══════════════════════════════════════════════════════════════════╣
 * ║                                                                  ║
 * ║  TASKS:                                                          ║
 * ║  Core 1, P5 — AFEFeed       I2S → AFE → audioQ + ring           ║
 * ║  Core 1, P4 — WakeNet       AFE output → wake + command detect  ║
 * ║  Core 1, P3 — CaptureUpload JPEG → SD + HTTP POST               ║
 * ║  Core 0, P3 — WSSender      audioQ + eventQ → WebSocket server  ║
 * ║  Core 0, P1 — WiFiWatch     WiFi + WS reconnect                 ║
 * ║  Core 0, P1 — SDFlush       periodic SD flush + BOOT rollover   ║
 * ║  Core 0, P1 — LED           blink pattern status                ║
 * ║                                                                  ║
 * ║  BOARD SETTINGS:                                                 ║
 * ║    Board     : XIAO_ESP32S3 Sense                                ║
 * ║    PSRAM     : OPI PSRAM          ← critical                    ║
 * ║    Partition : Huge APP (3MB No OTA)                             ║
 * ║    Board pkg : Espressif ESP32 3.x ← required for ESP-SR        ║
 * ║                                                                  ║
 * ║  LIBRARIES (Manage Libraries):                                   ║
 * ║    • WebSockets  by Markus Sattler (Links2004)                   ║
 * ║    • ArduinoJson by Benoit Blanchon v6.x                         ║
 * ║    • ESP-SR      bundled in ESP32 3.x board package              ║
 * ╚══════════════════════════════════════════════════════════════════╝
 */

#include <Arduino.h>
#include <WiFi.h>
#include <WebSocketsClient.h>
#include <HTTPClient.h>
#include <WebServer.h>
#include <Preferences.h>
#include <driver/i2s.h>
#include <esp_heap_caps.h>
#include <SD.h>
#include <SPI.h>
#include "esp_camera.h"
#include <ArduinoJson.h>
#include <freertos/FreeRTOS.h>
#include <freertos/task.h>
#include <freertos/queue.h>
#include <freertos/semphr.h>

// ESP-SR (Espressif board package 3.x API)
#include "esp_afe_sr_iface.h"
#include "esp_afe_sr_models.h"
#include "esp_mn_iface.h"
#include "esp_mn_models.h"
#include "esp_mn_speech_commands.h"
#include "model_path.h"

// ═══════════════════════════════════════════════════════════════
//  PROVISIONING — WiFi credentials stored in NVS flash
//  On first boot (or after reset): ESP32 starts AP "ClassTrack-Setup"
//  Connect phone to that AP → go to 192.168.4.1 → enter credentials
//  Hold BOOT button 5s to clear credentials and re-enter setup mode
// ═══════════════════════════════════════════════════════════════
#define PROV_AP_SSID        "ClassTrack-Setup"
#define PROV_AP_PASS        "classtrack123"
#define PROV_AP_IP          "192.168.4.1"
#define NVS_NAMESPACE       "classtrack"
#define NVS_KEY_SSID        "ssid"
#define NVS_KEY_PASS        "pass"
#define NVS_KEY_SERVER_IP   "server_ip"
#define BOOT_HOLD_RESET_MS  5000

// Runtime credentials (loaded from NVS at boot)
static char WIFI_SSID[64]  = "";
static char WIFI_PASS[64]  = "";
static char SERVER_IP[32]  = "192.168.29.46";  // default, overridable

#define SERVER_WS_PORT      8765
#define SERVER_HTTP_PORT    8000
#define IMAGE_ENDPOINT      "/upload_image"

// ── PDM Mic ───────────────────────────────────────────────────
#define PDM_CLK_PIN         42
#define PDM_DATA_PIN        41

// ── SD Card (CS=21 — ready to enable, currently not mounted) ──
#define SD_CS_PIN           21
#define SD_MOSI_PIN         9
#define SD_MISO_PIN         8
#define SD_SCK_PIN          7
#define SD_MAX_FILE_MB      500

// ── Camera — XIAO ESP32S3 Sense ──────────────────────────────
#define CAM_PIN_PWDN        -1
#define CAM_PIN_RESET       -1
#define CAM_PIN_XCLK        10
#define CAM_PIN_SIOD        40
#define CAM_PIN_SIOC        39
#define CAM_PIN_D7          48
#define CAM_PIN_D6          11
#define CAM_PIN_D5          12
#define CAM_PIN_D4          14
#define CAM_PIN_D3          16
#define CAM_PIN_D2          18
#define CAM_PIN_D1          17
#define CAM_PIN_D0          15
#define CAM_PIN_VSYNC       38
#define CAM_PIN_HREF        47
#define CAM_PIN_PCLK        13

// ── LED ───────────────────────────────────────────────────────
#define LED_PIN             LED_BUILTIN

// ── Audio ─────────────────────────────────────────────────────
#define SAMPLE_RATE         16000
#define SAMPLE_BITS         16
#define CHANNELS            1
#define DMA_BUF_COUNT       8
#define DMA_BUF_SAMPLES     512
#define DMA_BUF_BYTES       (DMA_BUF_SAMPLES * 2)
#define PCM_PAYLOAD_BYTES   4096
#define WAV_HEADER_BYTES    44
#define CHUNK_TOTAL_BYTES   (WAV_HEADER_BYTES + PCM_PAYLOAD_BYTES)
#define AUDIO_QUEUE_DEPTH   4
#define OFFLINE_QUEUE_DEPTH 64

// ── Ring buffer — 300s = 9.6MB PSRAM ─────────────────────────
#define RING_SECONDS        10
#define RING_BYTES          ((uint32_t)RING_SECONDS * SAMPLE_RATE * 2)

// ── Reconnect ─────────────────────────────────────────────────
#define WIFI_RETRY_MS       5000
#define WS_RETRY_MS         3000

// ── ESP-SR ────────────────────────────────────────────────────
#define WAKE_WORD_TIMEOUT_MS  6000

// ── Frame difference ─────────────────────────────────────────
#define DIFF_THRESHOLD_PCT    20
#define DIFF_CHECK_INTERVAL   5000
#define THUMB_W               80
#define THUMB_H               60
#define FALLBACK_INTERVAL_MS  120000

// ── Event queue ───────────────────────────────────────────────
#define EVENT_QUEUE_DEPTH     16
#define CAPTURE_QUEUE_DEPTH   8

// ═══════════════════════════════════════════════════════════════
//  TYPES
// ═══════════════════════════════════════════════════════════════
typedef struct {
  uint8_t* buf;
  uint32_t timestampMs;
  uint32_t seqNum;
} AudioChunk_t;

typedef enum {
  EVT_NOTE      = 0,
  EVT_IMPORTANT = 1,
  EVT_EXAM      = 2,
  EVT_CAMERA    = 3,
  EVT_START     = 4,
  EVT_STOP      = 5,
  EVT_WAKE      = 6,
} EventType_t;

typedef struct {
  EventType_t type;
  uint32_t    timestampMs;
  uint32_t    audioByteOffset;
  float       confidence;
  char        phrase[48];
} EventMsg_t;

typedef enum { TRIG_VISUAL, TRIG_SOUND, TRIG_FALLBACK } TriggerReason_t;

typedef struct {
  TriggerReason_t reason;
  char            label[32];
} CaptureJob_t;

// ── Command phrase table ──────────────────────────────────────
struct PhraseEntry { const char* text; EventType_t event; const char* label; };
static const PhraseEntry PHRASES[] = {
  { "note this",         EVT_NOTE,      "Note This"         },
  { "note that",         EVT_NOTE,      "Note That"         },
  { "important",         EVT_IMPORTANT, "Important"         },
  { "this is important", EVT_IMPORTANT, "This Is Important" },
  { "this is for test",  EVT_EXAM,      "Exam Content"      },
  { "write this down",     EVT_EXAM,      "Exam Question"     },
  { "take a photo",      EVT_CAMERA,    "Take A Photo"      },
  { "picture",           EVT_CAMERA,    "Diagram"           },
  { "start recording",   EVT_START,     "Start Recording"   },
  { "stop recording",    EVT_STOP,      "Stop Recording"    },
};
static const int NUM_PHRASES = sizeof(PHRASES) / sizeof(PHRASES[0]);

// ═══════════════════════════════════════════════════════════════
//  GLOBALS
// ═══════════════════════════════════════════════════════════════

// ── WebSocket ─────────────────────────────────────────────────
static WebSocketsClient  wsClient;
static volatile bool     wsConnected  = false;

// ── Queues ────────────────────────────────────────────────────
static QueueHandle_t     audioQ       = nullptr;
static QueueHandle_t     offlineQ     = nullptr;
static QueueHandle_t     eventQ       = nullptr;
static QueueHandle_t     captureQ     = nullptr;

// ── Mutexes ───────────────────────────────────────────────────
static SemaphoreHandle_t ringMutex    = nullptr;
static SemaphoreHandle_t sdMutex      = nullptr;
static portMUX_TYPE      soundEvtMux  = portMUX_INITIALIZER_UNLOCKED;

// ── Ring buffer ───────────────────────────────────────────────
static uint8_t*          ringBuf      = nullptr;
static uint32_t          ringBufBytes = 0;
static volatile size_t   ringWrite    = 0;
static volatile bool     ringFull     = false;

// ── SD ────────────────────────────────────────────────────────
static volatile bool     sdReady      = false;
static File              sdFile;
static char              sdFilename[32];
static volatile uint32_t sdBytesWritten = 0;
static volatile uint32_t sdFileIndex    = 0;

// ── Camera ────────────────────────────────────────────────────
static volatile bool     cameraReady   = false;
static uint32_t          imageCount    = 0;
static uint8_t           prevThumb[THUMB_W * THUMB_H];
static bool              prevThumbValid = false;
static uint32_t          lastDiffCheck  = 0;
static uint32_t          lastFallback   = 0;
unsigned long lastCaptureTime = 0;
const int CAPTURE_COOLDOWN = 10000; // 10 seconds

// ── Audio state ───────────────────────────────────────────────
static volatile bool     streaming    = true;
static volatile uint32_t seqNum       = 0;
static volatile uint64_t audioBytes   = 0;

// ── Stats ─────────────────────────────────────────────────────
static volatile uint32_t chunksSent    = 0;
static volatile uint32_t chunksDropped = 0;
static volatile uint32_t chunksOffline = 0;
static volatile uint32_t chunksReplayed= 0;
static volatile uint32_t eventsTotal   = 0;

// ── ESP-SR handles (3.x API) ──────────────────────────────────
static const esp_afe_sr_iface_t* afe_handle  = nullptr;
static esp_afe_sr_data_t*        afe_data    = nullptr;
static const esp_mn_iface_t*     mn_handle   = nullptr;
static model_iface_data_t*       mn_model    = nullptr;
static volatile bool             wake_active = false;

// ── Event JSON labels ─────────────────────────────────────────
static const char* EVT_NAMES[]  = { "note","important","exam","camera","start","stop","wake" };
static const char* EVT_COLORS[] = { "#3b82f6","#f59e0b","#ef4444","#8b5cf6","#22c55e","#64748b","#06b6d4" };
static const char* EVT_ICONS[]  = { "📝","⭐","📋","📷","▶","⏹","🎙" };

// ═══════════════════════════════════════════════════════════════
//  MEMORY ALLOCATOR — PSRAM first, heap fallback
// ═══════════════════════════════════════════════════════════════
static uint8_t* psram_alloc(uint32_t bytes) {
  uint8_t* p = (uint8_t*)heap_caps_malloc(bytes, MALLOC_CAP_SPIRAM | MALLOC_CAP_8BIT);
  if (!p) p = (uint8_t*)ps_malloc(bytes);
  if (!p) p = (uint8_t*)malloc(bytes);
  return p;
}

// ═══════════════════════════════════════════════════════════════
//  RING BUFFER
// ═══════════════════════════════════════════════════════════════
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

// ═══════════════════════════════════════════════════════════════
//  WAV HEADER
// ═══════════════════════════════════════════════════════════════
static void wav_write_header(uint8_t* d, uint32_t dataBytes,
                              uint32_t sr, uint16_t ch, uint16_t bits) {
  uint32_t br = sr * ch * (bits / 8);
  uint16_t ba = ch * (bits / 8);
  uint32_t cs = 36 + dataBytes;
  d[ 0]='R';d[ 1]='I';d[ 2]='F';d[ 3]='F';
  d[ 4]=cs&0xFF;   d[ 5]=(cs>>8)&0xFF; d[ 6]=(cs>>16)&0xFF; d[ 7]=(cs>>24)&0xFF;
  d[ 8]='W';d[ 9]='A';d[10]='V';d[11]='E';
  d[12]='f';d[13]='m';d[14]='t';d[15]=' ';
  d[16]=16;d[17]=0;d[18]=0;d[19]=0;
  d[20]=1; d[21]=0;
  d[22]=ch&0xFF;    d[23]=(ch>>8)&0xFF;
  d[24]=sr&0xFF;    d[25]=(sr>>8)&0xFF;  d[26]=(sr>>16)&0xFF; d[27]=(sr>>24)&0xFF;
  d[28]=br&0xFF;    d[29]=(br>>8)&0xFF;  d[30]=(br>>16)&0xFF; d[31]=(br>>24)&0xFF;
  d[32]=ba&0xFF;    d[33]=(ba>>8)&0xFF;
  d[34]=bits&0xFF;  d[35]=(bits>>8)&0xFF;
  d[36]='d';d[37]='a';d[38]='t';d[39]='a';
  d[40]=dataBytes&0xFF; d[41]=(dataBytes>>8)&0xFF;
  d[42]=(dataBytes>>16)&0xFF; d[43]=(dataBytes>>24)&0xFF;
}

// ═══════════════════════════════════════════════════════════════
//  SD CARD HELPERS (from Audio v3 — unchanged)
// ═══════════════════════════════════════════════════════════════
static void sd_open_new_file() {
  if (!sdReady) return;
  if (xSemaphoreTake(sdMutex, pdMS_TO_TICKS(100)) != pdTRUE) return;
  if (sdFile) sdFile.close();
  snprintf(sdFilename, sizeof(sdFilename), "/CT_%04lu.wav", (unsigned long)++sdFileIndex);
  sdFile = SD.open(sdFilename, FILE_WRITE);
  if (sdFile) {
    uint8_t hdr[WAV_HEADER_BYTES];
    wav_write_header(hdr, 0, SAMPLE_RATE, CHANNELS, SAMPLE_BITS);
    sdFile.write(hdr, WAV_HEADER_BYTES);
    sdBytesWritten = 0;
    Serial.printf("[SD] New file: %s\n", sdFilename);
  } else {
    Serial.printf("[SD] Failed to open %s\n", sdFilename);
  }
  xSemaphoreGive(sdMutex);
}

static void sd_finalize_file() {
  if (!sdReady || !sdFile) return;
  if (xSemaphoreTake(sdMutex, pdMS_TO_TICKS(200)) != pdTRUE) return;
  uint8_t hdr[WAV_HEADER_BYTES];
  wav_write_header(hdr, sdBytesWritten, SAMPLE_RATE, CHANNELS, SAMPLE_BITS);
  sdFile.seek(0);
  sdFile.write(hdr, WAV_HEADER_BYTES);
  sdFile.flush();
  sdFile.close();
  float sizeMB = (sdBytesWritten + WAV_HEADER_BYTES) / 1048576.0f;
  float durMin = sdBytesWritten / (float)(SAMPLE_RATE * 2) / 60.0f;
  Serial.printf("[SD] Closed %s — %.1fMB / %.1fmin\n", sdFilename, sizeMB, durMin);
  xSemaphoreGive(sdMutex);
}

static void sd_write_pcm(const uint8_t* data, size_t len) {
  if (!sdReady || !sdFile) return;
  if (xSemaphoreTake(sdMutex, pdMS_TO_TICKS(10)) != pdTRUE) return;
  sdFile.write(data, len);
  sdBytesWritten += len;
  if (sdBytesWritten >= (uint32_t)SD_MAX_FILE_MB * 1048576) {
    xSemaphoreGive(sdMutex);
    sd_finalize_file();
    sd_open_new_file();
    return;
  }
  static uint32_t lastFlush = 0;
  if (sdBytesWritten - lastFlush >= 65536) {
    sdFile.flush();
    lastFlush = sdBytesWritten;
  }
  xSemaphoreGive(sdMutex);
}

// ═══════════════════════════════════════════════════════════════
//  FIRE EVENT — queues an event for WSSender to forward as JSON
// ═══════════════════════════════════════════════════════════════
static void fire_event(EventType_t type, const char* phrase, float confidence) {
  EventMsg_t evt;
  evt.type            = type;
  evt.timestampMs     = millis();
  evt.audioByteOffset = (uint32_t)audioBytes;
  evt.confidence      = confidence;
  strncpy(evt.phrase, phrase, sizeof(evt.phrase) - 1);
  evt.phrase[sizeof(evt.phrase) - 1] = '\0';
  xQueueSend(eventQ, &evt, pdMS_TO_TICKS(50));
  eventsTotal++;

  // LED blink feedback
  int blinks = (type == EVT_NOTE) ? 2 : (type == EVT_IMPORTANT) ? 3 :
               (type == EVT_EXAM) ? 4 : 1;
  for (int i = 0; i < blinks; i++) {
    digitalWrite(LED_PIN, HIGH); vTaskDelay(pdMS_TO_TICKS(80));
    digitalWrite(LED_PIN, LOW);  vTaskDelay(pdMS_TO_TICKS(80));
  }

  Serial.printf("[Event] %s | '%s' | conf:%.2f\n",
    EVT_NAMES[type], phrase, confidence);

  // Camera events also push a capture job
  if (type == EVT_CAMERA) {
    CaptureJob_t job;
    job.reason = TRIG_SOUND;
    strncpy(job.label, phrase, sizeof(job.label) - 1);
    xQueueSend(captureQ, &job, 0);
  }
}

// ═══════════════════════════════════════════════════════════════
//  WEBSOCKET EVENTS (CLIENT mode → connects to Python server)
// ═══════════════════════════════════════════════════════════════
static void ws_event(WStype_t type, uint8_t* payload, size_t len) {
  switch (type) {
    case WStype_CONNECTED:
      wsConnected = true;
      Serial.printf("[WS] Connected → ws://%s:%d\n", SERVER_IP, SERVER_WS_PORT);
      {
        char info[192];
        snprintf(info, sizeof(info),
          "{\"type\":\"format\",\"sampleRate\":%d,\"bits\":%d,"
          "\"channels\":%d,\"chunkPcmBytes\":%d,\"device\":\"XIAO_ESP32S3\","
          "\"features\":[\"audio\",\"edge_ai\",\"camera\"]}",
          SAMPLE_RATE, SAMPLE_BITS, CHANNELS, PCM_PAYLOAD_BYTES);
        wsClient.sendTXT(info);
      }
      if (uxQueueMessagesWaiting(offlineQ) > 0)
        Serial.printf("[WS] Replaying %u offline chunks\n",
          uxQueueMessagesWaiting(offlineQ));
      break;
    case WStype_DISCONNECTED:
      wsConnected = false;
      Serial.println("[WS] Disconnected — buffering offline");
      break;
    case WStype_TEXT:
      Serial.printf("[WS] Server: %s\n", payload);
      break;
    case WStype_ERROR:
      wsConnected = false;
      break;
    default: break;
  }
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
//  CAMERA INIT
// ═══════════════════════════════════════════════════════════════
static bool camera_init() {
  camera_config_t config;
  config.ledc_channel = LEDC_CHANNEL_0; config.ledc_timer = LEDC_TIMER_0;
  config.pin_d0 = CAM_PIN_D0; config.pin_d1 = CAM_PIN_D1;
  config.pin_d2 = CAM_PIN_D2; config.pin_d3 = CAM_PIN_D3;
  config.pin_d4 = CAM_PIN_D4; config.pin_d5 = CAM_PIN_D5;
  config.pin_d6 = CAM_PIN_D6; config.pin_d7 = CAM_PIN_D7;
  config.pin_xclk = CAM_PIN_XCLK; config.pin_pclk = CAM_PIN_PCLK;
  config.pin_vsync = CAM_PIN_VSYNC; config.pin_href = CAM_PIN_HREF;
  config.pin_sccb_sda = CAM_PIN_SIOD; config.pin_sccb_scl = CAM_PIN_SIOC;
  config.pin_pwdn = CAM_PIN_PWDN; config.pin_reset = CAM_PIN_RESET;
  
  // Cut speed to 10MHz to prevent overflows while AI is running
  config.xclk_freq_hz = 5000000; 
  config.pixel_format = PIXFORMAT_JPEG;
  config.frame_size   = FRAMESIZE_VGA;
  config.jpeg_quality = 12;
  config.fb_count     = 1;
  config.grab_mode    = CAMERA_GRAB_WHEN_EMPTY;
  
  if (esp_camera_init(&config) != ESP_OK) {
    Serial.println("[Camera] Init FAILED");
    return false;
  }
  
  // Clear any garbage frames quickly without blocking
  camera_fb_t* fb = esp_camera_fb_get();
  if (fb) esp_camera_fb_return(fb);
  
  Serial.println("[Camera] Init OK — VGA JPEG (10MHz)");
  return true;
}

// ═══════════════════════════════════════════════════════════════
//  FRAME DIFFERENCE HELPERS
// ═══════════════════════════════════════════════════════════════
static void build_thumb(camera_fb_t* fb, uint8_t* thumb) {
  size_t step = fb->len / (THUMB_W * THUMB_H);
  if (step < 1) step = 1;
  for (int i = 0; i < THUMB_W * THUMB_H; i++) {
    size_t pos = i * step;
    thumb[i] = (pos < fb->len) ? fb->buf[pos] : 0;
  }
}

static float frame_diff(uint8_t* a, uint8_t* b) {
  int changed = 0;
  for (int i = 0; i < THUMB_W * THUMB_H; i++)
    if (abs((int)a[i] - (int)b[i]) > 20) changed++;
  return (changed * 100.0f) / (THUMB_W * THUMB_H);
}

// ═══════════════════════════════════════════════════════════════
//  HTTP POST IMAGE
// ═══════════════════════════════════════════════════════════════
static void post_image(camera_fb_t* fb, uint32_t n,
                       TriggerReason_t reason, const char* label) {
  if (!wsConnected) return;
  StaticJsonDocument<128> meta;
  meta["image_id"] = n;
  meta["trigger"]  = (reason == TRIG_VISUAL) ? "visual_diff" :
                     (reason == TRIG_SOUND)  ? "sound_event" : "fallback";
  meta["event"]    = label;
  char metaStr[128];
  serializeJson(meta, metaStr, sizeof(metaStr));
  char url[80];
  snprintf(url, sizeof(url), "http://%s:%d%s", SERVER_IP, SERVER_HTTP_PORT, IMAGE_ENDPOINT);
  HTTPClient http;
  http.begin(url);
  http.addHeader("Content-Type", "image/jpeg");
  http.addHeader("X-ClassTrack-Meta", metaStr);
  http.setTimeout(5000);
  int code = http.POST(fb->buf, fb->len);
  Serial.printf("[HTTP] Image POST %s — code %d | %s\n",
    (code == 200 || code == 201) ? "OK" : "FAIL", code, label);
  http.end();
}

static void save_image_sd(camera_fb_t* fb, uint32_t n) {
  if (!sdReady) return;
  char path[32];
  snprintf(path, sizeof(path), "/CT_IMG_%04u.jpg", n);
  File f = SD.open(path, FILE_WRITE);
  if (!f) return;
  f.write(fb->buf, fb->len);
  f.close();
  Serial.printf("[SD] Image: %s (%u bytes)\n", path, fb->len);
}

// ═══════════════════════════════════════════════════════════════
//  ESP-SR INIT
// ═══════════════════════════════════════════════════════════════
//  ESP-SR globals (set here, used by tasks)
static srmodel_list_t*      sr_models   = nullptr;

static bool espsr_init() {
  Serial.println("[ESP-SR] Initialising (arduino-esp32 3.x API)...");

  // ── 1. Load models from flash partition "model" ───────────────
  sr_models = esp_srmodel_init("model");
  if (!sr_models) {
    Serial.println("[ESP-SR] esp_srmodel_init FAILED");
    Serial.println("[ESP-SR] Check: Partition 'Huge APP (3MB No OTA)' selected");
    return false;
  }
  Serial.println("[ESP-SR] Models loaded OK");

  // ── 2. AFE — "M" = one mic, no reference channel ─────────────
  afe_config_t* afe_config = afe_config_init("M", sr_models,
                                              AFE_TYPE_SR,
                                              AFE_MODE_LOW_COST);
  if (!afe_config) {
    Serial.println("[ESP-SR] afe_config_init FAILED");
    return false;
  }
  afe_config->afe_perferred_core  = 1;
  afe_config->wakenet_mode        = DET_MODE_90;
  afe_config->memory_alloc_mode   = AFE_MEMORY_ALLOC_MORE_PSRAM;

  afe_handle = esp_afe_handle_from_config(afe_config);
  if (!afe_handle) {
    Serial.println("[ESP-SR] esp_afe_handle_from_config FAILED");
    return false;
  }
  afe_data = afe_handle->create_from_config(afe_config);
  afe_config_free(afe_config);

  if (!afe_data) {
    Serial.println("[ESP-SR] AFE create FAILED — check OPI PSRAM enabled");
    return false;
  }
  afe_handle->set_wakenet_threshold(afe_data,1, 0.65f);
  
  Serial.println("[ESP-SR] AFE OK");

  // ── 3. MultiNet — pick English model from loaded list ─────────
  char* mn_name = esp_srmodel_filter(sr_models, ESP_MN_PREFIX, ESP_MN_ENGLISH);
  if (!mn_name) {
    Serial.println("[ESP-SR] No English MultiNet model found in flash");
    return false;
  }
  Serial.printf("[ESP-SR] MultiNet model: %s\n", mn_name);

  mn_handle = esp_mn_handle_from_name(mn_name);
  if (!mn_handle) {
    Serial.println("[ESP-SR] esp_mn_handle_from_name FAILED");
    return false;
  }
  mn_model = mn_handle->create(mn_name, WAKE_WORD_TIMEOUT_MS / 1000);
  if (!mn_model) {
    Serial.println("[ESP-SR] MultiNet create FAILED");
    return false;
  }

  // ── 4. Register command phrases ───────────────────────────────
  // Exact signatures from esp_mn_speech_commands.h:
  //   alloc(const esp_mn_iface_t*, model_iface_data_t*)
  //   add(int command_id, const char* string)
  //   update() → esp_mn_error_t*
  esp_mn_commands_alloc(mn_handle, mn_model);
  for (int i = 0; i < NUM_PHRASES; i++) {
    esp_err_t ret = esp_mn_commands_add(i + 1, PHRASES[i].text);
    Serial.printf("[ESP-SR]   [%d] '%s' %s\n",
      i + 1, PHRASES[i].text, ret == ESP_OK ? "OK" : "FAIL");
  }
  esp_mn_error_t* mn_err = esp_mn_commands_update();
  if (mn_err) {
    Serial.println("[ESP-SR] WARNING: some phrases rejected");
  }
  Serial.printf("[ESP-SR] MultiNet OK — %d phrases registered\n", NUM_PHRASES);
  return true;
}

// ═══════════════════════════════════════════════════════════════
//  TASK: AFEFeed — Core 1, Priority 5
//  Owns I2S. Feeds AFE. Builds audio chunks. Writes SD + ring.
// ═══════════════════════════════════════════════════════════════
static void task_afe_feed(void* pv) {
  Serial.printf("[AFEFeed] Core %d\n", xPortGetCoreID());

  int      afeSamples = afe_handle->get_feed_chunksize(afe_data);
  int      afeBytes   = afeSamples * sizeof(int16_t);
  int16_t* feedBuf    = (int16_t*)heap_caps_malloc(
    afeBytes, MALLOC_CAP_INTERNAL | MALLOC_CAP_8BIT);
  int      fillPos    = 0;

  static uint8_t  pcmAccum[PCM_PAYLOAD_BYTES];
  static size_t   pcmFill  = 0;
  static uint32_t localSeq = 0;

  for (;;) {
    size_t  bytesRead = 0;
    int16_t dmaBuf[DMA_BUF_SAMPLES];
    esp_err_t err = i2s_read(I2S_NUM_0, dmaBuf, DMA_BUF_BYTES,
                              &bytesRead, pdMS_TO_TICKS(100));
    if (err != ESP_OK || bytesRead == 0) continue;

    int rawSamples = bytesRead / 2;
    for (int i = 0; i < rawSamples; i++) {
      if (dmaBuf[i] >  28000) dmaBuf[i] =  28000;
      if (dmaBuf[i] < -28000) dmaBuf[i] = -28000;
    }
    uint8_t* rawBytes = (uint8_t*)dmaBuf;
    audioBytes += bytesRead;

    // 1. Ring buffer + SD
    ring_write(rawBytes, bytesRead);
    sd_write_pcm(rawBytes, bytesRead);

    // 2. Feed AFE
    int srcPos = 0;
    while (srcPos < rawSamples) {
      int copy = min(afeSamples - fillPos, rawSamples - srcPos);
      memcpy(feedBuf + fillPos, dmaBuf + srcPos, copy * 2);
      fillPos += copy; srcPos += copy;
      if (fillPos >= afeSamples) {
        afe_handle->feed(afe_data, feedBuf);
        fillPos = 0;
      }
    }

    // 3. Accumulate WAV chunks for streaming
    size_t pos = 0;
    while (pos < bytesRead) {
      size_t copy = min(PCM_PAYLOAD_BYTES - pcmFill, bytesRead - pos);
      memcpy(pcmAccum + pcmFill, rawBytes + pos, copy);
      pcmFill += copy; pos += copy;

      if (pcmFill >= PCM_PAYLOAD_BYTES) {
        uint8_t* cbuf = psram_alloc(CHUNK_TOTAL_BYTES);
        if (cbuf) {
          wav_write_header(cbuf, PCM_PAYLOAD_BYTES,
                           SAMPLE_RATE, CHANNELS, SAMPLE_BITS);
          memcpy(cbuf + WAV_HEADER_BYTES, pcmAccum, PCM_PAYLOAD_BYTES);
          AudioChunk_t chunk = { cbuf, millis(), localSeq++ };

          if (wsConnected) {
            if (xQueueSend(audioQ, &chunk, 0) != pdTRUE) {
              if (xQueueSend(offlineQ, &chunk, 0) != pdTRUE) {
                free(cbuf); chunksDropped++;
              } else { chunksOffline++; }
            }
          } else {
            if (xQueueSend(offlineQ, &chunk, 0) != pdTRUE) {
              free(cbuf); chunksDropped++;
            } else { chunksOffline++; }
          }
        }
        pcmFill = 0;
      }
    }
  }
}

// ═══════════════════════════════════════════════════════════════
//  TASK: WakeNet — Core 1, Priority 4
//  Reads AFE output → WakeNet → MultiNet → fire_event()
// ═══════════════════════════════════════════════════════════════
static void task_wakenet(void* pv) {
  Serial.printf("[WakeNet] Core %d\n", xPortGetCoreID());
  static uint32_t wakeAt   = 0;
  static bool     mnActive = false;

  for (;;) {
    afe_fetch_result_t* res = afe_handle->fetch(afe_data);
    if (!res) { vTaskDelay(pdMS_TO_TICKS(1)); continue; }

    if (res->wakeup_state == WAKENET_DETECTED) {
      Serial.println("[WakeNet] 'Hi ESP' detected — listening...");
      fire_event(EVT_WAKE, "hi esp", 0.95f);
      wake_active = true; wakeAt = millis(); mnActive = true;
      mn_handle->clean(mn_model);
      continue;
    }

    if (mnActive && res->vad_state == AFE_VAD_SPEECH) {
      esp_mn_state_t mn_state = mn_handle->detect(mn_model, res->data);

      if (mn_state == ESP_MN_STATE_DETECTED) {
        esp_mn_results_t* result = mn_handle->get_results(mn_model);
        if (result && result->num > 0) {
          int   id    = result->command_id[0];  // 1-based
          float score = result->prob[0];
          if (id >= 1 && id <= NUM_PHRASES) {
            const PhraseEntry& p = PHRASES[id - 1];  // convert to 0-based
            fire_event(p.event, p.label, score);
            if (p.event == EVT_START) streaming = true;
            if (p.event == EVT_STOP)  streaming = false;
          }
        }
        mnActive = false; wake_active = false;
      } else if (mn_state == ESP_MN_STATE_TIMEOUT ||
                 millis() - wakeAt > WAKE_WORD_TIMEOUT_MS + 1000) {
        if (mn_state == ESP_MN_STATE_TIMEOUT)
          Serial.println("[WakeNet] Command timeout");
        mnActive = false; wake_active = false;
      }
    }
  }
}

// ═══════════════════════════════════════════════════════════════
//  TASK: WSSender — Core 0, Priority 3
//  Events first (JSON TEXT), then offline replay, then live audio
// ═══════════════════════════════════════════════════════════════
static void task_ws_sender(void* pv) {
  Serial.printf("[WSSender] Core %d\n", xPortGetCoreID());
  AudioChunk_t chunk;
  EventMsg_t   evt;
  static uint32_t lastStats = 0;

  for (;;) {
    wsClient.loop();

    if (wsConnected) {
      // Priority 1: flush all pending events
      while (xQueueReceive(eventQ, &evt, 0) == pdTRUE) {
        char json[256];
        snprintf(json, sizeof(json),
          "{\"type\":\"event\",\"event\":\"%s\",\"phrase\":\"%s\","
          "\"confidence\":%.2f,\"timestampMs\":%u,\"audioOffset\":%u,"
          "\"color\":\"%s\",\"icon\":\"%s\"}",
          EVT_NAMES[evt.type], evt.phrase, evt.confidence,
          evt.timestampMs, evt.audioByteOffset,
          EVT_COLORS[evt.type], EVT_ICONS[evt.type]);
        wsClient.sendTXT(json);
      }

      // Priority 2: replay offline buffer
      if (xQueueReceive(offlineQ, &chunk, 0) == pdTRUE) {
        wsClient.sendBIN(chunk.buf, CHUNK_TOTAL_BYTES);
        free(chunk.buf); chunk.buf = nullptr;
        chunksReplayed++; chunksSent++;
        continue;
      }

      // Priority 3: live audio
      if (xQueueReceive(audioQ, &chunk, pdMS_TO_TICKS(10)) == pdTRUE) {
        wsClient.sendBIN(chunk.buf, CHUNK_TOTAL_BYTES);
        free(chunk.buf); chunk.buf = nullptr;
        chunksSent++;
      }
    } else {
      // Move live queue → offline buffer
      while (xQueueReceive(audioQ, &chunk, 0) == pdTRUE) {
        if (xQueueSend(offlineQ, &chunk, 0) != pdTRUE) {
          if (chunk.buf) { free(chunk.buf); chunk.buf = nullptr; }
          chunksDropped++;
        } else { chunksOffline++; }
      }
      vTaskDelay(pdMS_TO_TICKS(20));
    }

    // Stats every 10s
    if (millis() - lastStats >= 10000) {
      lastStats = millis();
      Serial.printf("[Stats] Sent:%u | Off:%u | Replay:%u | Drop:%u | "
                    "Events:%u | Wake:%s | Ring:%.0fs | "
                    "SD:%.1fMB | PSRAM:%u\n",
        chunksSent, chunksOffline, chunksReplayed, chunksDropped,
        eventsTotal, wake_active ? "LISTEN" : "idle",
        ring_seconds(),
        sdBytesWritten / 1048576.0f,
        heap_caps_get_free_size(MALLOC_CAP_SPIRAM));
    }
  }
}

// ═══════════════════════════════════════════════════════════════
//  TASK: CaptureUpload — Core 1, Priority 3
//  Waits for captureQ jobs → JPEG → SD + HTTP POST
// ═══════════════════════════════════════════════════════════════
static void task_capture_upload(void* pv) {
  Serial.printf("[CaptureUpload] Core %d\n", xPortGetCoreID());
  CaptureJob_t job;
  for (;;) {
    if (xQueueReceive(captureQ, &job, portMAX_DELAY) == pdTRUE) {
      if (!cameraReady) continue;
      camera_fb_t* fb = esp_camera_fb_get();
      if (!fb) { Serial.println("[Capture] Frame grab failed"); continue; }
      imageCount++;
      save_image_sd(fb, imageCount);
      post_image(fb, imageCount, job.reason, job.label);
      esp_camera_fb_return(fb);
      vTaskDelay(pdMS_TO_TICKS(10000));  // cooldown
    }
  }
}

// ═══════════════════════════════════════════════════════════════
//  TASK: WiFiWatch — Core 0, Priority 1
// ═══════════════════════════════════════════════════════════════
static void task_wifi_watch(void* pv) {
  static uint32_t lastWifi = 0, lastWs = 0;
  for (;;) {
    vTaskDelay(pdMS_TO_TICKS(500));
    if (millis() - lastWifi >= WIFI_RETRY_MS) {
      lastWifi = millis();
      if (WiFi.status() != WL_CONNECTED) {
        wsConnected = false;
        Serial.println("[WiFi] Reconnecting...");
        WiFi.reconnect();
        uint32_t t0 = millis();
        while (WiFi.status() != WL_CONNECTED && millis()-t0 < 10000)
          vTaskDelay(pdMS_TO_TICKS(500));
        if (WiFi.status() == WL_CONNECTED)
          Serial.printf("[WiFi] Reconnected: %s\n",
            WiFi.localIP().toString().c_str());
      }
    }
    if (!wsConnected && WiFi.status() == WL_CONNECTED) {
      if (millis() - lastWs >= WS_RETRY_MS) {
        lastWs = millis();
        wsClient.begin(SERVER_IP, SERVER_WS_PORT, "/");
      }
    }
  }
}

// ═══════════════════════════════════════════════════════════════
//  TASK: SDFlush — Core 0, Priority 1
// ═══════════════════════════════════════════════════════════════
static void task_sd_flush(void* pv) {
  static uint32_t lastFlush = 0;
  for (;;) {
    vTaskDelay(pdMS_TO_TICKS(1000));
    if (millis() - lastFlush >= 30000) {
      lastFlush = millis();
      if (sdReady && sdFile) {
        if (xSemaphoreTake(sdMutex, pdMS_TO_TICKS(50)) == pdTRUE) {
          sdFile.flush();
          xSemaphoreGive(sdMutex);
        }
        Serial.printf("[SD] Flushed — %.1fMB in %s\n",
          sdBytesWritten / 1048576.0f, sdFilename);
      }
    }
    // BOOT button handling:
    // Short press  = roll SD to new file
    // Hold 5s      = clear WiFi credentials → setup portal
    if (digitalRead(0) == LOW) {
      vTaskDelay(pdMS_TO_TICKS(50));
      if (digitalRead(0) == LOW) {
        uint32_t holdStart = millis();
        while (digitalRead(0) == LOW) {
          vTaskDelay(pdMS_TO_TICKS(100));
          if (millis() - holdStart >= BOOT_HOLD_RESET_MS) {
            Serial.println("[Prov] Long press — clearing credentials");
            clear_credentials();  // reboots
          }
        }
        // Short press — SD rollover
        Serial.println("[SD] Rolling over to new file");
        sd_finalize_file();
        vTaskDelay(pdMS_TO_TICKS(200));
        sd_open_new_file();
        vTaskDelay(pdMS_TO_TICKS(500));
      }
    }
  }
}

// ═══════════════════════════════════════════════════════════════
//  TASK: LED — Core 0, Priority 1
//  Solid = streaming | Slow blink = WiFi OK no server
//  Fast blink = no WiFi | Event blink = command detected
// ═══════════════════════════════════════════════════════════════
static void task_led(void* pv) {
  for (;;) {
    if (wsConnected) {
      digitalWrite(LED_PIN, HIGH);
      vTaskDelay(pdMS_TO_TICKS(2000));
      digitalWrite(LED_PIN, LOW);
      vTaskDelay(pdMS_TO_TICKS(80));
    } else if (WiFi.status() == WL_CONNECTED) {
      digitalWrite(LED_PIN, HIGH); vTaskDelay(pdMS_TO_TICKS(500));
      digitalWrite(LED_PIN, LOW);  vTaskDelay(pdMS_TO_TICKS(500));
    } else {
      digitalWrite(LED_PIN, HIGH); vTaskDelay(pdMS_TO_TICKS(100));
      digitalWrite(LED_PIN, LOW);  vTaskDelay(pdMS_TO_TICKS(100));
    }
  }
}

// ═══════════════════════════════════════════════════════════════
//  PROVISIONING PORTAL
//  Runs blocking until user saves credentials, then reboots
// ═══════════════════════════════════════════════════════════════
static WebServer provServer(80);

static const char PROV_HTML[] PROGMEM = R"rawhtml(
<!DOCTYPE html><html><head>
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>ClassTrack Setup</title>
<style>
  body{font-family:sans-serif;background:#0f172a;color:#e2e8f0;
       display:flex;justify-content:center;align-items:center;min-height:100vh;margin:0}
  .card{background:#1e293b;padding:2rem;border-radius:1rem;width:320px;box-shadow:0 8px 32px #0008}
  h2{margin:0 0 1.5rem;color:#38bdf8;text-align:center}
  label{display:block;margin:.5rem 0 .25rem;font-size:.85rem;color:#94a3b8}
  input{width:100%;padding:.6rem;border-radius:.5rem;border:1px solid #334155;
        background:#0f172a;color:#e2e8f0;font-size:1rem;box-sizing:border-box}
  button{width:100%;margin-top:1.5rem;padding:.75rem;border-radius:.5rem;border:none;
         background:#0ea5e9;color:#fff;font-size:1rem;cursor:pointer;font-weight:600}
  button:hover{background:#38bdf8}
  .note{font-size:.75rem;color:#64748b;text-align:center;margin-top:1rem}
</style></head><body>
<div class="card">
  <h2>🎙 ClassTrack Setup</h2>
  <form action="/save" method="GET">
    <label>WiFi Name (SSID)</label>
    <input name="ssid" placeholder="Your WiFi name" required>
    <label>WiFi Password</label>
    <input name="pass" type="password" placeholder="Your WiFi password" required>
    <label>Server IP (laptop)</label>
    <input name="ip" placeholder="192.168.x.x" value="192.168.29.46" required>
    <button type="submit">Save &amp; Connect</button>
  </form>
  <p class="note">ESP32 will reboot and connect automatically</p>
</div>
</body></html>
)rawhtml";

static const char PROV_SAVED_HTML[] PROGMEM = R"rawhtml(
<!DOCTYPE html><html><head>
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>ClassTrack — Saved</title>
<style>
  body{font-family:sans-serif;background:#0f172a;color:#e2e8f0;
       display:flex;justify-content:center;align-items:center;min-height:100vh;margin:0}
  .card{background:#1e293b;padding:2rem;border-radius:1rem;width:320px;text-align:center}
  h2{color:#22c55e}p{color:#94a3b8}
</style></head><body>
<div class="card">
  <h2>✅ Saved!</h2>
  <p>ClassTrack is rebooting and connecting to your WiFi.<br><br>
  Reconnect your phone to your normal WiFi network.</p>
</div></body></html>
)rawhtml";

static void prov_handle_root() {
  provServer.send_P(200, "text/html", PROV_HTML);
}

static void prov_handle_save() {
  if (!provServer.hasArg("ssid") || !provServer.hasArg("pass") || !provServer.hasArg("ip")) {
    provServer.send(400, "text/plain", "Missing fields");
    return;
  }
  String ssid = provServer.arg("ssid");
  String pass = provServer.arg("pass");
  String ip   = provServer.arg("ip");

  Preferences prefs;
  prefs.begin(NVS_NAMESPACE, false);
  prefs.putString(NVS_KEY_SSID,      ssid);
  prefs.putString(NVS_KEY_PASS,      pass);
  prefs.putString(NVS_KEY_SERVER_IP, ip);
  prefs.end();

  Serial.printf("[Prov] Saved — SSID:'%s' IP:'%s'\n", ssid.c_str(), ip.c_str());
  provServer.send_P(200, "text/html", PROV_SAVED_HTML);
  delay(2000);
  ESP.restart();
}

static void run_provisioning_portal() {
  Serial.println("[Prov] Starting setup AP: " PROV_AP_SSID);
  WiFi.mode(WIFI_AP);
  WiFi.softAP(PROV_AP_SSID, PROV_AP_PASS);
  Serial.printf("[Prov] AP IP: %s\n", WiFi.softAPIP().toString().c_str());

  // LED fast blink = provisioning mode
  provServer.on("/",     prov_handle_root);
  provServer.on("/save", prov_handle_save);
  provServer.begin();

  Serial.println("[Prov] Portal running — connect to 'ClassTrack-Setup' → 192.168.4.1");
  for (;;) {
    provServer.handleClient();
    // Fast blink while waiting
    digitalWrite(LED_PIN, HIGH); delay(100);
    digitalWrite(LED_PIN, LOW);  delay(100);
  }
}

static bool load_credentials() {
  Preferences prefs;
  prefs.begin(NVS_NAMESPACE, true);  // read-only
  String ssid = prefs.getString(NVS_KEY_SSID, "");
  String pass = prefs.getString(NVS_KEY_PASS, "");
  String ip   = prefs.getString(NVS_KEY_SERVER_IP, "192.168.29.46");
  prefs.end();

  if (ssid.length() == 0) return false;

  strncpy(WIFI_SSID, ssid.c_str(), sizeof(WIFI_SSID) - 1);
  strncpy(WIFI_PASS, pass.c_str(), sizeof(WIFI_PASS) - 1);
  strncpy(SERVER_IP, ip.c_str(),   sizeof(SERVER_IP) - 1);
  Serial.printf("[Prov] Loaded — SSID:'%s' Server:'%s'\n", WIFI_SSID, SERVER_IP);
  return true;
}

static void clear_credentials() {
  Preferences prefs;
  prefs.begin(NVS_NAMESPACE, false);
  prefs.clear();
  prefs.end();
  Serial.println("[Prov] Credentials cleared — rebooting to setup mode");
  delay(500);
  ESP.restart();
}

// ═══════════════════════════════════════════════════════════════
//  SETUP
// ═══════════════════════════════════════════════════════════════
void setup() {
  Serial.begin(115200);

  while(!Serial) {
    delay(10);
  }

  
  Serial.println("\n╔══════════════════════════════════════════════════════╗");
  Serial.println("║   ClassTrack Full v2 — Audio + EdgeAI + Camera       ║");
  Serial.println("╚══════════════════════════════════════════════════════╝");

  pinMode(LED_PIN, OUTPUT);
  pinMode(0, INPUT_PULLUP);

  // ── BOOT button held at power-on = clear credentials ─────────
  delay(100);
  if (digitalRead(0) == LOW) {
    Serial.println("[Prov] BOOT held — waiting 5s to confirm reset...");
    uint32_t holdStart = millis();
    while (digitalRead(0) == LOW) {
      digitalWrite(LED_PIN, !digitalRead(LED_PIN));
      delay(200);
      if (millis() - holdStart >= BOOT_HOLD_RESET_MS) {
        clear_credentials();  // reboots
      }
    }
  }

  // ── Load credentials from NVS, run portal if none ─────────────
  if (!load_credentials()) {
    Serial.println("[Prov] No credentials found — entering setup portal");
    run_provisioning_portal();  // blocks until saved + reboots
  }

  // PSRAM check
  Serial.printf("[PSRAM] Total: %u | Free: %u\n",
    ESP.getPsramSize(), ESP.getFreePsram());

  // Mutexes
  ringMutex = xSemaphoreCreateMutex();
  sdMutex   = xSemaphoreCreateMutex();

  // Ring buffer — 300s = 9.6MB
  ringBuf      = psram_alloc(RING_BYTES);
  ringBufBytes = ringBuf ? RING_BYTES : 0;
  if (ringBuf) {
    memset(ringBuf, 0, RING_BYTES);
    Serial.printf("[Ring] %.1fMB — %ds buffer\n",
      RING_BYTES / 1048576.0f, RING_SECONDS);
  } else {
    Serial.println("[Ring] WARNING: PSRAM alloc failed — check OPI PSRAM enabled");
  }

  // Queues
  audioQ   = xQueueCreate(AUDIO_QUEUE_DEPTH,   sizeof(AudioChunk_t));
  offlineQ = xQueueCreate(OFFLINE_QUEUE_DEPTH, sizeof(AudioChunk_t));
  eventQ   = xQueueCreate(EVENT_QUEUE_DEPTH,   sizeof(EventMsg_t));
  captureQ = xQueueCreate(CAPTURE_QUEUE_DEPTH, sizeof(CaptureJob_t));
  if (!audioQ || !offlineQ || !eventQ || !captureQ) {
    Serial.println("[FATAL] Queue creation failed");
    while (true) delay(1000);
  }

  // SD card (CS=21 — insert card to enable)
  Serial.print("[SD] Initialising...");
  SPI.begin(SD_SCK_PIN, SD_MISO_PIN, SD_MOSI_PIN, SD_CS_PIN);
  if (SD.begin(SD_CS_PIN)) {
    uint64_t freeMB = (SD.totalBytes() - SD.usedBytes()) / (1024*1024);
    Serial.printf(" OK — %lluMB free\n", freeMB);
    sdReady = true;
    sd_open_new_file();
  } else {
    Serial.println(" no card — PSRAM only");
  }

  // WiFi
  Serial.printf("[WiFi] Connecting to '%s'", WIFI_SSID);
  WiFi.mode(WIFI_STA);
  WiFi.begin(WIFI_SSID, WIFI_PASS);
  uint32_t t0 = millis();
  while (WiFi.status() != WL_CONNECTED && millis()-t0 < 15000) {
    delay(400); Serial.print(".");
  }
  if (WiFi.status() == WL_CONNECTED)
    Serial.printf("\n[WiFi] IP: %s\n", WiFi.localIP().toString().c_str());
  else
    Serial.println("\n[WiFi] Failed — will retry");

// ── 1. WebSocket ──
  wsClient.begin(SERVER_IP, SERVER_WS_PORT, "/");
  wsClient.onEvent(ws_event);
  wsClient.setReconnectInterval(WS_RETRY_MS);
  Serial.printf("[WS] → ws://%s:%d\n", SERVER_IP, SERVER_WS_PORT);

  // ── 2. ESP-SR (MUST HAPPEN BEFORE CAMERA/I2S) ──
  if (!espsr_init()) {
    Serial.println("[FATAL] ESP-SR failed — need Espressif 3.x board package");
    while (true) delay(1000);
  }

  // ── 3. I2S Audio Hardware ──
  i2s_init();

  // ── 4. Camera Hardware ──
  cameraReady = camera_init();

  // Initial thumbnail
  if (cameraReady) {
    camera_fb_t* fb = esp_camera_fb_get();
    if (fb) {
      build_thumb(fb, prevThumb);
      prevThumbValid = true;
      esp_camera_fb_return(fb);
    }
  }
  lastFallback = lastDiffCheck = millis();

  // Startup blink — 3 flashes = ready
  for (int i = 0; i < 3; i++) {
    digitalWrite(LED_PIN, HIGH); delay(120);
    digitalWrite(LED_PIN, LOW);  delay(120);
  }

  // ── 5. Launch Tasks ──
  xTaskCreatePinnedToCore(task_afe_feed,       "AFEFeed",       8192, NULL, 5, NULL, 1);
  xTaskCreatePinnedToCore(task_wakenet,        "WakeNet",       8192, NULL, 4, NULL, 1);
  xTaskCreatePinnedToCore(task_capture_upload, "CaptureUpload", 8192, NULL, 3, NULL, 1);
  xTaskCreatePinnedToCore(task_ws_sender,      "WSSender",      8192, NULL, 3, NULL, 0);
  xTaskCreatePinnedToCore(task_wifi_watch,     "WiFiWatch",     4096, NULL, 1, NULL, 0);
  xTaskCreatePinnedToCore(task_sd_flush,       "SDFlush",       4096, NULL, 1, NULL, 0);
  xTaskCreatePinnedToCore(task_led,            "LED",           2048, NULL, 1, NULL, 0);

  Serial.println("\n[BOOT] All systems go");
  Serial.printf("[BOOT] Audio+EdgeAI → ws://%s:%d\n", SERVER_IP, SERVER_WS_PORT);
  Serial.printf("[BOOT] Camera → http://%s:%d%s\n",   SERVER_IP, SERVER_HTTP_PORT, IMAGE_ENDPOINT);
  Serial.println("[BOOT] Say 'Hi ESP' then your command phrase");
}

// ═══════════════════════════════════════════════════════════════
//  LOOP — frame diff + fallback timer + serial test commands
// ═══════════════════════════════════════════════════════════════
void loop() {
  uint32_t now = millis();

  // Frame difference check
  if (cameraReady && now - lastDiffCheck >= DIFF_CHECK_INTERVAL) {
    lastDiffCheck = now;
    camera_fb_t* fb = esp_camera_fb_get();
    if (fb) {
      uint8_t curr[THUMB_W * THUMB_H];
      build_thumb(fb, curr);
      esp_camera_fb_return(fb);
      if (prevThumbValid) {
        float diff = frame_diff(prevThumb, curr);
        if (diff >= DIFF_THRESHOLD_PCT) {
          Serial.printf("[FrameDiff] %.1f%% — capture triggered\n", diff);
          CaptureJob_t job;
          job.reason = TRIG_VISUAL;
          snprintf(job.label, sizeof(job.label), "diff_%.0fpct", diff);
          xQueueSend(captureQ, &job, 0);
          camera_fb_t* fb2 = esp_camera_fb_get();
          if (fb2) { build_thumb(fb2, prevThumb); esp_camera_fb_return(fb2); }
        } else {
          for (int i = 0; i < THUMB_W * THUMB_H; i++)
            prevThumb[i] = (prevThumb[i] * 7 + curr[i]) / 8;
        }
      } else {
        memcpy(prevThumb, curr, sizeof(prevThumb));
        prevThumbValid = true;
      }
    }
  }
  

  // Fallback interval capture
  if (now - lastFallback >= FALLBACK_INTERVAL_MS) {
    lastFallback = now;
    CaptureJob_t job;
    job.reason = TRIG_FALLBACK;
    strncpy(job.label, "fallback", sizeof(job.label));
    xQueueSend(captureQ, &job, 0);
  }

  // Serial test commands (type in Serial Monitor to test without saying wake word)
  // n=note  i=important  e=exam  p=take_photo  s=start  x=stop
  if (Serial.available()) {
    char cmd = Serial.read();
    switch (cmd) {
      case 'n': fire_event(EVT_NOTE,      "note this",       0.99f); break;
      case 'i': fire_event(EVT_IMPORTANT, "important",       0.99f); break;
      case 'e': fire_event(EVT_EXAM,      "exam question",   0.99f); break;
      case 'p': fire_event(EVT_CAMERA,    "take a photo",    0.99f); break;
      case 's': fire_event(EVT_START,     "start recording", 0.99f); break;
      case 'x': fire_event(EVT_STOP,      "stop recording",  0.99f); break;
      default: break;
    }
  }

  // Alive print every 30s
  static uint32_t lastAlive = 0;
  if (now - lastAlive >= 30000) {
    lastAlive = now;
    Serial.printf("[Alive] WiFi:%s | WS:%s | SD:%s | Ring:%.0fs | Images:%u\n",
      WiFi.status()==WL_CONNECTED ? "OK" : "DOWN",
      wsConnected ? "LIVE" : "OFF",
      sdReady ? sdFilename : "none",
      ring_seconds(), imageCount);
  }

  delay(50);
}
