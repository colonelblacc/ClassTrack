/**
 * ╔══════════════════════════════════════════════════════════════════╗
 * ║  ClassTrack — Audio v3                                           ║
 * ║  XIAO ESP32S3 Sense → SD Card + WebSocket → Python Server       ║
 * ╠══════════════════════════════════════════════════════════════════╣
 * ║                                                                  ║
 * ║  ARCHITECTURE:                                                   ║
 * ║                                                                  ║
 * ║  [PDM Mic] → [I2S DMA]                                          ║
 * ║                  │                                               ║
 * ║                  ├──→ [SD Card]  always writing WAV             ║
 * ║                  │    rolls over at 500MB                        ║
 * ║                  │                                               ║
 * ║                  ├──→ [PSRAM Ring Buffer]  30s safety net        ║
 * ║                  │                                               ║
 * ║                  └──→ [WiFi connected?]                          ║
 * ║                            YES → WebSocket → Server             ║
 * ║                            NO  → PSRAM offline buffer           ║
 * ║                                  → auto-replay on reconnect      ║
 * ║                                                                  ║
 * ╠══════════════════════════════════════════════════════════════════╣
 * ║  BOARD SETTINGS:                                                 ║
 * ║    Board     : XIAO_ESP32S3 Sense                                ║
 * ║    Partition : Huge APP (3MB No OTA)                             ║
 * ║    PSRAM     : OPI PSRAM                                         ║
 * ║    Flash     : 8MB                                               ║
 * ║                                                                  ║
 * ║  LIBRARY:                                                        ║
 * ║    WebSockets by Links2004                                       ║
 * ║    SD (built-in Arduino)                                         ║
 * ╚══════════════════════════════════════════════════════════════════╝
 */

#include <Arduino.h>
#include <WiFi.h>
#include <WebSocketsClient.h>      // ← Client (not Server) — connects TO server
#include <driver/i2s.h>
#include <esp_heap_caps.h>
#include <SD.h>
#include <SPI.h>
#include <freertos/FreeRTOS.h>
#include <freertos/task.h>
#include <freertos/queue.h>
#include <freertos/semphr.h>

// ═══════════════════════════════════════════════════════════════
//  CONFIG — edit these
// ═══════════════════════════════════════════════════════════════
#define WIFI_SSID         "JioFiber-ybcXc"
#define WIFI_PASS         "vibelight"

// ─── Server (your laptop) ────────────────────────────────────
#define SERVER_IP         "192.168.29.46"
#define SERVER_WS_PORT    8765

// ─── PDM Mic (XIAO ESP32S3 Sense built-in) ───────────────────
#define PDM_CLK_PIN       42
#define PDM_DATA_PIN      41

// ─── SD Card (XIAO ESP32S3 Sense built-in slot) ──────────────
#define SD_CS_PIN         21
#define SD_MOSI_PIN       9
#define SD_MISO_PIN       8
#define SD_SCK_PIN        7
#define SD_MAX_FILE_MB    500      // roll over to new file at 500MB

// ─── LED ─────────────────────────────────────────────────────
#define LED_PIN           LED_BUILTIN

// ─── Audio ───────────────────────────────────────────────────
#define SAMPLE_RATE       16000
#define SAMPLE_BITS       16
#define CHANNELS          1
#define DMA_BUF_COUNT     8
#define DMA_BUF_SAMPLES   512
#define DMA_BUF_BYTES     (DMA_BUF_SAMPLES * 2)   // 1024

// ─── WAV chunk (one WebSocket frame to server) ───────────────
#define PCM_PAYLOAD_BYTES 4096     // 128ms per chunk
#define WAV_HEADER_BYTES  44
#define CHUNK_TOTAL_BYTES (WAV_HEADER_BYTES + PCM_PAYLOAD_BYTES)

// ─── Queues ──────────────────────────────────────────────────
#define AUDIO_QUEUE_DEPTH   4      // live stream queue
#define OFFLINE_QUEUE_DEPTH 64     // offline buffer (WiFi down) — PSRAM

// ─── Ring buffer ─────────────────────────────────────────────
#define RING_SECONDS      30
#define RING_BYTES        ((uint32_t)RING_SECONDS * SAMPLE_RATE * 2)

// ─── Reconnect ───────────────────────────────────────────────
#define WIFI_RETRY_MS     5000
#define WS_RETRY_MS       3000

// ═══════════════════════════════════════════════════════════════
//  CHUNK STRUCT — pointer-based (PSRAM allocated per chunk)
// ═══════════════════════════════════════════════════════════════
typedef struct {
  uint8_t* buf;
  uint32_t timestampMs;
  uint32_t seqNum;
} AudioChunk_t;

// ═══════════════════════════════════════════════════════════════
//  GLOBALS
// ═══════════════════════════════════════════════════════════════
static WebSocketsClient  wsClient;
static QueueHandle_t     audioQ       = nullptr;  // live stream
static QueueHandle_t     offlineQ     = nullptr;  // offline buffer
static SemaphoreHandle_t ringMutex    = nullptr;
static SemaphoreHandle_t sdMutex      = nullptr;

// Ring buffer
static uint8_t*          ringBuf      = nullptr;
static uint32_t          ringBufBytes = 0;
static volatile size_t   ringWrite    = 0;
static volatile bool     ringFull     = false;

// State
static volatile bool     wsConnected  = false;
static volatile bool     sdReady      = false;
static volatile bool     streaming    = true;
static volatile uint32_t seqNum       = 0;
static volatile uint64_t audioBytes   = 0;

// SD file
static File              sdFile;
static char              sdFilename[32];
static volatile uint32_t sdBytesWritten = 0;
static volatile uint32_t sdFileIndex    = 0;

// Stats
static volatile uint32_t chunksSent    = 0;
static volatile uint32_t chunksDropped = 0;
static volatile uint32_t chunksOffline = 0;
static volatile uint32_t chunksReplayed= 0;

// ═══════════════════════════════════════════════════════════════
//  MEMORY ALLOCATOR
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
  if (!ringBuf) return 0;
  size_t used = ringFull ? ringBufBytes : ringWrite;
  return used / (float)(SAMPLE_RATE * 2);
}

// ═══════════════════════════════════════════════════════════════
//  WAV HEADER
// ═══════════════════════════════════════════════════════════════
static void wav_write_header(uint8_t* d, uint32_t dataBytes,
                              uint32_t sr, uint16_t ch, uint16_t bits) {
  uint32_t br = sr * ch * (bits/8);
  uint16_t ba = ch * (bits/8);
  uint32_t cs = 36 + dataBytes;
  d[ 0]='R';d[ 1]='I';d[ 2]='F';d[ 3]='F';
  d[ 4]=cs&0xFF;   d[ 5]=(cs>>8)&0xFF; d[ 6]=(cs>>16)&0xFF; d[ 7]=(cs>>24)&0xFF;
  d[ 8]='W';d[ 9]='A';d[10]='V';d[11]='E';
  d[12]='f';d[13]='m';d[14]='t';d[15]=' ';
  d[16]=16; d[17]=0; d[18]=0; d[19]=0;
  d[20]=1;  d[21]=0;
  d[22]=ch&0xFF;   d[23]=(ch>>8)&0xFF;
  d[24]=sr&0xFF;   d[25]=(sr>>8)&0xFF;  d[26]=(sr>>16)&0xFF; d[27]=(sr>>24)&0xFF;
  d[28]=br&0xFF;   d[29]=(br>>8)&0xFF;  d[30]=(br>>16)&0xFF; d[31]=(br>>24)&0xFF;
  d[32]=ba&0xFF;   d[33]=(ba>>8)&0xFF;
  d[34]=bits&0xFF; d[35]=(bits>>8)&0xFF;
  d[36]='d';d[37]='a';d[38]='t';d[39]='a';
  d[40]=dataBytes&0xFF; d[41]=(dataBytes>>8)&0xFF;
  d[42]=(dataBytes>>16)&0xFF; d[43]=(dataBytes>>24)&0xFF;
}

// ═══════════════════════════════════════════════════════════════
//  SD CARD — open new WAV file
// ═══════════════════════════════════════════════════════════════
static void sd_open_new_file() {
  if (!sdReady) return;
  if (xSemaphoreTake(sdMutex, pdMS_TO_TICKS(100)) != pdTRUE) return;

  if (sdFile) sdFile.close();

  // Filename: /CT_0001.wav, /CT_0002.wav etc.
  snprintf(sdFilename, sizeof(sdFilename), "/CT_%04lu.wav", (unsigned long)++sdFileIndex);
  sdFile = SD.open(sdFilename, FILE_WRITE);

  if (sdFile) {
    // Write placeholder WAV header (data size = 0, updated on close)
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

// ── Update WAV header with actual data size ───────────────────
static void sd_finalize_file() {
  if (!sdReady || !sdFile) return;
  if (xSemaphoreTake(sdMutex, pdMS_TO_TICKS(200)) != pdTRUE) return;

  // Rewrite WAV header with correct data size
  uint8_t hdr[WAV_HEADER_BYTES];
  wav_write_header(hdr, sdBytesWritten, SAMPLE_RATE, CHANNELS, SAMPLE_BITS);
  sdFile.seek(0);
  sdFile.write(hdr, WAV_HEADER_BYTES);
  sdFile.flush();
  sdFile.close();

  float sizeMB = (sdBytesWritten + WAV_HEADER_BYTES) / 1048576.0f;
  float durMin = sdBytesWritten / (float)(SAMPLE_RATE * 2) / 60.0f;
  Serial.printf("[SD] Closed %s — %.1f MB / %.1f min\n",
    sdFilename, sizeMB, durMin);
  xSemaphoreGive(sdMutex);
}

// ── Write PCM to SD ───────────────────────────────────────────
static void sd_write_pcm(const uint8_t* data, size_t len) {
  if (!sdReady || !sdFile) return;
  if (xSemaphoreTake(sdMutex, pdMS_TO_TICKS(10)) != pdTRUE) return;

  sdFile.write(data, len);
  sdBytesWritten += len;

  // Roll over if file exceeds SD_MAX_FILE_MB
  if (sdBytesWritten >= (uint32_t)SD_MAX_FILE_MB * 1048576) {
    xSemaphoreGive(sdMutex);
    sd_finalize_file();
    sd_open_new_file();
    return;
  }

  // Flush every 64KB to avoid data loss on power cut
  static uint32_t lastFlush = 0;
  if (sdBytesWritten - lastFlush >= 65536) {
    sdFile.flush();
    lastFlush = sdBytesWritten;
  }

  xSemaphoreGive(sdMutex);
}

// ═══════════════════════════════════════════════════════════════
//  WEBSOCKET EVENTS
// ═══════════════════════════════════════════════════════════════
static void ws_event(WStype_t type, uint8_t* payload, size_t len) {
  switch (type) {
    case WStype_CONNECTED:
      Serial.printf("[WS] Connected to server ws://%s:%d\n",
        SERVER_IP, SERVER_WS_PORT);
      wsConnected = true;

      // Send format info so server knows what's coming
      {
        char info[160];
        snprintf(info, sizeof(info),
          "{\"type\":\"format\",\"sampleRate\":%d,\"bits\":%d,"
          "\"channels\":%d,\"chunkPcmBytes\":%d,\"device\":\"XIAO_ESP32S3\"}",
          SAMPLE_RATE, SAMPLE_BITS, CHANNELS, PCM_PAYLOAD_BYTES);
        wsClient.sendTXT(info);
      }

      // Replay any offline-buffered chunks
      if (uxQueueMessagesWaiting(offlineQ) > 0) {
        Serial.printf("[WS] Replaying %u offline chunks...\n",
          uxQueueMessagesWaiting(offlineQ));
      }
      break;

    case WStype_DISCONNECTED:
      Serial.println("[WS] Disconnected from server — buffering offline");
      wsConnected = false;
      break;

    case WStype_TEXT:
      Serial.printf("[WS] Server: %s\n", payload);
      break;

    case WStype_ERROR:
      Serial.println("[WS] Error");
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
//  TASK A — AudioCapture  (Core 1, Priority 5)
//  Reads I2S → SD card + ring buffer + audio queue
// ═══════════════════════════════════════════════════════════════
static void task_audio_capture(void* pv) {
  Serial.printf("[AudioCapture] Core %d\n", xPortGetCoreID());

  static int16_t  dmaBuf[DMA_BUF_SAMPLES];
  static uint8_t  pcmAccum[PCM_PAYLOAD_BYTES];
  static size_t   pcmFill  = 0;
  static uint32_t localSeq = 0;

  for (;;) {
    size_t bytesRead = 0;
    esp_err_t err = i2s_read(I2S_NUM_0, dmaBuf, DMA_BUF_BYTES,
                              &bytesRead, pdMS_TO_TICKS(100));
    if (err != ESP_OK || bytesRead == 0) continue;

    int16_t* s = dmaBuf;
    for (int i = 0; i < (int)(bytesRead/2); i++) {
      if (s[i] >  28000) s[i] =  28000;
      if (s[i] < -28000) s[i] = -28000;
    }

    uint8_t* raw = (uint8_t*)dmaBuf;
    audioBytes  += bytesRead;

    // ── 1. Always write to SD ─────────────────────────────────
    sd_write_pcm(raw, bytesRead);

    // ── 2. Always write to ring buffer ────────────────────────
    ring_write(raw, bytesRead);

    // ── 3. Accumulate into WAV chunk ──────────────────────────
    size_t pos = 0;
    while (pos < bytesRead) {
      size_t copy = min(PCM_PAYLOAD_BYTES - pcmFill, bytesRead - pos);
      memcpy(pcmAccum + pcmFill, raw + pos, copy);
      pcmFill += copy;
      pos     += copy;

      if (pcmFill >= PCM_PAYLOAD_BYTES) {

        // Build WAV chunk in PSRAM
        uint8_t* cbuf = psram_alloc(CHUNK_TOTAL_BYTES);
        if (cbuf) {
          wav_write_header(cbuf, PCM_PAYLOAD_BYTES,
                           SAMPLE_RATE, CHANNELS, SAMPLE_BITS);
          memcpy(cbuf + WAV_HEADER_BYTES, pcmAccum, PCM_PAYLOAD_BYTES);

          AudioChunk_t chunk = { cbuf, millis(), localSeq++ };

          if (wsConnected) {
            // ── Live: try live queue first ─────────────────────
            if (xQueueSend(audioQ, &chunk, 0) != pdTRUE) {
              // Live queue full — put in offline buffer
              if (xQueueSend(offlineQ, &chunk, 0) != pdTRUE) {
                free(cbuf);   // both queues full — drop
                chunksDropped++;
              } else {
                chunksOffline++;
              }
            }
          } else {
            // ── Offline: buffer for replay ─────────────────────
            if (xQueueSend(offlineQ, &chunk, 0) != pdTRUE) {
              free(cbuf);
              chunksDropped++;
            } else {
              chunksOffline++;
            }
          }
        }
        pcmFill = 0;
      }
    }
  }
}

// ═══════════════════════════════════════════════════════════════
//  TASK B — WSSender  (Core 0, Priority 3)
//  Handles WebSocket loop + sends live + replays offline chunks
// ═══════════════════════════════════════════════════════════════
static void task_ws_sender(void* pv) {
  Serial.printf("[WSSender] Core %d\n", xPortGetCoreID());

  AudioChunk_t chunk;
  static uint32_t lastStats = 0;

  for (;;) {
    // ── WebSocket loop (must call frequently) ─────────────────
    wsClient.loop();

    if (wsConnected) {
      // ── Priority 1: replay offline buffer first ───────────
      if (xQueueReceive(offlineQ, &chunk, 0) == pdTRUE) {
        wsClient.sendBIN(chunk.buf, CHUNK_TOTAL_BYTES);
        free(chunk.buf); chunk.buf = nullptr;
        chunksReplayed++;
        chunksSent++;
        continue;   // keep draining offline queue
      }

      // ── Priority 2: live stream ───────────────────────────
      if (xQueueReceive(audioQ, &chunk, pdMS_TO_TICKS(10)) == pdTRUE) {
        wsClient.sendBIN(chunk.buf, CHUNK_TOTAL_BYTES);
        free(chunk.buf); chunk.buf = nullptr;
        chunksSent++;
      }

    } else {
      // Not connected — drain live queue into offline buffer
      while (xQueueReceive(audioQ, &chunk, 0) == pdTRUE) {
        if (xQueueSend(offlineQ, &chunk, 0) != pdTRUE) {
          if (chunk.buf) { free(chunk.buf); chunk.buf = nullptr; }
          chunksDropped++;
        } else {
          chunksOffline++;
        }
      }
      vTaskDelay(pdMS_TO_TICKS(20));
    }

    // ── Stats every 10s ──────────────────────────────────────
    if (millis() - lastStats >= 10000) {
      lastStats = millis();
      Serial.printf(
        "[Stats] Sent:%u | Offline:%u | Replayed:%u | Dropped:%u | "
        "Ring:%.0fs | SD:%.1fMB | Queue(live:%u off:%u) | PSRAMfree:%u\n",
        chunksSent, chunksOffline, chunksReplayed, chunksDropped,
        ring_seconds(),
        (sdBytesWritten + WAV_HEADER_BYTES) / 1048576.0f,
        uxQueueMessagesWaiting(audioQ),
        uxQueueMessagesWaiting(offlineQ),
        heap_caps_get_free_size(MALLOC_CAP_SPIRAM));
    }
  }
}

// ═══════════════════════════════════════════════════════════════
//  TASK C — WiFiWatch  (Core 0, Priority 1)
//  Monitors WiFi + WebSocket, reconnects on drop
// ═══════════════════════════════════════════════════════════════
static void task_wifi_watch(void* pv) {
  Serial.printf("[WiFiWatch] Core %d\n", xPortGetCoreID());
  static uint32_t lastWifiCheck = 0;
  static uint32_t lastWsCheck   = 0;

  for (;;) {
    vTaskDelay(pdMS_TO_TICKS(500));

    // ── WiFi check ────────────────────────────────────────────
    if (millis() - lastWifiCheck >= WIFI_RETRY_MS) {
      lastWifiCheck = millis();
      if (WiFi.status() != WL_CONNECTED) {
        Serial.println("[WiFi] Disconnected — reconnecting...");
        wsConnected = false;
        WiFi.reconnect();
        uint32_t t0 = millis();
        while (WiFi.status() != WL_CONNECTED && millis()-t0 < 10000) {
          vTaskDelay(pdMS_TO_TICKS(500));
        }
        if (WiFi.status() == WL_CONNECTED) {
          Serial.printf("[WiFi] Reconnected: %s\n",
            WiFi.localIP().toString().c_str());
        }
      }
    }

    // ── WebSocket reconnect ───────────────────────────────────
    if (!wsConnected && WiFi.status() == WL_CONNECTED) {
      if (millis() - lastWsCheck >= WS_RETRY_MS) {
        lastWsCheck = millis();
        Serial.printf("[WS] Reconnecting to %s:%d...\n",
          SERVER_IP, SERVER_WS_PORT);
        wsClient.begin(SERVER_IP, SERVER_WS_PORT, "/");
      }
    }
  }
}

// ═══════════════════════════════════════════════════════════════
//  TASK D — SDFlush  (Core 0, Priority 1)
//  Periodic SD flush every 30s + handles BOOT button to
//  finalise current file and open a new one
// ═══════════════════════════════════════════════════════════════
static void task_sd_flush(void* pv) {
  Serial.printf("[SDFlush] Core %d\n", xPortGetCoreID());
  static uint32_t lastFlush = 0;

  for (;;) {
    vTaskDelay(pdMS_TO_TICKS(1000));

    // Periodic flush every 30s
    if (millis() - lastFlush >= 30000) {
      lastFlush = millis();
      if (sdReady && sdFile) {
        if (xSemaphoreTake(sdMutex, pdMS_TO_TICKS(50)) == pdTRUE) {
          sdFile.flush();
          xSemaphoreGive(sdMutex);
        }
        float sizeMB = sdBytesWritten / 1048576.0f;
        Serial.printf("[SD] Flushed — %.1f MB written to %s\n",
          sizeMB, sdFilename);
      }
    }

    // BOOT button (GPIO0) = manual file roll-over
    if (digitalRead(0) == LOW) {
      vTaskDelay(pdMS_TO_TICKS(50));
      if (digitalRead(0) == LOW) {
        Serial.println("[SD] BOOT button — rolling over to new file");
        sd_finalize_file();
        vTaskDelay(pdMS_TO_TICKS(200));
        sd_open_new_file();
        vTaskDelay(pdMS_TO_TICKS(500));  // debounce
      }
    }
  }
}

// ═══════════════════════════════════════════════════════════════
//  LED — blink pattern shows status
//  Fast blink = connecting | Slow blink = no server | Solid = live
// ═══════════════════════════════════════════════════════════════
static void task_led(void* pv) {
  for (;;) {
    if (wsConnected) {
      // Solid ON = streaming live
      digitalWrite(LED_PIN, HIGH);
      vTaskDelay(pdMS_TO_TICKS(2000));
      // Brief off pulse every 2s to show it's alive
      digitalWrite(LED_PIN, LOW);
      vTaskDelay(pdMS_TO_TICKS(80));
    } else if (WiFi.status() == WL_CONNECTED) {
      // WiFi ok but no server — slow blink
      digitalWrite(LED_PIN, HIGH); vTaskDelay(pdMS_TO_TICKS(500));
      digitalWrite(LED_PIN, LOW);  vTaskDelay(pdMS_TO_TICKS(500));
    } else {
      // No WiFi — fast blink
      digitalWrite(LED_PIN, HIGH); vTaskDelay(pdMS_TO_TICKS(100));
      digitalWrite(LED_PIN, LOW);  vTaskDelay(pdMS_TO_TICKS(100));
    }
  }
}

// ═══════════════════════════════════════════════════════════════
//  SETUP
// ═══════════════════════════════════════════════════════════════
void setup() {
  Serial.begin(115200);
  delay(800);

  Serial.println("\n╔══════════════════════════════════════════════╗");
  Serial.println("║  ClassTrack Audio v3 — SD + Server Stream    ║");
  Serial.println("╚══════════════════════════════════════════════╝");

  pinMode(LED_PIN, OUTPUT);
  pinMode(0, INPUT_PULLUP);  // BOOT button

  // ── 1. PSRAM ring buffer ──────────────────────────────────────
  ringMutex    = xSemaphoreCreateMutex();
  sdMutex      = xSemaphoreCreateMutex();
  ringBuf      = psram_alloc(RING_BYTES);
  ringBufBytes = ringBuf ? RING_BYTES : 0;
  if (ringBuf) {
    memset(ringBuf, 0, RING_BYTES);
    Serial.printf("[Ring] %.1f MB PSRAM ring buffer\n", RING_BYTES/1048576.0f);
  } else {
    Serial.println("[Ring] WARNING: PSRAM alloc failed");
  }

  // ── 2. Queues ────────────────────────────────────────────────
  audioQ   = xQueueCreate(AUDIO_QUEUE_DEPTH,   sizeof(AudioChunk_t));
  offlineQ = xQueueCreate(OFFLINE_QUEUE_DEPTH, sizeof(AudioChunk_t));
  if (!audioQ || !offlineQ) {
    Serial.println("[FATAL] Queue creation failed");
    while (true) delay(1000);
  }
  Serial.printf("[Queue] Live: %d slots | Offline: %d slots\n",
    AUDIO_QUEUE_DEPTH, OFFLINE_QUEUE_DEPTH);

  // ── 3. SD Card ───────────────────────────────────────────────
  Serial.print("[SD] Initialising...");
  SPI.begin(SD_SCK_PIN, SD_MISO_PIN, SD_MOSI_PIN, SD_CS_PIN);
  if (SD.begin(SD_CS_PIN)) {
    uint64_t cardMB = SD.cardSize() / (1024 * 1024);
    uint64_t freeMB = (SD.totalBytes() - SD.usedBytes()) / (1024 * 1024);
    Serial.printf(" OK — %llu MB total, %llu MB free\n", cardMB, freeMB);
    sdReady = true;
    sd_open_new_file();
  } else {
    Serial.println(" FAILED — check SD card is inserted");
    Serial.println("[SD] Continuing without SD — PSRAM only");
    sdReady = false;
  }

  // ── 4. WiFi ──────────────────────────────────────────────────
  Serial.printf("[WiFi] Connecting to '%s'", WIFI_SSID);
  WiFi.mode(WIFI_STA);
  WiFi.begin(WIFI_SSID, WIFI_PASS);
  uint32_t t0 = millis();
  while (WiFi.status() != WL_CONNECTED && millis()-t0 < 15000) {
    delay(400); Serial.print(".");
  }
  if (WiFi.status() == WL_CONNECTED) {
    Serial.printf("\n[WiFi] IP: %s\n", WiFi.localIP().toString().c_str());
  } else {
    Serial.println("\n[WiFi] Failed — will retry in background");
  }

  // ── 5. WebSocket CLIENT → server ─────────────────────────────
  wsClient.begin(SERVER_IP, SERVER_WS_PORT, "/");
  wsClient.onEvent(ws_event);
  wsClient.setReconnectInterval(WS_RETRY_MS);
  Serial.printf("[WS] Connecting to ws://%s:%d\n", SERVER_IP, SERVER_WS_PORT);

  // ── 6. I2S mic ───────────────────────────────────────────────
  i2s_init();

  // ── 7. Tasks ─────────────────────────────────────────────────
  // Core 1: audio capture (highest priority — never misses a sample)
  xTaskCreatePinnedToCore(task_audio_capture, "AudioCapture", 8192, NULL, 5, NULL, 1);

  // Core 0: WebSocket sender + WiFi watch + SD flush + LED
  xTaskCreatePinnedToCore(task_ws_sender,  "WSSender",   8192, NULL, 3, NULL, 0);
  xTaskCreatePinnedToCore(task_wifi_watch, "WiFiWatch",  4096, NULL, 1, NULL, 0);
  xTaskCreatePinnedToCore(task_sd_flush,   "SDFlush",    4096, NULL, 1, NULL, 0);
  xTaskCreatePinnedToCore(task_led,        "LED",        2048, NULL, 1, NULL, 0);

  Serial.println("\n[BOOT] All tasks running");
  Serial.printf("[BOOT] Server: ws://%s:%d\n", SERVER_IP, SERVER_WS_PORT);
  Serial.println("[BOOT] LED: fast blink=no WiFi | slow=no server | solid=streaming");
  Serial.println("[BOOT] BOOT button: roll over to new SD file");
}

// ═══════════════════════════════════════════════════════════════
//  LOOP — minimal, tasks do all the work
// ═══════════════════════════════════════════════════════════════
void loop() {
  static uint32_t lastPrint = 0;
  if (millis() - lastPrint > 30000) {
    lastPrint = millis();
    Serial.printf("[Alive] WiFi:%s | WS:%s | SD:%s (%.1fMB) | "
                  "Audio:%.0fs | Ring:%.0fs\n",
      WiFi.status()==WL_CONNECTED ? "OK" : "DOWN",
      wsConnected ? "LIVE" : "OFF",
      sdReady ? sdFilename : "none",
      sdBytesWritten / 1048576.0f,
      audioBytes / (float)(SAMPLE_RATE * 2),
      ring_seconds());
  }
  delay(500);
}
