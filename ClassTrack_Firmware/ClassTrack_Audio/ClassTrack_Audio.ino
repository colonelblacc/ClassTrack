/**
 * ╔══════════════════════════════════════════════════════════════════╗
 * ║  ClassTrack — Live Stream & Trigger Mode Only                    ║
 * ║  XIAO ESP32S3 Sense                                              ║
 * ║  Continuous Audio Stream + Triggered Camera POST                 ║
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
#include "esp_camera.h"
#include <ArduinoJson.h>
#include <freertos/FreeRTOS.h>
#include <freertos/task.h>
#include <freertos/queue.h>

// ESP-SR (Voice Commands)
#include "esp_afe_sr_iface.h"
#include "esp_afe_sr_models.h"
#include "esp_mn_iface.h"
#include "esp_mn_models.h"
#include "esp_mn_speech_commands.h"
#include "model_path.h"

// ═══════════════════════════════════════════════════════════════
//  PROVISIONING
// ═══════════════════════════════════════════════════════════════
#define PROV_AP_SSID        "ClassTrack-Setup"
#define PROV_AP_PASS        "classtrack123"
#define NVS_NAMESPACE       "classtrack"
#define NVS_KEY_SSID        "ssid"
#define NVS_KEY_PASS        "pass"
#define NVS_KEY_SERVER_IP   "server_ip"
#define BOOT_HOLD_RESET_MS  5000

static char WIFI_SSID[64]  = "";
static char WIFI_PASS[64]  = "";
static char SERVER_IP[32]  = "192.168.29.46"; 

#define SERVER_WS_PORT      8765
#define SERVER_HTTP_PORT    8000
#define IMAGE_ENDPOINT      "/upload_image"

// ── PDM Mic ───────────────────────────────────────────────────
#define PDM_CLK_PIN         42
#define PDM_DATA_PIN        41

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

#define LED_PIN             LED_BUILTIN

// ── Audio Config ──────────────────────────────────────────────
#define SAMPLE_RATE         16000
#define SAMPLE_BITS         16
#define CHANNELS            1
#define DMA_BUF_COUNT       8
#define DMA_BUF_SAMPLES     512
#define DMA_BUF_BYTES       (DMA_BUF_SAMPLES * 2)
#define PCM_PAYLOAD_BYTES   4096
#define WAV_HEADER_BYTES    44
#define CHUNK_TOTAL_BYTES   (WAV_HEADER_BYTES + PCM_PAYLOAD_BYTES)

// ── Queues ────────────────────────────────────────────────────
#define AUDIO_QUEUE_DEPTH   8
#define EVENT_QUEUE_DEPTH   16
#define CAPTURE_QUEUE_DEPTH 8

#define WIFI_RETRY_MS       5000
#define WS_RETRY_MS         3000
#define WAKE_WORD_TIMEOUT_MS 6000

// ═══════════════════════════════════════════════════════════════
//  TYPES & GLOBALS
// ═══════════════════════════════════════════════════════════════
typedef struct {
  uint8_t* buf;
} AudioChunk_t;

typedef enum {
  EVT_NOTE = 0, EVT_IMPORTANT = 1, EVT_EXAM = 2,
  EVT_CAMERA = 3, EVT_START = 4, EVT_STOP = 5, EVT_WAKE = 6
} EventType_t;

typedef struct {
  EventType_t type;
  float       confidence;
  char        phrase[48];
} EventMsg_t;

typedef enum { TRIG_VOICE, TRIG_SERVER, TRIG_MANUAL } TriggerReason_t;

typedef struct {
  TriggerReason_t reason;
  char            label[32];
} CaptureJob_t;

struct PhraseEntry { const char* text; EventType_t event; const char* label; };
static const PhraseEntry PHRASES[] = {
  { "note this",         EVT_NOTE,      "Note This"         },
  { "important",         EVT_IMPORTANT, "Important"         },
  { "this is for test",  EVT_EXAM,      "Exam Content"      },
  { "take a photo",      EVT_CAMERA,    "Take A Photo"      },
  { "picture",           EVT_CAMERA,    "Diagram"           }
};
static const int NUM_PHRASES = sizeof(PHRASES) / sizeof(PHRASES[0]);

static WebSocketsClient  wsClient;
static volatile bool     wsConnected  = false;
static QueueHandle_t     audioQ       = nullptr;
static QueueHandle_t     eventQ       = nullptr;
static QueueHandle_t     captureQ     = nullptr;

static volatile bool     cameraReady  = false;
static uint32_t          imageCount   = 0;

static const esp_afe_sr_iface_t* afe_handle = nullptr;
static esp_afe_sr_data_t* afe_data   = nullptr;
static const esp_mn_iface_t* mn_handle  = nullptr;
static model_iface_data_t* mn_model   = nullptr;
static volatile bool             wake_active= false;

static const char* EVT_NAMES[]  = { "note","important","exam","camera","start","stop","wake" };

// ═══════════════════════════════════════════════════════════════
//  MEMORY & WAV HELPERS
// ═══════════════════════════════════════════════════════════════
static uint8_t* psram_alloc(uint32_t bytes) {
  uint8_t* p = (uint8_t*)heap_caps_malloc(bytes, MALLOC_CAP_SPIRAM | MALLOC_CAP_8BIT);
  if (!p) p = (uint8_t*)ps_malloc(bytes);
  return p ? p : (uint8_t*)malloc(bytes);
}

static void wav_write_header(uint8_t* d, uint32_t dataBytes) {
  uint32_t sr = SAMPLE_RATE, ch = CHANNELS, bits = SAMPLE_BITS;
  uint32_t br = sr * ch * (bits / 8);
  uint16_t ba = ch * (bits / 8);
  uint32_t cs = 36 + dataBytes;
  d[ 0]='R';d[ 1]='I';d[ 2]='F';d[ 3]='F';
  d[ 4]=cs&0xFF; d[ 5]=(cs>>8)&0xFF; d[ 6]=(cs>>16)&0xFF; d[ 7]=(cs>>24)&0xFF;
  d[ 8]='W';d[ 9]='A';d[10]='V';d[11]='E';
  d[12]='f';d[13]='m';d[14]='t';d[15]=' ';
  d[16]=16;d[17]=0;d[18]=0;d[19]=0;
  d[20]=1; d[21]=0;
  d[22]=ch&0xFF; d[23]=(ch>>8)&0xFF;
  d[24]=sr&0xFF; d[25]=(sr>>8)&0xFF; d[26]=(sr>>16)&0xFF; d[27]=(sr>>24)&0xFF;
  d[28]=br&0xFF; d[29]=(br>>8)&0xFF; d[30]=(br>>16)&0xFF; d[31]=(br>>24)&0xFF;
  d[32]=ba&0xFF; d[33]=(ba>>8)&0xFF;
  d[34]=bits&0xFF; d[35]=(bits>>8)&0xFF;
  d[36]='d';d[37]='a';d[38]='t';d[39]='a';
  d[40]=dataBytes&0xFF; d[41]=(dataBytes>>8)&0xFF;
  d[42]=(dataBytes>>16)&0xFF; d[43]=(dataBytes>>24)&0xFF;
}

// ═══════════════════════════════════════════════════════════════
//  FIRE EVENT (VOICE TRIGGERS)
// ═══════════════════════════════════════════════════════════════
static void fire_event(EventType_t type, const char* phrase, float confidence) {
  EventMsg_t evt;
  evt.type = type;
  evt.confidence = confidence;
  strncpy(evt.phrase, phrase, sizeof(evt.phrase) - 1);
  xQueueSend(eventQ, &evt, 0);

  // Blink LED
  for (int i = 0; i < 2; i++) {
    digitalWrite(LED_PIN, HIGH); vTaskDelay(pdMS_TO_TICKS(80));
    digitalWrite(LED_PIN, LOW);  vTaskDelay(pdMS_TO_TICKS(80));
  }
  Serial.printf("[Event] %s | '%s'\n", EVT_NAMES[type], phrase);

  // TRIGGER CAMERA
  if (type == EVT_CAMERA) {
    CaptureJob_t job = { TRIG_VOICE, "" };
    strncpy(job.label, phrase, sizeof(job.label) - 1);
    xQueueSend(captureQ, &job, 0);
  }
}

// ═══════════════════════════════════════════════════════════════
//  WEBSOCKET CLIENT
// ═══════════════════════════════════════════════════════════════
static void ws_event(WStype_t type, uint8_t* payload, size_t len) {
  switch (type) {
    case WStype_CONNECTED:
      wsConnected = true;
      Serial.printf("[WS] Connected to ws://%s:%d\n", SERVER_IP, SERVER_WS_PORT);
      break;
    case WStype_DISCONNECTED:
      wsConnected = false;
      Serial.println("[WS] Disconnected");
      break;
    case WStype_TEXT:
      Serial.printf("[WS] Server message: %s\n", payload);
      // 🔥 NEW FEATURE: Let the server trigger a photo!
      if (strcmp((char*)payload, "CAPTURE") == 0) {
        Serial.println("[Trigger] Server requested photo!");
        CaptureJob_t job = { TRIG_SERVER, "server_cmd" };
        xQueueSend(captureQ, &job, 0);
      }
      break;
    default: break;
  }
}

// ═══════════════════════════════════════════════════════════════
//  HARDWARE INITS
// ═══════════════════════════════════════════════════════════════
static void i2s_init() {
  i2s_config_t cfg = {
    .mode                 = (i2s_mode_t)(I2S_MODE_MASTER | I2S_MODE_RX | I2S_MODE_PDM),
    .sample_rate          = SAMPLE_RATE,
    .bits_per_sample      = I2S_BITS_PER_SAMPLE_16BIT,
    .channel_format       = I2S_CHANNEL_FMT_RIGHT_LEFT, 
    .communication_format = I2S_COMM_FORMAT_STAND_I2S,  
    .intr_alloc_flags     = ESP_INTR_FLAG_LEVEL1,
    .dma_buf_count        = DMA_BUF_COUNT,
    .dma_buf_len          = DMA_BUF_SAMPLES,
    .use_apll             = false
  };
  i2s_pin_config_t pins = {
    .mck_io_num = I2S_PIN_NO_CHANGE, .bck_io_num = I2S_PIN_NO_CHANGE,
    .ws_io_num  = PDM_CLK_PIN, .data_out_num = I2S_PIN_NO_CHANGE, .data_in_num = PDM_DATA_PIN
  };
  i2s_driver_install(I2S_NUM_0, &cfg, 0, NULL);
  i2s_set_pin(I2S_NUM_0, &pins);
  i2s_zero_dma_buffer(I2S_NUM_0);
}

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
  config.xclk_freq_hz = 5000000; config.pixel_format = PIXFORMAT_JPEG;
  config.frame_size   = FRAMESIZE_VGA; config.jpeg_quality = 12;
  config.fb_count     = 1; config.grab_mode = CAMERA_GRAB_WHEN_EMPTY;
  
  if (esp_camera_init(&config) != ESP_OK) return false;
  camera_fb_t* fb = esp_camera_fb_get();
  if (fb) esp_camera_fb_return(fb);
  return true;
}

static bool espsr_init() {
  srmodel_list_t* models = esp_srmodel_init("model");
  if (!models) return false;

  afe_config_t* afe_cfg = afe_config_init("M", models, AFE_TYPE_SR, AFE_MODE_LOW_COST);
  afe_cfg->afe_perferred_core = 1;
  afe_cfg->memory_alloc_mode  = AFE_MEMORY_ALLOC_MORE_PSRAM;
  afe_handle = esp_afe_handle_from_config(afe_cfg);
  afe_data = afe_handle->create_from_config(afe_cfg);
  afe_config_free(afe_cfg);
  
  char* mn_name = esp_srmodel_filter(models, ESP_MN_PREFIX, ESP_MN_ENGLISH);
  mn_handle = esp_mn_handle_from_name(mn_name);
  mn_model = mn_handle->create(mn_name, WAKE_WORD_TIMEOUT_MS / 1000);
  
  esp_mn_commands_alloc(mn_handle, mn_model);
  for (int i = 0; i < NUM_PHRASES; i++) esp_mn_commands_add(i + 1, PHRASES[i].text);
  esp_mn_commands_update();
  return true;
}

// ═══════════════════════════════════════════════════════════════
//  TASKS
// ═══════════════════════════════════════════════════════════════
static void task_afe_feed(void* pv) {
  int afeSamples = afe_handle->get_feed_chunksize(afe_data);
  int16_t* feedBuf = (int16_t*)heap_caps_malloc(afeSamples * 2, MALLOC_CAP_INTERNAL);
  int fillPos = 0;
  static uint8_t pcmAccum[PCM_PAYLOAD_BYTES];
  static size_t pcmFill = 0;

  for (;;) {
    size_t bytesRead = 0;
    int16_t dmaBuf[DMA_BUF_SAMPLES];
    if (i2s_read(I2S_NUM_0, dmaBuf, DMA_BUF_BYTES, &bytesRead, pdMS_TO_TICKS(100)) != ESP_OK || !bytesRead) continue;

    int rawSamples = bytesRead / 2;      
    int monoSamples = rawSamples / 2;    
    int16_t monoBuf[DMA_BUF_SAMPLES / 2]; 

    for (int i = 0; i < monoSamples; i++) {
      int32_t amp = (int32_t)dmaBuf[i * 2] * 4; 
      monoBuf[i] = (int16_t)constrain(amp, -32768, 32767);
    }

    uint8_t* rawBytes = (uint8_t*)monoBuf;
    size_t monoBytesRead = monoSamples * 2;

    // Feed AFE
    int srcPos = 0;
    while (srcPos < monoSamples) {
      int copy = min(afeSamples - fillPos, monoSamples - srcPos);
      memcpy(feedBuf + fillPos, monoBuf + srcPos, copy * 2);
      fillPos += copy; srcPos += copy;
      if (fillPos >= afeSamples) { afe_handle->feed(afe_data, feedBuf); fillPos = 0; }
    }

    // Accumulate and Stream Continuous Audio
    size_t pos = 0;
    while (pos < monoBytesRead) {
      size_t copy = min(PCM_PAYLOAD_BYTES - pcmFill, monoBytesRead - pos);
      memcpy(pcmAccum + pcmFill, rawBytes + pos, copy);
      pcmFill += copy; pos += copy;

      if (pcmFill >= PCM_PAYLOAD_BYTES) {
        if (wsConnected) {
          uint8_t* cbuf = psram_alloc(CHUNK_TOTAL_BYTES);
          if (cbuf) {
            wav_write_header(cbuf, PCM_PAYLOAD_BYTES);
            memcpy(cbuf + WAV_HEADER_BYTES, pcmAccum, PCM_PAYLOAD_BYTES);
            AudioChunk_t chunk = { cbuf };
            if (xQueueSend(audioQ, &chunk, 0) != pdTRUE) free(cbuf);
          }
        }
        pcmFill = 0;
      }
    }
  }
}

static void task_wakenet(void* pv) {
  static uint32_t wakeAt = 0;
  static bool mnActive = false;
  for (;;) {
    afe_fetch_result_t* res = afe_handle->fetch(afe_data);
    if (!res) { vTaskDelay(1); continue; }

    if (res->wakeup_state == WAKENET_DETECTED) {
      fire_event(EVT_WAKE, "hi esp", 0.95f);
      wake_active = true; wakeAt = millis(); mnActive = true;
      mn_handle->clean(mn_model);
    }

    if (mnActive && res->vad_state == AFE_VAD_SPEECH) {
      if (mn_handle->detect(mn_model, res->data) == ESP_MN_STATE_DETECTED) {
        esp_mn_results_t* result = mn_handle->get_results(mn_model);
        if (result && result->num > 0) {
          int id = result->command_id[0];
          if (id >= 1 && id <= NUM_PHRASES) fire_event(PHRASES[id-1].event, PHRASES[id-1].label, result->prob[0]);
        }
        mnActive = wake_active = false;
      } else if (millis() - wakeAt > WAKE_WORD_TIMEOUT_MS) {
        mnActive = wake_active = false;
      }
    }
  }
}

static void task_ws_sender(void* pv) {
  AudioChunk_t chunk;
  EventMsg_t evt;
  for (;;) {
    wsClient.loop();
    if (!wsConnected) {
      while (xQueueReceive(audioQ, &chunk, 0) == pdTRUE) { if (chunk.buf) free(chunk.buf); }
      vTaskDelay(pdMS_TO_TICKS(50));
      continue;
    }

    while (xQueueReceive(eventQ, &evt, 0) == pdTRUE) {
      char json[128];
      snprintf(json, sizeof(json), "{\"type\":\"event\",\"event\":\"%s\",\"phrase\":\"%s\"}", EVT_NAMES[evt.type], evt.phrase);
      wsClient.sendTXT(json);
    }

    if (xQueueReceive(audioQ, &chunk, pdMS_TO_TICKS(10)) == pdTRUE) {
      wsClient.sendBIN(chunk.buf, CHUNK_TOTAL_BYTES);
      free(chunk.buf);
    }
  }
}

static void task_capture_upload(void* pv) {
  CaptureJob_t job;
  for (;;) {
    if (xQueueReceive(captureQ, &job, portMAX_DELAY) == pdTRUE) {
      if (!cameraReady || !wsConnected) continue;
      camera_fb_t* fb = esp_camera_fb_get();
      if (!fb) continue;
      
      imageCount++;
      char url[80];
      snprintf(url, sizeof(url), "http://%s:%d%s", SERVER_IP, SERVER_HTTP_PORT, IMAGE_ENDPOINT);
      
      HTTPClient http;
      http.begin(url);
      http.addHeader("Content-Type", "image/jpeg");
      int code = http.POST(fb->buf, fb->len);
      Serial.printf("[Camera] Image %u POSTed -> Code %d\n", imageCount, code);
      http.end();
      
      esp_camera_fb_return(fb);
    }
  }
}

static void task_wifi_watch(void* pv) {
  for (;;) {
    if (WiFi.status() != WL_CONNECTED) {
      wsConnected = false;
      WiFi.reconnect();
      vTaskDelay(pdMS_TO_TICKS(5000));
    } else if (!wsConnected) {
      wsClient.begin(SERVER_IP, SERVER_WS_PORT, "/");
      vTaskDelay(pdMS_TO_TICKS(3000));
    }
    vTaskDelay(pdMS_TO_TICKS(500));
  }
}

// ═══════════════════════════════════════════════════════════════
//  SETUP & LOOP
// ═══════════════════════════════════════════════════════════════
void setup() {
  Serial.begin(115200);
  pinMode(LED_PIN, OUTPUT);
  pinMode(0, INPUT_PULLUP);

  // Load WiFi setup
  Preferences prefs;
  prefs.begin(NVS_NAMESPACE, true);
  String ssid = prefs.getString(NVS_KEY_SSID, "");
  String pass = prefs.getString(NVS_KEY_PASS, "");
  String ip   = prefs.getString(NVS_KEY_SERVER_IP, "192.168.29.46");
  prefs.end();

  if (ssid.length() > 0) {
    strncpy(WIFI_SSID, ssid.c_str(), 63);
    strncpy(WIFI_PASS, pass.c_str(), 63);
    strncpy(SERVER_IP, ip.c_str(), 31);
  } else {
    Serial.println("No WiFi Setup! Flash memory cleared?");
    while(1) delay(100); // Wait for manual setup implementation
  }

  audioQ   = xQueueCreate(AUDIO_QUEUE_DEPTH, sizeof(AudioChunk_t));
  eventQ   = xQueueCreate(EVENT_QUEUE_DEPTH, sizeof(EventMsg_t));
  captureQ = xQueueCreate(CAPTURE_QUEUE_DEPTH, sizeof(CaptureJob_t));

  WiFi.mode(WIFI_STA);
  WiFi.begin(WIFI_SSID, WIFI_PASS);
  while (WiFi.status() != WL_CONNECTED) { delay(500); Serial.print("."); }
  Serial.printf("\n[WiFi] Connected IP: %s\n", WiFi.localIP().toString().c_str());

  wsClient.onEvent(ws_event);
  espsr_init();
  i2s_init();
  cameraReady = camera_init();

  xTaskCreatePinnedToCore(task_afe_feed,       "AFEFeed",       8192, NULL, 5, NULL, 1);
  xTaskCreatePinnedToCore(task_wakenet,        "WakeNet",       8192, NULL, 4, NULL, 1);
  xTaskCreatePinnedToCore(task_capture_upload, "CaptureUpload", 8192, NULL, 3, NULL, 1);
  xTaskCreatePinnedToCore(task_ws_sender,      "WSSender",      8192, NULL, 3, NULL, 0);
  xTaskCreatePinnedToCore(task_wifi_watch,     "WiFiWatch",     4096, NULL, 1, NULL, 0);

  Serial.println("\n[BOOT] Stream-Only Mode Active!");
}

void loop() {
  // Clear Wi-Fi credentials (Hold BOOT for 5s)
  if (digitalRead(0) == LOW) {
    uint32_t t = millis();
    while(digitalRead(0) == LOW) {
      if (millis() - t > BOOT_HOLD_RESET_MS) {
        Preferences prefs; prefs.begin(NVS_NAMESPACE, false); prefs.clear(); prefs.end();
        ESP.restart();
      }
      delay(10);
    }
  }

  // Serial Testing Triggers
  if (Serial.available()) {
    char cmd = Serial.read();
    if (cmd == 'p') {
      CaptureJob_t job = { TRIG_MANUAL, "serial_p" };
      xQueueSend(captureQ, &job, 0);
      Serial.println("[Trigger] Manual Serial Capture!");
    }
  }
  delay(100);
}