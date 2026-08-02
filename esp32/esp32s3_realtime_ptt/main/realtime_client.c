#include <stdbool.h>
#include <stdint.h>
#include <inttypes.h>
#include <math.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "esp_event.h"
#include "esp_log.h"
#include "esp_netif.h"
#include "esp_system.h"
#include "esp_websocket_client.h"
#include "esp_wifi.h"
#include "driver/gpio.h"
#include "driver/i2c_master.h"
#include "driver/i2s_std.h"
#include "freertos/FreeRTOS.h"
#include "freertos/event_groups.h"
#include "freertos/queue.h"
#include "freertos/task.h"
#include "mbedtls/base64.h"
#include "nvs_flash.h"

#ifndef CONFIG_REALTIME_I2S_MCLK_GPIO
#define CONFIG_REALTIME_I2S_MCLK_GPIO 12
#endif

static const char *TAG = "realtime_ptt";

#define WIFI_CONNECTED_BIT BIT0
#define WIFI_FAIL_BIT      BIT1

#define PCM_SAMPLE_RATE_HZ          16000
#define PCM_BYTES_PER_SAMPLE        2
#define PCM_FRAME_MS                20
#define PCM_FRAME_SAMPLES           ((PCM_SAMPLE_RATE_HZ * PCM_FRAME_MS) / 1000)
#define PCM_FRAME_BYTES             (PCM_FRAME_SAMPLES * PCM_BYTES_PER_SAMPLE)
#define PCM_APPEND_FRAMES_PER_EVENT 2
#define PCM_APPEND_BYTES            (PCM_FRAME_BYTES * PCM_APPEND_FRAMES_PER_EVENT)
#define PCM_CAPTURE_GAIN            1

// Keep one known-good capture/decode path: packed 4x16 samples in two 32-bit words.
#define PCM_CAPTURE_PACKED4X16 1

#if defined(CONFIG_REALTIME_PACKED_MIC_CH0) && CONFIG_REALTIME_PACKED_MIC_CH0
#define PCM_PACKED_MIC_CH 0
#elif defined(CONFIG_REALTIME_PACKED_MIC_CH2) && CONFIG_REALTIME_PACKED_MIC_CH2
#define PCM_PACKED_MIC_CH 2
#elif defined(CONFIG_REALTIME_PACKED_MIC_CH3) && CONFIG_REALTIME_PACKED_MIC_CH3
#define PCM_PACKED_MIC_CH 3
#else
#define PCM_PACKED_MIC_CH 1
#endif

typedef enum {
    PTT_STATE_IDLE = 0,
    PTT_STATE_CAPTURING,
    PTT_STATE_COMMITTING,
    PTT_STATE_WAITING_RESPONSE,
    PTT_STATE_PLAYING,
    PTT_STATE_INTERRUPTING,
} ptt_state_t;

typedef enum {
    CONTROL_EVT_PTT_PRESSED = 0,
    CONTROL_EVT_PTT_RELEASED,
    CONTROL_EVT_SERVER_RESPONSE_DONE,
    CONTROL_EVT_SERVER_AUDIO_DELTA,
} control_event_type_t;

typedef struct {
    control_event_type_t type;
} control_event_t;

typedef struct {
    size_t len;
    uint8_t data[PCM_FRAME_BYTES];
} pcm_frame_t;

static EventGroupHandle_t s_wifi_event_group;
static QueueHandle_t s_control_q;
static QueueHandle_t s_pcm_q;

static esp_websocket_client_handle_t s_ws = NULL;
static i2s_chan_handle_t s_i2s_rx_chan = NULL;
static i2c_master_bus_handle_t s_i2c_bus = NULL;
static i2c_master_dev_handle_t s_es7210_dev = NULL;
static uint8_t s_es7210_addr_7bit = CONFIG_REALTIME_ES7210_I2C_ADDR;

static volatile ptt_state_t s_ptt_state = PTT_STATE_IDLE;
static volatile bool s_ws_connected = false;
static volatile bool s_capture_enabled = false;
static volatile bool s_i2s_ready = false;
static int s_i2s_mclk_gpio = -1;
static int s_i2s_bclk_gpio = -1;
static int s_i2s_ws_gpio = -1;
static int s_i2s_din_gpio = -1;

// Keep large capture scratch buffer off task stack.
static int32_t s_i2s_capture_buf[PCM_FRAME_SAMPLES * 2];
static int16_t s_mono_accum[PCM_FRAME_SAMPLES];

static uint64_t s_uplink_chunks_sent = 0;
static uint64_t s_uplink_bytes_sent = 0;

static void websocket_send_text_json(const char *json);
static void send_session_update(void);
static void send_input_audio_append_b64(const uint8_t *pcm, size_t pcm_len);
static void send_input_audio_commit(void);
static void clear_pcm_queue(void);
static void enqueue_silence_tail(size_t frame_count);
static void log_mono_sample_preview(const int16_t *samples, size_t count);
static void log_i2s_raw_word_preview_packed(const int32_t *stereo, size_t mono_samples);
static esp_err_t i2s_mic_apply_config(int mclk_gpio, int bclk_gpio, int ws_gpio, int din_gpio);
static void i2s_mic_init(void);
static esp_err_t i2c_codecs_init(void);
static esp_err_t es7210_init(void);

static bool json_has_type(const char *json, const char *event_type) {
    if (json == NULL || event_type == NULL) {
        return false;
    }

    char pattern[96];
    int n = snprintf(pattern, sizeof(pattern), "\"type\":\"%s\"", event_type);
    if (n <= 0 || (size_t)n >= sizeof(pattern)) {
        return false;
    }
    return strstr(json, pattern) != NULL;
}

static void queue_control_event(control_event_type_t type) {
    control_event_t ev = {.type = type};
    if (s_control_q != NULL) {
        (void)xQueueSend(s_control_q, &ev, 0);
    }
}

static void wifi_event_handler(void *arg, esp_event_base_t event_base, int32_t event_id, void *event_data) {
    static int retry_num = 0;
    if (event_base == WIFI_EVENT && event_id == WIFI_EVENT_STA_START) {
        esp_wifi_connect();
    } else if (event_base == WIFI_EVENT && event_id == WIFI_EVENT_STA_DISCONNECTED) {
        if (retry_num < 10) {
            esp_wifi_connect();
            retry_num++;
            ESP_LOGW(TAG, "Wi-Fi disconnected; retrying (%d/10)", retry_num);
        } else {
            xEventGroupSetBits(s_wifi_event_group, WIFI_FAIL_BIT);
            ESP_LOGE(TAG, "Wi-Fi connect failed");
        }
    } else if (event_base == IP_EVENT && event_id == IP_EVENT_STA_GOT_IP) {
        retry_num = 0;
        xEventGroupSetBits(s_wifi_event_group, WIFI_CONNECTED_BIT);
        ESP_LOGI(TAG, "Wi-Fi connected");
    }
}

static void wifi_init_sta(void) {
    s_wifi_event_group = xEventGroupCreate();

    ESP_ERROR_CHECK(esp_netif_init());
    ESP_ERROR_CHECK(esp_event_loop_create_default());
    esp_netif_create_default_wifi_sta();

    wifi_init_config_t cfg = WIFI_INIT_CONFIG_DEFAULT();
    ESP_ERROR_CHECK(esp_wifi_init(&cfg));

    esp_event_handler_instance_t instance_any_id;
    esp_event_handler_instance_t instance_got_ip;
    ESP_ERROR_CHECK(esp_event_handler_instance_register(
        WIFI_EVENT,
        ESP_EVENT_ANY_ID,
        &wifi_event_handler,
        NULL,
        &instance_any_id));
    ESP_ERROR_CHECK(esp_event_handler_instance_register(
        IP_EVENT,
        IP_EVENT_STA_GOT_IP,
        &wifi_event_handler,
        NULL,
        &instance_got_ip));

    wifi_config_t wifi_config = {0};
    strncpy((char *)wifi_config.sta.ssid, CONFIG_REALTIME_WIFI_SSID, sizeof(wifi_config.sta.ssid) - 1);
    strncpy(
        (char *)wifi_config.sta.password,
        CONFIG_REALTIME_WIFI_PASSWORD,
        sizeof(wifi_config.sta.password) - 1);

    wifi_config.sta.threshold.authmode = WIFI_AUTH_WPA2_PSK;
    wifi_config.sta.pmf_cfg.capable = true;
    wifi_config.sta.pmf_cfg.required = false;

    ESP_ERROR_CHECK(esp_wifi_set_mode(WIFI_MODE_STA));
    ESP_ERROR_CHECK(esp_wifi_set_config(WIFI_IF_STA, &wifi_config));
    ESP_ERROR_CHECK(esp_wifi_start());

    EventBits_t bits = xEventGroupWaitBits(
        s_wifi_event_group,
        WIFI_CONNECTED_BIT | WIFI_FAIL_BIT,
        pdFALSE,
        pdFALSE,
        pdMS_TO_TICKS(20000));

    if (bits & WIFI_CONNECTED_BIT) {
        ESP_LOGI(TAG, "Connected to SSID '%s'", CONFIG_REALTIME_WIFI_SSID);
    } else {
        ESP_LOGE(TAG, "Failed to connect to SSID '%s'", CONFIG_REALTIME_WIFI_SSID);
    }
}

static void websocket_event_handler(
    void *handler_args,
    esp_event_base_t base,
    int32_t event_id,
    void *event_data) {
    esp_websocket_event_data_t *data = (esp_websocket_event_data_t *)event_data;

    switch (event_id) {
        case WEBSOCKET_EVENT_CONNECTED:
            ESP_LOGI(TAG, "WebSocket connected");
            s_ws_connected = true;
            break;

        case WEBSOCKET_EVENT_DISCONNECTED:
            ESP_LOGW(TAG, "WebSocket disconnected");
            s_ws_connected = false;
            s_capture_enabled = false;
            s_ptt_state = PTT_STATE_IDLE;
            break;

        case WEBSOCKET_EVENT_DATA: {
            if (data->data_len <= 0) {
                break;
            }

            char *json = (char *)calloc((size_t)data->data_len + 1, 1);
            if (json == NULL) {
                ESP_LOGE(TAG, "OOM while reading WS data");
                break;
            }
            memcpy(json, data->data_ptr, (size_t)data->data_len);

            if (json_has_type(json, "session.created")) {
                ESP_LOGI(TAG, "Received session.created; sending session.update");
                send_session_update();
            } else if (json_has_type(json, "input_audio_buffer.speech_started")) {
                ESP_LOGI(TAG, "Server VAD: speech_started");
            } else if (json_has_type(json, "input_audio_buffer.speech_stopped")) {
                ESP_LOGI(TAG, "Server VAD: speech_stopped");
            } else if (json_has_type(json, "conversation.item.input_audio_transcription.delta")) {
                ESP_LOGI(TAG, "Server STT: transcription delta");
            } else if (json_has_type(json, "conversation.item.input_audio_transcription.completed")) {
                ESP_LOGI(TAG, "Server STT: transcription completed");
            } else if (json_has_type(json, "response.output_audio.delta")) {
                queue_control_event(CONTROL_EVT_SERVER_AUDIO_DELTA);
            } else if (json_has_type(json, "response.done")) {
                queue_control_event(CONTROL_EVT_SERVER_RESPONSE_DONE);
            } else if (json_has_type(json, "error")) {
                ESP_LOGW(TAG, "Server error event: %s", json);
            }
            free(json);
            break;
        }

        case WEBSOCKET_EVENT_ERROR:
            ESP_LOGE(TAG, "WebSocket event error");
            break;

        default:
            break;
    }
}

static void websocket_start(void) {
    static char headers[1024];
    headers[0] = '\0';

    if (strlen(CONFIG_REALTIME_API_TOKEN) > 0) {
        snprintf(
            headers,
            sizeof(headers),
            "Authorization: Bearer %s\r\n",
            CONFIG_REALTIME_API_TOKEN);
    }

    esp_websocket_client_config_t ws_cfg = {
        .uri = CONFIG_REALTIME_WS_URL,
        .headers = headers[0] ? headers : NULL,
        .reconnect_timeout_ms = 4000,
        .network_timeout_ms = 10000,
    };

    s_ws = esp_websocket_client_init(&ws_cfg);
    ESP_ERROR_CHECK(esp_websocket_register_events(
        s_ws,
        WEBSOCKET_EVENT_ANY,
        websocket_event_handler,
        (void *)s_ws));
    ESP_ERROR_CHECK(esp_websocket_client_start(s_ws));
}

static void websocket_send_text_json(const char *json) {
    if (s_ws == NULL || !s_ws_connected || json == NULL) {
        return;
    }

    int ret = esp_websocket_client_send_text(s_ws, json, strlen(json), pdMS_TO_TICKS(1000));
    if (ret < 0) {
        ESP_LOGW(TAG, "WS send failed");
    }
}

static void send_session_update(void) {
    static const char *session_update_json =
        "{"
        "\"type\":\"session.update\","
        "\"session\":{"
        "\"type\":\"realtime\","
        "\"instructions\":\"You are a concise voice assistant.\","
        "\"audio\":{"
        "\"input\":{"
        "\"turn_detection\":{\"type\":\"server_vad\",\"interrupt_response\":true,\"threshold\":0.1,\"silence_duration_ms\":300}"
        "}"
        "}"
        "}"
        "}";
    websocket_send_text_json(session_update_json);
}

static void send_input_audio_append_b64(const uint8_t *pcm, size_t pcm_len) {
    if (pcm == NULL || pcm_len == 0) {
        return;
    }

    size_t b64_len = 0;
    if (mbedtls_base64_encode(NULL, 0, &b64_len, pcm, pcm_len) != MBEDTLS_ERR_BASE64_BUFFER_TOO_SMALL) {
        return;
    }

    unsigned char *b64 = (unsigned char *)calloc(b64_len + 1, 1);
    if (b64 == NULL) {
        return;
    }

    if (mbedtls_base64_encode(b64, b64_len + 1, &b64_len, pcm, pcm_len) != 0) {
        free(b64);
        return;
    }

    size_t json_cap = b64_len + 80;
    char *json = (char *)calloc(json_cap, 1);
    if (json != NULL) {
        snprintf(
            json,
            json_cap,
            "{\"type\":\"input_audio_buffer.append\",\"audio\":\"%s\"}",
            (const char *)b64);
        websocket_send_text_json(json);
        free(json);
    }

    s_uplink_chunks_sent++;
    s_uplink_bytes_sent += pcm_len;

    free(b64);
}

static void send_input_audio_commit(void) {
    static const char *commit_json = "{\"type\":\"input_audio_buffer.commit\"}";
    websocket_send_text_json(commit_json);
}

static void send_response_cancel(void) {
    static const char *cancel_json = "{\"type\":\"response.cancel\"}";
    websocket_send_text_json(cancel_json);
}

static void clear_pcm_queue(void) {
    if (s_pcm_q == NULL) {
        return;
    }
    pcm_frame_t frame;
    while (xQueueReceive(s_pcm_q, &frame, 0) == pdTRUE) {
    }
}

static void enqueue_silence_tail(size_t frame_count) {
    if (s_pcm_q == NULL || frame_count == 0) {
        return;
    }
    pcm_frame_t frame = {0};
    frame.len = PCM_FRAME_BYTES;
    memset(frame.data, 0, sizeof(frame.data));
    size_t queued = 0;
    for (size_t i = 0; i < frame_count; ++i) {
        if (xQueueSend(s_pcm_q, &frame, pdMS_TO_TICKS(2)) == pdTRUE) {
            queued++;
        }
    }
    ESP_LOGI(TAG, "Queued silence tail frames: %u/%u", (unsigned)queued, (unsigned)frame_count);
}

static void log_mono_sample_preview(const int16_t *samples, size_t count) {
    if (samples == NULL || count == 0) {
        return;
    }

    char line[256];
    size_t used = 0;
    for (size_t i = 0; i < count; ++i) {
        int written = snprintf(
            &line[used],
            sizeof(line) - used,
            (i == 0) ? "%d" : ",%d",
            (int)samples[i]);
        if (written <= 0 || (size_t)written >= (sizeof(line) - used)) {
            break;
        }
        used += (size_t)written;
    }
    line[sizeof(line) - 1] = '\0';
    ESP_LOGI(TAG, "I2S mono preview (%u): [%s]", (unsigned)count, line);
}

static void log_i2s_raw_word_preview_packed(const int32_t *stereo, size_t mono_samples) {
    if (stereo == NULL || mono_samples == 0) {
        return;
    }

    size_t count = mono_samples < 6 ? mono_samples : 6;
    char line[256];
    size_t used = 0;
    for (size_t i = 0; i < count; ++i) {
        int32_t a = stereo[2 * i];
        int32_t b = stereo[2 * i + 1];
        int16_t ch0 = (int16_t)(a >> 16);
        int16_t ch1 = (int16_t)(a >> 8);
        int16_t ch2 = (int16_t)(b >> 16);
        int16_t ch3 = (int16_t)(b >> 8);
        int16_t picked = (PCM_PACKED_MIC_CH == 0) ? ch0
                       : (PCM_PACKED_MIC_CH == 1) ? ch1
                       : (PCM_PACKED_MIC_CH == 2) ? ch2
                                                   : ch3;
        int written = snprintf(
            &line[used],
            sizeof(line) - used,
            (i == 0) ? "A=0x%08" PRIx32 " B=0x%08" PRIx32 " ch=[%d,%d,%d,%d] sel=%d" : " | A=0x%08" PRIx32 " B=0x%08" PRIx32 " ch=[%d,%d,%d,%d] sel=%d",
            (uint32_t)a,
            (uint32_t)b,
            (int)ch0,
            (int)ch1,
            (int)ch2,
            (int)ch3,
            (int)picked);
        if (written <= 0 || (size_t)written >= (sizeof(line) - used)) {
            break;
        }
        used += (size_t)written;
    }
    line[sizeof(line) - 1] = '\0';
    ESP_LOGI(TAG, "I2S raw words: %s", line);
}

static esp_err_t i2s_mic_apply_config(int mclk_gpio, int bclk_gpio, int ws_gpio, int din_gpio) {
    if (s_i2s_rx_chan != NULL) {
        (void)i2s_channel_disable(s_i2s_rx_chan);
        (void)i2s_del_channel(s_i2s_rx_chan);
        s_i2s_rx_chan = NULL;
    }

    i2s_chan_config_t chan_cfg = I2S_CHANNEL_DEFAULT_CONFIG(CONFIG_REALTIME_I2S_PORT, I2S_ROLE_MASTER);
    esp_err_t err = i2s_new_channel(&chan_cfg, NULL, &s_i2s_rx_chan);
    if (err != ESP_OK) {
        return err;
    }

    i2s_data_bit_width_t data_width = I2S_DATA_BIT_WIDTH_32BIT;
    i2s_slot_mode_t slot_mode = I2S_SLOT_MODE_STEREO;
    i2s_std_slot_config_t slot_cfg = I2S_STD_PHILIPS_SLOT_DEFAULT_CONFIG(data_width, slot_mode);
    slot_cfg.slot_mask = I2S_STD_SLOT_BOTH;

    i2s_std_config_t std_cfg = {
        .clk_cfg = I2S_STD_CLK_DEFAULT_CONFIG(PCM_SAMPLE_RATE_HZ),
        .slot_cfg = slot_cfg,
        .gpio_cfg = {
            .mclk = (gpio_num_t)mclk_gpio,
            .bclk = (gpio_num_t)bclk_gpio,
            .ws = (gpio_num_t)ws_gpio,
            .dout = I2S_GPIO_UNUSED,
            .din = (gpio_num_t)din_gpio,
            .invert_flags = {
                .mclk_inv = false,
                .bclk_inv = false,
                .ws_inv = false,
            },
        },
    };

    err = i2s_channel_init_std_mode(s_i2s_rx_chan, &std_cfg);
    if (err != ESP_OK) {
        return err;
    }
    err = i2s_channel_enable(s_i2s_rx_chan);
    if (err != ESP_OK) {
        return err;
    }

    s_i2s_mclk_gpio = mclk_gpio;
    s_i2s_bclk_gpio = bclk_gpio;
    s_i2s_ws_gpio = ws_gpio;
    s_i2s_din_gpio = din_gpio;
    s_i2s_ready = true;
    return ESP_OK;
}

static esp_err_t i2c_codecs_init(void) {
    if (s_i2c_bus != NULL) {
        return ESP_OK;
    }

    const i2c_master_bus_config_t bus_cfg = {
        .i2c_port = CONFIG_REALTIME_I2C_PORT,
        .sda_io_num = (gpio_num_t)CONFIG_REALTIME_I2C_SDA_GPIO,
        .scl_io_num = (gpio_num_t)CONFIG_REALTIME_I2C_SCL_GPIO,
        .clk_source = I2C_CLK_SRC_DEFAULT,
    };

    esp_err_t err = i2c_new_master_bus(&bus_cfg, &s_i2c_bus);
    if (err != ESP_OK) {
        ESP_LOGE(TAG, "Failed to create I2C master bus: %s", esp_err_to_name(err));
        return err;
    }

    uint8_t found_addr = 0;
    for (uint8_t addr = 0x40; addr <= 0x43; ++addr) {
        if (i2c_master_probe(s_i2c_bus, addr, 100) == ESP_OK) {
            found_addr = addr;
            if (addr == CONFIG_REALTIME_ES7210_I2C_ADDR) {
                break;
            }
        }
    }
    if (found_addr == 0) {
        ESP_LOGE(TAG, "No ES7210 device found on I2C addresses 0x40..0x43");
        return ESP_FAIL;
    }

    s_es7210_addr_7bit = found_addr;
    const i2c_device_config_t es7210_cfg = {
        .dev_addr_length = I2C_ADDR_BIT_LEN_7,
        .device_address = s_es7210_addr_7bit,
        .scl_speed_hz = 100000,
    };
    err = i2c_master_bus_add_device(s_i2c_bus, &es7210_cfg, &s_es7210_dev);
    if (err != ESP_OK) {
        ESP_LOGE(TAG, "Failed to add ES7210 I2C device: %s", esp_err_to_name(err));
        return err;
    }

    ESP_LOGI(
        TAG,
        "I2C codecs bus ready: port=%d scl=%d sda=%d es7210_addr=0x%02x",
        CONFIG_REALTIME_I2C_PORT,
        CONFIG_REALTIME_I2C_SCL_GPIO,
        CONFIG_REALTIME_I2C_SDA_GPIO,
        s_es7210_addr_7bit);
    return ESP_OK;
}

static esp_err_t es7210_write_reg(uint8_t reg, uint8_t val) {
    if (s_es7210_dev == NULL) {
        return ESP_ERR_INVALID_STATE;
    }
    uint8_t buf[2] = {reg, val};
    return i2c_master_transmit(s_es7210_dev, buf, sizeof(buf), 100);
}

static esp_err_t es7210_read_reg(uint8_t reg, uint8_t *val) {
    if (s_es7210_dev == NULL || val == NULL) {
        return ESP_ERR_INVALID_ARG;
    }
    return i2c_master_transmit_receive(s_es7210_dev, &reg, 1, val, 1, 100);
}

static esp_err_t es7210_init(void) {
    esp_err_t err = i2c_codecs_init();
    if (err != ESP_OK) {
        return err;
    }

    uint8_t chip_id = 0;
    err = es7210_read_reg(0x00, &chip_id);
    if (err != ESP_OK) {
        ESP_LOGE(TAG, "ES7210 probe failed at addr 0x%02x: %s", s_es7210_addr_7bit, esp_err_to_name(err));
        return err;
    }

    // Derived from Waveshare ES7210 driver flow: reset, HPF, format, bias/gain, clock, power-up.
    static const uint8_t init_seq[][2] = {
        {0x00, 0xFF},
        {0x00, 0x32},
        {0x09, 0x30},
        {0x0A, 0x30},
        {0x23, 0x2A},
        {0x22, 0x0A},
        {0x21, 0x2A},
        {0x20, 0x0A},
        // I2S normal mode, 32-bit width (matches current I2S RX config).
        {0x11, 0x80},
        // Disable 1xFS TDM.
        {0x12, 0x00},
        {0x40, 0xC3},
        {0x41, 0x70},
        {0x42, 0x70},
        // MIC gain +30 dB with preamp enable bit.
        {0x43, 0x1A},
        {0x44, 0x1A},
        {0x45, 0x1A},
        {0x46, 0x1A},
        // Power on MIC channels.
        {0x47, 0x08},
        {0x48, 0x08},
        {0x49, 0x08},
        {0x4A, 0x08},
        // 16 kHz coefficient set for MCLK=4.096 MHz.
        {0x07, 0x20},
        {0x02, 0xC1},
        {0x04, 0x01},
        {0x05, 0x00},
        // Keep DLL power-down setting from vendor flow.
        {0x06, 0x04},
        // Power on MIC bias + ADC + PGA blocks.
        {0x4B, 0x0F},
        {0x4C, 0x0F},
        // Configure for slave-I2S.
        {0x08, 0x00},
        {0x00, 0x71},
        {0x00, 0x41},
    };

    for (size_t i = 0; i < (sizeof(init_seq) / sizeof(init_seq[0])); ++i) {
        err = es7210_write_reg(init_seq[i][0], init_seq[i][1]);
        if (err != ESP_OK) {
            ESP_LOGE(TAG, "ES7210 init write failed reg=0x%02x: %s", init_seq[i][0], esp_err_to_name(err));
            return err;
        }
    }

    uint8_t reg07 = 0, reg08 = 0, reg11 = 0, reg12 = 0, reg43 = 0, reg4b = 0, reg4c = 0;
    (void)es7210_read_reg(0x07, &reg07);
    (void)es7210_read_reg(0x08, &reg08);
    (void)es7210_read_reg(0x11, &reg11);
    (void)es7210_read_reg(0x12, &reg12);
    (void)es7210_read_reg(0x43, &reg43);
    (void)es7210_read_reg(0x4B, &reg4b);
    (void)es7210_read_reg(0x4C, &reg4c);
    ESP_LOGI(
        TAG,
        "ES7210 init proven: reg00=0x%02x reg07=0x%02x reg08=0x%02x reg11=0x%02x reg12=0x%02x reg43=0x%02x reg4b=0x%02x reg4c=0x%02x",
        chip_id,
        reg07,
        reg08,
        reg11,
        reg12,
        reg43,
        reg4b,
        reg4c);
    return ESP_OK;
}

static void i2s_mic_init(void) {
    int mclk_gpio = CONFIG_REALTIME_I2S_MCLK_GPIO;
    int bclk_gpio = CONFIG_REALTIME_I2S_BCLK_GPIO;
    int ws_gpio = CONFIG_REALTIME_I2S_WS_GPIO;
    int din_gpio = CONFIG_REALTIME_I2S_DIN_GPIO;

    if (bclk_gpio == 5 && ws_gpio == 6 && din_gpio == 4) {
        ESP_LOGW(TAG, "Detected legacy I2S pin defaults; remapping to Waveshare pins (mclk=12 bclk=13 ws=14 din=15)");
        mclk_gpio = 12;
        bclk_gpio = 13;
        ws_gpio = 14;
        din_gpio = 15;
    }

    ESP_ERROR_CHECK(i2s_mic_apply_config(mclk_gpio, bclk_gpio, ws_gpio, din_gpio));

    ESP_LOGI(
        TAG,
        "I2S mic ready: port=%d mclk=%d bclk=%d ws=%d din=%d fmt=philips stereo32 slot=both decode=packed4x16(ch%d>>8)",
        CONFIG_REALTIME_I2S_PORT,
        mclk_gpio,
        bclk_gpio,
        ws_gpio,
        din_gpio,
        PCM_PACKED_MIC_CH
    );
}

static bool ptt_is_pressed(void) {
    int level = gpio_get_level(CONFIG_REALTIME_BUTTON_GPIO);
    if (CONFIG_REALTIME_BUTTON_ACTIVE_LOW) {
        return level == 0;
    }
    return level == 1;
}

static void ptt_button_task(void *arg) {
    bool last = false;
    int stable_count = 0;

    while (1) {
        bool now = ptt_is_pressed();
        if (now == last) {
            stable_count++;
        } else {
            stable_count = 0;
            last = now;
        }

        if (stable_count == 3) {
            if (now) {
                queue_control_event(CONTROL_EVT_PTT_PRESSED);
            } else {
                queue_control_event(CONTROL_EVT_PTT_RELEASED);
            }
        }

        vTaskDelay(pdMS_TO_TICKS(10));
    }
}

static void capture_task(void *arg) {
    pcm_frame_t frame = {0};
    size_t mono_have = 0;
    int frame_peak = 0;
    uint32_t frame_counter = 0;

    memset(s_mono_accum, 0, sizeof(s_mono_accum));

    while (1) {
        if (s_capture_enabled) {
            if (s_i2s_ready && s_i2s_rx_chan != NULL) {
                size_t bytes_read = 0;
                esp_err_t err = i2s_channel_read(s_i2s_rx_chan, s_i2s_capture_buf, sizeof(s_i2s_capture_buf), &bytes_read, 60);

                if (err != ESP_OK) {
                    ESP_LOGW(TAG, "I2S read failed: %s", esp_err_to_name(err));
                    vTaskDelay(pdMS_TO_TICKS(5));
                    continue;
                }

                if (bytes_read == 0) {
                    continue;
                }

                size_t words32 = bytes_read / sizeof(int32_t);
                size_t mono_samples = words32 / 2;
                if (mono_samples == 0) {
                    continue;
                }
                if (mono_samples > PCM_FRAME_SAMPLES) {
                    mono_samples = PCM_FRAME_SAMPLES;
                }

                int64_t packed_sumsq[4] = {0, 0, 0, 0};
                int packed_peak[4] = {0, 0, 0, 0};

                for (size_t i = 0; i < mono_samples; ++i) {
                    int32_t a = s_i2s_capture_buf[2 * i];
                    int32_t b = s_i2s_capture_buf[2 * i + 1];
                    int16_t ch[4] = {
                        (int16_t)(a >> 16),
                        (int16_t)(a >> 8),
                        (int16_t)(b >> 16),
                        (int16_t)(b >> 8),
                    };
                    for (int c = 0; c < 4; ++c) {
                        int av = ch[c] < 0 ? -ch[c] : ch[c];
                        if (av > packed_peak[c]) {
                            packed_peak[c] = av;
                        }
                        packed_sumsq[c] += (int64_t)ch[c] * (int64_t)ch[c];
                    }

                    int sample = ch[PCM_PACKED_MIC_CH];
                    sample *= PCM_CAPTURE_GAIN;
                    if (sample > 32767) {
                        sample = 32767;
                    } else if (sample < -32768) {
                        sample = -32768;
                    }

                    if (sample < 0) {
                        if (-sample > frame_peak) {
                            frame_peak = -sample;
                        }
                    } else if (sample > frame_peak) {
                        frame_peak = sample;
                    }

                    s_mono_accum[mono_have++] = (int16_t)sample;
                    if (mono_have >= PCM_FRAME_SAMPLES) {
                        memcpy(frame.data, s_mono_accum, PCM_FRAME_BYTES);
                        frame.len = PCM_FRAME_BYTES;
                        if (xQueueSend(s_pcm_q, &frame, pdMS_TO_TICKS(5)) != pdTRUE) {
                            // Uplink task is behind; drop frame.
                        }

                        frame_counter++;
                        if ((frame_counter % 100U) == 0U) {
                            float cr0 = mono_samples > 0 ? sqrtf((float)packed_sumsq[0] / (float)mono_samples) : 0.0f;
                            float cr1 = mono_samples > 0 ? sqrtf((float)packed_sumsq[1] / (float)mono_samples) : 0.0f;
                            float cr2 = mono_samples > 0 ? sqrtf((float)packed_sumsq[2] / (float)mono_samples) : 0.0f;
                            float cr3 = mono_samples > 0 ? sqrtf((float)packed_sumsq[3] / (float)mono_samples) : 0.0f;
                            ESP_LOGI(TAG, "I2S capture peak=%d decode=packed4x16(ch%d>>8)", frame_peak, PCM_PACKED_MIC_CH);
                            ESP_LOGI(TAG, "I2S packed ch rms/peak: ch0=%.1f/%d ch1=%.1f/%d ch2=%.1f/%d ch3=%.1f/%d", cr0, packed_peak[0], cr1, packed_peak[1], cr2, packed_peak[2], cr3, packed_peak[3]);
                            log_mono_sample_preview(s_mono_accum, 24);
                            log_i2s_raw_word_preview_packed(s_i2s_capture_buf, mono_samples);
                        }
                        mono_have = 0;
                        frame_peak = 0;
                    }
                }
            }
        } else {
            mono_have = 0;
            frame_peak = 0;
            vTaskDelay(pdMS_TO_TICKS(10));
        }
    }
}

static void uplink_task(void *arg) {
    uint8_t aggregate[PCM_APPEND_BYTES];
    size_t have = 0;

    while (1) {
        pcm_frame_t frame;
        if (xQueueReceive(s_pcm_q, &frame, pdMS_TO_TICKS(100)) == pdTRUE) {
            if (!s_capture_enabled || !s_ws_connected) {
                have = 0;
                continue;
            }

            if (frame.len > PCM_FRAME_BYTES) {
                continue;
            }

            if (have + frame.len > sizeof(aggregate)) {
                have = 0;
            }

            memcpy(&aggregate[have], frame.data, frame.len);
            have += frame.len;

            if (have >= sizeof(aggregate)) {
                send_input_audio_append_b64(aggregate, have);
                have = 0;
            }
        }

        if (!s_capture_enabled) {
            if (have > 0 && s_ws_connected) {
                send_input_audio_append_b64(aggregate, have);
            }
            have = 0;
        }
    }
}

static void controller_task(void *arg) {
    while (1) {
        control_event_t ev;
        if (xQueueReceive(s_control_q, &ev, portMAX_DELAY) != pdTRUE) {
            continue;
        }

        switch (ev.type) {
            case CONTROL_EVT_PTT_PRESSED:
                if (!s_ws_connected) {
                    break;
                }
                if (s_ptt_state == PTT_STATE_PLAYING || s_ptt_state == PTT_STATE_WAITING_RESPONSE) {
                    s_ptt_state = PTT_STATE_INTERRUPTING;
                    send_response_cancel();
                    clear_pcm_queue();
                }
                s_ptt_state = PTT_STATE_CAPTURING;
                s_capture_enabled = true;
                ESP_LOGI(TAG, "PTT pressed -> CAPTURING");
                break;

            case CONTROL_EVT_PTT_RELEASED:
                if (s_ptt_state == PTT_STATE_CAPTURING) {
                    s_capture_enabled = false;
                    // Keep a brief zero tail so server VAD can observe a speech end.
                    // 20 ms/frame * 20 frames = ~400 ms, aligned with silence_duration_ms.
                    enqueue_silence_tail(20);
                    s_ptt_state = PTT_STATE_COMMITTING;
                    send_input_audio_commit();
                    s_ptt_state = PTT_STATE_WAITING_RESPONSE;
                    ESP_LOGI(TAG, "PTT released -> COMMITTING (awaiting STT-driven response)");
                }
                break;

            case CONTROL_EVT_SERVER_AUDIO_DELTA:
                if (s_ptt_state == PTT_STATE_WAITING_RESPONSE) {
                    s_ptt_state = PTT_STATE_PLAYING;
                    ESP_LOGI(TAG, "First audio delta -> PLAYING");
                }
                break;

            case CONTROL_EVT_SERVER_RESPONSE_DONE:
                if (s_ptt_state != PTT_STATE_CAPTURING) {
                    s_ptt_state = PTT_STATE_IDLE;
                    ESP_LOGI(
                        TAG,
                        "response.done -> IDLE (uplink_chunks=%llu uplink_bytes=%llu)",
                        (unsigned long long)s_uplink_chunks_sent,
                        (unsigned long long)s_uplink_bytes_sent);
                }
                break;

            default:
                break;
        }
    }
}

static void gpio_init_button(void) {
    gpio_config_t io_conf = {
        .pin_bit_mask = (1ULL << CONFIG_REALTIME_BUTTON_GPIO),
        .mode = GPIO_MODE_INPUT,
        .pull_up_en = CONFIG_REALTIME_BUTTON_ACTIVE_LOW ? GPIO_PULLUP_ENABLE : GPIO_PULLUP_DISABLE,
        .pull_down_en = CONFIG_REALTIME_BUTTON_ACTIVE_LOW ? GPIO_PULLDOWN_DISABLE : GPIO_PULLDOWN_ENABLE,
        .intr_type = GPIO_INTR_DISABLE,
    };
    ESP_ERROR_CHECK(gpio_config(&io_conf));
}

void app_main(void) {
    esp_err_t ret = nvs_flash_init();
    if (ret == ESP_ERR_NVS_NO_FREE_PAGES || ret == ESP_ERR_NVS_NEW_VERSION_FOUND) {
        ESP_ERROR_CHECK(nvs_flash_erase());
        ret = nvs_flash_init();
    }
    ESP_ERROR_CHECK(ret);

    gpio_init_button();
    wifi_init_sta();
    i2s_mic_init();
#if CONFIG_REALTIME_ES7210_INIT
    if (es7210_init() != ESP_OK) {
        ESP_LOGW(TAG, "ES7210 init failed; capture may remain silent");
    }
#endif

    s_control_q = xQueueCreate(32, sizeof(control_event_t));
    s_pcm_q = xQueueCreate(64, sizeof(pcm_frame_t));

    websocket_start();

    xTaskCreate(controller_task, "controller_task", 4096, NULL, 6, NULL);
    xTaskCreate(capture_task, "capture_task", 12288, NULL, 5, NULL);
    xTaskCreate(uplink_task, "uplink_task", 6144, NULL, 5, NULL);
    xTaskCreate(ptt_button_task, "ptt_button_task", 3072, NULL, 4, NULL);

    ESP_LOGI(TAG, "Realtime PTT client started");
}
