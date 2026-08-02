# ESP32-S3 Audio Board Integration Plan (PTT + Realtime WebSocket)

Target board: Waveshare ESP32-S3-AUDIO-Board (ESP32-S3R8, ES7210 mic ADC, ES8311 audio DAC/codec, onboard amp + speaker header).

Goal: Build a robust push-to-talk voice client that talks to this server's OpenAI Realtime-compatible WebSocket endpoint.

## Decisions Locked

- Transport: Realtime API over WebSocket
- Interaction mode: Push-to-talk first
- Audio path: PCM16 mono at 16 kHz
- Immediate backend: existing speech-to-speech Realtime server
- Near-future target: Home Assistant-friendly satellite behavior

## Why PTT First

- Lower complexity than full duplex (no early echo-barge-in tuning required)
- Better perceived reliability on ESP32-S3 memory/CPU budgets
- Easy migration path to wake-word and then optional duplex

## Firmware Architecture

Use 5 FreeRTOS tasks + explicit state machine.

1. net_ws_task
- Owns Wi-Fi + TLS WebSocket connection
- Sends client JSON events
- Receives server JSON events
- Reconnects with exponential backoff

2. capture_task
- Reads I2S mic frames from ES7210 path
- When state is CAPTURING, writes PCM frames into uplink ringbuffer

3. uplink_task
- Pulls PCM from uplink ringbuffer
- Base64-encodes chunk payloads
- Sends input_audio_buffer.append events
- On PTT release, sends input_audio_buffer.commit then response.create

4. downlink_task
- Parses response.output_audio.delta events
- Decodes base64 PCM16
- Pushes to playback jitter buffer

5. playback_task
- Reads jitter buffer
- Writes to I2S TX for ES8311/speaker
- Handles underflow with short silence fill

## State Machine

States:
- IDLE
- CAPTURING
- COMMITTING
- WAITING_RESPONSE
- PLAYING
- INTERRUPTING

Transitions:
- Button press: IDLE -> CAPTURING
- Button release: CAPTURING -> COMMITTING -> WAITING_RESPONSE
- First audio delta: WAITING_RESPONSE -> PLAYING
- response.done: PLAYING -> IDLE
- Button press during PLAYING: PLAYING -> INTERRUPTING (send response.cancel, clear playback buffer) -> CAPTURING

## Realtime Event Flow (Client Side)

On connect:
1. Wait session.created
2. Send session.update with audio and turn options

During PTT capture:
1. input_audio_buffer.append (repeated)
2. input_audio_buffer.commit (once on release)
3. response.create (once after commit)

During playback:
- consume response.output_audio.delta
- stop on response.output_audio.done or response.done

Interruption:
- send response.cancel
- flush local playback jitter buffer
- begin new capture if button remains pressed

## Recommended Packet Sizes and Buffers

Capture frame:
- 20 ms at 16 kHz mono PCM16
- samples per frame: 320
- bytes per frame: 640

Uplink append cadence:
- send every 40 ms (2 frames, 1280 bytes) to reduce JSON overhead

Buffers:
- uplink ringbuffer: 80 KB (about 2.5 s raw PCM)
- playback jitter buffer: 32 KB start, up to 96 KB max
- start playback threshold: 6 KB to 12 KB depending on network jitter

## session.update Baseline

Use these runtime settings at session start:
- input_audio_format: pcm16
- output_audio_format: pcm16
- voice: default server voice or your selected voice
- turn_detection.interrupt_response: true

If doing strict PTT only, you can disable server-side auto turn end behavior by controlling commit explicitly and keeping VAD interruption on.

## Home Assistant Readiness

Design abstraction now so migration is easy:

- audio_io module:
  - i2s_mic_read()
  - i2s_spk_write()

- transport module:
  - ws_send_event()
  - ws_receive_event()

- protocol module:
  - build_append_event()
  - build_commit_event()
  - build_response_create_event()
  - parse_server_event_type()

- controller module:
  - ptt state machine
  - button ISR -> event queue

This lets you later swap transport or endpoint shape while keeping audio/control stable.

## Reliability Checklist

- Wi-Fi reconnect with capped backoff and jitter
- WebSocket ping/pong watchdog
- Sequence counter in local logs for append chunks
- Drop policy when uplink ringbuffer overflows (oldest drop + counter)
- Playback underrun counter and audible click suppression
- Event parser hardening for unknown event types

## Security Notes

- Use wss with TLS server cert validation
- Store API token in NVS (encrypted if possible)
- Never print full tokens in logs

## Implementation Milestones

M1: Bring-up
- Wi-Fi + TLS WebSocket connect
- Receive session.created
- Send session.update

M2: Uplink PTT
- Button press/release events
- append + commit + response.create
- Verify transcription completed events are observed

M3: Downlink audio
- Decode response.output_audio.delta
- Play PCM to ES8311 path
- Clean completion on response.done

M4: Interruption
- response.cancel on press during playback
- immediate buffer flush and recapture

M5: Hardening
- reconnect logic
- counters/metrics
- long-run stability tests

## First Debug Metrics To Print

- ws_connected (bool)
- ptt_state
- uplink_chunks_sent
- uplink_bytes_sent
- downlink_audio_chunks
- downlink_bytes
- avg_rtt_ms (ping/pong)
- playback_underruns
- cancel_count

## Next Step

Implement M1 + M2 first and test with this repo server in realtime mode.
