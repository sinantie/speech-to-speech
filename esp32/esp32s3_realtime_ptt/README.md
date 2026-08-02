# ESP32-S3 Realtime PTT Client (M1 + M2)

This is an ESP-IDF scaffold for the Waveshare ESP32-S3-AUDIO-Board.

Implemented milestones:
- M1: Wi-Fi + secure WebSocket connect + `session.update`
- M2: PTT flow with `input_audio_buffer.append`, `input_audio_buffer.commit`, `response.create`

Current audio input is a placeholder (silent PCM frames) so protocol flow can be validated first.
I2S mic + speaker wiring (ES7210/ES8311) is the next step (M3).

## Build Requirements

- ESP-IDF v5.x
- Target: `esp32s3`

## Configure

```bash
idf.py set-target esp32s3
idf.py menuconfig
```

Set values in:
- `Realtime PTT Client -> Wi-Fi SSID`
- `Realtime PTT Client -> Wi-Fi Password`
- `Realtime PTT Client -> Realtime WebSocket URL`
- `Realtime PTT Client -> Realtime API Bearer token` (optional)
- `Realtime PTT Client -> Device name`
- `Realtime PTT Client -> PTT button GPIO`

## Flash + Monitor

```bash
idf.py build flash monitor
```

## Runtime Behavior

- On connect, waits for `session.created`, then sends `session.update`.
- PTT press starts capture state.
- While pressed, sends `input_audio_buffer.append` every 40ms (base64 PCM16 frames).
- On release, sends `input_audio_buffer.commit` then `response.create`.
- Logs server events including `response.done`.

## Next (M3)

- Replace synthetic silent frames with I2S RX from ES7210.
- Add downlink `response.output_audio.delta` playback to ES8311 via I2S TX.
- Add jitter buffer and barge-in playback interruption handling.
