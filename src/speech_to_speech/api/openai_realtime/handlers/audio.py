from __future__ import annotations

import base64
import logging
import os
from datetime import datetime
from pathlib import Path
from typing import TYPE_CHECKING
import wave

import numpy as np

from openai.types.realtime import (
    InputAudioBufferAppendEvent,
    InputAudioBufferSpeechStartedEvent,
    InputAudioBufferSpeechStoppedEvent,
    RealtimeErrorEvent,
    ResponseAudioDeltaEvent,
    ResponseCreatedEvent,
)

from speech_to_speech.api.openai_realtime.handlers.base import RealtimeBaseHandler
from speech_to_speech.api.openai_realtime.utils import resample
from speech_to_speech.pipeline.events import SpeechStartedEvent, SpeechStoppedEvent

if TYPE_CHECKING:
    from speech_to_speech.api.openai_realtime.service import (
        DebugInputAudioChannelsAppendEvent,
        ServerEvent,
    )

logger = logging.getLogger(__name__)

PIPELINE_SAMPLE_RATE = 16000
CHUNK_SAMPLES = 512
BYTES_PER_SAMPLE = 2
CHUNK_SIZE_BYTES = CHUNK_SAMPLES * BYTES_PER_SAMPLE


class AudioHandler(RealtimeBaseHandler):
    """Owns inbound audio decoding/chunking and outbound audio encoding."""

    def _start_input_item(self, conn_id: str, *, preserve_active_response: bool = False) -> str:
        response = self._service.response
        st = self._state(conn_id)
        if not preserve_active_response:
            item_id = response._start_item(conn_id)
        else:
            response_item_id = st.current_item_id
            response_content_index = st.content_index
            item_id = response._start_item(conn_id)
            st.current_item_id = response_item_id
            st.content_index = response_content_index
        st.input_content_index = 0
        return item_id

    def handle_audio_append(self, conn_id: str, event: InputAudioBufferAppendEvent) -> list[bytes]:
        """Decode base64 audio, resample to pipeline rate, and split into 512-sample PCM16 chunks for the VAD."""
        try:
            pcm_bytes = base64.b64decode(event.audio)
        except Exception as e:
            logger.error(f"Base64 decode error: {e}")
            return []

        st = self._state(conn_id)

        audio_cfg = st.runtime_config.session.audio
        if audio_cfg is not None and audio_cfg.input is not None:
            client_in_rate = getattr(audio_cfg.input.format, "rate", None) or PIPELINE_SAMPLE_RATE
        else:
            client_in_rate = PIPELINE_SAMPLE_RATE
        return self.append_pcm(conn_id, pcm_bytes, client_in_rate)

    def append_pcm(self, conn_id: str, pcm_bytes: bytes, src_rate: int) -> list[bytes]:
        """Resample raw PCM16 to the pipeline rate and split into 512-sample chunks for the VAD.

        Shared by both transports: the WebSocket route feeds it decoded
        ``input_audio_buffer.append`` payloads, the WebRTC transport feeds it
        PCM decoded from inbound media-track frames. Keeps the sub-chunk
        remainder and the commit bookkeeping (``audio_buffer_has_data``) in
        one place regardless of how audio arrives.
        """
        st = self._state(conn_id)
        pcm_bytes = resample(pcm_bytes, src_rate, PIPELINE_SAMPLE_RATE)

        pcm_bytes = st.audio_remainder + pcm_bytes

        chunks = []
        for i in range(0, len(pcm_bytes), CHUNK_SIZE_BYTES):
            chunk = pcm_bytes[i : i + CHUNK_SIZE_BYTES]
            if len(chunk) == CHUNK_SIZE_BYTES:
                chunks.append(chunk)
                st.audio_debug_pcm.extend(chunk)
                samples = np.frombuffer(chunk, dtype=np.int16).astype(np.int32)
                if samples.size:
                    abs_peak = int(np.max(np.abs(samples)))
                    if abs_peak > st.audio_metric_peak_abs:
                        st.audio_metric_peak_abs = abs_peak
                    st.audio_metric_sample_count += int(samples.size)
                    st.audio_metric_sum += int(np.sum(samples, dtype=np.int64))
                    st.audio_metric_sumsq += float(np.sum(samples.astype(np.float64) ** 2))
            else:
                st.audio_remainder = chunk
                break
        else:
            st.audio_remainder = b""

        if chunks:
            st.audio_buffer_has_data = True
            st.audio_buffer_chunk_count += len(chunks)
            st.audio_buffer_total_bytes += len(chunks) * CHUNK_SIZE_BYTES
        return chunks

    def handle_debug_audio_channels_append(self, conn_id: str, event: "DebugInputAudioChannelsAppendEvent") -> None:
        """Decode debug interleaved PCM16 channels and store per-channel buffers."""
        try:
            raw = base64.b64decode(event.audio)
        except Exception as e:
            logger.error(f"Debug channel base64 decode error: {e}")
            return

        st = self._state(conn_id)
        channels = event.channels
        if channels <= 0:
            logger.warning("Ignoring debug channel payload with invalid channel count: %s", channels)
            return
        bytes_per_frame = channels * BYTES_PER_SAMPLE
        if len(raw) % bytes_per_frame != 0:
            logger.warning(
                "Ignoring debug channel payload with invalid length=%d for channels=%d",
                len(raw),
                channels,
            )
            return

        st.audio_debug_ch_rate = event.sample_rate or PIPELINE_SAMPLE_RATE
        samples = np.frombuffer(raw, dtype=np.int16)
        if samples.size == 0:
            return
        frames = samples.reshape((-1, channels))
        keep = min(4, channels)
        for ch in range(keep):
            st.audio_debug_ch_pcm[ch].extend(frames[:, ch].astype(np.int16).tobytes())

    def handle_audio_commit(self, conn_id: str) -> RealtimeErrorEvent | None:
        """Commit the audio buffer. Returns an error if no audio was appended."""
        st = self._state(conn_id)
        if not st.audio_buffer_has_data:
            return self.make_error(
                message="Input audio buffer is empty, nothing to commit.",
                _type="input_audio_buffer_commit_empty",
            )
        dump_path = self._maybe_dump_commit_wav(conn_id)
        channel_dump_paths = self._maybe_dump_commit_channel_wavs(conn_id)
        logger.info(
            "Audio buffer committed: chunks=%d bytes=%d remainder=%d peak=%d rms=%.1f dc=%.1f",
            st.audio_buffer_chunk_count,
            st.audio_buffer_total_bytes,
            len(st.audio_remainder),
            st.audio_metric_peak_abs,
            (st.audio_metric_sumsq / st.audio_metric_sample_count) ** 0.5 if st.audio_metric_sample_count else 0.0,
            (st.audio_metric_sum / st.audio_metric_sample_count) if st.audio_metric_sample_count else 0.0,
        )
        if dump_path is not None:
            logger.info("Audio buffer WAV dump: %s", dump_path)
        for ch_path in channel_dump_paths:
            logger.info("Audio buffer channel WAV dump: %s", ch_path)
        st.audio_buffer_has_data = False
        st.audio_buffer_chunk_count = 0
        st.audio_buffer_total_bytes = 0
        st.audio_metric_peak_abs = 0
        st.audio_metric_sample_count = 0
        st.audio_metric_sum = 0
        st.audio_metric_sumsq = 0.0
        st.audio_debug_pcm.clear()
        for ch_buf in st.audio_debug_ch_pcm:
            ch_buf.clear()
        logger.debug("Audio buffer committed")
        return None

    def _maybe_dump_commit_wav(self, conn_id: str) -> str | None:
        st = self._state(conn_id)
        if not st.audio_debug_pcm:
            return None
        if os.getenv("S2S_DUMP_COMMIT_WAV", "1").strip().lower() in {"0", "false", "no", "off"}:
            return None

        out_dir = os.getenv("S2S_DUMP_COMMIT_WAV_DIR", "tmp/realtime_debug_wav").strip() or "tmp/realtime_debug_wav"
        path_dir = Path(out_dir)
        path_dir.mkdir(parents=True, exist_ok=True)

        st.audio_debug_dump_index += 1
        ts = datetime.now().strftime("%Y%m%d_%H%M%S_%f")
        filename = f"{conn_id}_commit_{st.audio_debug_dump_index:04d}_{ts}.wav"
        wav_path = path_dir / filename

        with wave.open(str(wav_path), "wb") as wf:
            wf.setnchannels(1)
            wf.setsampwidth(BYTES_PER_SAMPLE)
            wf.setframerate(PIPELINE_SAMPLE_RATE)
            wf.writeframes(bytes(st.audio_debug_pcm))

        return str(wav_path)

    def _maybe_dump_commit_channel_wavs(self, conn_id: str) -> list[str]:
        st = self._state(conn_id)
        if not any(st.audio_debug_ch_pcm):
            return []
        if os.getenv("S2S_DUMP_COMMIT_CHANNEL_WAV", "1").strip().lower() in {"0", "false", "no", "off"}:
            return []

        out_dir = os.getenv("S2S_DUMP_COMMIT_WAV_DIR", "tmp/realtime_debug_wav").strip() or "tmp/realtime_debug_wav"
        path_dir = Path(out_dir)
        path_dir.mkdir(parents=True, exist_ok=True)

        st.audio_debug_dump_index += 1
        ts = datetime.now().strftime("%Y%m%d_%H%M%S_%f")
        paths: list[str] = []
        for ch, ch_pcm in enumerate(st.audio_debug_ch_pcm):
            if not ch_pcm:
                continue
            filename = f"{conn_id}_commit_{st.audio_debug_dump_index:04d}_{ts}_ch{ch}.wav"
            wav_path = path_dir / filename
            with wave.open(str(wav_path), "wb") as wf:
                wf.setnchannels(1)
                wf.setsampwidth(BYTES_PER_SAMPLE)
                wf.setframerate(st.audio_debug_ch_rate or PIPELINE_SAMPLE_RATE)
                wf.writeframes(bytes(ch_pcm))
            paths.append(str(wav_path))
        return paths

    # ── Pipeline event handlers ────────────────────

    def on_speech_started(self, conn_id: str, event: SpeechStartedEvent) -> list[ServerEvent]:
        """Handle VAD speech_started: cancel active response if interrupts enabled, start new input item."""
        response = self._service.response
        events: list[ServerEvent] = []
        st = self._state(conn_id)
        if st.in_response and event.interrupt_response and st.runtime_config.interrupt_response_enabled:
            events.extend(response.finish_response(conn_id, status="cancelled", reason="turn_detected"))
        is_reopen = bool(event.reopened and event.turn_id is not None and event.turn_id == st.speculative_turn_id)
        preserve_active_response = st.in_response
        if is_reopen:
            input_item_id = st.speculative_input_item_id
            if input_item_id is None:
                input_item_id = self._start_input_item(
                    conn_id,
                    preserve_active_response=preserve_active_response,
                )
                st.speculative_input_item_id = input_item_id
            elif not preserve_active_response:
                st.current_item_id = input_item_id
                st.content_index = 0
            st.input_audio_duration_s = 0.0
            st.input_content_index = 0
        else:
            input_item_id = self._start_input_item(
                conn_id,
                preserve_active_response=preserve_active_response,
            )
            st.speculative_input_item_id = input_item_id
            st.response_usage.turns += 1
        st.speculative_turn_id = event.turn_id
        st.speculative_turn_revision = event.turn_revision
        st.last_item_id = input_item_id
        events.append(
            InputAudioBufferSpeechStartedEvent(
                type="input_audio_buffer.speech_started",
                event_id=self._next_event_id(),
                audio_start_ms=event.audio_start_ms,
                item_id=input_item_id,
            )
        )
        return events

    def on_speech_stopped(self, conn_id: str, event: SpeechStoppedEvent) -> list[ServerEvent]:
        """Handle VAD speech_stopped: record duration and emit stopped event."""
        if event.duration_s:
            self._state(conn_id).input_audio_duration_s = event.duration_s
        return [
            InputAudioBufferSpeechStoppedEvent(
                type="input_audio_buffer.speech_stopped",
                event_id=self._next_event_id(),
                audio_end_ms=event.audio_end_ms,
                item_id=self._input_item_id(conn_id),
            )
        ]

    # ── Outbound audio encoding ──────────────────

    def begin_audio_response(self, conn_id: str) -> tuple[str, str, list[ServerEvent]]:
        """Ensure a response exists for outbound audio, emitting ResponseCreated once.

        When ``handle_response_create`` already allocated the response,
        ``current_response_id`` is set and no duplicate event is emitted.
        For the implicit-response path (VAD -> STT -> LLM -> TTS, no
        ``response.create``), ``current_response_id`` is still ``None``
        and the event is emitted here on the first audio chunk.

        Returns ``(response_id, item_id, events)``. Shared by both
        transports: the WebSocket path appends the base64 audio delta to the
        returned events, the WebRTC path sends only the bookkeeping events
        over the data channel while audio travels on the media track.
        """
        response = self._service.response
        st = self._state(conn_id)

        events: list[ServerEvent] = []
        need_created = st.current_response_id is None
        resp_id, item_id = response._ensure_response(conn_id)
        if need_created:
            events.append(
                ResponseCreatedEvent(
                    type="response.created",
                    event_id=self._next_event_id(),
                    response=response._build_response(conn_id, "in_progress"),
                )
            )
        return resp_id, item_id, events

    def encode_audio_chunk(self, conn_id: str, audio: bytes) -> list[ServerEvent]:
        """Encode a raw PCM audio chunk as a base64 delta event for the WebSocket transport."""
        response = self._service.response
        st = self._state(conn_id)

        resp_id, item_id, events = self.begin_audio_response(conn_id)
        rp = st.current_response_params
        client_out_rate = None
        if rp and rp.audio and rp.audio.output and rp.audio.output.format:
            client_out_rate = getattr(rp.audio.output.format, "rate", None)
        if client_out_rate is None:
            audio_cfg = st.runtime_config.session.audio
            if audio_cfg is not None and audio_cfg.output is not None:
                client_out_rate = getattr(audio_cfg.output.format, "rate", None) or PIPELINE_SAMPLE_RATE
            else:
                client_out_rate = PIPELINE_SAMPLE_RATE
        audio = resample(audio, PIPELINE_SAMPLE_RATE, client_out_rate)
        b64 = base64.b64encode(audio).decode("ascii")
        events.append(
            ResponseAudioDeltaEvent(
                type="response.output_audio.delta",
                event_id=self._next_event_id(),
                content_index=response._next_content_index(conn_id),
                delta=b64,
                item_id=item_id,
                output_index=0,
                response_id=resp_id,
            )
        )
        return events
