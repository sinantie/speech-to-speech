from __future__ import annotations

import difflib
import logging
import re
from queue import Queue
from threading import Event
from typing import Iterator, Union

from openai import OpenAI

from speech_to_speech.api.openai_realtime.runtime_config import RuntimeConfig
from speech_to_speech.baseHandler import BaseHandler
from speech_to_speech.LLM.chat import make_user_message
from speech_to_speech.pipeline.events import PartialTranscriptionEvent, TranscriptionCompletedEvent
from speech_to_speech.pipeline.handler_types import LLMIn, STTOut
from speech_to_speech.pipeline.messages import GenerateResponseRequest, PartialTranscription, Transcription
from speech_to_speech.pipeline.queue_types import TextEventItem

logger = logging.getLogger(__name__)

_GREEK_CHAR_PATTERN = re.compile(r"[\u0370-\u03FF\u1F00-\u1FFF]")
_GREEK_REWRITER_SYSTEM_PROMPT = (
    "You are a strict Greek ASR orthography fixer. "
    "Apply only minimal edits for spelling/inflection errors caused by recognition, especially final sigma and dropped /s/ at word ends. "
    "Do not paraphrase, summarize, reorder, translate, or add content. Keep punctuation and spacing style unless correction requires change. "
    "Return only the corrected transcript text."
)


class TranscriptionNotifier(BaseHandler[STTOut, Union[STTOut, LLMIn]]):
    """Sits between STT and LLM.

    For **realtime mode** (no ``runtime_config``): emits transcription events
    on ``text_output_queue`` for protocol translation but yields nothing -- the
    ``RealtimeService`` builds ``GenerateResponseRequest`` directly.

    For **legacy mode** (``runtime_config`` provided): appends the user
    message to ``runtime_config.chat`` and yields a
    ``GenerateResponseRequest`` so the LLM handler receives a uniform input
    type regardless of pipeline mode.
    """

    def setup(
        self,
        text_output_queue: Queue[TextEventItem] | None = None,
        runtime_config: RuntimeConfig | None = None,
        should_listen: Event | None = None,
        greek_stt_rewriter: bool = False,
        greek_stt_rewriter_model_name: str | None = None,
        greek_stt_rewriter_base_url: str | None = None,
        greek_stt_rewriter_api_key: str | None = None,
        greek_stt_rewriter_timeout_s: float = 3.0,
        greek_stt_rewriter_min_chars: int = 12,
        greek_stt_rewriter_min_similarity: float = 0.72,
        greek_stt_rewriter_stats_every: int = 20,
    ) -> None:
        self.text_output_queue = text_output_queue
        self.runtime_config = runtime_config
        self.should_listen = should_listen
        self.greek_stt_rewriter = bool(greek_stt_rewriter)
        self.greek_stt_rewriter_model_name = greek_stt_rewriter_model_name
        self.greek_stt_rewriter_timeout_s = float(greek_stt_rewriter_timeout_s)
        self.greek_stt_rewriter_min_chars = max(0, int(greek_stt_rewriter_min_chars))
        self.greek_stt_rewriter_min_similarity = min(1.0, max(0.0, float(greek_stt_rewriter_min_similarity)))
        self.greek_stt_rewriter_stats_every = max(1, int(greek_stt_rewriter_stats_every))
        self._greek_stt_rewriter_client: OpenAI | None = None
        self._rewriter_attempts = 0
        self._rewriter_rewritten = 0
        self._rewriter_unchanged = 0
        self._rewriter_skipped_short = 0
        self._rewriter_skipped_non_greek = 0
        self._rewriter_rejected_non_minimal = 0
        self._rewriter_errors = 0

        if self.greek_stt_rewriter and self.greek_stt_rewriter_model_name:
            self._greek_stt_rewriter_client = OpenAI(
                api_key=greek_stt_rewriter_api_key,
                base_url=greek_stt_rewriter_base_url,
            )
            logger.info(
                "Greek STT rewriter enabled with model '%s'",
                self.greek_stt_rewriter_model_name,
            )
        elif self.greek_stt_rewriter:
            logger.warning("Greek STT rewriter enabled but no model name provided; skipping rewriting.")

    def process(self, transcription: STTOut) -> Iterator[Union[STTOut, LLMIn]]:
        if isinstance(transcription, PartialTranscription):
            if self.text_output_queue and transcription.text:
                self.text_output_queue.put(
                    PartialTranscriptionEvent(
                        delta=str(transcription.text),
                        turn_id=transcription.turn_id,
                        turn_revision=transcription.turn_revision,
                    )
                )
                logger.debug("Partial transcription: %s", str(transcription.text)[:80])
            return

        if isinstance(transcription, Transcription):
            text = transcription.text
            language_code = transcription.language_code
            turn_id = transcription.turn_id
            turn_revision = transcription.turn_revision
            speech_stopped_at_s = transcription.speech_stopped_at_s
        else:
            text = transcription
            language_code = None
            turn_id = None
            turn_revision = None
            speech_stopped_at_s = None

        transcript = str(text)
        transcript = self._maybe_rewrite_greek_transcript(transcript, language_code)

        # Always close the client-visible transcription item. Empty final STT
        # results should not trigger the LLM, but clients may already have
        # received partial deltas and still need a completed event.
        if self.text_output_queue is not None:
            self.text_output_queue.put(
                TranscriptionCompletedEvent(
                    transcript=transcript,
                    language_code=language_code,
                    turn_id=turn_id,
                    turn_revision=turn_revision,
                    speech_stopped_at_s=speech_stopped_at_s,
                )
            )

        if not transcript:
            logger.debug("Transcription completed with empty transcript")
            if self.should_listen is not None:
                self.should_listen.set()
                logger.debug("Empty transcription completed; listening re-enabled")
            return

        if language_code:
            logger.info("Transcription completed (language=%s): %s", language_code, transcript)
        else:
            logger.info("Transcription completed: %s", transcript)

        if self.runtime_config is not None:
            self.runtime_config.chat.add_item(make_user_message(transcript))
            yield GenerateResponseRequest(
                runtime_config=self.runtime_config,
                language_code=language_code,
                turn_id=turn_id,
                turn_revision=turn_revision,
                speech_stopped_at_s=speech_stopped_at_s,
            )

    def _maybe_rewrite_greek_transcript(self, transcript: str, language_code: str | None) -> str:
        if not transcript:
            return transcript
        if not self.greek_stt_rewriter or self._greek_stt_rewriter_client is None:
            return transcript
        model_name = self.greek_stt_rewriter_model_name
        if not model_name:
            return transcript
        if not self._is_greek_like(transcript, language_code):
            self._rewriter_skipped_non_greek += 1
            return transcript
        if len(transcript.strip()) < self.greek_stt_rewriter_min_chars:
            self._rewriter_skipped_short += 1
            return transcript

        self._rewriter_attempts += 1

        try:
            response = self._greek_stt_rewriter_client.chat.completions.create(
                model=model_name,
                messages=[
                    {"role": "system", "content": _GREEK_REWRITER_SYSTEM_PROMPT},
                    {"role": "user", "content": transcript},
                ],
                temperature=0,
                max_tokens=max(64, min(256, len(transcript) * 2)),
                timeout=self.greek_stt_rewriter_timeout_s,
            )

            rewritten = (response.choices[0].message.content or "").strip()
            if rewritten:
                if not self._is_minimal_rewrite(transcript, rewritten):
                    self._rewriter_rejected_non_minimal += 1
                    logger.debug(
                        "Greek STT rewriter rejected non-minimal rewrite (similarity=%.3f)",
                        self._similarity_ratio(transcript, rewritten),
                    )
                    self._maybe_log_rewriter_stats()
                    return transcript
                if rewritten != transcript:
                    self._rewriter_rewritten += 1
                    logger.info("Greek STT rewriter updated transcript")
                    logger.debug("Greek STT rewriter before=%r after=%r", transcript, rewritten)
                else:
                    self._rewriter_unchanged += 1
                self._maybe_log_rewriter_stats()
                return rewritten
        except Exception as exc:
            self._rewriter_errors += 1
            logger.warning("Greek STT rewriter failed; using raw transcript: %s", exc)
            self._maybe_log_rewriter_stats()

        return transcript

    def _is_minimal_rewrite(self, original: str, rewritten: str) -> bool:
        return self._similarity_ratio(original, rewritten) >= self.greek_stt_rewriter_min_similarity

    @staticmethod
    def _similarity_ratio(a: str, b: str) -> float:
        return difflib.SequenceMatcher(a=a, b=b).ratio()

    def _maybe_log_rewriter_stats(self) -> None:
        if self._rewriter_attempts == 0:
            return
        if self._rewriter_attempts % self.greek_stt_rewriter_stats_every != 0:
            return
        logger.debug(
            "Greek STT rewriter stats attempts=%d rewritten=%d unchanged=%d skipped_short=%d skipped_non_greek=%d "
            "rejected_non_minimal=%d errors=%d",
            self._rewriter_attempts,
            self._rewriter_rewritten,
            self._rewriter_unchanged,
            self._rewriter_skipped_short,
            self._rewriter_skipped_non_greek,
            self._rewriter_rejected_non_minimal,
            self._rewriter_errors,
        )

    @staticmethod
    def _is_greek_like(transcript: str, language_code: str | None) -> bool:
        if language_code:
            base_lang = language_code.split("-", 1)[0].lower()
            if base_lang == "el":
                return True
        return bool(_GREEK_CHAR_PATTERN.search(transcript))
