from dataclasses import dataclass, field
from typing import Literal, Optional


@dataclass
class ModuleArguments:
    device: Optional[str] = field(
        default=None,
        metadata={"help": "If specified, overrides the device for all handlers."},
    )
    mode: Optional[Literal["local", "socket", "websocket", "realtime"]] = field(
        default="realtime",
        metadata={
            "help": "The mode to run the pipeline in. Either 'local', 'socket', 'websocket', or 'realtime'. Default is 'realtime'."
        },
    )
    local_mac_optimal_settings: bool = field(
        default=False,
        metadata={
            "help": "If specified, sets the optimal settings for Mac OS. Sets Parakeet TDT for STT, MLX LM for language model, and Qwen3-TTS for TTS, with MPS device and local mode."
        },
    )
    stt: Optional[
        Literal["whisper", "whisper-mlx", "mlx-audio-whisper", "faster-whisper", "parakeet-tdt", "paraformer"]
    ] = field(
        default="parakeet-tdt",
        metadata={
            "help": "The STT to use. Either 'whisper', 'whisper-mlx', 'mlx-audio-whisper', 'faster-whisper', 'parakeet-tdt', or 'paraformer'. Default is 'parakeet-tdt'."
        },
    )
    llm_backend: Optional[Literal["transformers", "mlx-lm", "responses-api", "chat-completions"]] = field(
        default="responses-api",
        metadata={
            "help": "The LLM backend to use. Either 'transformers', 'mlx-lm', 'responses-api', or "
            "'chat-completions' (OpenAI-compatible /v1/chat/completions). Default is 'responses-api'."
        },
    )
    tts: Optional[Literal["chatTTS", "facebookMMS", "pocket", "kokoro", "qwen3"]] = field(
        default="qwen3",
        metadata={
            "help": "The TTS to use. Either 'chatTTS', 'facebookMMS', 'pocket', 'kokoro', or 'qwen3'. Default is 'qwen3'."
        },
    )
    log_level: str = field(
        default="info",
        metadata={"help": "Provide logging level. Example --log_level debug, default=info."},
    )
    enable_live_transcription: bool = field(
        default=True,
        metadata={
            "help": "Enable live transcription display while user is speaking (works with parakeet-tdt). Default is true."
        },
    )
    live_transcription_update_interval: float = field(
        default=0.5,
        metadata={"help": "Update interval for live transcription in seconds (default: 0.5s = 500ms)"},
    )
    live_transcription_min_silence_ms: int = field(
        default=500,
        metadata={
            "help": "Minimum silence duration (ms) before ending speech when live transcription is enabled (default: 500ms)"
        },
    )
    num_pipelines: int = field(
        default=1,
        metadata={
            "help": "Number of isolated realtime pipelines in the pool. One uvicorn server listens on "
            "--ws_port and routes each incoming websocket to the next free pipeline (each has its own "
            "VAD/STT/LM/TTS handlers and conversation state). Max concurrent websocket sessions equals "
            "num_pipelines; further connections are rejected. Only valid for --mode realtime. Default is 1."
        },
    )
    greek_stt_rewriter: bool = field(
        default=False,
        metadata={
            "help": "Enable optional Greek STT post-correction using a small OpenAI-compatible chat model. "
            "Runs after STT and before LLM response generation. Default is false."
        },
    )
    greek_stt_rewriter_model_name: Optional[str] = field(
        default=None,
        metadata={
            "help": "Model name for Greek STT post-correction (OpenAI-compatible chat completions). "
            "Required when --greek_stt_rewriter is enabled."
        },
    )
    greek_stt_rewriter_base_url: Optional[str] = field(
        default=None,
        metadata={
            "help": "Optional base URL for the Greek STT rewriter model endpoint. "
            "If unset, falls back to responses-api base URL."
        },
    )
    greek_stt_rewriter_api_key: Optional[str] = field(
        default=None,
        metadata={
            "help": "Optional API key for the Greek STT rewriter model endpoint. "
            "If unset, falls back to responses-api API key."
        },
    )
    greek_stt_rewriter_timeout_s: float = field(
        default=3.0,
        metadata={
            "help": "Per-request timeout in seconds for the Greek STT rewriter call. Default is 3.0."
        },
    )
    greek_stt_rewriter_min_chars: int = field(
        default=12,
        metadata={
            "help": "Skip Greek STT rewriting for very short transcripts (cost/latency guard). Default is 12."
        },
    )
    greek_stt_rewriter_min_similarity: float = field(
        default=0.72,
        metadata={
            "help": "Minimum similarity ratio (0..1) between original and rewritten transcript to accept the rewrite. "
            "Lower values allow more aggressive rewrites. Default is 0.72."
        },
    )
    greek_stt_rewriter_stats_every: int = field(
        default=20,
        metadata={
            "help": "Emit Greek rewriter aggregate stats every N rewrite attempts in debug logs. Default is 20."
        },
    )
