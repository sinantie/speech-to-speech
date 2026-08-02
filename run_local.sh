
#!/usr/bin/env bash
set -euo pipefail

uv run python src/speech_to_speech/s2s_pipeline.py \
--language auto \
--stt parakeet-tdt \
--min_speech_ms 160 \
--min_speech_continuation_ms 100 \
--min_silence_ms 120 \
--responses-api-base-url https://api.together.xyz/v1 \
--responses-api-api-key "$TOGETHER_API_KEY" \
--model-name zai-org/GLM-5.2 \
--tts qwen3 \
--qwen3_tts_language en \
--greek_stt_rewriter \
--greek_stt_rewriter_model_name arize-ai/qwen-2-1.5b-instruct \
--greek_stt_rewriter_timeout_s 2.5 \
--greek_stt_rewriter_min_chars 12 \
--greek_stt_rewriter_min_similarity 0.72 \
--greek_stt_rewriter_stats_every 20
# --init_chat_prompt "You are a voice assistant.
# Provide concise responses of less than 20 words.
# You may receive requests in Greek or English.
# Always understand and process both languages.
# Always respond in English.
# Never respond using Greek characters.
# Even when the user speaks Greek, your response must be in English.
# IMPORTANT:
# Before answering, internally translate the user's request to English.
# Generate your response in English.
# The final response must contain ASCII or Latin characters only.
# "


# --llm_backend mlx-lm \
# --model-name "mlx-community/Meta-Llama-3.1-8B-Instruct-4bit" \
# --model-name zai-org/GLM-5.2 \