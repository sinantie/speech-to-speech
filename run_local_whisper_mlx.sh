uv run python src/speech_to_speech/s2s_pipeline.py \
--audio_enhancement \
--language el \
--stt whisper-mlx \
--stt_model_name large-v3 \
--responses-api-base-url https://api.together.xyz/v1 \
--responses-api-api-key "$TOGETHER_API_KEY" \
--model-name zai-org/GLM-5.2 \
--tts qwen3 \
--qwen3_tts_language en
