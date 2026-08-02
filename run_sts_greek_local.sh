
uv run python src/speech_to_speech/s2s_pipeline.py \
--language el \
--stt whisper-mlx \
--stt_model_name large-v3 \
--llm_backend mlx-lm \
--model-name "mlx-community/Meta-Llama-3.1-8B-Instruct-4bit" \
--tts facebookMMS \
--tts_language el \
--facebook_mms_model_name "facebook/mms-tts-ell" \
--facebook_mms_device cpu \
--enable_lang_prompt
