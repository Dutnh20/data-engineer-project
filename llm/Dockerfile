# Một image cho mọi Job LLM: huấn luyện LoRA, benchmark (`vllm bench serve` có sẵn), đánh giá A/B.
# Dựa trên chính image vLLM đang phục vụ, nên torch/transformers trùng phiên bản với server và node GPU đã cache layer.
# Build từ thư mục gốc repo: docker build -f llm/Dockerfile -t <registry>/edai-llm:<tag> .
FROM vllm/vllm-openai:v0.34.0

# Image vLLM cài gói bằng uv vào Python hệ thống (có UV_OVERRIDE ghim phiên bản lõi).
RUN uv pip install --system --no-cache "peft>=0.17,<1" "psycopg[binary]>=3.2,<4" "boto3>=1.35,<2"

WORKDIR /app
COPY llm/ /app/llm/
ENV PYTHONPATH=/app
ENTRYPOINT []
CMD ["python3", "-m", "llm.sql_dataset", "--help"]
