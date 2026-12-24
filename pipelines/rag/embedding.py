"""Model embedding dùng chung cho pipeline RAG (T18, index) và rag-mcp (T37, truy vấn): cùng model, commit, cách chuẩn hóa."""

import os

import numpy as np

MODEL = "intfloat/multilingual-e5-small"
REVISION = os.environ.get("EMBEDDING_REVISION")  # commit Hugging Face chốt trong Dockerfile, model nằm sẵn trong image
MODEL_ID = f"{MODEL}@{REVISION}"
PASSAGE, QUERY = "passage: ", "query: "  # e5 cần tiền tố: "passage: " lúc index, "query: " lúc hỏi


def load():
    """Model embedding đã khóa revision, chạy trên CPU."""
    from sentence_transformers import SentenceTransformer

    return SentenceTransformer(MODEL, revision=REVISION, device="cpu")


def encode(encoder, prefix, texts):
    """Vector float32 đã chuẩn hóa L2, nên cosine = tích vô hướng."""
    return encoder.encode([prefix + t for t in texts], batch_size=32, normalize_embeddings=True,
                          convert_to_numpy=True).astype(np.float32)
