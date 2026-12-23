"""Làm sạch Markdown và chia chunk theo cửa sổ token của chính tokenizer model embedding (docs/plan/05 §2).

Thuần Python: tokenizer truyền từ ngoài vào (cần `offset_mapping` như tokenizer "fast" của Hugging Face),
nên test chạy được không cần model.
"""

import hashlib
import json
import unicodedata

CHUNK_TOKENS = 256
OVERLAP_TOKENS = 32


def chunk_id(corpus_version, doc_id, chunk_index):
    """Id ổn định của chunk: chạy lại cùng version ra cùng id, nên ghi lại là ghi đè chứ không nhân đôi."""
    return hashlib.sha256(json.dumps([corpus_version, doc_id, chunk_index]).encode()).hexdigest()[:16]


def sections(markdown):
    """(tiêu đề `#`, [(tiêu đề `##`, nội dung)]): chuẩn hóa NFC, gộp dòng xuống dòng cứng, mỗi gạch đầu dòng một dòng."""
    title, heading, paragraphs, out = "", "", [], []

    def flush():
        if paragraphs:
            out.append((heading, "\n".join(paragraphs)))
        paragraphs.clear()

    open_paragraph = False
    for line in unicodedata.normalize("NFC", markdown).splitlines():
        text = " ".join(line.split())
        if text.startswith("# "):
            title, open_paragraph = text[2:], False
        elif text.startswith("## "):
            flush()
            heading, open_paragraph = text[3:], False
        elif text.startswith("- "):
            paragraphs.append(text[2:])
            open_paragraph = False
        elif not text:
            open_paragraph = False
        elif open_paragraph:
            paragraphs[-1] += " " + text
        else:
            paragraphs.append(text)
            open_paragraph = True
    flush()
    return title, out


def windows(n_tokens, size=CHUNK_TOKENS, overlap=OVERLAP_TOKENS):
    """Các cửa sổ [start, end) phủ hết n_tokens; hai cửa sổ liền nhau chung đúng `overlap` token."""
    if not 0 <= overlap < size:
        raise ValueError("cần 0 <= overlap < size")
    step = size - overlap
    return [(start, min(start + size, n_tokens)) for start in range(0, max(n_tokens - overlap, 1), step)]


def chunk_document(doc_id, doc_type, markdown, corpus_version, tokenizer, size=CHUNK_TOKENS, overlap=OVERLAP_TOKENS):
    """Chunk của một tài liệu. Mỗi chunk mở đầu bằng "tiêu đề - mục" để tự đủ ngữ cảnh khi được truy xuất riêng."""
    title, parts = sections(markdown)
    chunks = []
    for heading, body in parts:
        prefix = f"{title} - {heading}" if heading else title
        offsets = tokenizer(body, add_special_tokens=False, return_offsets_mapping=True)["offset_mapping"]
        for start, end in windows(len(offsets), size, overlap):
            text = body[offsets[start][0]:offsets[end - 1][1]].strip() if offsets else body
            index = len(chunks)
            chunks.append({"chunk_id": chunk_id(corpus_version, doc_id, index), "doc_id": doc_id,
                           "doc_type": doc_type, "chunk_index": index, "chunk_text": f"{prefix}\n{text}"})
    return chunks
