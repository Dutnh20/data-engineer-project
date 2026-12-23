"""Chunking RAG (T18): làm sạch Markdown, cửa sổ token 256/32, chunk_id ổn định (R29 EP/BVA, R31 property-based).

Tokenizer giả tách theo khoảng trắng và trả offset như tokenizer "fast", nên chạy không cần model.
Chạy trong image edai/rag-tasks (cần pytest + hypothesis), lệnh ở docs/edai2/rag_pipeline.md.
"""

import re

import pytest
from hypothesis import given, settings, strategies as st

from pipelines.rag.chunking import CHUNK_TOKENS, chunk_document, chunk_id, sections, windows


def tokenizer(text, add_special_tokens=False, return_offsets_mapping=True):
    return {"offset_mapping": [m.span() for m in re.finditer(r"\S+", text)]}


def doc(words):
    return "# Tiêu đề\n\n## Mục\n\n" + " ".join(f"w{i}" for i in range(words)) + "\n"


def test_sections_strip_markdown_and_join_hard_wraps():
    md = ("# Chính sách giao hàng khu vực Ha Noi\n\nMã tài liệu: shipping-ha-noi. Áp dụng\ncho mọi đơn.\n\n"
          "## Phí giao hàng\n\nPhí là   20.000 đồng.\n\n- Thương hiệu A: 12 tháng.\n- Thương hiệu B: 6 tháng.\n")
    title, parts = sections(md)
    assert title == "Chính sách giao hàng khu vực Ha Noi"
    assert parts == [("", "Mã tài liệu: shipping-ha-noi. Áp dụng cho mọi đơn."),
                     ("Phí giao hàng", "Phí là 20.000 đồng.\nThương hiệu A: 12 tháng.\nThương hiệu B: 6 tháng.")]


def test_sections_normalize_unicode_to_nfc():
    decomposed = "# Đồ\n\nhòa\n"  # "Đồ" và "hòa" dạng tổ hợp
    title, parts = sections(decomposed)
    assert title == "Đồ" and parts == [("", "hòa")]


def test_chunk_carries_title_and_heading_and_metadata():
    (only,) = chunk_document("faq-coupon", "faq", doc(5), "v1", tokenizer)
    assert only == {"chunk_id": chunk_id("v1", "faq-coupon", 0), "doc_id": "faq-coupon", "doc_type": "faq",
                    "chunk_index": 0, "chunk_text": "Tiêu đề - Mục\nw0 w1 w2 w3 w4"}


@pytest.mark.parametrize(("tokens", "expected"), [
    pytest.param(0, [(0, 0)], id="ep-empty"),
    pytest.param(1, [(0, 1)], id="bva-one-token"),
    pytest.param(255, [(0, 255)], id="bva-size-minus-1"),
    pytest.param(256, [(0, 256)], id="bva-size"),
    pytest.param(257, [(0, 256), (224, 257)], id="bva-size-plus-1"),
    pytest.param(480, [(0, 256), (224, 480)], id="bva-two-windows-exact"),
    pytest.param(481, [(0, 256), (224, 480), (448, 481)], id="bva-three-windows"),
])
def test_window_boundaries(tokens, expected):
    assert windows(tokens, 256, 32) == expected  # thuật toán cửa sổ, không phụ thuộc cấu hình đang dùng


@pytest.mark.parametrize(("size", "overlap"), [
    pytest.param(256, -1, id="bva-overlap-negative"),
    pytest.param(256, 256, id="bva-overlap-equals-size"),
    pytest.param(0, 0, id="ep-size-zero"),
])
def test_invalid_window_config(size, overlap):
    with pytest.raises(ValueError):
        windows(10, size, overlap)


def test_chunk_id_depends_on_every_part():
    base = chunk_id("v1", "faq-coupon", 0)
    assert re.fullmatch(r"[0-9a-f]{16}", base)
    assert len({base, chunk_id("v2", "faq-coupon", 0), chunk_id("v1", "faq-payment", 0),
                chunk_id("v1", "faq-coupon", 1)}) == 4
    # Không ghép chuỗi trần: ("v1", "a-1") và ("v1-a", "1") không được trùng.
    assert chunk_id("v1", "a-1", 0) != chunk_id("v1-a", "1", 0)


@settings(max_examples=200, deadline=None)
@given(words=st.integers(0, 1200), size=st.integers(2, 300), data=st.data())
def test_windows_cover_everything_with_exact_overlap(words, size, data):
    overlap = data.draw(st.integers(0, size - 1))
    spans = windows(words, size, overlap)
    assert spans[0][0] == 0 and spans[-1][1] == words
    assert all(0 < end - start <= size for start, end in spans if words)
    assert all(b[0] == a[1] - overlap for a, b in zip(spans, spans[1:]))  # chung đúng `overlap` token


body_text = st.lists(st.text(st.characters(codec="utf-8", exclude_categories=("Cs", "Cc", "Zl", "Zp")),
                             min_size=1, max_size=12), min_size=1, max_size=600).map(" ".join)


@settings(max_examples=100, deadline=None)
@given(body=body_text, version=st.sampled_from(["v1", "v2"]))
def test_chunking_is_idempotent_and_ids_unique(body, version):
    md = f"# T\n\n## A\n\n{body}\n\n## B\n\n{body}\n"
    first = chunk_document("doc-1", "faq", md, version, tokenizer)
    assert first == chunk_document("doc-1", "faq", md, version, tokenizer)  # chạy lại ra đúng chunk cũ
    assert [c["chunk_index"] for c in first] == list(range(len(first)))
    assert len({c["chunk_id"] for c in first}) == len(first)


@settings(max_examples=100, deadline=None)
@given(words=st.integers(1, 900))
def test_every_token_lands_in_a_chunk(words):
    chunks = chunk_document("doc-1", "faq", doc(words), "v1", tokenizer)
    seen = {w for c in chunks for w in c["chunk_text"].split("\n", 1)[1].split()}
    assert seen == {f"w{i}" for i in range(words)}
    assert all(len(c["chunk_text"].split("\n", 1)[1].split()) <= CHUNK_TOKENS for c in chunks)
