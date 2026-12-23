"""scripts/check_docs.py (T65, R55): bắt đúng chỗ thiếu docstring, link hỏng, ảnh không được nhắc tới; miễn đúng chỗ."""

import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
import check_docs  # noqa: E402


@pytest.fixture
def repo(tmp_path, monkeypatch):
    monkeypatch.setattr(check_docs, "ROOT", tmp_path)
    return tmp_path


def write(path, text):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")
    return path


def test_missing_docstrings_and_exemptions(repo):
    code = '''
def public():
    def nested():
        pass

def _private():
    pass

class Thing:
    def method(self):
        pass

    def documented(self):
        """Có docstring."""
'''
    found = check_docs.missing_docstrings(write(repo / "pkg" / "mod.py", code))
    assert [name for _, name in found] == ["<module>", "public", "Thing", "method"]


def test_test_files_need_only_a_header_and_empty_files_none(repo):
    assert check_docs.missing_docstrings(write(repo / "tests" / "test_x.py", "def test_a():\n    pass\n")) == [(1, "<module>")]
    assert check_docs.missing_docstrings(write(repo / "svc" / "tests" / "conftest.py", '"""Fixture."""\ndef app():\n    pass\n')) == []
    assert check_docs.missing_docstrings(write(repo / "app" / "__init__.py", "")) == []


def test_broken_links(repo):
    write(repo / "docs" / "a.md", "x")
    md = write(repo / "docs" / "b.md", "[ok](a.md#phan-1) [web](https://example.com) [hỏng](missing.md) [neo](#tieu-de)")
    assert check_docs.broken_links(md) == ["missing.md"]


def test_main_reports_unreferenced_image(repo, capsys):
    write(repo / "docs" / "shot.png", "png")
    write(repo / "README.md", "[docs](docs/a.md)")
    assert check_docs.main() == 1
    out = capsys.readouterr().out
    assert "link hỏng: docs/a.md" in out and "shot.png: ảnh không được tài liệu nào nhắc tới" in out
