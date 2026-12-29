"""Kiểm quy tắc tài liệu của rubric (R02, chấm ở R55): docstring và link.

1. Mọi file Python có docstring đầu file (file rỗng như `__init__.py` được miễn), mọi class và hàm có docstring.
   Miễn: hàm lồng trong hàm khác, tên `_...`, và hàm/class trong file test (tên test đã nói nó kiểm gì, theo
   quy ước pytest); file test vẫn phải có docstring đầu file.
2. Mọi link tương đối trong file Markdown trỏ tới file có thật.
3. Mọi ảnh trong docs/ được ít nhất một file Markdown nhắc tới.

    python scripts/check_docs.py            # in từng chỗ thiếu, thoát mã 1 nếu có
"""

import ast
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SKIP = {".git", ".venv", "venv", "node_modules", "output", "__pycache__", ".vscode", "target", "dbt_packages", "logs"}
LINK = re.compile(r"\]\(([^)#\s]+)(?:#[^)]*)?\)")


def files(pattern):
    """File của repo khớp pattern, bỏ các thư mục sinh ra hoặc của công cụ."""
    return sorted(p for p in ROOT.rglob(pattern) if not SKIP & set(p.relative_to(ROOT).parts))


def is_test(path):
    """File test: nằm trong thư mục tests*, hoặc tên test_*.py, conftest.py."""
    rel = path.relative_to(ROOT).parts
    return any(part.startswith("tests") for part in rel[:-1]) or path.name.startswith("test_") or path.name == "conftest.py"


def missing_docstrings(path):
    """[(dòng, tên)] của module, class, hàm thiếu docstring. Không đi vào thân hàm: hàm lồng là chi tiết cài đặt."""
    tree = ast.parse(path.read_text(encoding="utf-8-sig"), filename=str(path))
    out = [] if ast.get_docstring(tree) or not tree.body else [(1, "<module>")]
    if is_test(path):
        return out

    def visit(node):
        for child in ast.iter_child_nodes(node):
            if isinstance(child, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
                if not child.name.startswith("_") and not ast.get_docstring(child):
                    out.append((child.lineno, child.name))
                if isinstance(child, ast.ClassDef):
                    visit(child)

    visit(tree)
    return out


def broken_links(path):
    """Link tương đối trong file Markdown mà đích không tồn tại."""
    text = path.read_text(encoding="utf-8-sig")
    return [t for t in LINK.findall(text)
            if not re.match(r"[a-z]+:", t) and not (path.parent / t).exists()]


def main():
    """In từng chỗ vi phạm, trả 1 nếu có."""
    problems = []
    for p in files("*.py"):
        problems += [f"{p.relative_to(ROOT)}:{line}: thiếu docstring: {name}" for line, name in missing_docstrings(p)]
    markdown = files("*.md")
    for p in markdown:
        problems += [f"{p.relative_to(ROOT)}: link hỏng: {t}" for t in broken_links(p)]
    mentioned = "\n".join(p.read_text(encoding="utf-8-sig") for p in markdown)
    for image in [*files("docs/**/*.png"), *files("docs/**/*.jpg"), *files("docs/**/*.svg")]:
        if image.name not in mentioned:
            problems.append(f"{image.relative_to(ROOT)}: ảnh không được tài liệu nào nhắc tới")
    print("\n".join(problems) or "OK: docstring, link và ảnh đều đạt")
    return 1 if problems else 0


if __name__ == "__main__":
    if sys.platform == "win32" and not sys.stdout.isatty():
        sys.stdout.reconfigure(encoding="utf-8")
    sys.exit(main())
