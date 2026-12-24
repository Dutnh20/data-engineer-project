"""jenkins/langfuse_prompt.py (T54): lấy đúng prompt production, từ chối prompt rỗng, seed không ghi đè bản đã có."""
import hashlib
import io
import json
import os
import sys
import tempfile
import unittest
import urllib.error
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "jenkins"))
import langfuse_prompt as lp  # noqa: E402

ENV = {"LANGFUSE_HOST": "http://lf:3000/", "LANGFUSE_PUBLIC_KEY": "pk", "LANGFUSE_SECRET_KEY": "sk"}


class Reply(io.BytesIO):
    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


def not_found(request, timeout):
    raise urllib.error.HTTPError(request.full_url, 404, "not found", None, None)


@patch.dict(os.environ, ENV)
class LangfusePromptTest(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.TemporaryDirectory()
        self.out = os.path.join(self.dir.name, "prompt.txt")

    def tearDown(self):
        self.dir.cleanup()

    def test_get_writes_production_prompt_and_hash(self):
        text = "Bạn là trợ lý dữ liệu.\n"
        seen = []

        def reply(request, timeout):
            seen.append(request)
            return Reply(json.dumps({"type": "text", "prompt": text, "version": 3}).encode())

        with patch("urllib.request.urlopen", reply), patch("sys.stdout", io.StringIO()):
            info = lp.get("data-agent", self.out)
        self.assertEqual(seen[0].full_url, "http://lf:3000/api/public/v2/prompts/data-agent?label=production")
        self.assertEqual(seen[0].get_header("Authorization"), "Basic cGs6c2s=")  # pk:sk
        self.assertEqual(Path(self.out).read_bytes().decode(), text)
        self.assertEqual(info, {"name": "data-agent", "version": 3, "sha256": hashlib.sha256(text.encode()).hexdigest()})

    def test_get_rejects_empty_or_chat_prompt(self):
        for body in ({"type": "text", "prompt": "  \n", "version": 1}, {"type": "chat", "prompt": [], "version": 1}):
            with patch("urllib.request.urlopen", lambda r, timeout: Reply(json.dumps(body).encode())):
                with self.assertRaises(SystemExit):
                    lp.get("data-agent", self.out)
            self.assertFalse(os.path.exists(self.out))

    def test_seed_creates_only_when_missing(self):
        Path(self.out).write_bytes("prompt đầu\n".encode())  # write_text đổi \n thành \r\n trên Windows
        posts = []

        def created(request, timeout):
            if request.get_method() == "GET":
                return not_found(request, timeout)
            posts.append(json.loads(request.data))
            return Reply(b'{"version": 1}')

        with patch("urllib.request.urlopen", created), patch("sys.stdout", io.StringIO()):
            lp.seed("data-agent", self.out)
        self.assertEqual(posts, [{"name": "data-agent", "type": "text", "prompt": "prompt đầu\n", "labels": ["production"]}])

        existing = lambda r, timeout: Reply(b'{"type": "text", "prompt": "x", "version": 4}')  # noqa: E731
        with patch("urllib.request.urlopen", existing), patch("sys.stdout", io.StringIO()) as out:
            lp.seed("data-agent", self.out)
        self.assertIn("đã có version 4", out.getvalue())

    def test_seed_does_not_hide_other_errors(self):
        def broken(request, timeout):
            raise urllib.error.HTTPError(request.full_url, 401, "unauthorized", None, None)

        with patch("urllib.request.urlopen", broken), self.assertRaises(urllib.error.HTTPError):
            lp.seed("data-agent", self.out)


if __name__ == "__main__":
    unittest.main()
