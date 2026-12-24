"""RAG corpus: deterministic output, answerable golden set, no PII, safe overwrite and upload order."""

from dataclasses import replace
import io
import json
import os
from pathlib import Path
import re
import tempfile
import unittest
from unittest.mock import patch

from botocore.exceptions import ClientError

from edai_generator.config import Config
from edai_generator.model import product
from edai_generator.rag_corpus import build_corpus, upload_corpus, vnd, write_corpus

CFG = Config(customers=200, products=100, orders=800, batch_orders=100, dimension_batch=100,
             schema_change_after_order=400, min_free_gb=0)
EMAIL = re.compile(r"[\w.+-]+@[\w-]+\.[a-z]{2,}")
PHONE = re.compile(r"(?:\+84|\b0)\d{9}\b")


class FakeS3:
    """In-memory S3 surface for upload control flow only (no live MinIO claim)."""

    def __init__(self):
        """Start with no objects."""
        self.objects, self.writes = {}, []

    def missing(self):
        """Return a normal S3 not-found error."""
        return ClientError({"Error": {"Code": "404", "Message": "missing"}}, "HeadObject")

    def head_bucket(self, **kwargs):
        """The bucket always exists."""
        return {}

    def head_object(self, Bucket, Key):
        """Expose stored user metadata."""
        if Key not in self.objects:
            raise self.missing()
        return {"Metadata": self.objects[Key][1]}

    def get_object(self, Bucket, Key):
        """Read an existing object."""
        if Key not in self.objects:
            raise self.missing()
        return {"Body": io.BytesIO(self.objects[Key][0])}

    def upload_file(self, Filename, Bucket, Key, ExtraArgs=None):
        """Store file bytes and metadata."""
        self.objects[Key] = (Path(Filename).read_bytes(), (ExtraArgs or {}).get("Metadata", {}))
        self.writes.append(Key)

    def put_object(self, Bucket, Key, Body, **kwargs):
        """Store the ready marker."""
        self.objects[Key] = (Body, {})
        self.writes.append(Key)


class RagCorpusTests(unittest.TestCase):
    """Corpus content and publishing rules."""

    def setUp(self):
        """Give each test its own empty directory."""
        self.temp = tempfile.TemporaryDirectory(prefix="edai-rag-")
        self.base = Path(self.temp.name)

    def tearDown(self):
        """Remove generated files."""
        self.temp.cleanup()

    def files(self, root):
        """Map every file under root to its bytes."""
        return {p.relative_to(root).as_posix(): p.read_bytes() for p in sorted(root.rglob("*")) if p.is_file()}

    def test_same_config_gives_identical_files(self):
        """Two runs produce byte-identical documents, golden set and manifest."""
        first = write_corpus(CFG, self.base / "a")
        second = write_corpus(CFG, self.base / "b")
        self.assertEqual(self.files(self.base / "a"), self.files(self.base / "b"))
        self.assertEqual(first["corpus_sha256"], second["corpus_sha256"])
        self.assertEqual(first["documents"], 3 + 3 + 4 + 100)

    def test_golden_answers_appear_in_their_source_document(self):
        """Every reference answer is quoted verbatim by the document it cites, for several seeds."""
        for seed in (1, 42, 2026):
            documents, qa = build_corpus(replace(CFG, seed=seed), product_sample=30)
            text = {d["doc_id"]: d["text"] for d in documents}
            self.assertEqual(len(qa), 50)
            self.assertEqual(len({q["qa_id"] for q in qa}), 50)
            for q in qa:
                self.assertIn(q["answer"], text[q["doc_id"]], q)

    def test_no_contact_pii_patterns(self):
        """No email or phone-number shapes, so the gateway PII guard does not block RAG context."""
        for seed in (1, 42, 2026):
            documents, qa = build_corpus(replace(CFG, seed=seed), product_sample=100)
            blob = "\n".join([d["text"] for d in documents] + [json.dumps(q, ensure_ascii=False) for q in qa])
            self.assertIsNone(EMAIL.search(blob))
            self.assertIsNone(PHONE.search(blob))

    def test_product_pages_match_the_catalog(self):
        """Prices and brands on product pages are the ones transactions use."""
        documents, _ = build_corpus(CFG, product_sample=100)
        pages = [d for d in documents if d["doc_type"] == "product"]
        self.assertEqual(len(pages), 100)
        for page in pages:
            row = product(int(page["doc_id"].split("-")[1]), CFG)
            self.assertIn(vnd(row["base_price"]), page["text"])
            self.assertIn(row["brand"], page["text"])

    def test_rewrite_is_noop_and_different_corpus_refused(self):
        """The same corpus can be written again; a different one never overwrites it."""
        out = self.base / "v1"
        write_corpus(CFG, out)
        self.assertTrue(write_corpus(CFG, out)["unchanged"])
        with self.assertRaisesRegex(ValueError, "different corpus"):
            write_corpus(replace(CFG, seed=7), out)
        with self.assertRaisesRegex(ValueError, "different corpus"):
            write_corpus(CFG, out, corpus_version="v2")

    def test_invalid_arguments_and_foreign_directory(self):
        """Unsafe S3 prefixes, empty samples and unrelated directories are rejected."""
        for version in ("../x", "a/b", "V1", ""):
            with self.assertRaises(ValueError):
                write_corpus(CFG, self.base / "x", corpus_version=version)
        with self.assertRaises(ValueError):
            write_corpus(CFG, self.base / "x", product_sample=0)
        foreign = self.base / "foreign"
        foreign.mkdir()
        (foreign / "notes.txt").write_text("keep me", encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "holds no corpus"):
            write_corpus(CFG, foreign)
        self.assertEqual((foreign / "notes.txt").read_text(encoding="utf-8"), "keep me")

    def test_upload_publishes_ready_last_and_skips_on_repeat(self):
        """_READY.json is the final write; a second upload sends nothing new."""
        out = self.base / "v1"
        report = write_corpus(CFG, out)
        fake = FakeS3()
        with patch.dict(os.environ, {"AWS_ACCESS_KEY_ID": "test", "AWS_SECRET_ACCESS_KEY": "test"}), \
                patch("boto3.client", return_value=fake):
            first = upload_corpus(out, "http://mock")
            second = upload_corpus(out, "http://mock")
        self.assertEqual(fake.writes[-1], "v1/_READY.json")
        self.assertEqual(first["uploaded_files"], report["documents"] + 2)  # + golden_qa.jsonl + manifest.json
        self.assertEqual(second["uploaded_files"], 0)
        self.assertEqual(json.loads(fake.objects["v1/_READY.json"][0])["corpus_sha256"], report["corpus_sha256"])

    def test_upload_refuses_other_corpus_and_local_edits(self):
        """A prefix owned by another corpus is kept; a file edited after writing is not published."""
        out = self.base / "v1"
        write_corpus(CFG, out)
        fake = FakeS3()
        fake.objects["v1/_READY.json"] = (b'{"corpus_sha256": "someone-else"}', {})
        env = {"AWS_ACCESS_KEY_ID": "test", "AWS_SECRET_ACCESS_KEY": "test"}
        with patch.dict(os.environ, env), patch("boto3.client", return_value=fake):
            with self.assertRaisesRegex(ValueError, "different corpus"):
                upload_corpus(out, "http://mock")
            (out / "docs" / "faq-coupon.md").write_text("edited", encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "changed after it was written"):
                upload_corpus(out, "http://mock")
        self.assertEqual(fake.writes, [])


if __name__ == "__main__":
    unittest.main(verbosity=2)
