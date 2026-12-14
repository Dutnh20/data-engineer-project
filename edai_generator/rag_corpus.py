"""Sinh corpus RAG tiếng Việt giả lập (chính sách, FAQ, trang sản phẩm) và bộ câu hỏi mẫu (golden set).

Mọi con số lấy từ seed của config và từ model.product(), nên câu trả lời mẫu luôn có nguyên văn trong tài liệu
và khớp dữ liệu giao dịch (giá niêm yết, mã DEMO10 giảm 10%, tối đa 2 lần thanh toán, trạng thái đơn).
Không có số điện thoại hay email: kênh hỗ trợ chỉ là mục Trợ giúp trong ứng dụng, nên PII guard ở gateway không chặn nhầm.
"""

import hashlib
import json
from pathlib import Path
import re
import shutil

from .common import dump_json, sha256_file
from .model import product, rng_for

CITIES = ("Ho Chi Minh", "Ha Noi", "Da Nang")
CATEGORIES = ("electronics", "fashion", "home")
CATEGORY_VI = {"electronics": "điện tử", "fashion": "thời trang", "home": "đồ gia dụng"}
BRAND_GROUPS = ((0, 9), (10, 19), (20, 29))  # model.product() sinh SyntheticBrand-00 đến SyntheticBrand-29
VERSION = re.compile(r"[a-z0-9][a-z0-9._-]{0,62}")  # thành prefix S3, nên không cho "/" hay ".."
GOLDEN_PRODUCTS = 21  # 9 câu giao hàng + 12 đổi trả + 8 FAQ + 21 sản phẩm = 50 câu


def vnd(amount):
    """Format integer VND the Vietnamese way, e.g. 1.250.000 đồng."""
    return f"{amount:,}".replace(",", ".") + " đồng"


def policy_facts(seed):
    """Draw every policy number once from the seed, so documents and golden answers share them."""
    shipping = {}
    for i, city in enumerate(CITIES):
        rng = rng_for(seed, i + 1, 201)
        low = 1 + i  # kho chính ở Ho Chi Minh: càng xa kho càng giao lâu
        shipping[city] = {"days": f"{low}–{low + rng.randint(1, 2)} ngày làm việc",
                          "fee": 15000 + 5000 * i + 5000 * rng.randint(0, 2),
                          "free_from": rng.choice((300000, 500000, 800000))}
    returns = {}
    for i, category in enumerate(CATEGORIES):
        rng = rng_for(seed, i + 1, 202)
        base = {"electronics": 12, "fashion": 1, "home": 6}[category]
        returns[category] = {
            "return_days": rng.choice({"electronics": (7, 10), "fashion": (15, 30), "home": (7, 15)}[category]),
            "warranty": [base + rng.randint(0, 2) * max(1, base // 2) for _ in BRAND_GROUPS]}
    return {"shipping": shipping, "returns": returns, "refund_days": rng_for(seed, 1, 203).randint(3, 7)}


def shipping_doc(city, facts):
    """One shipping policy per delivery city (matches orders.shipping_city)."""
    doc_id = "shipping-" + city.lower().replace(" ", "-")
    f = facts["shipping"][city]
    text = f"""# Chính sách giao hàng khu vực {city}

Mã tài liệu: {doc_id}. Áp dụng cho mọi đơn hàng có thành phố giao hàng (shipping_city) là {city}.

## Thời gian giao hàng

Đơn hàng giao tới khu vực {city} mất {f['days']} kể từ khi thanh toán thành công. Thời gian giao không tính
thứ Bảy, Chủ nhật và ngày lễ. Đơn đặt sau 17 giờ được xử lý từ ngày làm việc kế tiếp. Khi đơn rời kho, trạng
thái theo dõi trong ứng dụng chuyển sang "đang giao".

## Phí giao hàng

Phí giao hàng tiêu chuẩn tới {city} là {vnd(f['fee'])}. Đơn có tổng giá trị từ {vnd(f['free_from'])} trở lên
được miễn phí giao hàng. Tổng giá trị được tính sau khi trừ mã giảm giá. Phí giao hàng không được hoàn khi khách
hủy đơn sau thời điểm đơn đã rời kho.

## Kiểm tra khi nhận hàng

Khách được mở hộp kiểm tra bên ngoài sản phẩm trước khi ký nhận. Nếu hộp bị móp, rách hoặc giao sai sản phẩm,
khách từ chối nhận hàng và báo qua mục Trợ giúp trong ứng dụng. Đơn bị từ chối vì lỗi vận chuyển được giao lại
miễn phí.

## Giao lại và giữ hàng

Nếu không liên lạc được người nhận, đơn vị vận chuyển giao lại thêm một lần vào ngày làm việc kế tiếp. Sau lần
giao lại không thành công, đơn được giữ tại bưu cục ba ngày rồi hoàn về kho và chuyển sang trạng thái cancelled.
"""
    golden = [(f"Giao hàng tới {city} mất bao lâu?", f["days"]),
              (f"Phí giao hàng tiêu chuẩn tới {city} là bao nhiêu?", vnd(f["fee"])),
              (f"Đơn hàng giao tới {city} từ bao nhiêu tiền thì được miễn phí giao hàng?", vnd(f["free_from"]))]
    return doc_id, "shipping_policy", f"Chính sách giao hàng khu vực {city}", text, golden


def returns_doc(category, facts):
    """Returns and warranty per catalog category, with warranty by brand group."""
    doc_id = f"returns-{category}"
    f, vi = facts["returns"][category], CATEGORY_VI[category]
    lines = "\n".join(f"- Thương hiệu SyntheticBrand-{lo:02d} đến SyntheticBrand-{hi:02d}: bảo hành {months} tháng."
                      for (lo, hi), months in zip(BRAND_GROUPS, f["warranty"]))
    text = f"""# Chính sách đổi trả và bảo hành hàng {vi} ({category})

Mã tài liệu: {doc_id}. Áp dụng cho mọi sản phẩm thuộc danh mục {category}.

## Thời hạn đổi trả

Sản phẩm {vi} được đổi hoặc trả trong {f['return_days']} ngày kể từ ngày nhận hàng. Sản phẩm phải còn nguyên tem,
nhãn và phụ kiện đi kèm. Yêu cầu đổi trả gửi qua mục Trợ giúp trong ứng dụng, kèm mã đơn hàng (order_id).

## Hoàn tiền

Sau khi kho nhận lại và kiểm tra sản phẩm, tiền được hoàn về đúng phương thức đã thanh toán trong
{facts['refund_days']} ngày làm việc. Nếu đơn dùng mã giảm giá, số tiền hoàn là số tiền thực trả sau giảm giá.

## Bảo hành theo nhóm thương hiệu

Thời hạn bảo hành tính từ ngày nhận hàng và phụ thuộc nhóm thương hiệu:

{lines}

Bảo hành không áp dụng cho hư hỏng do rơi vỡ, vào nước hoặc tự ý sửa chữa.

## Trường hợp không nhận đổi trả

Không nhận đổi trả sản phẩm đã qua sử dụng quá mức kiểm tra thông thường, sản phẩm thiếu phụ kiện, hoặc yêu cầu
gửi sau thời hạn đổi trả nói trên. Khi đó khách vẫn được hưởng bảo hành theo nhóm thương hiệu.
"""
    golden = [(f"Hàng {vi} được đổi trả trong bao nhiêu ngày?", f"{f['return_days']} ngày")]
    golden += [(f"Sản phẩm {category} của thương hiệu SyntheticBrand-{lo:02d} được bảo hành bao lâu?",
                f"bảo hành {months} tháng") for (lo, _), months in zip(BRAND_GROUPS, f["warranty"])]
    return doc_id, "returns_policy", f"Chính sách đổi trả và bảo hành hàng {vi}", text, golden


def faq_docs(facts):
    """FAQ pages whose rules mirror the generator: DEMO10, payment attempts, statuses, cancellation."""
    refund = f"{facts['refund_days']} ngày làm việc"
    return [
        ("faq-coupon", "Câu hỏi thường gặp: mã giảm giá", """# Câu hỏi thường gặp: mã giảm giá

Mã tài liệu: faq-coupon.

## Mã DEMO10 giảm bao nhiêu?

Mã DEMO10 giảm 10% trên giá trị từng sản phẩm trong đơn. Phần giảm được làm tròn xuống tới đồng cho từng dòng
sản phẩm, rồi cộng lại thành tổng giảm của đơn.

## Dùng được mấy mã cho một đơn?

Mỗi đơn hàng chỉ dùng được một mã giảm giá. Mã phải được nhập trước khi thanh toán; đơn đã thanh toán không áp mã
bổ sung được.

## Mã giảm giá có tính vào điều kiện miễn phí giao hàng không?

Điều kiện miễn phí giao hàng xét trên tổng giá trị sau khi đã trừ mã giảm giá.
""", [("Mã giảm giá DEMO10 giảm bao nhiêu?", "giảm 10%"),
      ("Mỗi đơn hàng dùng được mấy mã giảm giá?", "một mã giảm giá")]),
        ("faq-payment", "Câu hỏi thường gặp: thanh toán", """# Câu hỏi thường gặp: thanh toán

Mã tài liệu: faq-payment.

## Có những phương thức thanh toán nào?

Cửa hàng nhận thanh toán bằng card, bank_transfer và e_wallet (thẻ, chuyển khoản ngân hàng và ví điện tử).
Giao dịch được xử lý qua hai cổng thanh toán gateway_a và gateway_b.

## Thanh toán thất bại thì sao?

Mỗi đơn hàng có tối đa 2 lần thanh toán. Nếu lần đầu thất bại, hệ thống tự thử lại một lần sau 30 giây.
Các lý do thất bại thường gặp: insufficient_funds (không đủ số dư), bank_timeout (ngân hàng phản hồi quá hạn)
và declined (ngân hàng từ chối). Nếu cả hai lần đều thất bại, đơn chuyển sang trạng thái cancelled.

## Tiền có bị trừ hai lần không?

Không. Lần thanh toán thất bại không trừ tiền; chỉ lần có trạng thái succeeded mới được ghi nhận.
""", [("Một đơn hàng có tối đa bao nhiêu lần thanh toán?", "tối đa 2 lần thanh toán"),
      ("Cửa hàng hỗ trợ những phương thức thanh toán nào?", "card, bank_transfer và e_wallet")]),
        ("faq-order-status", "Câu hỏi thường gặp: trạng thái đơn hàng", """# Câu hỏi thường gặp: trạng thái đơn hàng

Mã tài liệu: faq-order-status.

## Các trạng thái đơn hàng

- completed: đơn đã thanh toán thành công và được xử lý; trạng thái thanh toán là succeeded.
- pending: đơn đang chờ thanh toán; trạng thái thanh toán là pending.
- cancelled: đơn đã hủy; trạng thái thanh toán failed.

## Xem trạng thái ở đâu?

Trạng thái mỗi đơn hiển thị trong mục Đơn hàng của ứng dụng, cùng lịch sử các lần thanh toán.
""", [("Đơn hàng ở trạng thái cancelled thì trạng thái thanh toán là gì?", "trạng thái thanh toán failed"),
      ("Trạng thái pending của đơn hàng nghĩa là gì?", "đang chờ thanh toán")]),
        ("faq-cancellation", "Câu hỏi thường gặp: hủy đơn và hoàn tiền", f"""# Câu hỏi thường gặp: hủy đơn và hoàn tiền

Mã tài liệu: faq-cancellation.

## Khi nào được tự hủy đơn?

Khách tự hủy được đơn ở trạng thái pending trong mục Đơn hàng. Đơn ở trạng thái completed không hủy được; khi đó
khách dùng chính sách đổi trả của danh mục sản phẩm.

## Bao lâu thì được hoàn tiền?

Với đơn đã thanh toán rồi bị hủy hoặc trả hàng, tiền được hoàn trong {refund} về đúng phương thức đã thanh toán.
""", [("Đơn hàng ở trạng thái nào thì khách tự hủy được?", "trạng thái pending"),
      ("Sau khi hủy đơn đã thanh toán, bao lâu thì được hoàn tiền?", refund)]),
    ]


def product_doc(product_id, cfg, facts):
    """Product page rendered from the same catalog row the transactions use."""
    p = product(product_id, cfg)
    doc_id = f"product-{product_id:06d}"
    group = int(p["brand"][-2:]) // 10
    policy = facts["returns"][p["category"]]
    text = f"""# {p['product_name']}

Mã tài liệu: {doc_id}. Mã sản phẩm (product_id): {product_id}.

- Danh mục: {p['category']} ({CATEGORY_VI[p['category']]})
- Thương hiệu: {p['brand']}
- Giá niêm yết: {vnd(p['base_price'])}
- Tình trạng: {'đang bán' if p['is_active'] else 'ngừng bán'}

Mô tả trong danh mục: {p['description']}

## Đổi trả và bảo hành

Sản phẩm này được đổi trả trong {policy['return_days']} ngày và bảo hành {policy['warranty'][group]} tháng theo
chính sách returns-{p['category']}. Giá niêm yết chưa gồm phí giao hàng; mã DEMO10 giảm 10% trên giá này.
"""
    golden = [(f"Giá niêm yết của sản phẩm có mã {product_id} ({p['product_name']}) là bao nhiêu?",
               vnd(p["base_price"]))]
    return doc_id, "product", p["product_name"], text, golden


def build_corpus(cfg, product_sample=200):
    """Return (documents, golden Q&A). Deterministic for a config and sample size."""
    facts = policy_facts(cfg.seed)
    ids = sorted(rng_for(cfg.seed, 0, 204).sample(range(1, cfg.products + 1), min(product_sample, cfg.products)))
    built = ([shipping_doc(city, facts) for city in CITIES]
             + [returns_doc(category, facts) for category in CATEGORIES]
             + [(doc_id, "faq", title, text, golden) for doc_id, title, text, golden in faq_docs(facts)]
             + [product_doc(pid, cfg, facts) for pid in ids])
    documents, qa, products_asked = [], [], 0
    for doc_id, doc_type, title, text, golden in built:
        documents.append({"doc_id": doc_id, "doc_type": doc_type, "title": title, "text": text})
        if doc_type == "product":
            if products_asked == GOLDEN_PRODUCTS:
                continue
            products_asked += 1
        qa += [{"qa_id": f"q{len(qa) + n + 1:03d}", "question": q, "answer": a, "doc_id": doc_id, "doc_type": doc_type}
               for n, (q, a) in enumerate(golden)]
    return documents, qa


def write_corpus(cfg, out, corpus_version="v1", product_sample=200):
    """Write docs/*.md, golden_qa.jsonl and manifest.json (last) atomically into a new directory.

    Re-running with identical content is a no-op; a different corpus in the same directory is refused.
    """
    if not VERSION.fullmatch(corpus_version):
        raise ValueError("--corpus-version must be lowercase letters, digits, '.', '_' or '-' (it becomes the S3 prefix)")
    if product_sample < 1:
        raise ValueError("--products must be positive")
    out = Path(out)
    if out.exists() and any(out.iterdir()) and not (out / "manifest.json").exists():
        raise ValueError(f"{out} is not empty and holds no corpus; choose an empty --out")
    documents, qa = build_corpus(cfg, product_sample)
    partial = out.with_name(out.name + ".partial")
    shutil.rmtree(partial, ignore_errors=True)
    (partial / "docs").mkdir(parents=True)
    entries = []
    for doc in documents:
        path = partial / "docs" / f"{doc['doc_id']}.md"
        path.write_text(doc["text"], encoding="utf-8", newline="\n")
        entries.append({"doc_id": doc["doc_id"], "doc_type": doc["doc_type"], "title": doc["title"],
                        "path": f"docs/{doc['doc_id']}.md", "sha256": sha256_file(path), "bytes": path.stat().st_size})
    golden_path = partial / "golden_qa.jsonl"
    golden_path.write_text("".join(json.dumps(q, ensure_ascii=False) + "\n" for q in qa), encoding="utf-8", newline="\n")
    golden = {"path": "golden_qa.jsonl", "sha256": sha256_file(golden_path), "count": len(qa)}
    corpus_sha = hashlib.sha256("".join(e["sha256"] for e in entries + [golden]).encode()).hexdigest()
    report = {"passed": True, "out": str(out), "corpus_version": corpus_version, "corpus_sha256": corpus_sha,
              "documents": len(entries), "bytes": sum(e["bytes"] for e in entries), "golden_questions": len(qa)}
    if (out / "manifest.json").exists():
        shutil.rmtree(partial)
        existing = json.loads((out / "manifest.json").read_text(encoding="utf-8"))
        if existing.get("corpus_sha256") != corpus_sha or existing.get("corpus_version") != corpus_version:
            raise ValueError(f"{out} already holds a different corpus; choose a new --out or --corpus-version")
        return {**report, "unchanged": True}
    dump_json(partial / "manifest.json", {
        "corpus_version": corpus_version, "seed": cfg.seed, "config_fingerprint": cfg.fingerprint(),
        "product_sample": sum(e["doc_type"] == "product" for e in entries), "corpus_sha256": corpus_sha,
        "documents": entries, "golden_qa": golden})
    if out.exists():
        out.rmdir()  # empty, checked above
    partial.rename(out)
    return report


def upload_corpus(root, endpoint, bucket="rag-raw"):
    """Publish a written corpus to s3://<bucket>/<corpus_version>/, verified files first and _READY.json last."""
    from botocore.exceptions import ClientError
    from .storage import not_found, s3_client

    root = Path(root).resolve()
    manifest = json.loads((root / "manifest.json").read_text(encoding="utf-8"))
    version = manifest["corpus_version"]
    if not VERSION.fullmatch(version):
        raise ValueError("Manifest has an invalid corpus_version")
    files = [(e["path"], e["sha256"]) for e in manifest["documents"]]
    files.append((manifest["golden_qa"]["path"], manifest["golden_qa"]["sha256"]))
    for rel, digest in files:
        path = (root / rel).resolve()
        if not path.is_relative_to(root):
            raise ValueError(f"Manifest path escapes the corpus directory: {rel}")
        if sha256_file(path) != digest:
            raise ValueError(f"Local corpus changed after it was written: {rel}")
    files.append(("manifest.json", sha256_file(root / "manifest.json")))
    s3 = s3_client(endpoint, bucket)
    ready_key = f"{version}/_READY.json"
    try:
        ready = json.loads(s3.get_object(Bucket=bucket, Key=ready_key)["Body"].read())
        if ready.get("corpus_sha256") != manifest["corpus_sha256"]:
            raise ValueError(f"s3://{bucket}/{version}/ already holds a different corpus; publish a new --corpus-version")
    except ClientError as exc:
        if not not_found(exc):
            raise
    uploaded = skipped = 0
    for rel, digest in files:
        key = f"{version}/{rel}"
        try:
            remote = s3.head_object(Bucket=bucket, Key=key)
        except ClientError as exc:
            if not not_found(exc):
                raise
            remote = None
        if remote and remote.get("Metadata", {}).get("sha256") == digest:
            skipped += 1
            continue
        s3.upload_file(str(root / rel), bucket, key, ExtraArgs={"Metadata": {"sha256": digest}})
        uploaded += 1
    s3.put_object(Bucket=bucket, Key=ready_key, ContentType="application/json", Body=json.dumps({
        "corpus_version": version, "corpus_sha256": manifest["corpus_sha256"],
        "documents": len(manifest["documents"]), "manifest_key": f"{version}/manifest.json"}).encode())
    return {"passed": True, "endpoint": endpoint, "bucket": bucket, "prefix": f"{version}/",
            "uploaded_files": uploaded, "skipped_files": skipped, "ready_key": ready_key}
