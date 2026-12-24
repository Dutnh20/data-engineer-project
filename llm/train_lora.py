"""Fine-tune một LoRA adapter (text-to-SQL) trên base model, rồi đẩy adapter lên MinIO/S3 để vLLM nạp.

Loss chỉ tính trên phần trả lời (câu SQL), không tính trên system prompt và câu hỏi.
Chạy trên GPU (Job ở pool gpu, xem infra/k8s/llm/jobs/train-lora.yaml):
  python -m llm.train_lora --train data/train.jsonl --name edai-sql-v2 --rank 16 --epochs 3 \
      --upload s3://llm/adapters/edai-sql-v2
"""
import argparse
import hashlib
import json
import os
from pathlib import Path


def tokenize_example(tokenizer, messages, max_len):
    """Token ids of the whole chat; labels mask everything before the assistant answer with -100."""
    prompt = tokenizer.apply_chat_template(messages[:-1], tokenize=False, add_generation_prompt=True)
    prompt_ids = tokenizer(prompt, add_special_tokens=False)["input_ids"]
    answer_ids = tokenizer(messages[-1]["content"] + tokenizer.eos_token, add_special_tokens=False)["input_ids"]
    ids = (prompt_ids + answer_ids)[:max_len]
    labels = ([-100] * len(prompt_ids) + answer_ids)[:max_len]
    return {"input_ids": ids, "attention_mask": [1] * len(ids), "labels": labels}


def upload(directory, target):
    """Copy every file of the adapter directory to s3://bucket/prefix (endpoint from S3_ENDPOINT_URL)."""
    import boto3
    from botocore.config import Config

    bucket, _, prefix = target.removeprefix("s3://").partition("/")
    s3 = boto3.client("s3", endpoint_url=os.environ["S3_ENDPOINT_URL"], region_name="us-east-1",
                      config=Config(s3={"addressing_style": "path"}))
    for file in sorted(path for path in Path(directory).iterdir() if path.is_file()):
        s3.upload_file(str(file), bucket, f"{prefix.rstrip('/')}/{file.name}")


def main():
    """Train, save the adapter with its training metadata, optionally upload it."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--base", default="Qwen/Qwen3-4B-Instruct-2507")
    parser.add_argument("--train", type=Path, required=True)
    parser.add_argument("--name", required=True, help="Tên adapter, cũng là tên model client gọi qua vLLM")
    parser.add_argument("--out", type=Path, default=Path("/tmp/adapters"))
    parser.add_argument("--rank", type=int, default=16)
    parser.add_argument("--epochs", type=float, default=3)
    parser.add_argument("--lr", type=float, default=2e-4)
    parser.add_argument("--max-len", type=int, default=1024)
    parser.add_argument("--upload", help="s3://bucket/prefix; bỏ trống thì chỉ lưu local")
    parser.add_argument("--batch-size", type=int, default=4, help="Mẫu mỗi bước GPU; tích lũy gradient giữ batch hiệu dụng 16")
    parser.add_argument("--load-in-4bit", action="store_true", help="QLoRA: base NF4 4-bit, cho GPU 8 GB")
    args = parser.parse_args()

    import torch
    from peft import LoraConfig, get_peft_model
    from transformers import (AutoModelForCausalLM, AutoTokenizer, DataCollatorForSeq2Seq, Trainer,
                              TrainingArguments)

    tokenizer = AutoTokenizer.from_pretrained(args.base)
    rows = [json.loads(line) for line in args.train.read_text(encoding="utf-8").splitlines() if line.strip()]
    data = [tokenize_example(tokenizer, row["messages"], args.max_len) for row in rows]  # list = map-style dataset

    quant = None
    if args.load_in_4bit:  # adapter vẫn khớp base bf16/FP8 khi phục vụ: LoRA chỉ học phần cộng thêm trên cùng kiến trúc
        from transformers import BitsAndBytesConfig
        quant = BitsAndBytesConfig(load_in_4bit=True, bnb_4bit_quant_type="nf4", bnb_4bit_use_double_quant=True,
                                   bnb_4bit_compute_dtype=torch.bfloat16)
    model = AutoModelForCausalLM.from_pretrained(args.base, dtype=torch.bfloat16, device_map="auto",
                                                 quantization_config=quant)
    model.gradient_checkpointing_enable()
    model.enable_input_require_grads()
    model = get_peft_model(model, LoraConfig(
        r=args.rank, lora_alpha=2 * args.rank, lora_dropout=0.05, task_type="CAUSAL_LM",
        target_modules=["q_proj", "k_proj", "v_proj", "o_proj", "gate_proj", "up_proj", "down_proj"]))
    model.print_trainable_parameters()

    output = args.out / args.name
    trainer = Trainer(
        model=model,
        train_dataset=data,
        data_collator=DataCollatorForSeq2Seq(tokenizer, padding=True, label_pad_token_id=-100),
        args=TrainingArguments(
            output_dir=str(args.out / "_trainer" / args.name), num_train_epochs=args.epochs, learning_rate=args.lr,
            per_device_train_batch_size=args.batch_size, gradient_accumulation_steps=max(1, 16 // args.batch_size),
            lr_scheduler_type="cosine",
            warmup_steps=5, bf16=True, logging_steps=5, save_strategy="no", report_to=[], seed=42),
    )
    result = trainer.train()
    model.save_pretrained(output)  # adapter_config.json + adapter_model.safetensors: đúng định dạng vLLM nạp
    meta = {"name": args.name, "base_model": args.base, "rank": args.rank, "epochs": args.epochs, "lr": args.lr,
            "examples": len(rows), "load_in_4bit": args.load_in_4bit, "train_loss": result.training_loss,
            "loss_log": [(round(e["epoch"], 2), e["loss"]) for e in trainer.state.log_history if "loss" in e],
            "train_sha256": hashlib.sha256(args.train.read_bytes()).hexdigest()}
    (output / "train_meta.json").write_text(json.dumps(meta, indent=2), encoding="utf-8")
    if args.upload:
        upload(output, args.upload)
    print(json.dumps(meta))


if __name__ == "__main__":
    main()
