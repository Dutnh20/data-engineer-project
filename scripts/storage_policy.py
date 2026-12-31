"""Generate MinIO IAM policy documents for pre-provisioned edAI batch buckets."""

import argparse
import json

# Each stage can read its input and verify its own output. Feature writes are prefix scoped.
STAGES = {
    "publisher": (["source-department"], "source-department/*"),
    "bronze-job": (["source-department", "bronze"], "bronze/*"),
    "silver-job": (["bronze", "silver"], "silver/*"),
    "gold-job": (["silver", "gold"], "gold/*"),
    "feat-job": (["gold"], "gold/_features/*"),
    "validator": (["bronze", "silver", "gold"], None),
}


def policy(stage):
    """Allow listing and reading the named buckets, with cleanup only for Spark output."""
    inputs, output = STAGES[stage]
    arns = ["arn:aws:s3:::" + b for b in inputs]
    rules = [{"Effect": "Allow", "Action": ["s3:ListBucket", "s3:GetBucketLocation"], "Resource": arns},
             {"Effect": "Allow", "Action": ["s3:GetObject"], "Resource": [a + "/*" for a in arns]}]
    if output:
        actions = ["s3:PutObject", "s3:AbortMultipartUpload", "s3:ListMultipartUploadParts"]
        if stage in ("silver-job", "gold-job", "feat-job"):
            actions.append("s3:DeleteObject")
        rules.append({"Effect": "Allow", "Action": actions, "Resource": ["arn:aws:s3:::" + output]})
    if stage == "gold-job":
        rules.append({"Effect": "Deny", "Action": ["s3:PutObject", "s3:DeleteObject", "s3:AbortMultipartUpload"],
                      "Resource": ["arn:aws:s3:::gold/_features/*"]})
    return {"Version": "2012-10-17", "Statement": rules}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("stage", choices=STAGES)
    print(json.dumps(policy(parser.parse_args().stage), indent=2))
