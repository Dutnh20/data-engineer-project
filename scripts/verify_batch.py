"""Run the batch release check on fresh, isolated S3 storage with per-stage identities."""

import json
import os
import secrets
import subprocess
import time
import uuid

from scripts.storage_policy import policy, STAGES

GEN = "edai/rc-generator:local"
SPARK = "edai/rc-spark:local"
STORE = "pgsty/silo:RELEASE.2026-10-18T00-00-00Z"


def docker(*args, env=None, stdin=None, timeout=900):
    """Keep credentials out of the host command line and suppress successful job logs."""
    result = subprocess.run(["docker", *args], env={**os.environ, **(env or {})}, input=stdin.encode() if stdin else None,
                            capture_output=True, timeout=timeout)
    if result.returncode:
        message = (result.stdout + result.stderr)[-3000:].decode("utf8", errors="replace")
        if stdin:
            message = "Failed to initialize the isolated store (credential-bearing input suppressed)"
        for value in (env or {}).values():
            message = message.replace(value, "[redacted]")
        raise RuntimeError(message)
    return result.stdout.decode("utf8", errors="replace").strip()


def cleanup(name):
    """Remove only this check's labelled containers, even after a client timeout."""
    ids = docker("ps", "-aq", "--filter", "label=edai.check=" + name, "--filter", "network=" + name).split()
    if ids:
        docker("rm", "-f", "-v", *ids)
    docker("network", "rm", name)


def run():
    """Require full publication, independent validation, least privilege and repeatable feature reads."""
    docker("image", "inspect", "--format", "{{.Id}}", GEN, SPARK, STORE)
    name = "edai-verify-" + uuid.uuid4().hex[:12]
    passwords = {user: secrets.token_hex(24) for user in STAGES}
    timings = {}

    def job(stage, image, *args):
        started = time.monotonic()
        print("Running", stage, args[0], flush=True)
        env = {"AWS_ACCESS_KEY_ID": stage, "AWS_SECRET_ACCESS_KEY": passwords[stage]} if stage else {}
        opts = [arg for key in env for arg in ("-e", key)]
        out = docker("run", "--pull", "never", "--rm", "--network", name, "--label", "edai.check=" + name, *opts, "-e", "S3_ENDPOINT_URL=http://minio:9000",
                     "-e", "AWS_EC2_METADATA_DISABLED=true", "--entrypoint", args[0], image, *args[1:], env=env)
        timings.setdefault(stage, []).append(round(time.monotonic() - started, 2))
        return out

    docker("network", "create", "--internal", name)
    try:
        container = docker("run", "-d", "--rm", "--network", name, "--label", "edai.check=" + name, "--network-alias", "minio",
                           "-e", "MINIO_ROOT_USER=edaiadmin", "-e", "MINIO_ROOT_PASSWORD", STORE, "server", "/data",
                           env={"MINIO_ROOT_PASSWORD": secrets.token_hex(24)})
        setup = ['set -eu', 'for i in $(seq 1 60); do curl -fs http://localhost:9000/minio/health/ready && break; sleep 1; done',
                 'mc alias set local http://localhost:9000 edaiadmin "$MINIO_ROOT_PASSWORD" >/dev/null',
                 'mc mb local/source-department local/bronze local/silver local/gold']
        for user in STAGES:
            setup.extend([f"echo '{json.dumps(policy(user))}' > /tmp/permissions.json",
                          f"mc admin policy create local {user} /tmp/permissions.json",
                          f"mc admin user add local {user} {passwords[user]} >/dev/null",
                          f"mc admin policy attach local {user} --user {user}"])
        docker("exec", "-i", container, "sh", stdin="\n".join(setup) + "\n")
        job("publisher", GEN, "sh", "-ec", "python -m edai_generator offline --out /data/smoke && "
            "python -m edai_generator validate --checksums --chunks 4 --out /data/smoke && "
            "python -m edai_generator upload --out /data/smoke --prefix synthetic/smoke")
        job("bronze-job", GEN, "python", "-m", "pipelines.dp1_source_to_bronze", "--source-prefix",
            "synthetic/smoke", "--dataset-version", "rc1", "--out", "/data/bronze")
        job("validator", GEN, "python", "-c", """
import os, boto3
from botocore.exceptions import ClientError
s3 = boto3.client("s3", endpoint_url=os.environ["S3_ENDPOINT_URL"], region_name="us-east-1")
for method, kwargs in [(s3.put_object, dict(Bucket="bronze", Key="forbidden", Body=b"x")),
                       (s3.list_objects_v2, dict(Bucket="source-department"))]:
    try:
        method(**kwargs)
    except ClientError as e:
        if e.response['ResponseMetadata']['HTTPStatusCode'] != 403:
            raise
    else:
        raise RuntimeError("Unexpected permission granted")
""")
        commands = {"silver": ("dp2_bronze_to_silver", "bronze"), "gold": ("dp3_silver_to_gold", "silver"),
                    "feat": ("feat_customer_orders", "gold")}
        for zone in ("bronze", "silver", "gold", "feat"):
            if zone in commands:
                script, parent = commands[zone]
                cmd = (zone + "-job", SPARK, "/opt/spark/bin/spark-submit", "--master", "local[3]",
                       "--driver-memory", "2g", f"/opt/app/spark_jobs/{script}.py", f"--{parent}-version",
                       "rc1", f"--{zone}-version", "rc1", "--out", "/data/" + zone, "--shuffle-partitions", "4")
                job(*cmd)
            job("validator", SPARK, "python3", "-m", "spark_jobs.validate_zone", "--zone", zone, "--version", "rc1")
        # A restart must preserve both the publication marker and the scoped accounts.
        docker("restart", container)
        docker("exec", container, "sh", "-ec", setup[1] + "; curl -fs http://localhost:9000/minio/health/ready")
        job(*cmd)
        job("validator", SPARK, "python3", "-m", "spark_jobs.validate_zone", "--zone", "feat", "--version", "rc1")
        print(json.dumps({"passed": True, "seconds": timings}))
    finally:
        cleanup(name)


if __name__ == "__main__":
    run()
