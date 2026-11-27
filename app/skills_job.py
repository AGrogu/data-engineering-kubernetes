"""Kubernetes adaptation of the author's homework 3; keep filtering/counting unchanged."""
import argparse
import csv
import hashlib
import io
import json
import math
import os
import resource
import sys
import time
from collections import Counter
from itertools import combinations
from pathlib import Path

import boto3
from botocore.config import Config


def s3_client():
    return boto3.client(
        "s3", endpoint_url=os.environ.get("S3_ENDPOINT", "http://rustfs:9000"),
        aws_access_key_id=os.environ["AWS_ACCESS_KEY_ID"],
        aws_secret_access_key=os.environ["AWS_SECRET_ACCESS_KEY"],
        region_name="us-east-1", config=Config(signature_version="s3v4", s3={"addressing_style": "path"}),
    )


def bucket():
    return os.environ.get("S3_BUCKET", "hh-lake")


def read_source(uri):
    if uri.startswith("s3://"):
        b, key = uri[5:].split("/", 1)
        return io.TextIOWrapper(s3_client().get_object(Bucket=b, Key=key)["Body"], encoding="utf-8-sig", newline="")
    return open(uri, encoding="utf-8-sig", newline="")


def write_json(uri, value):
    content = json.dumps(value, ensure_ascii=False, indent=2).encode()
    if uri.startswith("s3://"):
        b, key = uri[5:].split("/", 1)
        s3_client().put_object(Bucket=b, Key=key, Body=content, ContentType="application/json")
    else:
        Path(uri).parent.mkdir(parents=True, exist_ok=True)
        Path(uri).write_bytes(content)


def stats(start):
    result = {"elapsed_seconds": round(time.monotonic() - start, 4),
              "peak_rss_mib": round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024, 3)}
    for name in ["memory.peak", "memory.current", "memory.max", "memory.events"]:
        p = Path("/sys/fs/cgroup") / name
        if p.exists():
            result["cgroup_" + name] = p.read_text().strip()
    return result


def calculate(args):
    started = time.monotonic()
    totals = {size: Counter() for size in (1, 2, 3)}
    rows = selected = with_skills = 0
    # Same rules as original/mapreduce.py. Read one record at a time;
    # summing Counters is associative, so chunk boundaries do not alter counts.
    with read_source(args.input) as stream:
        for row in csv.DictReader(stream):
            rows += 1
            if row["role"] != "Программист, разработчик" or "python" not in (row["name"] or "").lower():
                continue
            selected += 1
            skills = sorted({s.strip() for s in (row["key_skills"] or "").split(";") if s.strip()})
            if not skills:
                continue
            with_skills += 1
            for size in (1, 2, 3):
                totals[size].update(combinations(skills, size))
    ordered = sorted(totals[2].items(), key=lambda item: (-item[1], item[0]))
    summary = {"input": args.input, "rows": rows, "selected": selected, "with_skills": with_skills,
               "unique": {str(size): len(total) for size, total in totals.items()},
               "top10_pairs": [{"skills": list(pair), "count": count} for pair, count in ordered[:10]],
               **stats(started)}
    print(json.dumps(summary, ensure_ascii=False, indent=2), flush=True)
    if args.output:
        # Save ALL partial counts, not merely a partial top 10.
        write_json(args.output, {"summary": summary, "pairs": [[list(pair), count] for pair, count in ordered]})


def prepare(args):
    """Split CSV on RECORD boundaries; quoted multiline descriptions remain intact."""
    started = time.monotonic()
    client = s3_client()
    try:
        client.head_bucket(Bucket=bucket())
    except client.exceptions.ClientError as exc:
        if exc.response["Error"]["Code"] not in ("404", "NoSuchBucket", "NotFound"):
            raise
        client.create_bucket(Bucket=bucket())
    digest = hashlib.sha256()
    with open(args.input, "rb") as source:
        for block in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(block)
    client.upload_file(args.input, bucket(), "it_vacancies_2024.csv")
    target = Path("/tmp/parts")
    target.mkdir(exist_ok=True)
    paths = [target / f"part-{i}.csv" for i in range(args.parts)]
    handles = [p.open("w", encoding="utf-8", newline="") for p in paths]
    counts = [0] * args.parts
    try:
        with open(args.input, encoding="utf-8-sig", newline="") as source:
            reader = csv.DictReader(source)
            writers = [csv.DictWriter(h, fieldnames=reader.fieldnames) for h in handles]
            for writer in writers:
                writer.writeheader()
            for index, row in enumerate(reader):
                part = index % args.parts
                writers[part].writerow(row)
                counts[part] += 1
    finally:
        for handle in handles:
            handle.close()
    for index, path in enumerate(paths):
        client.upload_file(str(path), bucket(), f"parts/part-{index}.csv")
    manifest = {"source_bytes": Path(args.input).stat().st_size, "sha256": digest.hexdigest(),
                "parts": args.parts, "rows_per_part": counts, "total_rows": sum(counts), **stats(started)}
    write_json(f"s3://{bucket()}/input-manifest.json", manifest)
    print(json.dumps(manifest, ensure_ascii=False, indent=2), flush=True)


def merge(args):
    started = time.monotonic()
    counts = Counter()
    rows = selected = with_skills = 0
    for index in range(args.parts):
        with read_source(f"s3://{bucket()}/partials/part-{index}.json") as source:
            part = json.load(source)
        for pair, count in part["pairs"]:
            counts[tuple(pair)] += count
        rows += part["summary"]["rows"]
        selected += part["summary"]["selected"]
        with_skills += part["summary"]["with_skills"]
    ordered = sorted(counts.items(), key=lambda item: (-item[1], item[0]))
    result = {"rows": rows, "selected": selected, "with_skills": with_skills,
              "unique_pairs": len(counts),
              "top10_pairs": [{"skills": list(pair), "count": count} for pair, count in ordered[:10]],
              **stats(started)}
    expected = json.loads(Path("/app/expected_top10.json").read_text())
    result["matches_homework3"] = result["top10_pairs"] == expected
    write_json(f"s3://{bucket()}/results/kubernetes-top10.json", result)
    print(json.dumps(result, ensure_ascii=False, indent=2), flush=True)
    if not result["matches_homework3"]:
        raise SystemExit("Top 10 differs from homework 3")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", choices=["calculate", "prepare", "merge"])
    parser.add_argument("--input", default="/input/it_vacancies_2024.csv")
    parser.add_argument("--output")
    parser.add_argument("--parts", type=int, default=4)
    args = parser.parse_args()
    if args.mode == "calculate" and os.environ.get("JOB_COMPLETION_INDEX") is not None:
        index = int(os.environ["JOB_COMPLETION_INDEX"])
        args.input = f"s3://{bucket()}/parts/part-{index}.csv"
        args.output = f"s3://{bucket()}/partials/part-{index}.json"
    {"calculate": calculate, "prepare": prepare, "merge": merge}[args.mode](args)


if __name__ == "__main__":
    main()
