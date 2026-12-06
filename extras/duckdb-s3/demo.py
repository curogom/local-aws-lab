"""Deterministic DuckDB lab. No cloud data or persistent AWS credentials."""
import argparse
import configparser
import json
import re
import signal
import ssl
import subprocess
import tempfile
import time
import urllib.error
import urllib.request
from pathlib import Path
from uuid import uuid4

import duckdb

DATE = "2026-11-15"
EXPECTED = [(p, n, 33) for p, n in (("android", 50), ("ios", 49), ("web", 50))]
VERSION = "1.0.490"


def sql(value):
    return "'" + str(value).replace("'", "''") + "'"


def need(condition, detail):
    if not condition:
        raise RuntimeError(detail)


def query(source, hive=False):
    option = ", hive_partitioning=true" if hive else ""
    return f"""
    SELECT platform, count(*) AS synthetic_failed_rows,
           count(DISTINCT event_id) AS distinct_failed_events
    FROM read_parquet({sql(source)}{option})
    WHERE day = DATE '{DATE}' AND status = 'failed'
    GROUP BY platform ORDER BY platform
    """


def generate(db, temp):
    db.execute("""
    CREATE TABLE events AS
    WITH base AS (
        SELECT i AS event_id, DATE '2026-10-01' + (i // 10000)::INTEGER AS day,
               ['android', 'ios', 'web'][1 + (i % 3)] AS platform,
               CASE WHEN i % 101 = 0 THEN 'failed' ELSE 'ok' END AS status,
               100 + (i * 13) % 1900 AS latency_ms,
               repeat(md5(i::VARCHAR), 4) AS payload
        FROM range(600000) AS t(i)
    )
    SELECT * FROM base
    UNION ALL SELECT * FROM base WHERE event_id % 202 = 0
    """)
    single, daily = temp / "events.parquet", temp / "daily"
    db.execute(f"COPY (SELECT * FROM events ORDER BY day, event_id) TO {sql(single)} "
               "(FORMAT parquet, COMPRESSION zstd, ROW_GROUP_SIZE 100000)")
    db.execute(f"COPY events TO {sql(daily)} (FORMAT parquet, COMPRESSION zstd, PARTITION_BY (day))")
    parts = sorted(daily.glob("*/*.parquet"))
    need(len(parts) == 60, "expected 60 date partitions")
    need(db.execute("SELECT count(*), count(DISTINCT event_id) FROM events").fetchone()
         == (602971, 600000), "fixture counts changed")
    for statement in (query(single), query(daily / "*" / "*.parquet", True)):
        need(db.execute(statement).fetchall() == EXPECTED, "local results do not match expected")
    return single, daily, parts


def s3_demo(db, temp, args, single, daily, parts):
    from boto3.session import Session
    from botocore.config import Config

    def docker(*command, check=True):
        return subprocess.run(
            ["docker", "--host", f"unix://{args.docker_socket.expanduser()}", *command],
            capture_output=True, text=True, timeout=40, check=check)

    image_id = docker("image", "inspect", "--format", "{{.Id}}", args.s3_image).stdout.strip()
    need(re.fullmatch(r"sha256:[0-9a-f]{64}", image_id), "invalid local image ID")
    run_id = uuid4().hex
    label = "local-aws-lab.duckdb-run"
    name = "duckdb-s3-" + run_id[:12]
    cid_file = temp / "container-id"
    try:
        docker("run", "--pull", "never", "-d", "--name", name, "--cidfile", str(cid_file),
               "--label", f"{label}={run_id}", "--memory=2g", "-p", "127.0.0.1::9298", image_id)
        container = cid_file.read_text().strip()
        bind = docker("port", container, "9298/tcp").stdout.strip()
        need(re.fullmatch(r"127\.0\.0\.1:[0-9]{1,5}", bind), "non-loopback binding rejected")
        endpoint = "https://" + bind
        ca, creds = temp / "ca.pem", temp / "emulator_credentials"
        runtime = "/home/emulator/.aws/emulator/9298/"
        for _ in range(35):
            ready = all(docker("cp", f"{container}:{runtime}{p.name}", str(p), check=False).returncode == 0
                        for p in (ca, creds))
            if ready:
                creds.chmod(0o600)
                opener = urllib.request.build_opener(
                    urllib.request.ProxyHandler({}),
                    urllib.request.HTTPSHandler(context=ssl.create_default_context(cafile=str(ca))),
                )
                try:
                    with opener.open(endpoint + "/__admin/health", timeout=2) as res:
                        if res.status == 200:
                            break
                except (OSError, urllib.error.URLError):
                    pass
            time.sleep(1)
        else:
            raise RuntimeError("emulator health check timed out")
        version = docker("exec", container, "rpm", "-q", "--qf", "%{VERSION}", "aws-emulator").stdout
        need(version == VERSION, f"expected emulator {VERSION}")
        cfg = configparser.ConfigParser(interpolation=None)
        cfg.read(creds)
        entry = cfg["default"] if cfg.has_section("default") else cfg[cfg.sections()[0]]
        key, secret = entry["aws_access_key_id"], entry["aws_secret_access_key"]
        token = entry.get("aws_session_token")
        client = Session(aws_access_key_id=key, aws_secret_access_key=secret,
                         aws_session_token=token, region_name="us-east-1").client(
            "s3", endpoint_url=endpoint, verify=str(ca),
            config=Config(proxies={}, signature_version="s3v4", s3={"addressing_style": "path"},
                          request_checksum_calculation="when_required",
                          response_checksum_validation="when_required",
                          retries={"total_max_attempts": 1}, connect_timeout=4, read_timeout=10))
        bucket = "duckdb-lab-" + run_id[:12]
        client.create_bucket(Bucket=bucket)

        def upload(path, object_key):
            with path.open("rb") as body:
                client.put_object(Bucket=bucket, Key=object_key, Body=body)

        object_key = "events.parquet"
        upload(single, object_key)
        length = single.stat().st_size
        need(client.head_object(Bucket=bucket, Key=object_key)["ContentLength"] == length, "HEAD size mismatch")
        partial = client.get_object(Bucket=bucket, Key=object_key, Range="bytes=0-3")
        with partial["Body"] as body:
            need(body.read() == b"PAR1", "invalid Parquet header")
        need(partial["ContentRange"] == f"bytes 0-3/{length}", "range header mismatch")

        if args.httpfs_extension:
            db.execute("LOAD " + sql(args.httpfs_extension.resolve(strict=True)))
        else:
            db.execute("INSTALL httpfs")
            db.execute("LOAD httpfs")
        db.execute("SET ca_cert_file=" + sql(ca))
        db.execute("SET enable_server_cert_verification=true")
        db.execute("SET redact_http_logs=true")
        db.execute("SET http_proxy=''")
        prefix = f"s3://{bucket}/"
        options = {"KEY_ID": key, "SECRET": secret, "REGION": "us-east-1",
                   "ENDPOINT": bind, "URL_STYLE": "path", "SCOPE": prefix}
        if token:
            options["SESSION_TOKEN"] = token
        selector = ", ".join(f"{k} {sql(v)}" for k, v in options.items())
        try:
            db.execute("CREATE TEMP SECRET lab_s3 (TYPE s3, PROVIDER config, USE_SSL true, " + selector + ")")
        except duckdb.Error:
            raise RuntimeError("temporary S3 credential configuration failed") from None
        try:
            db.execute("CALL enable_logging('HTTP', storage='memory', storage_buffer_size=0)")
            plan = db.execute("EXPLAIN ANALYZE " + query(prefix + object_key)).fetchone()[1]
            http = db.execute("SELECT request.type,response.status,count(*) FROM duckdb_logs_parsed('HTTP') "
                              "GROUP BY ALL ORDER BY ALL").fetchall()
            need(any(method == "GET" and status == "PartialContent_206" for method, status, _ in http),
                 "DuckDB range reads were not observed")
            need(db.execute(query(prefix + object_key)).fetchall() == EXPECTED, "single S3 object mismatch")
            for path in parts:
                upload(path, "daily/" + path.relative_to(daily).as_posix())
            need(len(client.list_objects_v2(Bucket=bucket, Prefix="daily/").get("Contents", [])) == 60,
                 "expected 60 S3 partition objects")
            need(db.execute(query(prefix + "daily/*/*.parquet", True)).fetchall() == EXPECTED,
                 "partitioned S3 result mismatch")
        except duckdb.Error:
            raise RuntimeError("DuckDB could not query the isolated S3 emulator") from None
        return {"emulator": version, "single_bytes": length, "signed_head_and_range": "PASS",
                "s3_partition_objects": 60, "duckdb_http_first_query": http,
                "received": [line.strip(" │\t") for line in plan.splitlines() if "in:" in line]}
    finally:
        probe = docker("container", "inspect", name, check=False)
        if probe.returncode == 0:
            row = json.loads(probe.stdout)[0]
            need(row["Config"]["Labels"].get(label) == run_id, "container ownership mismatch")
            docker("rm", "-f", row["Id"])
        elif not ("No such container:" in probe.stderr or "No such object:" in probe.stderr):
            raise RuntimeError("could not verify cleanup of the lab container")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--s3-image", help="local image built by part5/build.sh; optional")
    parser.add_argument("--docker-socket", type=Path, default=Path.home() / ".docker/run/docker.sock")
    parser.add_argument("--httpfs-extension", type=Path, help="optional offline signed extension")
    args = parser.parse_args()

    def interrupt(signum, _frame):
        raise SystemExit(128 + signum)

    signal.signal(signal.SIGTERM, interrupt)
    with tempfile.TemporaryDirectory(prefix="duckdb-s3-") as temp, duckdb.connect(
            config={"threads": "4", "autoload_known_extensions": "false",
                    "autoinstall_known_extensions": "false", "allow_unsigned_extensions": "false"}) as db:
        temp = Path(temp)
        single, daily, parts = generate(db, temp)
        result = {"duckdb": duckdb.__version__, "date": DATE, "synthetic_failed_rows": 149,
                  "distinct_failed_events": 99, "intentional_repeat_rows": 50,
                  "per_platform_rows_and_events": EXPECTED, "local": "PASS"}
        if args.s3_image:
            result["s3"] = s3_demo(db, temp, args, single, daily, parts)
    print(json.dumps(result, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
