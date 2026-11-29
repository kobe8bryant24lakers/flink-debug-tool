#!/usr/bin/env python3
"""Real Flink -> isolated S3 bucket -> authenticated browser API -> decoded state.

Only Python's standard library is required. Creates and removes its own disposable
bucket; never lists, changes, or deletes an existing bucket. Credentials are read
from environment variables and are never printed.
"""
import argparse
import datetime
import hashlib
import hmac
import io
import json
import os
from pathlib import Path
import secrets
import socket
import subprocess
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
import zipfile


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--jar", required=True, type=Path)
    parser.add_argument("--base-url", help="Use an already-running server instead of spawning Java")
    parser.add_argument("--import-endpoint", help="MinIO endpoint reachable by the server/container")
    args = parser.parse_args()
    endpoint = os.environ["MINIO_ENDPOINT"].rstrip("/")
    access = os.environ["MINIO_ACCESS_KEY"]
    secret = os.environ["MINIO_SECRET_KEY"]
    bucket = "fdt-smoke-" + uuid.uuid4().hex[:16]
    created, uploaded, sessions = False, [], []
    token = os.environ.get("FLINK_DEBUG_TOKEN", secrets.token_hex(24))
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))

    def s3(method, key="", data=b""):
        now = datetime.datetime.now(datetime.timezone.utc)
        stamp, day = now.strftime("%Y%m%dT%H%M%SZ"), now.strftime("%Y%m%d")
        host = urllib.parse.urlsplit(endpoint).netloc
        path = "/" + bucket + ("/" + urllib.parse.quote(key, safe="/~") if key else "")
        digest = hashlib.sha256(data).hexdigest()
        headers = {"host": host, "x-amz-content-sha256": digest, "x-amz-date": stamp}
        canonical = "".join(k + ":" + v + "\n" for k, v in sorted(headers.items()))
        signed = ";".join(sorted(headers))
        request = "\n".join([method, path, "", canonical, signed, digest])
        scope = day + "/us-east-1/s3/aws4_request"
        signing = ("AWS4" + secret).encode()
        for part in (day, "us-east-1", "s3", "aws4_request"):
            signing = hmac.new(signing, part.encode(), hashlib.sha256).digest()
        string = "AWS4-HMAC-SHA256\n" + stamp + "\n" + scope + "\n" + hashlib.sha256(request.encode()).hexdigest()
        signature = hmac.new(signing, string.encode(), hashlib.sha256).hexdigest()
        headers["Authorization"] = "AWS4-HMAC-SHA256 Credential=" + access + "/" + scope + ", SignedHeaders=" + signed + ", Signature=" + signature
        req = urllib.request.Request(endpoint + path, data=data if method == "PUT" else None, headers=headers, method=method)
        try:
            with opener.open(req, timeout=30) as response:
                return response.read()
        except urllib.error.HTTPError as failure:
            raise RuntimeError("S3 operation failed with HTTP " + str(failure.code)) from None

    base = args.base_url
    process = None
    with tempfile.TemporaryDirectory(prefix="flink-server-smoke-") as temporary:
        work = Path(temporary)
        log = (work / "java.log").open("w+")

        def api(method, path, data=None, raw=False, authenticated=True, expected=200):
            headers = {"Content-Type": "application/octet-stream" if raw else "application/json"}
            if authenticated:
                headers["Authorization"] = "Bearer " + token
            body = data if raw else json.dumps(data).encode() if data is not None else None
            request = urllib.request.Request(base + path, data=body, headers=headers, method=method)
            try:
                with opener.open(request, timeout=120) as response:
                    status, content = response.status, response.read()
            except urllib.error.HTTPError as failure:
                status, content = failure.code, failure.read()
            assert status == expected, "API " + path.split("/")[-1] + " returned HTTP " + str(status) + ", expected " + str(expected)
            return json.loads(content) if content else None

        try:
            subprocess.run(["java", "-Dorg.slf4j.simpleLogger.defaultLogLevel=error", "-jar", str(args.jar.resolve()),
                            "--create-example", str(work / "savepoint")], stdout=log, stderr=log, check=True, timeout=180)
            if not base:
                with socket.socket() as listener:
                    listener.bind(("127.0.0.1", 0))
                    port = listener.getsockname()[1]
                base = "http://127.0.0.1:" + str(port)
                environment = dict(os.environ, FLINK_DEBUG_TOKEN=token)
                process = subprocess.Popen(["java", "-Xmx512m", "-Djava.awt.headless=true", "-jar", str(args.jar.resolve()),
                                            "--server", "--bind", "127.0.0.1", "--port", str(port), "--work-dir", str(work / "sessions")],
                                           env=environment, stdout=log, stderr=log)
            for _ in range(120):
                try:
                    if api("GET", "/api/health", authenticated=False)["status"] == "ok":
                        break
                except (OSError, AssertionError):
                    if process and process.poll() is not None:
                        raise RuntimeError("Browser server exited during startup")
                    time.sleep(0.25)
            else:
                raise RuntimeError("Browser server readiness timed out")
            api("POST", "/api/sessions", {}, authenticated=False, expected=401)
            s3("PUT")
            created = True
            for file in sorted((work / "savepoint").rglob("*")):
                if file.is_file():
                    key = "fixture/" + file.relative_to(work / "savepoint").as_posix()
                    s3("PUT", key, file.read_bytes())
                    uploaded.append(key)
            assert len(uploaded) > 1, "Fixture must exercise external state-file downloads"
            session = api("POST", "/api/sessions", {}, expected=201)["id"]
            sessions.append(session)
            route = "/api/sessions/" + session
            fake_jar = io.BytesIO()
            with zipfile.ZipFile(fake_jar, "w") as archive:
                archive.writestr("META-INF/MANIFEST.MF", "Manifest-Version: 1.0\r\n\r\n")
            api("POST", route + "/jars?name=business.jar", fake_jar.getvalue(), raw=True, expected=201)
            api("POST", route + "/jars?name=bad.jar", b"not a jar", raw=True, expected=400)
            api("POST", route + "/import", {"endpoint": args.import_endpoint or endpoint,
                "accessKey": access, "secretKey": secret, "bucket": bucket, "metadataKey": "fixture/",
                "region": "us-east-1", "originalPrefix": (work / "savepoint").as_uri()}, expected=202)
            for _ in range(240):
                state = api("GET", route)
                if state["status"] == "READY":
                    break
                assert state["status"] != "FAILED", "Snapshot import failed (details redacted)"
                time.sleep(0.25)
            else:
                raise RuntimeError("Snapshot import timed out")
            report = state["report"]
            assert report["operators"], "No operators returned"
            assert all(file["availability"] in ("PRESENT", "EMBEDDED") for file in report["files"])
            operator = report["operators"][0]
            query = {"operatorId": operator["operatorId"], "subtask": operator["subtasks"][0]["index"], "limit": 1, "offset": 0}
            rows, schemas, offsets = [], set(), []
            saw_incomplete = False
            for _ in range(30):
                page = api("POST", route + "/preview", query)
                rows.extend(page["entries"])
                schemas.update(item["name"] for item in page["schemas"])
                offsets.append(page["page"]["offset"])
                saw_incomplete |= not page["page"]["complete"]
                if not page["page"]["hasMore"]:
                    break
                assert page["page"]["nextOffset"] > query["offset"], "Pagination made no progress"
                query["offset"] = page["page"]["nextOffset"]
            else:
                raise AssertionError("Pagination did not terminate")
            assert {"order-count", "order-values", "order-map"} <= schemas
            assert any(row["stateName"] == "order-count" and row["key"] == "alice" and row["value"] == "12" for row in rows)
            assert any(row["stateName"] == "order-map" and row["key"] == "alice" and row["mapKey"] == "last" and row["value"] == "5" for row in rows)
            counts = api("POST", route + "/preview", dict(query, offset=0, stateName="order-count", keyContains="alice"))
            assert counts["page"]["complete"] and len(counts["entries"]) == 1 and counts["entries"][0]["value"] == "12"
            filtered = api("POST", route + "/preview", dict(query, offset=0, stateName="order-map", keyContains="bob", mapKeyContains="last"))
            assert len(filtered["entries"]) == 1 and filtered["entries"][0]["value"] == "3"
            assert not filtered["page"]["hasMore"] and filtered["page"]["complete"]
            api("DELETE", route, expected=204)
            sessions.remove(session)
            api("GET", route, expected=404)
            # Also open a real incremental RocksDB checkpoint inside the packaged JRE/container.
            native = work / "incremental"
            subprocess.run(["java", "--class-path", str(args.jar.resolve()),
                            "scripts/fixtures/IncrementalFixture.java", str(native)],
                           stdout=log, stderr=log, check=True, timeout=120)
            native_objects = 0
            for file in sorted(native.rglob("*")):
                if file.is_file():
                    key = "native/" + file.relative_to(native).as_posix()
                    s3("PUT", key, file.read_bytes())
                    uploaded.append(key)
                    native_objects += 1
            assert native_objects > 3, "Incremental fixture must include real SST and manifest objects"
            native_id = api("POST", "/api/sessions", {}, expected=201)["id"]
            sessions.append(native_id)
            native_route = "/api/sessions/" + native_id
            api("POST", native_route + "/import", {"endpoint": args.import_endpoint or endpoint,
                "accessKey": access, "secretKey": secret, "bucket": bucket, "metadataKey": "native/",
                "region": "us-east-1", "originalPrefix": native.as_uri()}, expected=202)
            for _ in range(240):
                native_state = api("GET", native_route)
                if native_state["status"] == "READY":
                    break
                assert native_state["status"] != "FAILED", "Incremental snapshot import failed"
                time.sleep(0.25)
            else:
                raise RuntimeError("Incremental snapshot import timed out")
            assert all(file["availability"] in ("PRESENT", "EMBEDDED") for file in native_state["report"]["files"])
            native_op = native_state["report"]["operators"][0]
            native_query = {"operatorId": native_op["operatorId"], "subtask": 0, "limit": 1, "offset": 0}
            native_rows, native_pages = [], 0
            for _ in range(20):
                result = api("POST", native_route + "/preview", native_query)
                assert result["page"]["complete"], "Incremental checkpoint did not decode completely"
                assert result["page"]["scanned"] <= 2, "Forward paging rescanned previous rows"
                native_rows.extend(result["entries"])
                native_pages += 1
                if not result["page"]["hasMore"]:
                    break
                assert result["page"]["nextOffset"] > native_query["offset"]
                native_query["offset"] = result["page"]["nextOffset"]
            else:
                raise AssertionError("Incremental pagination did not terminate")
            assert len(native_rows) == 6
            assert len({(row["stateName"], row["key"], row["mapKey"], str(row["timerTimestamp"])) for row in native_rows}) == 6
            assert all(row["decodeStatus"].startswith("DECODED:") for row in native_rows)
            assert any(row["stateName"] == "messages" and row["key"] == "alice" and row["value"] == "hello-alice" for row in native_rows)
            assert any(row["stateName"] == "order-map" and row["key"] == "bob" and row["value"] == "3" for row in native_rows)
            timers = api("POST", native_route + "/preview", dict(native_query, offset=0,
                timerFrom=1699999999999, timerTo=1700000000001))
            assert len(timers["entries"]) == 1 and timers["entries"][0]["key"] == "alice"
            assert str(timers["entries"][0]["timerTimestamp"]) == "1700000000000"
            assert timers["entries"][0]["timerType"] == "EVENT_TIME"
            assert timers["page"]["complete"] and not timers["page"]["hasMore"]
            api("DELETE", native_route, expected=204)
            sessions.remove(native_id)
            print(json.dumps({"result": "PASS", "objects": len(uploaded), "operators": len(report["operators"]),
                              "schemas": sorted(schemas), "decodedRows": len(rows), "pages": len(offsets),
                              "unfilteredIncomplete": saw_incomplete,
                              "incremental": {"objects": native_objects, "decodedRows": len(native_rows), "pages": native_pages},
                              "checks": ["authentication", "jar-upload", "invalid-jar", "real-minio-download", "file-integrity", "decoded-values", "filtered-pagination", "rocksdb-jni", "forward-cursor", "timer-filter", "session-close"]}))
        finally:
            if base:
                for session in sessions:
                    try:
                        api("DELETE", "/api/sessions/" + session, expected=204)
                    except Exception:
                        pass
            if process:
                process.terminate()
                try:
                    process.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait(timeout=10)
            if created:
                for key in reversed(uploaded):
                    s3("DELETE", key)
                s3("DELETE")
            log.close()


if __name__ == "__main__":
    main()
