"""Object-storage side of the job: immutable frames, a versioned manifest, then the pointer.

Layout (PREFIX = gfswave/0p25/v1 -- the version segment changes whenever the encoding or
layout changes, so an immutable key is never rewritten with different bytes; every function takes a
`prefix`, default PREFIX: the ECMWF job publishes the same layout under ECMWF_PREFIX, plan section 43):
  <PREFIX>/<RUN>/<field>/f<HHH>.png                 full 1440x721      (immutable)
  <PREFIX>/<RUN>/half/<field>/f<HHH>.png            361x720 subsample  (immutable)
  <PREFIX>/<RUN>/manifest-<published>.json          one per publish    (immutable)
  <PREFIX>/<RUN>/partial-<published>.json           partial builds; NEVER pointed to
  <PREFIX>/latest.json  -> {run, manifest, complete: true, ...}  (max-age=300, written LAST)
  <PREFIX>/failed/<RUN>.json                        attempt log for a cycle that failed to build
RUN = YYYYMMDDHH (UTC cycle). The pointer only ever names a COMPLETE run.
"""
import json
import re
import time

PREFIX = "gfswave/0p25/v1"
IMMUTABLE = "public, max-age=31536000, immutable"
POINTER = "public, max-age=300"
DELETE_BATCH = 250                     # keys per DeleteObjects call (the API limit is 1,000)
ECMWF_PREFIX = "ecmwf/0p25/v1"
GLWU_PREFIX = "glwu/v1"                 # the Great Lakes frames (plan section 50)
GFSWINDS_PREFIX = "gfswave/winds/v1"    # the GFS stations' winds from the spectra archive (plan section 53)
NWPS_PREFIX = "nwps/v1"                 # the NWPS forecast tables (plan section 59)
GFSSPEC_PREFIX = "gfswave/spectral/v1"  # the GFS stations' own swell split from the spectra (plan section 77)
RADAR_PREFIX = "radar/v1"               # the radar frames (plan section 85)
RRFS_PREFIX = "rrfs/v1"                 # NOAA RRFS station winds + cell series (plan section 99)
LATEST_KEY = f"{PREFIX}/latest.json"


def latest_key(prefix=PREFIX):
    return f"{prefix}/latest.json"


def run_key(run_dt):
    return run_dt.strftime("%Y%m%d%H")


def frame_key(run, field, step, half=False, prefix=PREFIX):
    return f"{prefix}/{run}/{'half/' if half else ''}{field}/f{step:03d}.png"


def manifest_key(run, published_utc, complete=True, prefix=PREFIX):
    stamp = published_utc.replace("-", "").replace(":", "")
    return f"{prefix}/{run}/{'manifest' if complete else 'partial'}-{stamp}.json"


def stats_key(run, published_utc, prefix=PREFIX):
    stamp = published_utc.replace("-", "").replace(":", "")
    return f"{prefix}/{run}/stats-{stamp}.json"


def files_template(run, prefix=PREFIX):
    """Client builds frame URLs from this: {res} is "" (full) or "half/", {field}, {step:03d}."""
    return f"{prefix}/{run}/{{res}}{{field}}/f{{step:03d}}.png"


def failed_key(run, prefix=PREFIX):
    return f"{prefix}/failed/{run}.json"


def _is_missing(exc):
    code = getattr(exc, "response", {}).get("Error", {}).get("Code", "") if hasattr(exc, "response") else ""
    return code in ("NoSuchKey", "404", "NotFound") or exc.__class__.__name__ in ("NoSuchKey", "KeyError")


class Store:
    """Thin wrapper over an S3-compatible client (boto3 for R2; a fake in tests)."""

    def __init__(self, client, bucket):
        self.client, self.bucket = client, bucket

    def put(self, key, body, content_type, cache_control):
        self.client.put_object(Bucket=self.bucket, Key=key, Body=body,
                               ContentType=content_type, CacheControl=cache_control)

    def get_json(self, key):
        """Parsed JSON, or None ONLY when the key does not exist. Other errors propagate."""
        try:
            r = self.client.get_object(Bucket=self.bucket, Key=key)
        except Exception as exc:                             # noqa: BLE001
            if _is_missing(exc):
                return None
            raise
        return json.loads(r["Body"].read().decode("utf-8"))

    def list_keys(self, prefix):
        keys, token = [], None
        while True:
            kw = {"Bucket": self.bucket, "Prefix": prefix}
            if token:
                kw["ContinuationToken"] = token
            r = self.client.list_objects_v2(**kw)
            keys += [o["Key"] for o in r.get("Contents", [])]
            token = r.get("NextContinuationToken") if r.get("IsTruncated") else None
            if not token:
                return keys

    def list_level(self, prefix):
        """(folder names, keys) directly under `prefix` (which ends in "/"): ListObjectsV2 with Delimiter "/", one billed
        R2 Class A call per 1,000 entries instead of one per 1,000 keys below them (plan section 108e). A client that
        ignores Delimiter (the tests' fakes) answers with every key below: the same two answers are derived from them."""
        names, keys, token = set(), set(), None
        while True:
            kw = {"Bucket": self.bucket, "Prefix": prefix, "Delimiter": "/"}
            if token:
                kw["ContinuationToken"] = token
            r = self.client.list_objects_v2(**kw)
            for cp in r.get("CommonPrefixes") or []:
                name = cp["Prefix"][len(prefix):].split("/", 1)[0]
                if name:
                    names.add(name)
            for o in r.get("Contents") or []:
                rest = o["Key"][len(prefix):]
                if "/" in rest:
                    names.add(rest.split("/", 1)[0])
                elif rest:
                    keys.add(o["Key"])
            token = r.get("NextContinuationToken") if r.get("IsTruncated") else None
            if not token:
                return sorted(names), sorted(keys)

    def list_dirs(self, prefix):
        """The folder names directly under `prefix` (list_level)."""
        return self.list_level(prefix)[0]

    def list_runs(self, prefix=PREFIX):
        """{run: has_manifest} for every run prefix present."""
        runs = {}
        for k in self.list_keys(prefix + "/"):
            rest = k[len(prefix) + 1:]
            name = rest.split("/", 1)[0]
            if name.isdigit() and len(name) == 10:
                runs.setdefault(name, False)
                if rest.startswith(f"{name}/manifest-"):
                    runs[name] = True
        return runs

    def delete_keys(self, keys, what="keys"):
        # DeleteObjects takes 1,000 keys at most; R2 answered a 1,000-key call too slowly on 2026-11-03 (five 60-s read
        # time-outs in a row, after the points run was live), so the batches are smaller
        for i in range(0, len(keys), DELETE_BATCH):
            batch = [{"Key": k} for k in keys[i:i + DELETE_BATCH]]
            r = self.client.delete_objects(Bucket=self.bucket, Delete={"Objects": batch, "Quiet": True})
            if r.get("Errors"):
                raise RuntimeError(f"delete errors under {what}: {r['Errors'][:3]}")
        return len(keys)

    def delete_prefix(self, prefix):
        return self.delete_keys(self.list_keys(prefix), prefix)


def publish_frame(store, run, field, step, encoded, prefix=PREFIX):
    """The frame's PNGs, one per resolution the field publishes (encode.FIELDS[...]["resolutions"])."""
    if "full" in encoded:
        store.put(frame_key(run, field, step, prefix=prefix), encoded["full"], "image/png", IMMUTABLE)
    if "half" in encoded:
        store.put(frame_key(run, field, step, half=True, prefix=prefix), encoded["half"], "image/png", IMMUTABLE)


def publish_manifest(store, run, manifest, stats=None, prefix=PREFIX):
    """Write the (slim) manifest under a fresh immutable key, its stats sidecar first; flip the
    pointer ONLY for a complete run. The manifest stays slim (the custom domain serves it brotli-compressed):
    per-frame byte sizes and statistics live in the sidecar."""
    if stats is not None:
        skey = stats_key(run, manifest["published_utc"], prefix=prefix)
        store.put(skey, json.dumps(stats, separators=(",", ":"), sort_keys=True, allow_nan=False).encode(),
                  "application/json", IMMUTABLE)
        manifest = dict(manifest, stats=skey)
    body = json.dumps(manifest, separators=(",", ":"), sort_keys=True, allow_nan=False).encode()
    mkey = manifest_key(run, manifest["published_utc"], complete=manifest["complete"], prefix=prefix)
    store.put(mkey, body, "application/json", IMMUTABLE)
    if not manifest["complete"]:
        return mkey, False
    point_to(store, run, mkey, manifest, prefix=prefix)
    return mkey, True


def point_to(store, run, mkey, manifest, prefix=PREFIX):
    """Flip latest.json to a COMPLETE manifest already stored under `mkey`."""
    if not manifest.get("complete"):
        raise ValueError("the pointer only ever names a complete run")
    pointer = {"run": run, "manifest": mkey, "complete": True, "encoding": manifest["encoding"],
               "published_utc": manifest["published_utc"], "frames": len(manifest["frames"])}
    store.put(latest_key(prefix), json.dumps(pointer, separators=(",", ":"), sort_keys=True).encode(),
              "application/json", POINTER)
    return pointer


def newest_manifest(store, run, prefix=PREFIX):
    """(key, parsed JSON) of the newest COMPLETE manifest published for `run`, or (None, None).
    Partial manifests (partial-*) never count. A manifest that cannot be read raises."""
    keys = sorted(store.list_keys(f"{prefix}/{run}/manifest-"))
    if not keys:
        return None, None
    body = store.get_json(keys[-1])
    if not isinstance(body, dict):
        raise ValueError(f"{keys[-1]} is not a manifest object")
    return keys[-1], body


def prune(store, keep=4, prefix=PREFIX):
    """Keep the newest `keep` COMPLETE runs (plus whatever latest.json names); delete every other
    run prefix, including manifest-less leftovers of crashed builds that are older than the
    newest complete run. Returns the runs actually deleted."""
    if keep < 1:
        raise ValueError("keep must be >= 1")
    latest = store.get_json(latest_key(prefix)) or {}
    runs = store.list_runs(prefix)
    complete = sorted(r for r, ok in runs.items() if ok)
    protect = set(complete[-keep:]) | ({latest["run"]} if latest.get("run") else set())
    newest_complete = complete[-1] if complete else None
    deleted = []
    for run in sorted(runs):
        if run in protect:
            continue
        if not runs[run] and newest_complete and run >= newest_complete:
            continue                                    # a build that may still be in progress
        store.delete_prefix(f"{prefix}/{run}/")
        deleted.append(run)
    return deleted


LEGACY_KEYS = ("gfswave/0p25/latest.json",)            # the pre-v1 public pointer
LEGACY_PREFIXES = ("gfswave/0p25/2026092212/",)        # the one run published under the pre-v1 layout


def prune_legacy(store):
    """One-time cleanup of the pre-v1 layout, restricted to the objects that were actually left
    there (a stale pointer and one run of frames). Nothing else outside the versioned prefix is
    ever touched -- a future gfswave/0p25/v2/ in particular. A no-op once they are gone."""
    keys = []
    for prefix in LEGACY_PREFIXES:
        keys += store.list_keys(prefix)
    for key in LEGACY_KEYS:
        keys += [k for k in store.list_keys(key) if k == key]
    return store.delete_keys(keys, "legacy") if keys else 0


_ENDPOINT_RE = re.compile(r"""https?://[^ \t"'<>]*[.]r2[.]cloudflarestorage[.]com[^ \t"'<>]*""")
_HEX32_RE = re.compile(r"(?<![0-9a-fA-F])[0-9a-f]{32}(?![0-9a-fA-F])")


def redact(message, bucket=None, limit=500):
    """Error text destined for the PUBLIC bucket: botocore messages can embed the R2 endpoint URL
    (which carries the account id), the bucket name and the key; strip the URL, any bare 32-hex
    token (account id, access key id) and the bucket name, then cap the length."""
    s = _ENDPOINT_RE.sub("<r2-endpoint>", str(message))
    s = _HEX32_RE.sub("<redacted>", s)
    if bucket:
        s = s.replace(bucket, "<bucket>")
    return s[:limit]


def safe_prune(fn, bucket=None, summary=None):
    """A prune AFTER a publish: its result, or None with a WARNING when it fails. The run is live by then, so a
    storage error while deleting old objects must not turn the run red (model-points, 2026-11-03: published, then
    exit 1 on a delete time-out); whatever is left is deleted by the next run's prune."""
    try:
        return fn()
    except Exception as exc:                                 # noqa: BLE001
        line = f"WARNING: prune failed ({exc.__class__.__name__}: {redact(str(exc), bucket)}); the next run prunes again"
        print(line)
        if summary is not None:
            summary(line)
        return None


def notready_key(run, prefix=PREFIX):
    return f"{prefix}/notready/{run}.json"


STORAGE_BUSY_CODES = ("ServiceUnavailable", "SlowDown", "TooManyRequests", "RequestLimitExceeded", "InternalError")
_ERROR_CODE_RE = re.compile(r"An error occurred \((\w+)\) when calling")


def _error_code(exc):
    response = getattr(exc, "response", None)
    return response.get("Error", {}).get("Code") if isinstance(response, dict) else None


def is_storage_busy(exc):
    """A storage 'slow down' that outlasted botocore's own retries: R2's ServiceUnavailable 'Reduce your concurrent
    request rate for the same object' (model-frames 2026-10-28 and 2026-11-10), S3's SlowDown, and R2's InternalError
    'We encountered an internal error. Please try again.' (model-rrfs 2026-11-26, an UploadPart). Temporary: the next
    tick tries again, so it is not a failed run (no failure record, no three-hour back-off, no failure mail); a store
    that stays down is the stale alarm's.
    boto3's multipart upload wraps the ClientError in an S3UploadFailedError that has no .response: its code is read
    from the error it was raised from, else from its message. Only that wrapper is unwrapped: any other exception
    raised while handling a busy error is a real failure."""
    code = _error_code(exc)
    if code is None and type(exc).__name__ == "S3UploadFailedError":
        code = _error_code(exc.__cause__) or _error_code(exc.__context__)
        if code is None:
            m = _ERROR_CODE_RE.search(str(exc))
            code = m.group(1) if m else None
    return code in STORAGE_BUSY_CODES


def record_notready(store, run, message, prefix=PREFIX):
    """Count NotReady exits for a run the listing called complete (an object that is listed but
    never served, or that vanished); the workflow summary warns once the count is high."""
    prev = store.get_json(notready_key(run, prefix)) or {"run": run, "count": 0}
    prev["count"] += 1
    prev["last_utc"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    prev["last_error"] = redact(message, store.bucket)
    store.put(notready_key(run, prefix), json.dumps(prev, sort_keys=True).encode(), "application/json", POINTER)
    return prev


def record_failure(store, run, message, prefix=PREFIX):
    prev = store.get_json(failed_key(run, prefix)) or {"run": run, "attempts": 0}
    prev["attempts"] += 1
    prev["last_attempt_utc"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    prev["last_error"] = redact(message, store.bucket)
    store.put(failed_key(run, prefix), json.dumps(prev, sort_keys=True).encode(), "application/json", POINTER)
    return prev


def r2_client(account_id, access_key, secret_key, max_attempts=5, **timeouts):
    """`timeouts`: botocore's connect_timeout / read_timeout for a job with a short tick (the radar job); botocore's 60 s by default."""
    import boto3
    from botocore.config import Config
    return boto3.client(
        "s3", endpoint_url=f"https://{account_id}.r2.cloudflarestorage.com",
        aws_access_key_id=access_key, aws_secret_access_key=secret_key, region_name="auto",
        config=Config(retries={"max_attempts": max_attempts, "mode": "standard"},
                      request_checksum_calculation="when_required",
                      response_checksum_validation="when_required", **timeouts))
