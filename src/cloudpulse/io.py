"""A single writer owns offset ranges and publication manifests."""

import io
import json
import os
from pathlib import Path
from tempfile import NamedTemporaryFile

from minio import Minio

ROOT = Path(os.environ.get("PULSE_STATE", "/state"))
BUCKET = "cloudpulse"


def atomic(path: Path, data: bytes):
    path.parent.mkdir(parents=True, exist_ok=True)
    with NamedTemporaryFile(dir=path.parent, delete=False) as out:
        out.write(data)
        out.flush()
        os.fsync(out.fileno())
    Path(out.name).replace(path)


def read(name):
    return json.loads((ROOT / name).read_bytes())


def client():
    return Minio(
        "minio:9000",
        access_key=os.environ["PULSE_KEY"],
        secret_key=os.environ["PULSE_SECRET"],
        secure=False,
        region="us-east-1",
    )


def put(store, key, data):
    store.put_object(BUCKET, key, io.BytesIO(data), len(data))


def download(store, key):
    response = store.get_object(BUCKET, key)
    try:
        return response.read()
    finally:
        response.close()
        response.release_conn()
