"""The object stores `s3_backup.py` can keep backups in, chosen by the URL scheme.

    s3://bucket/prefix   Amazon S3 and S3-compatible stores (MinIO, Cloudflare R2)
    gs://bucket/prefix   Google Cloud Storage
    az://container/prefix  Azure Blob Storage

Each class has the same small set of operations, which is all the backup helper uses:

    create(key, data) -> bool        write only if the key does not exist (False: it does)
    replace(key, data, token) -> bool  write only if the key still has this token (False: it changed)
    put(key, data)                   write, replacing
    get(key, limit) -> (data, token) | None   at most limit + 1 bytes, with the token it had
    age(key) -> (token, timedelta) | None     how old the key is by the store's clock, not ours
    upload(path, key)                write a file, in parts when large, checksum verified by the store
    open(key) -> (size, reader)      reader has read(n) and close()
    list(prefix) -> {key: (size, modified)}   every key under the prefix
    dirs(prefix) -> {prefix}         the next level of "directories" under the prefix
    delete(keys)                     delete up to 1000 keys; a missing key is fine

A token is whatever the store compares for a conditional write: the ETag on S3 and Azure, the
generation number on Google. Each vendor library is imported only for its own scheme. A class
takes an already built client, so tests give it a fake one.
"""
from concurrent import futures
from contextlib import closing
from email.utils import parsedate_to_datetime
import os
import re
from urllib.parse import urlsplit

from examples.python import s3_checkpoint as old

SCHEMES = ("s3", "gs", "az")
PART = 64 << 20  # a large file goes up in parts of this size on all three stores
THREADS = 8
INSTALL = {
    "s3": "S3 backups require boto3 (python -m pip install 'boto3>=1.36,<2')",
    "gs": "Google Cloud Storage backups require google-cloud-storage "
          "(python -m pip install 'google-cloud-storage>=3.18,<4')",
    "az": "Azure Blob Storage backups require azure-storage-blob, and azure-identity unless "
          "AZURE_STORAGE_CONNECTION_STRING is set "
          "(python -m pip install 'azure-storage-blob>=12.31,<13' 'azure-identity>=1.27,<2')",
}


class Missing(RuntimeError):
    pass


# --- never show a credential ------------------------------------------------

SECRET_VARIABLES = ("AZURE_STORAGE_CONNECTION_STRING", "AZURE_STORAGE_KEY", "AZURE_STORAGE_SAS_TOKEN",
                    "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN", "GOOGLE_OAUTH_ACCESS_TOKEN")
URL_QUERY = re.compile(r"(https?://[^\s?'\"]+)\?[^\s'\"]*")
PAIR = re.compile(r"(?i)\b(AccountKey|SharedAccessSignature|X-Goog-Signature|X-Goog-Credential|"
                  r"X-Amz-Signature|X-Amz-Credential|X-Amz-Security-Token|sig|access_token)=[^&\s'\";]+")
HEADER = re.compile(r"(?i)\b(Authorization|x-goog-api-key)\s*[:=]\s*[^\n'\"]+")


def scrub(text):
    """The text with secrets and signed URL queries removed: for every message we print."""
    for name in SECRET_VARIABLES:
        value = os.environ.get(name, "")
        pieces = {value}
        if name.endswith("CONNECTION_STRING"):  # only the secret parts of it, not the account name
            pieces = {part.split("=", 1)[1] for part in value.split(";")
                      if part.lower().startswith(("accountkey=", "sharedaccesssignature="))}
        for piece in pieces:
            if len(piece) >= 8:
                text = text.replace(piece, "<hidden>")
    text = URL_QUERY.sub(r"\1?<hidden>", text)
    text = PAIR.sub(lambda m: m.group(1) + "=<hidden>", text)
    return HEADER.sub(lambda m: m.group(1) + ": <hidden>", text)


def status_of(exc):
    """The HTTP status of a failed call, whichever library raised it."""
    response = getattr(exc, "response", None)
    if isinstance(response, dict):  # botocore
        return response.get("ResponseMetadata", {}).get("HTTPStatusCode")
    return getattr(exc, "status_code", None) or getattr(exc, "code", None)  # azure, google


def delete_in_threads(delete_one, keys):
    with futures.ThreadPoolExecutor(THREADS) as pool:
        for result in pool.map(delete_one, keys):
            pass


# --- S3 and S3-compatible ---------------------------------------------------

def transfer_config():
    # One thread per file (files run side by side) and 64 MiB parts keep memory bounded.
    from boto3.s3.transfer import TransferConfig

    return TransferConfig(use_threads=False, multipart_chunksize=PART)


class S3Store:
    scheme = "s3"

    def __init__(self, bucket, client, errors=()):
        self.name, self.client, self.errors = bucket, client, errors

    def close(self):
        self.client.close()

    def create(self, key, data):
        try:
            self.client.put_object(Bucket=self.name, Key=key, Body=data, IfNoneMatch="*")
        except Exception as exc:
            if status_of(exc) in (409, 412):
                return False
            raise
        return True

    def replace(self, key, data, token):
        try:
            self.client.put_object(Bucket=self.name, Key=key, Body=data, IfMatch=token)
        except Exception as exc:
            if status_of(exc) in (404, 409, 412):
                return False
            raise
        return True

    def put(self, key, data):
        self.client.put_object(Bucket=self.name, Key=key, Body=data)

    def get(self, key, limit):
        try:
            response = self.client.get_object(Bucket=self.name, Key=key)
        except Exception as exc:
            if status_of(exc) == 404:
                return None
            raise
        with closing(response["Body"]) as body:
            return body.read(limit + 1), response["ETag"]

    def age(self, key):
        try:
            head = self.client.head_object(Bucket=self.name, Key=key)
        except Exception as exc:
            if status_of(exc) == 404:
                return None
            raise
        # The store's clock, not ours: its Date header against the object's LastModified.
        now = parsedate_to_datetime(head["ResponseMetadata"]["HTTPHeaders"]["date"])
        return head["ETag"], now - head["LastModified"]

    def upload(self, path, key):
        self.client.upload_file(str(path), self.name, key, ExtraArgs={"ChecksumAlgorithm": "SHA256"},
                                Config=transfer_config())

    def open(self, key):
        try:
            response = self.client.get_object(Bucket=self.name, Key=key)
        except Exception as exc:
            if status_of(exc) == 404:
                raise Missing(f"object not found: {key}") from exc
            raise
        return response["ContentLength"], response["Body"]

    def _pages(self, prefix, **extra):
        # no page cap: a billion-item graph has millions of objects
        return self.client.get_paginator("list_objects_v2").paginate(Bucket=self.name, Prefix=prefix, **extra)

    def list(self, prefix):
        return {item["Key"]: (item["Size"], item["LastModified"])
                for page in self._pages(prefix) for item in page.get("Contents", [])}

    def dirs(self, prefix):
        return {part["Prefix"] for page in self._pages(prefix, Delimiter="/")
                for part in page.get("CommonPrefixes", [])}

    def delete(self, keys):
        keys = list(keys)
        result = self.client.delete_objects(Bucket=self.name, Delete={
            "Objects": [{"Key": key} for key in keys], "Quiet": True})
        if result.get("Errors"):
            raise RuntimeError(f"delete failed: {result['Errors'][0]}")


# --- Google Cloud Storage ---------------------------------------------------

class GcsStore:
    """Conditional writes by generation: if_generation_match=0 creates, the generation replaces.

    Google gives crc32c and md5, not SHA-256. The library checks the crc32c of every upload
    against the one the service computed; the SHA-256 that names each object is checked after
    download, as on every store.
    """
    scheme = "gs"

    def __init__(self, bucket, client, errors=(), retry=None):
        self.name, self.client, self.errors, self.retry = bucket, client, errors, retry
        self.bucket = client.bucket(bucket)

    def close(self):
        self.client.close()

    def _write(self, key, data, **conditions):
        self.bucket.blob(key).upload_from_string(data, content_type="application/octet-stream", **conditions)

    def create(self, key, data):
        try:
            self._write(key, data, if_generation_match=0)
        except Exception as exc:
            if status_of(exc) == 412:
                return False
            raise
        return True

    def replace(self, key, data, token):
        try:
            self._write(key, data, if_generation_match=int(token))
        except Exception as exc:
            if status_of(exc) in (404, 412):
                return False
            raise
        return True

    def put(self, key, data):
        self._write(key, data, retry=self.retry)

    def get(self, key, limit):
        for _ in range(3):  # the object may be replaced between the two requests
            blob = self.bucket.get_blob(key)
            if blob is None:
                return None
            try:
                data = blob.download_as_bytes(end=limit, if_generation_match=blob.generation)
            except Exception as exc:
                if status_of(exc) in (404, 412):
                    continue
                raise
            return data, str(blob.generation)
        raise RuntimeError(f"{key} keeps changing")

    def age(self, key):
        blob = self.bucket.get_blob(key)
        if blob is None:
            return None
        # Google sends no clock we can read, so ask for the store's time by writing a small
        # marker next to the key: the time the service stamps on it is the store's now.
        marker = self.bucket.blob(key + ".clock")
        marker.upload_from_string(b"", content_type="application/octet-stream", retry=self.retry)
        stamped = marker.updated
        try:
            marker.delete()
        except Exception:  # noqa: BLE001
            pass  # a leftover marker is a few bytes and is overwritten by the next check
        return str(blob.generation), stamped - blob.updated

    def upload(self, path, key):
        # crc32c is verified by the service on every part; a failed check raises.
        self.bucket.blob(key, chunk_size=PART).upload_from_filename(
            str(path), content_type="application/octet-stream", checksum="crc32c", timeout=600,
            retry=self.retry)

    def open(self, key):
        blob = self.bucket.get_blob(key)
        if blob is None:
            raise Missing(f"object not found: {key}")
        return blob.size, blob.open("rb", chunk_size=8 << 20)

    def list(self, prefix):
        found = self.client.list_blobs(self.name, prefix=prefix, fields="items(name,size,updated),nextPageToken")
        return {blob.name: (blob.size, blob.updated) for blob in found}

    def dirs(self, prefix):
        found = self.client.list_blobs(self.name, prefix=prefix, delimiter="/")
        for _ in found:
            pass
        return set(found.prefixes)

    def delete(self, keys):
        def one(key):
            try:
                self.bucket.blob(key).delete()
            except Exception as exc:
                if status_of(exc) != 404:
                    raise

        delete_in_threads(one, keys)


# --- Azure Blob Storage -----------------------------------------------------

class Download:
    def __init__(self, stream):
        self.stream = stream

    def read(self, size=-1):
        return self.stream.read(size)

    def close(self):
        pass


class AzureStore:
    """Create with If-None-Match "*", replace with If-Match on the ETag.

    The service checks the MD5 of every block it receives (validate_content); the SHA-256 that
    names each object is checked after download, as on every store.
    """
    scheme = "az"

    def __init__(self, container, service, errors=(), if_not_modified=None):
        self.name, self.service, self.errors, self.if_not_modified = container, service, errors, if_not_modified
        self.box = service.get_container_client(container)

    def close(self):
        self.service.close()

    def _blob(self, key):
        return self.box.get_blob_client(key)

    def create(self, key, data):
        try:
            self._blob(key).upload_blob(data, overwrite=False)
        except Exception as exc:
            if status_of(exc) in (409, 412):
                return False
            raise
        return True

    def replace(self, key, data, token):
        try:
            self._blob(key).upload_blob(data, overwrite=True, etag=token, match_condition=self.if_not_modified)
        except Exception as exc:
            if status_of(exc) in (404, 409, 412):
                return False
            raise
        return True

    def put(self, key, data):
        self._blob(key).upload_blob(data, overwrite=True)

    def get(self, key, limit):
        try:
            stream = self._blob(key).download_blob(offset=0, length=limit + 1)
            return stream.readall(), stream.properties.etag
        except Exception as exc:
            if status_of(exc) == 404:
                return None
            raise

    def age(self, key):
        dates = []
        try:
            props = self._blob(key).get_blob_properties(
                raw_response_hook=lambda response: dates.append(response.http_response.headers["Date"]))
        except Exception as exc:
            if status_of(exc) == 404:
                return None
            raise
        return props.etag, parsedate_to_datetime(dates[-1]) - props.last_modified

    def upload(self, path, key):
        with open(path, "rb") as handle:
            self._blob(key).upload_blob(handle, overwrite=True, length=os.fstat(handle.fileno()).st_size,
                                        max_concurrency=1, validate_content=True)

    def open(self, key):
        try:
            stream = self._blob(key).download_blob()
        except Exception as exc:
            if status_of(exc) == 404:
                raise Missing(f"object not found: {key}") from exc
            raise
        return stream.size, Download(stream)

    def list(self, prefix):
        return {blob.name: (blob.size, blob.last_modified)
                for blob in self.box.list_blobs(name_starts_with=prefix)}

    def dirs(self, prefix):
        return {item.name for item in self.box.walk_blobs(name_starts_with=prefix, delimiter="/")
                if not hasattr(item, "size")}

    def delete(self, keys):
        def one(key):
            try:
                self._blob(key).delete_blob()
            except Exception as exc:
                if status_of(exc) != 404:
                    raise

        delete_in_threads(one, keys)


# --- choosing the store from the URL -------------------------------------------

def loopback_http(endpoint):
    return bool(endpoint) and urlsplit(endpoint).scheme == "http"  # client_options allows only loopback


def open_store(uri, endpoint=None, ca_bundle=None):
    """The store for a URL such as s3://bucket/prefix. Credentials come from each cloud's default chain."""
    parsed = urlsplit(uri)
    scheme, bucket = parsed.scheme, parsed.netloc
    if scheme not in SCHEMES or not bucket:
        raise ValueError("expected s3://bucket/prefix, gs://bucket/prefix or az://container/prefix")
    try:
        if scheme == "s3":
            import boto3
            from botocore.exceptions import BotoCoreError, ClientError

            options = old.client_options(endpoint, ca_bundle)
            client = boto3.client("s3", config=old.client_config(endpoint), **options)
            return S3Store(bucket, client, (BotoCoreError, ClientError))
        if scheme == "gs":
            return open_google(bucket, endpoint, ca_bundle)
        return open_azure(bucket, endpoint, ca_bundle)
    except ImportError as exc:
        raise RuntimeError(INSTALL[scheme]) from exc


def open_google(bucket, endpoint, ca_bundle):
    from google.api_core.exceptions import GoogleAPIError
    from google.auth.exceptions import GoogleAuthError
    from google.cloud import storage
    from google.cloud.storage.retry import DEFAULT_RETRY

    if ca_bundle:
        raise ValueError("--ca-bundle is not supported for gs:// (set REQUESTS_CA_BUNDLE instead)")
    options = {}
    if endpoint:
        old.client_options(endpoint, None)  # the same checks as for S3
        options = {"client_options": {"api_endpoint": endpoint}}
        if loopback_http(endpoint):  # an emulator on this machine takes no credentials
            from google.auth.credentials import AnonymousCredentials

            options["credentials"] = AnonymousCredentials()
    # The project matters only for listing or creating buckets, which this helper never does.
    client = storage.Client(project=os.environ.get("GOOGLE_CLOUD_PROJECT") or "backup", **options)
    return GcsStore(bucket, client, (GoogleAPIError, GoogleAuthError), DEFAULT_RETRY)


def open_azure(container, endpoint, ca_bundle):
    from azure.core import MatchConditions
    from azure.core.exceptions import AzureError
    from azure.storage.blob import BlobServiceClient

    options = {"max_block_size": PART, "max_single_put_size": PART, "connection_timeout": 10,
               "read_timeout": 300}
    if ca_bundle:
        options["connection_verify"] = ca_bundle
    connection = os.environ.get("AZURE_STORAGE_CONNECTION_STRING")
    if connection:
        service = BlobServiceClient.from_connection_string(connection, **options)
    else:
        account = os.environ.get("AZURE_STORAGE_ACCOUNT")
        if endpoint:
            old.client_options(endpoint, None)
        elif not account:
            raise ValueError("set AZURE_STORAGE_ACCOUNT (the account name), pass --endpoint with the "
                             "account URL, or set AZURE_STORAGE_CONNECTION_STRING")
        try:
            from azure.identity import DefaultAzureCredential
        except ImportError as exc:
            raise ImportError("azure-identity is not installed") from exc
        service = BlobServiceClient(endpoint or f"https://{account}.blob.core.windows.net",
                                    credential=DefaultAzureCredential(), **options)
    return AzureStore(container, service, (AzureError,), MatchConditions.IfNotModified)
