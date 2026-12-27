"""In-memory stand-ins for the three vendor clients, for tests of `backup_stores` and `s3_backup`.

One `Core` keeps the keys and enforces what the real services enforce: a write that must create
fails if the key exists, a write that must replace fails if the token changed, and a file upload
is refused unless a checksum was asked for. Each front speaks one vendor's call shapes and fails
with that vendor's kind of error (an HTTP status), so the adapters in `backup_stores` run as they
do against the real library. `Core.skew` moves the store's clock away from the local one.
"""
from datetime import datetime, timedelta, timezone
from email.utils import format_datetime
import hashlib
import io
from pathlib import Path
from types import SimpleNamespace


class Refused(Exception):
    pass


class Absent(Exception):
    pass


class Core:
    def __init__(self, page=2):
        self.objects, self.when, self.page = {}, {}, page
        self.skew = timedelta(0)
        self.fail_put = None  # key prefix whose writes raise
        self.after_get = None  # called with the key after each read of data
        self.before_upload = None  # called with the key before each file upload
        self.deleted = []  # data keys deleted (the lock is not data)

    def now(self):
        return datetime.now(timezone.utc) + self.skew

    def token(self, key):
        return hashlib.md5(self.objects[key]).hexdigest()

    def write(self, key, data, create=False, token=None):
        if self.fail_put and key.startswith(self.fail_put):
            raise OSError("injected upload failure")
        if create and key in self.objects:
            raise Refused
        if token is not None and (key not in self.objects or self.token(key) != token):
            raise Refused
        self.objects[key], self.when[key] = bytes(data), self.now()

    def read(self, key):
        if key not in self.objects:
            raise Absent
        data = self.objects[key]
        if self.after_get:
            self.after_get(key)
        return data

    def erase(self, key):
        if not key.endswith("lock"):
            self.deleted.append(key)
        self.objects.pop(key, None)

    def under(self, prefix):
        return sorted(key for key in self.objects if key.startswith(prefix))

    # what tests use directly
    def set(self, key, data):
        self.objects[key], self.when[key] = data, self.now()

    def remove(self, key):
        self.objects.pop(key, None)

    def keys(self, part):
        return sorted(key for key in self.objects if part in key)

    def children(self, prefix):
        return sorted({prefix + key[len(prefix):].split("/")[0] + "/"
                       for key in self.objects if key.startswith(prefix) and "/" in key[len(prefix):]})


# --- S3 -----------------------------------------------------------------------

class S3Failure(Exception):
    def __init__(self, status):
        self.response = {"ResponseMetadata": {"HTTPStatusCode": status}}


class FakeS3(Core):
    def close(self):
        pass

    def get_paginator(self, operation):
        assert operation == "list_objects_v2"
        return self

    def paginate(self, *, Bucket, Prefix, Delimiter=None):
        if Delimiter:
            groups = self.children(Prefix)
            for index in range(0, len(groups), self.page):
                yield {"CommonPrefixes": [{"Prefix": p} for p in groups[index:index + self.page]]}
            return
        keys = self.under(Prefix)
        for index in range(0, len(keys), self.page):
            yield {"Contents": [{"Key": k, "Size": len(self.objects[k]), "LastModified": self.when[k]}
                                for k in keys[index:index + self.page]]}

    def _put(self, Key, data, IfNoneMatch=None, IfMatch=None):
        try:
            self.write(Key, data, create=IfNoneMatch == "*", token=IfMatch)
        except Refused:
            raise S3Failure(412) from None

    def put_object(self, *, Bucket, Key, Body, IfNoneMatch=None, IfMatch=None):
        self._put(Key, Body, IfNoneMatch, IfMatch)

    def upload_file(self, filename, Bucket, Key, ExtraArgs=None, Config=None):
        assert ExtraArgs == {"ChecksumAlgorithm": "SHA256"}  # the service verifies SHA-256
        if self.before_upload:
            self.before_upload(Key)
        self._put(Key, Path(filename).read_bytes())

    def get_object(self, *, Bucket, Key):
        try:
            data = self.read(Key)
        except Absent:
            raise S3Failure(404) from None
        return {"Body": io.BytesIO(data), "ContentLength": len(data), "ETag": hashlib.md5(data).hexdigest()}

    def head_object(self, *, Bucket, Key):
        if Key not in self.objects:
            raise S3Failure(404)
        return {"LastModified": self.when[Key], "ETag": self.token(Key),
                "ResponseMetadata": {"HTTPHeaders": {"date": format_datetime(self.now(), usegmt=True)}}}

    def delete_objects(self, *, Bucket, Delete):
        assert len(Delete["Objects"]) <= 1000
        for item in Delete["Objects"]:
            self.erase(item["Key"])
        return {}


# --- Google Cloud Storage -------------------------------------------------------

class GcsError(Exception):
    def __init__(self, code):
        super().__init__(f"{code}")
        self.code = code


class Listing(list):
    prefixes = ()


class FakeGcs(Core):
    """The client: `bucket(name)` and `list_blobs`. Generations come from the content."""

    def close(self):
        pass

    def generation(self, key):
        return int(self.token(key)[:15], 16)

    def bucket(self, name):
        return SimpleNamespace(blob=lambda key, chunk_size=None: GcsBlob(self, key),
                               get_blob=lambda key: GcsBlob(self, key).load())

    def list_blobs(self, bucket, prefix=None, delimiter=None, fields=None):
        found = Listing()
        if delimiter:
            found.prefixes = set(self.children(prefix))
            keys = [key for key in self.under(prefix) if "/" not in key[len(prefix):]]
        else:
            keys = self.under(prefix)
        for key in keys:
            blob = GcsBlob(self, key).load()
            found.append(blob)
        return found


class GcsBlob:
    def __init__(self, core, name):
        self.core, self.name = core, name
        self.generation = self.size = self.updated = None

    def load(self):
        if self.name not in self.core.objects:
            return None
        self.generation, self.size = self.core.generation(self.name), len(self.core.objects[self.name])
        self.updated = self.core.when[self.name]
        return self

    def _write(self, data, if_generation_match=None):
        core = self.core
        if if_generation_match == 0:
            conditions = {"create": True}
        elif if_generation_match is not None:
            if self.name not in core.objects or core.generation(self.name) != if_generation_match:
                raise GcsError(412)
            conditions = {}
        else:
            conditions = {}
        try:
            core.write(self.name, data, **conditions)
        except Refused:
            raise GcsError(412) from None
        self.load()

    def upload_from_string(self, data, content_type=None, if_generation_match=None, retry=None):
        self._write(data, if_generation_match)

    def upload_from_filename(self, filename, content_type=None, checksum=None, timeout=None, retry=None):
        assert checksum in ("crc32c", "md5")  # the service checks the upload against a checksum
        if self.core.before_upload:
            self.core.before_upload(self.name)
        self._write(Path(filename).read_bytes())

    def download_as_bytes(self, end=None, if_generation_match=None):
        try:
            data = self.core.read(self.name)
        except Absent:
            raise GcsError(404) from None
        if if_generation_match is not None and self.core.generation(self.name) != if_generation_match:
            raise GcsError(412)
        return data if end is None else data[:end + 1]

    def open(self, mode, chunk_size=None):
        assert mode == "rb"
        try:
            return io.BytesIO(self.core.read(self.name))
        except Absent:
            raise GcsError(404) from None

    def delete(self):
        if self.name not in self.core.objects:
            raise GcsError(404)
        self.core.erase(self.name)


# --- Azure Blob Storage ----------------------------------------------------------

class AzureFailure(Exception):
    def __init__(self, status_code):
        super().__init__(f"{status_code}")
        self.status_code = status_code


class FakeAzure(Core):
    """The service client: `get_container_client(name)`."""

    def close(self):
        pass

    def get_container_client(self, name):
        return AzureContainer(self)


class AzureContainer:
    def __init__(self, core):
        self.core = core

    def get_blob_client(self, key):
        return AzureBlob(self.core, key)

    def list_blobs(self, name_starts_with):
        return [SimpleNamespace(name=key, size=len(self.core.objects[key]), last_modified=self.core.when[key])
                for key in self.core.under(name_starts_with)]

    def walk_blobs(self, name_starts_with, delimiter):
        assert delimiter == "/"
        found = [SimpleNamespace(name=prefix) for prefix in self.core.children(name_starts_with)]
        return found + [item for item in self.list_blobs(name_starts_with)
                        if "/" not in item.name[len(name_starts_with):]]


IF_NOT_MODIFIED = "if-not-modified"


class AzureBlob:
    def __init__(self, core, key):
        self.core, self.key = core, key

    def upload_blob(self, data, overwrite=False, etag=None, match_condition=None, length=None,
                    max_concurrency=None, validate_content=False):
        core = self.core
        if hasattr(data, "read"):  # a file: the service must check each block it receives
            assert validate_content
            if core.before_upload:
                core.before_upload(self.key)
            data = data.read()
            assert length == len(data)
        if etag is not None:
            assert overwrite and match_condition == IF_NOT_MODIFIED
        try:
            core.write(self.key, data, create=not overwrite, token=etag)
        except Refused:
            raise AzureFailure(409 if not overwrite else 412) from None

    def download_blob(self, offset=None, length=None):
        try:
            data = self.core.read(self.key)
        except Absent:
            raise AzureFailure(404) from None
        etag = self.core.token(self.key)
        if length is not None:
            data = data[offset or 0:(offset or 0) + length]
        reader = io.BytesIO(data)
        return SimpleNamespace(readall=reader.read, read=reader.read, size=len(data),
                               properties=SimpleNamespace(etag=etag))

    def get_blob_properties(self, raw_response_hook=None):
        if self.key not in self.core.objects:
            raise AzureFailure(404)
        if raw_response_hook:
            raw_response_hook(SimpleNamespace(http_response=SimpleNamespace(
                headers={"Date": format_datetime(self.core.now(), usegmt=True)})))
        return SimpleNamespace(etag=self.core.token(self.key), last_modified=self.core.when[self.key])

    def delete_blob(self):
        if self.key not in self.core.objects:
            raise AzureFailure(404)
        self.core.erase(self.key)


def make(kind):
    """(store, fake) for "s3", "gs" or "az"."""
    from examples.python import backup_stores

    if kind == "s3":
        fake = FakeS3()
        return backup_stores.S3Store("example-bucket", fake), fake
    if kind == "gs":
        fake = FakeGcs()
        return backup_stores.GcsStore("example-bucket", fake), fake
    fake = FakeAzure()
    return backup_stores.AzureStore("example-bucket", fake, if_not_modified=IF_NOT_MODIFIED), fake
