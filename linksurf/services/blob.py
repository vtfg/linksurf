import asyncio
import gzip

from aiobotocore.client import AioBaseClient
from aiobotocore.session import get_session, AioSession
from botocore.exceptions import ClientError

from linksurf.common.settings import Settings
from linksurf.observability import observe_write
from linksurf.services.base import Service


COMPRESSION_METADATA_KEY = "linksurf-compression"


class BlobStorage(Service):
    NAME = "blob_storage"

    async def upload(self, blob: bytes, key: str, content_type: str | None = None) -> int:
        """Upload the body and return the number of bytes actually stored."""
        raise NotImplementedError()

    async def download(self, key: str) -> bytes:
        raise NotImplementedError()


class S3BlobStorage(BlobStorage):
    def __init__(
            self,
            bucket: str,
            endpoint_url: str,
            access_key: str,
            secret_key: str,
            region: str = "us-east-1",
    ):
        self.bucket = bucket
        self.region = region
        self.endpoint_url = endpoint_url
        self.access_key = access_key
        self.secret_key = secret_key
        self._session: AioSession | None = None
        self._client: AioBaseClient | None = None
        self._context = None

    async def on_start(self, settings: Settings):
        session = get_session()

        context = session.create_client(
            "s3",
            region_name=self.region,
            endpoint_url=self.endpoint_url,
            aws_access_key_id=self.access_key,
            aws_secret_access_key=self.secret_key,
        )

        client = await context.__aenter__()

        try:
            await client.head_bucket(Bucket=self.bucket)
        except ClientError as e:
            if e.response["Error"]["Code"] == "404":
                try:
                    await client.create_bucket(Bucket=self.bucket)
                except ClientError as e:
                    if e.response["Error"]["Code"] != "BucketAlreadyOwnedByYou":
                        raise
            else:
                raise

        self._context = context
        self._client = client

    async def on_stop(self):
        if self._context is not None:
            await self._context.__aexit__(None, None, None)
            self._client = None
            self._context = None

    async def upload(self, blob: bytes, key: str, content_type: str | None = None) -> int:
        if self._client is None:
            raise RuntimeError("Service not started.")

        args = {"Bucket": self.bucket, "Key": key, "Body": blob}
        compressed = await asyncio.to_thread(gzip.compress, blob, compresslevel=3, mtime=0)

        if len(compressed) < len(blob):
            args["Body"] = compressed
            args["Metadata"] = {COMPRESSION_METADATA_KEY: "gzip"}

        if content_type:
            args["ContentType"] = content_type

        with observe_write(type(self).__name__, "upload"):
            await self._client.put_object(**args)

        return len(args["Body"])

    async def download(self, key: str) -> bytes:
        if self._client is None:
            raise RuntimeError("Service not started.")

        response = await self._client.get_object(Bucket=self.bucket, Key=key)

        async with response["Body"] as stream:
            content = await stream.read()

        # Object metadata distinguishes storage compression from a source .gz file.
        if response.get("Metadata", {}).get(COMPRESSION_METADATA_KEY) == "gzip":
            return await asyncio.to_thread(gzip.decompress, content)

        return content
