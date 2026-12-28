import gzip
from unittest.mock import AsyncMock, MagicMock

import pytest

from linksurf.services.blob import S3BlobStorage


@pytest.mark.parametrize('fails', [False, True])
async def test_upload_measures_the_real_write_and_keeps_the_original_error(metrics, fails):
    storage = S3BlobStorage('bucket', 'http://localhost', 'access', 'secret')
    storage._client = AsyncMock()
    failure = OSError('unavailable')

    if fails:
        storage._client.put_object.side_effect = failure

        with pytest.raises(OSError) as caught:
            await storage.upload(b'body', 'key')

        assert caught.value is failure
    else:
        await storage.upload(b'body', 'key')

    storage._client.put_object.assert_awaited_once_with(Bucket='bucket', Key='key', Body=b'body')
    labels = {'service': 'S3BlobStorage', 'operation': 'upload'}
    assert metrics.registry.get_sample_value('linksurf_storage_writes_duration_seconds_count', labels) == 1
    assert metrics.registry.get_sample_value('linksurf_storage_writes_total', {
        **labels, 'outcome': 'error' if fails else 'success',
    }) == 1


async def test_upload_compresses_content_and_download_restores_it():
    storage = S3BlobStorage("bucket", "http://localhost", "access", "secret")
    storage._client = AsyncMock()
    content = b"<html>Example crawl content</html>" * 100

    stored_bytes = await storage.upload(content, "key", content_type="text/html")

    uploaded = storage._client.put_object.await_args.kwargs
    assert uploaded["ContentType"] == "text/html"
    assert stored_bytes == len(uploaded["Body"])
    assert len(uploaded["Body"]) < len(content)

    body = MagicMock()
    body.__aenter__.return_value.read = AsyncMock(return_value=uploaded["Body"])
    storage._client.get_object.return_value = {"Body": body, "Metadata": uploaded["Metadata"]}

    assert await storage.download("key") == content


@pytest.mark.parametrize("content", [b"raw body", gzip.compress(b"<urlset />")])
async def test_download_keeps_legacy_objects_in_their_original_format(content):
    storage = S3BlobStorage("bucket", "http://localhost", "access", "secret")
    storage._client = AsyncMock()
    body = MagicMock()
    body.__aenter__.return_value.read = AsyncMock(return_value=content)
    storage._client.get_object.return_value = {"Body": body}

    assert await storage.download("key") == content
