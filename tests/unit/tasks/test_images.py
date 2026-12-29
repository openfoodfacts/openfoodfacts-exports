import gzip
from unittest.mock import MagicMock, patch

import pytest
from openfoodfacts import Environment, Flavor
from openfoodfacts.utils import AssetDownloadItem

from openfoodfacts_exports.tasks import images


class TestUploadNewImageToS3:
    @pytest.mark.parametrize("upload_fails", [False, True])
    def test_closes_download_session(self, mocker, upload_fails):
        mocker.patch.object(images.settings, "ENABLE_S3_PUSH", True)
        client = mocker.patch.object(images, "get_minio_client").return_value
        if upload_fails:
            client.put_object.side_effect = OSError("upload failed")
        download = mocker.patch.object(images, "get_asset_from_url")
        download.return_value.response = MagicMock(status_code=200, content=b"data")
        close = mocker.spy(images.requests.Session, "close")
        args = ("1", "3270160396337", Flavor.off, Environment.org)

        if upload_fails:
            with pytest.raises(OSError, match="upload failed"):
                images.upload_new_image_to_s3(*args)
        else:
            images.upload_new_image_to_s3(*args)

        session = download.call_args.kwargs["session"]
        close.assert_called_once_with(session)
        assert all(
            call.kwargs["session"] is session for call in download.call_args_list
        )

    @patch("openfoodfacts_exports.tasks.images.settings.ENABLE_S3_PUSH", False)
    def test_upload_new_image_to_s3_disabled(self, mocker):
        """When ENABLE_S3_PUSH is False, return early without calling S3/asset APIs."""
        mock_client = mocker.patch(
            "openfoodfacts_exports.tasks.images.get_minio_client"
        )
        mock_asset = mocker.patch(
            "openfoodfacts_exports.tasks.images.get_asset_from_url"
        )
        images.upload_new_image_to_s3("img1", "123", Flavor.off, Environment.org)
        mock_client.assert_not_called()
        mock_asset.assert_not_called()

    @patch("openfoodfacts_exports.tasks.images.settings.ENABLE_S3_PUSH", True)
    def test_upload_new_image_to_s3_success(self, mocker):
        """All assets return 200: 3 put_object calls (original, 400px, gzipped OCR)."""
        image_content = ("x" * 200).encode("utf-8")
        ocr_content = '{"ocr": "data"}'.encode("utf-8")

        def fake_get_asset_from_url(asset_url, **kwargs):
            is_ocr = asset_url.endswith(".json")
            content = ocr_content if is_ocr else image_content
            return AssetDownloadItem(
                url=asset_url, response=MagicMock(status_code=200, content=content)
            )

        mock_client = mocker.MagicMock()
        mocker.patch(
            "openfoodfacts_exports.tasks.images.get_minio_client",
            return_value=mock_client,
        )
        mocker.patch(
            "openfoodfacts_exports.tasks.images.get_asset_from_url",
            fake_get_asset_from_url,
        )
        images.upload_new_image_to_s3(
            image_id="1",
            barcode="3270160396337",
            flavor=Flavor.off,
            environment=Environment.org,
        )

        assert mock_client.put_object.call_count == 3

        calls = mock_client.put_object.call_args_list
        buckets = [c.kwargs["bucket_name"] for c in calls]
        assert all(b == "openfoodfacts-images" for b in buckets)

        object_names = [c.kwargs["object_name"] for c in calls]
        assert object_names == [
            "data/327/016/039/6337/1.jpg",
            "data/327/016/039/6337/1.400.jpg",
            "data/327/016/039/6337/1.json.gz",
        ]

        lengths = [c.kwargs["length"] for c in calls]
        assert lengths == [200, 200, len(gzip.compress(ocr_content))]

    @patch("openfoodfacts_exports.tasks.images.settings.ENABLE_S3_PUSH", True)
    def test_upload_new_image_to_s3_images_not_found(self, mocker):
        """Images return 404, OCR returns 200: only OCR is uploaded."""

        def fake_get_asset_from_url(asset_url, **kwargs):
            if asset_url.endswith(".jpg"):
                return AssetDownloadItem(
                    url=asset_url, response=MagicMock(status_code=404, content=b"")
                )
            return AssetDownloadItem(
                url=asset_url,
                response=MagicMock(
                    status_code=200, content='{"ocr": 1}'.encode("utf-8")
                ),
            )

        mock_client = mocker.MagicMock()
        mocker.patch(
            "openfoodfacts_exports.tasks.images.get_minio_client",
            return_value=mock_client,
        )
        mocker.patch(
            "openfoodfacts_exports.tasks.images.get_asset_from_url",
            fake_get_asset_from_url,
        )
        images.upload_new_image_to_s3(
            image_id="1",
            barcode="3270160396337",
            flavor=Flavor.off,
            environment=Environment.org,
        )

        assert mock_client.put_object.call_count == 1
        calls = mock_client.put_object.call_args_list
        call = calls[0]
        assert call.kwargs["bucket_name"] == "openfoodfacts-images"
        assert call.kwargs["object_name"] == "data/327/016/039/6337/1.json.gz"

    @patch("openfoodfacts_exports.tasks.images.settings.ENABLE_S3_PUSH", True)
    def test_upload_new_image_to_s3_ocr_not_found(self, mocker):
        """Images return 200, OCR returns 404: 2 images are uploaded, no OCR upload."""
        image_content = b"image"

        def fake_get_asset_from_url(asset_url, **kwargs):
            if asset_url.endswith(".json"):
                return AssetDownloadItem(
                    url=asset_url, response=MagicMock(status_code=404, content=b"")
                )
            return AssetDownloadItem(
                url=asset_url,
                response=MagicMock(status_code=200, content=image_content),
            )

        mock_client = mocker.MagicMock()
        mocker.patch(
            "openfoodfacts_exports.tasks.images.get_minio_client",
            return_value=mock_client,
        )
        mocker.patch(
            "openfoodfacts_exports.tasks.images.get_asset_from_url",
            fake_get_asset_from_url,
        )
        images.upload_new_image_to_s3(
            image_id="1",
            barcode="3270160396337",
            flavor=Flavor.off,
            environment=Environment.org,
        )

        assert mock_client.put_object.call_count == 2
        calls = mock_client.put_object.call_args_list
        assert calls[0].kwargs["object_name"] == "data/327/016/039/6337/1.jpg"
        assert calls[1].kwargs["object_name"] == "data/327/016/039/6337/1.400.jpg"

    @patch("openfoodfacts_exports.tasks.images.settings.ENABLE_S3_PUSH", True)
    def test_upload_new_image_to_s3_response_none(self, mocker):
        """When AssetDownloadItem.response is None (connection error), skip that
        asset."""

        def fake_get_asset_from_url(asset_url, **kwargs):
            return AssetDownloadItem(url=asset_url, response=None)

        mock_client = mocker.MagicMock()
        mocker.patch(
            "openfoodfacts_exports.tasks.images.get_minio_client",
            return_value=mock_client,
        )
        mocker.patch(
            "openfoodfacts_exports.tasks.images.get_asset_from_url",
            fake_get_asset_from_url,
        )
        images.upload_new_image_to_s3(
            image_id="1",
            barcode="3270160396337",
            flavor=Flavor.off,
            environment=Environment.org,
        )

        # No uploads should happen since all responses are None
        mock_client.put_object.assert_not_called()
