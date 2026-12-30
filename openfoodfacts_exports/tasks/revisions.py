import glob
import gzip
import io
import logging
import typing
from pathlib import Path
from typing import Any, Generator, Iterable

import orjson
import tqdm
from diskcache import Cache
from minio import Minio, S3Error
from openfoodfacts import normalize_barcode
from openfoodfacts.images import (
    extract_barcode_from_path,
    split_barcode,
)
from openfoodfacts.types import JSONType
from pydantic import BaseModel

from openfoodfacts_exports import settings
from openfoodfacts_exports.exports.historical_events import (
    HistoryEvent,
    RevisionInfo,
    generate_events,
)
from openfoodfacts_exports.utils import get_minio_client

logger = logging.getLogger(__name__)


def upload_revision_history(
    code: str,
    product_dir: Path,
    product_type: str,
    minio_client: Minio,
) -> list[HistoryEvent]:
    changes = product_dir / "changes.json"
    if not changes.exists():
        logger.info("Skipping revision history for %s: changes.json not found", code)
        return []
    changes = orjson.loads(changes.read_text())
    changes_by_rev_id = {
        change.get("rev", i + 1): change for i, change in enumerate(changes)
    }

    if not changes:
        logger.warning("changes.json is empty for %s", code)
        return []

    history_events = get_history_events(code=code, minio_client=minio_client)
    seen_rev_ids = None
    if history_events:
        seen_rev_ids = set(event.rev_id for event in history_events)
    else:
        # history_events is None, it means history.jsonl was not found on S3
        history_events = []

    revision_filepaths = sorted(
        (p for p in product_dir.glob("*.json") if p.stem.isdigit()),
        key=lambda p: int(p.stem),
    )
    new_events: list[HistoryEvent] = []
    previous_product: JSONType | None = None
    for index, revision_filepath in enumerate(revision_filepaths):
        rev_id = int(revision_filepath.stem)
        if seen_rev_ids is not None and rev_id in seen_rev_ids:
            previous_product = None
            continue
        current_product = strip_product_from_user_ids(
            orjson.loads(revision_filepath.read_text())
        )
        change = changes_by_rev_id.get(rev_id)
        if not change:
            logger.warning("No change found for revision %s", rev_id)
            previous_product = current_product
            continue

        diffs = change.get("diffs", [])
        if not diffs:
            logger.debug("No diffs found for revision %s", rev_id)
            previous_product = current_product
            continue
        # Load a skipped predecessor only when a new event needs it.
        if previous_product is None and index:
            previous_product = strip_product_from_user_ids(
                orjson.loads(revision_filepaths[index - 1].read_text())
            )
        rev_info = RevisionInfo(
            code=code,
            rev_id=rev_id,
            timestamp=change.get("t", None),
            product_type=product_type,
            comment=change.get("comment", None),
        )
        new_events += generate_events(
            rev_info, diffs, previous_product, current_product
        )
        previous_product = current_product

    if new_events:
        history_events += new_events
        # Sort events by rev_id to ensure they are in chronological order
        history_events = sorted(history_events, key=lambda e: e.rev_id)
        if history_events:
            upload_history_file(
                events=[h.model_dump() for h in history_events],
                code=code,
                minio_client=minio_client,
            )
        return history_events
    return []


def get_history_events(code: str, minio_client: Minio) -> list[HistoryEvent] | None:
    """Get the all history events for a product from the Minio bucket.

    Args:
        code: The barcode of the product.
        minio_client: The Minio client to use for downloading.

    Returns:
        The list of events in the history.jsonl file, or None if the history.jsonl file
        does not exist.
    """
    revision_path = generate_revision_path("json", code, "history.jsonl")
    response = None
    try:
        response = minio_client.get_object(
            bucket_name=settings.AWS_S3_REVISION_BUCKET, object_name=revision_path
        )
        return [
            HistoryEvent.model_validate(orjson.loads(line))
            for line in response.data.splitlines()
        ]
    except S3Error as e:
        if e.response.status == 404:
            return None
        else:
            raise
    finally:
        if response:
            response.close()
            response.release_conn()


def upload_history_file(events: list[JSONType], code: str, minio_client: Minio) -> None:
    """Upload the history.jsonl file for a product to the Minio bucket.

    Args:
        events: The list of events to upload.
        code: The barcode of the product.
        minio_client: The Minio client to use for uploading.
    """
    revision_path = generate_revision_path("json", code, "history.jsonl")
    fp = io.BytesIO()
    file_length = 0
    with fp:
        for event in events:
            event_bytes = orjson.dumps(event) + b"\n"
            fp.write(event_bytes)
            file_length += len(event_bytes)
        fp.seek(0)
        logger.debug(
            "Uploading history.jsonl for barcode %s at %s", code, revision_path
        )
        minio_client.put_object(
            bucket_name=settings.AWS_S3_REVISION_BUCKET,
            object_name=revision_path,
            data=fp,
            length=file_length,
            content_type="application/json",
        )


def upload_all_revisions_from_dir(
    product_type: str,
    root_dir: Path,
    upload_history: bool = True,
    overwrite: bool = False,
    only_codes: Iterable[str] | None = None,
) -> None:
    """Upload all revisions of all products, along with their history (if
    `upload_history` is `True`).

    This function iterates over all directories in the given `root_dir`,
    only selecting product directories (directories with only digits in their path)
    that contain revision files (as JSON).

    If `only_codes` is not `None`, product directories that are not in this iterable
    will be skipped.

    All revision files are then uploaded to S3. If `overwrite` is False, we first
    fetch the existing revision file from S3 and compare it with the local files,
    skipping the revision files that were already uploaded.

    If `upload_history` is `True`, we generate and upload to S3 a `history.jsonl`
    file that contains the full change history. We first fetch the `history.jsonl`
    file from S3 (if it exists), optionally add missing history events, and then upload
    the updated file.

    Args:
        product_type (str): The type of product to upload revisions for (ex: `food`,
            `beauty`,...)
        root_dir (Path): The root directory containing product directories, for example
            `/rpool/off-backups/podata-nvme/products/`
        upload_history (bool, optional): Whether to refresh and upload the history.jsonl
            file. Defaults to True.
        overwrite (bool, optional): Whether to overwrite existing revision files on S3,
            even if they already exist. Defaults to False.
        only_codes (Iterable[str] | None, optional): A list of product codes to upload
            revisions for. If `None`, we iterate over all directory to find product
            directory, otherwise we generate product directory paths from the codes.
            Defaults to `None`.
    """
    logger.info("Uploading all revisions from %s...", root_dir)
    minio_client = get_minio_client()
    if only_codes:
        dir_iterator = ("/".join(split_barcode(code)) for code in only_codes)
    else:
        dir_iterator = glob.iglob("**/*", root_dir=root_dir, recursive=True)

    uploaded_revisions = 0
    uploaded_history = 0
    pbar = tqdm.tqdm(dir_iterator, desc="product directory")
    for relative_dir in pbar:
        product_dir = root_dir / relative_dir
        # We perform quick checks that don't need disk access to discard paths
        # that do not contain product revision files.
        # First directory in hierarchy is necessary a digit if it's a product dir
        if "/" in relative_dir and not relative_dir.split("/")[0].isdigit():
            continue
        digit_parts = [x for x in relative_dir.split("/") if x.isdigit()]
        if not digit_parts:
            continue
        # Product directory for barcode > 8 are in the format 324/425/085/5343,
        # so if we have a directory with only 2 or 3 digit parts, we're not deep
        # enough
        if 2 <= len(digit_parts) <= 3:
            continue
        if (
            product_dir.is_dir()
            # Check that the directory name is a barcode (all digits)
            and str(product_dir.relative_to(root_dir)).replace("/", "").isdigit()
            # Check that the directory contains JSON files
            and any(True for _ in product_dir.glob("*.json"))
        ):
            # extract_barcode_from_path expects a file path, not a directory path
            # so we add a fake file path to get the barcode
            code = extract_barcode_from_path(
                str(product_dir.relative_to(root_dir) / "f")
            )
            if code is None:
                continue
            try:
                uploaded_revisions += upload_revisions_from_product_dir(
                    code=code,
                    product_dir=product_dir,
                    minio_client=minio_client,
                    overwrite=overwrite,
                )
            except Exception:
                logger.exception(
                    "Exception caught while uploading revisions for product %s", code
                )
                continue

            if upload_history:
                try:
                    history_events = upload_revision_history(
                        code=code,
                        product_dir=product_dir,
                        product_type=product_type,
                        minio_client=minio_client,
                    )
                    uploaded_history += bool(history_events)
                except Exception:
                    logger.exception(
                        "Exception caught while uploading history for product %s",
                        code,
                    )

            pbar.set_postfix(
                {
                    "uploaded_revisions": uploaded_revisions,
                    "uploaded_history": uploaded_history,
                }
            )


class RecentChange(BaseModel):
    comment: str
    diffs: dict[str, Any]
    userid: str | None
    rev: int
    code: str
    t: int


def recent_changes_iter(file_path: Path) -> Generator[RecentChange, None, None]:
    with gzip.open(file_path, "rt") as f:
        for line in f:
            yield RecentChange.model_validate_json(line)


def upload_all_revisions_from_recent_changes(
    product_type: str,
    root_dir: Path,
    recent_change_file: Path,
    min_timestamp: int | None = None,
    upload_history: bool = True,
    overwrite: bool = False,
    only_codes: Iterable[str] | None = None,
    use_cache: bool = True,
):
    """Upload all revisions of all products, along with their history (if
    `upload_history` is `True`), from a recent_changes JSONL file.

    This function iterates over recent changes JSONL file
    (https://static.openfoodfacts.org/data/openfoodfacts_recent_changes.jsonl.gz),
    and for each recent change, it synchronizes all revisions with AWS S3, and
    upload a new history file if needed.

    If `only_codes` is not `None`, only products with codes in `only_codes` will be
    synchronized.

    If `overwrite` is False, we first fetch the existing revision file from S3 and
    compare it with the local files, skipping the revision files that were already
    uploaded.

    If `upload_history` is `True`, we generate and upload to S3 a `history.jsonl`
    file that contains the full change history. We first fetch the `history.jsonl`
    file from S3 (if it exists), optionally add missing history events, and then upload
    the updated file.

    Args:
        product_type (str): The type of product to upload revisions for (ex: `food`,
            `beauty`,...)
        root_dir (Path): The root directory containing product directories, for example
            `/rpool/off-backups/podata-nvme/products/`
        recent_change_file (Path): The path to the recent change file (JSONL).
        min_timestamp (int, optional): if provided, only changes at or after this
            timestamp will be considered.
        upload_history (bool, optional): Whether to refresh and upload the history.jsonl
            file. Defaults to True.
        overwrite (bool, optional): Whether to overwrite existing revision files on S3,
            even if they already exist. Defaults to False.
        only_codes (Iterable[str] | None, optional): A list of product codes to upload
            revisions for. If `None`, we iterate over all directory to find product
            directory, otherwise we generate product directory paths from the codes.
            Defaults to `None`.
        use_cache (bool): if true, use a local cache (based on diskcache) to know
            whether all product revisions were already uploaded. This should speed up
            the process considerably. The path of the cache directory is by default
            $USER/.cache/openfoodfacts_exports/diskcache,
            but can be set with the $OPENFOODFACTS_EXPORT_DISKCACHE_PATH envvar.
    """
    logger.info("Uploading all revisions from %s...", root_dir)
    minio_client = get_minio_client()

    uploaded_revisions = 0
    uploaded_history = 0
    cache_dir = (
        (
            Path(settings.OPENFOODFACTS_EXPORT_DISKCACHE_PATH)
            if settings.OPENFOODFACTS_EXPORT_DISKCACHE_PATH
            else Path("~/.cache/openfoodfacts_exports/diskcache")
        )
        .expanduser()
        .resolve()
    )
    cache = Cache(directory=cache_dir)
    if use_cache:
        logger.info("%d items in cache", len(cache))

    with cache:
        pbar = tqdm.tqdm(recent_changes_iter(recent_change_file), desc="recent changes")
        for recent_change in pbar:
            recent_change = typing.cast(RecentChange, recent_change)
            code = normalize_barcode(recent_change.code)
            timestamp = recent_change.t
            cache_key = f"upload_revision_from_recent_changes:{code}"
            if use_cache and cache_key in cache:
                logger.debug(
                    "Skipping recent change %s (code: %s) due to cache hit",
                    timestamp,
                    code,
                )
                continue
            product_dir = root_dir / "/".join(split_barcode(code))

            if min_timestamp and timestamp < min_timestamp:
                logger.debug(
                    "Timestamp of recent change is lower than min_timestamp (%s < %s), "
                    "skipping",
                    recent_change.t,
                    min_timestamp,
                )
                continue

            if only_codes and recent_change.code not in only_codes:
                continue

            if not product_dir.is_dir():
                logger.info("Product dir %s not found", product_dir)
                if use_cache:
                    cache.set(cache_key, None)
                continue

            if (
                # Check that the directory contains JSON files
                any(True for _ in product_dir.glob("*.json"))
            ):
                try:
                    uploaded_revisions += upload_revisions_from_product_dir(
                        code=code,
                        product_dir=product_dir,
                        minio_client=minio_client,
                        overwrite=overwrite,
                    )
                except Exception:
                    logger.exception(
                        "Exception caught while uploading revisions for product %s",
                        code,
                    )
                    continue

                if upload_history:
                    try:
                        history_events = upload_revision_history(
                            code=code,
                            product_dir=product_dir,
                            product_type=product_type,
                            minio_client=minio_client,
                        )
                        uploaded_history += bool(history_events)
                    except Exception:
                        logger.exception(
                            "Exception caught while uploading history for product %s",
                            code,
                        )
                        continue
                if use_cache:
                    cache.set(cache_key, None)
                pbar.set_postfix(
                    {
                        "uploaded_revisions": uploaded_revisions,
                        "uploaded_history": uploaded_history,
                        "timestamp": str(timestamp),
                    }
                )
            else:
                logger.warning("Product dir %s contains no JSON files", product_dir)
                if use_cache:
                    cache.set(cache_key, None)


def upload_revisions_from_product_dir(
    code: str, product_dir: Path, minio_client: Minio, overwrite: bool = False
) -> int:
    """Upload all revision of a product stored as JSON files in a directory.

    Args:
        code: The code of the product.
        product_dir: The directory containing the product's revision files (JSON).
        minio_client: The Minio client to use for uploading.
        overwrite: Whether to overwrite existing files on S3. If false, existing files
            will be skipped.
    Returns:
        The number of revisions uploaded.
    """
    # Revision IDs in reverse order (from highest=latest to lowest)
    revision_filepaths = sorted(
        (p for p in product_dir.glob("*.json") if p.stem.isdigit()),
        reverse=True,
        key=lambda p: int(p.stem),
    )
    if not overwrite:
        existing_revisions = get_existing_s3_revisions(code, minio_client)
    else:
        existing_revisions = set()

    uploaded = 0
    for i, revision_filepath in enumerate(revision_filepaths):
        rev_id = int(revision_filepath.stem)
        if rev_id in existing_revisions:
            logger.debug(
                "Skipping revision %d for barcode %s (already exists)",
                rev_id,
                code,
            )
            continue
        product = orjson.loads(revision_filepath.read_text())
        product = strip_product_from_user_ids(product)
        logger.debug(
            "Uploading revision %d/%d for barcode %s",
            i + 1,
            len(revision_filepaths),
            code,
        )
        upload_revision(
            minio_client=minio_client,
            prefix="json",
            code=code,
            product=product,
            set_as_latest=(i == 0),
        )
        uploaded += 1
    return uploaded


def get_existing_s3_revisions(code: str, minio_client: Minio) -> set[int]:
    """Return the set of existing S3 revision numbers for the given code.

    Args:
        code: The product code.
        minio_client: The Minio client.
    Returns:
        The set of existing S3 revision numbers, as integers.
    """
    objects = minio_client.list_objects(
        bucket_name=settings.AWS_S3_REVISION_BUCKET, prefix=f"json/{code}/"
    )
    return {
        int(Path(obj.object_name).stem)
        for obj in objects
        if obj.object_name.endswith(".json") and Path(obj.object_name).stem.isdigit()
    }


def strip_product_from_user_ids(product: JSONType) -> JSONType:
    """Strip the product from any user ID, so that we respect the right of the user to
    be forgotten. This function is intended to be used when saving historical data, so
    that we don't have to modify these files when a user ask for account deletion."""
    product = product.copy()
    for field_name in list(
        k
        for k in product.keys()
        if k
        in {
            "checkers_tags",
            "correctors_tags",
            "creator",
            "editors_tags",
            "informers_tags",
            "last_checker",
            "last_editor",
            "last_modified_by",
            "photographers_tags",
        }
    ):
        product.pop(field_name)

    images = product.get("images", {})

    if "uploaded" in images:
        # New images schema, with `uploaded` and `selected` fields
        uploaded = images["uploaded"]
        for image_key, image_data in uploaded.items():
            if "uploader" in image_data:
                image_data = image_data.copy()
                image_data.pop("uploader")
                uploaded[image_key] = image_data
    else:
        # Legacy image schema, with image ID as keys
        for image_key, image_data in images.items():
            if "uploader" in image_data:
                image_data = image_data.copy()
                image_data.pop("uploader")
                images[image_key] = image_data
    return product


def upload_revision(
    minio_client: Minio,
    prefix: str,
    code: str,
    product: JSONType,
    set_as_latest: bool = False,
) -> None:
    """Upload a product revision to S3.

    Args:
        minio_client: The Minio client.
        prefix: A path prefix to use for the revision path.
        code: The code of the product.
        product: The product data.
        set_as_latest: Whether to upload a revision named "latest.json" alongside the
            regular revision with the same content.
    """
    rev = product["rev"]
    revision_path = generate_revision_path(prefix, code, f"{rev}.json")
    product_bytes = orjson.dumps(product)
    fp = io.BytesIO(product_bytes)
    fp.seek(0)
    logger.debug("Uploading revision %s for barcode %s at %s", rev, code, revision_path)
    minio_client.put_object(
        bucket_name=settings.AWS_S3_REVISION_BUCKET,
        object_name=revision_path,
        data=fp,
        length=len(product_bytes),
        content_type="application/json",
    )
    if set_as_latest:
        logger.debug(
            "Setting revision %s as latest for barcode %s at %s",
            rev,
            code,
            revision_path,
        )
        fp.seek(0)
        latest_path = str(Path(revision_path).with_name("latest.json"))
        minio_client.put_object(
            bucket_name=settings.AWS_S3_REVISION_BUCKET,
            object_name=latest_path,
            data=fp,
            length=len(product_bytes),
            content_type="application/json",
        )


def generate_revision_path(
    prefix: str,
    barcode: str,
    filename: str,
) -> str:
    """Generate the file path when uploading product revisions or historical events to
    S3.

    Args:
        prefix: A path prefix to use for the revision path.
        barcode: The barcode of the product.
        filename: The filename to use.

    Returns:
        The revision path.
    """
    return f"{prefix}/{barcode}/{filename}"
