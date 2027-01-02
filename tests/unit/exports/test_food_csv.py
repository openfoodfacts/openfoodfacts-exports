import csv
import gzip
import json
from pathlib import Path

import pytest

from openfoodfacts_exports import settings
from openfoodfacts_exports.exports.csv import food
from openfoodfacts_exports.exports.csv.columns import FOOD_CSV_COLUMNS
from openfoodfacts_exports.exports.csv.food import (
    export_food_csv,
    generate_image_urls,
    load_names,
    product_to_row,
    upload_food_csv,
)


def as_dict(product: dict, names: dict | None = None, lang: str = "en"):
    return dict(zip(FOOD_CSV_COLUMNS, product_to_row(product, names or {}, lang)))


def test_legacy_field_mapping():
    row = as_dict(
        {
            "code": "0012345678905",
            "product_name": "Nom",
            "product_name_en": "Name",
            "ingredients_text": "A\tB\nC",
            "brands_tags": ["xx:brand"],
            "created_t": 1,
            "last_modified_t": 0,
            "categories_tags": ["en:foods", "en:biscuits"],
            "countries_tags": ["en:france"],
            "nutriments": {"fat_100g": 0, "salt_100g": 7e-5},
            "ecoscore_score": 42,
            "images": {"front_fr": {"rev": "2", "sizes": {}}},
        },
        {
            "categories": {"en:foods": "Foods", "en:biscuits": "Biscuits"},
            "countries": {"en:france": "France"},
        },
    )
    assert row["code"] == "0012345678905"
    assert row["product_name"] == "Name"
    assert row["ingredients_text"] == "A B C"
    assert row["brands_tags"] == "xx:brand"
    assert row["brands_en"] == "brand"
    assert row["categories_en"] == "Foods,Biscuits"
    assert row["countries_en"] == "France"
    assert row["main_category"] == "en:biscuits"
    assert row["main_category_en"] == "Biscuits"
    assert row["created_datetime"] == "1970-01-01T00:00:01Z"
    assert row["last_modified_datetime"] == ""
    assert row["fat_100g"] == "0"
    assert row["salt_100g"] == "0.00007"
    assert row["environmental_score_score"] == "42"
    assert row["image_url"].endswith("/001/234/567/8905/front_fr.2.400.jpg")
    assert row["image_small_url"].endswith("front_fr.2.200.jpg")


def test_new_nutrition_and_image_schema():
    row = as_dict(
        {
            "code": "123",
            "nutrition": {
                "aggregated_set": {
                    "per": "100g",
                    "nutrients": {"fat": {"value": 12.5}},
                }
            },
            "images": {
                "selected": {
                    "front": {
                        "en": {
                            "sizes": {"400": {"url": "https://example.org/front.jpg"}},
                        }
                    }
                }
            },
        }
    )
    assert row["fat_100g"] == "12.5"
    assert row["image_url"] == "https://example.org/front.jpg"
    assert row["salt_100g"] == ""
    assert (
        as_dict(
            {
                "code": "123",
                "nutrition": {
                    "aggregated_set": {
                        "per": "serving",
                        "nutrients": {"fat": {"value": 12.5}},
                    }
                },
            }
        )["fat_100g"]
        == ""
    )


def test_images_prefer_english_then_main_language():
    urls = generate_image_urls(
        {
            "code": "123",
            "lang": "fr",
            "images": {
                "front_en": {"rev": 3},
                "front_fr": {"rev": 4},
                "ingredients_fr": {"rev": 5},
            },
        }
    )
    assert urls["image_url"].endswith("front_en.3.400.jpg")
    assert urls["image_ingredients_url"].endswith("ingredients_fr.5.400.jpg")


@pytest.mark.parametrize(
    "records,passes",
    [
        ([], False),
        ([{}], False),
        ([{"code": "123"}, {}, {}], False),
        ([{"code": "123"}, {}], True),
    ],
)
def test_csv_quality_and_previous_file(tmp_path, monkeypatch, records, passes):
    monkeypatch.setattr(settings, "MAX_EXPORT_REJECTION_RATE", 0.5)
    source = tmp_path / "source.jsonl.gz"
    with gzip.open(source, "wt") as stream:
        for record in records:
            stream.write(json.dumps(record) + "\n")
    output = tmp_path / "food.csv"
    output.write_bytes(b"previous export")
    if not passes:
        with pytest.raises(ValueError):
            export_food_csv(source, output, names={})
        assert output.read_bytes() == b"previous export"
    else:
        stats = export_food_csv(source, output, names={})
        assert stats.records_read == 2
        assert stats.records_exported == stats.records_rejected == 1
        with output.open() as stream:
            rows = list(csv.reader(stream, delimiter="\t"))
        assert rows[0] == list(FOOD_CSV_COLUMNS)
        assert len(rows[1]) == 211
        assert rows[1][0] == "123"
    assert not list(tmp_path.glob("tmp*"))


def test_csv_missing_source(tmp_path, mocker):
    load = mocker.patch("openfoodfacts_exports.exports.csv.food.load_names")
    with pytest.raises(FileNotFoundError):
        export_food_csv(tmp_path / "missing", tmp_path / "output.csv.gz")
    load.assert_not_called()


def test_taxonomy_names_use_sdk(tmp_path, monkeypatch, mocker):
    monkeypatch.setattr(settings, "DATASET_DIR", tmp_path)

    payload = {
        "en:france": {"name": {"en": "France"}},
        "xx:test": {"name": {"xx": "International"}},
        "fr:unknown": {},
    }
    taxonomy = mocker.Mock()
    taxonomy.keys.return_value = payload.keys()
    taxonomy.get_localized_name.side_effect = lambda tag, language: (
        payload.get(tag, {}).get("name", {}).get(language)
        or payload.get(tag, {}).get("name", {}).get("xx")
        or tag
    )
    get_taxonomy = mocker.patch(
        "openfoodfacts_exports.exports.csv.food.get_taxonomy",
        return_value=taxonomy,
    )
    names = load_names("en")
    assert names["countries"]["en:france"] == "France"
    assert names["countries"]["xx:test"] == "International"
    assert names["countries"]["fr:unknown"] == "fr:unknown"
    assert names["food_groups"]["en:france"] == "France"
    assert get_taxonomy.call_count == 9
    assert all(call.kwargs["download_newer"] for call in get_taxonomy.call_args_list)
    assert any(
        call.args[0] is food.TaxonomyType.food_group
        for call in get_taxonomy.call_args_list
    )


@pytest.mark.parametrize("enabled", [0, 1])
def test_csv_upload_setting(monkeypatch, mocker, enabled):
    monkeypatch.setattr(settings, "ENABLE_S3_PUSH", enabled)
    monkeypatch.setattr(settings, "ENABLE_CSV_PUSH", enabled)
    client = mocker.patch("openfoodfacts_exports.exports.csv.food.get_minio_client")
    output = Path("food.csv.gz")
    upload_food_csv(output)
    if enabled:
        client.return_value.fput_object.assert_called_once_with(
            settings.AWS_S3_DATASET_BUCKET,
            output.name,
            str(output),
            content_type="application/gzip",
        )
    else:
        client.assert_not_called()


def test_taxonomy_download_error_propagates(tmp_path, monkeypatch, mocker):
    import requests

    monkeypatch.setattr(settings, "DATASET_DIR", tmp_path)
    get_taxonomy = mocker.patch(
        "openfoodfacts_exports.exports.csv.food.get_taxonomy",
        side_effect=requests.HTTPError("download failed"),
    )
    with pytest.raises(requests.HTTPError):
        load_names("en")
    get_taxonomy.assert_called_once()
    assert not (tmp_path / "taxonomies").exists()


@pytest.mark.parametrize("value,expected", [(True, "on"), (False, ""), ("on", "on")])
def test_no_nutrition_flag(value, expected):
    assert (
        as_dict({"code": "123", "no_nutrition_data": value})["no_nutrition_data"]
        == expected
    )


def test_missing_cells_skip_formatting(mocker):
    formatter = mocker.patch.object(food, "format_value", wraps=food.format_value)
    row = as_dict({"code": "123", "nutriments": {"fat_100g": 0}})
    assert row["fat_100g"] == "0"
    assert row["salt_100g"] == ""
    assert all(call.args[0] is not None for call in formatter.call_args_list)
    assert formatter.call_count < len(FOOD_CSV_COLUMNS)


@pytest.mark.parametrize("level", [0, 1, 6, 9])
def test_configured_gzip_level(tmp_path, monkeypatch, mocker, level):
    monkeypatch.setattr(settings, "CSV_GZIP_COMPRESSION_LEVEL", level)
    source = tmp_path / "source.csv"
    source.write_text("code\tproduct_name\n123\tExample\n")
    output = tmp_path / "food.csv.gz"
    food.compress_food_csv_gzip(source, output)
    with gzip.open(output, "rb") as stream:
        assert stream.read() == source.read_bytes()


@pytest.mark.parametrize("level", [-1, 10])
def test_invalid_gzip_level_preserves_output(tmp_path, monkeypatch, mocker, level):
    monkeypatch.setattr(settings, "CSV_GZIP_COMPRESSION_LEVEL", level)
    source = tmp_path / "source.jsonl"
    source.write_text('{"code":"123"}\n')
    output = tmp_path / "food.csv.gz"
    output.write_bytes(b"previous export")
    load = mocker.patch("openfoodfacts_exports.exports.csv.food.load_names")
    with pytest.raises(ValueError, match="compression level"):
        food.compress_food_csv_gzip(source, output)
    load.assert_not_called()
    assert output.read_bytes() == b"previous export"


@pytest.mark.parametrize("level", [3, 19])
def test_zstd_preserves_csv_content(tmp_path, monkeypatch, level):
    import zstandard

    monkeypatch.setattr(settings, "CSV_ZSTD_COMPRESSION_LEVEL", level)
    source = tmp_path / "source.csv"
    source.write_text("code\tproduct_name\n00123\tExample\n")
    gzip_path = tmp_path / "food.csv.gz"
    output = tmp_path / "food.csv.zst"
    food.compress_food_csv_zstd(source, output)
    assert not gzip_path.exists()
    food.compress_food_csv_gzip(source, gzip_path)
    with output.open("rb") as stream:
        with zstandard.ZstdDecompressor().stream_reader(stream) as reader:
            assert reader.read() == source.read_bytes()


@pytest.mark.parametrize("format_name", ["gzip", "zstd"])
@pytest.mark.parametrize("failure", ["missing", "invalid_level"])
def test_compression_failure_preserves_existing_file(
    tmp_path,
    monkeypatch,
    format_name,
    failure,
):
    source = tmp_path / "source.csv"
    output = tmp_path / "compressed"
    output.write_bytes(b"previous export")
    if failure == "invalid_level":
        setting = (
            "CSV_GZIP_COMPRESSION_LEVEL"
            if format_name == "gzip"
            else "CSV_ZSTD_COMPRESSION_LEVEL"
        )
        monkeypatch.setattr(settings, setting, 23)
        error = ValueError
    else:
        error = FileNotFoundError
    compress = getattr(food, f"compress_food_csv_{format_name}")
    with pytest.raises(error):
        compress(source, output)
    assert output.read_bytes() == b"previous export"
    assert not list(tmp_path.glob("tmp*"))


def test_shared_plain_export_and_cleanup(tmp_path):
    import zstandard

    source = tmp_path / "source.jsonl"
    source.write_text('{"code":"00123", "product_name":"Example"}\n')
    plain = tmp_path / "food.csv"
    gzip_path = tmp_path / "food.csv.gz"
    zstd_path = tmp_path / "food.csv.zst"
    stats = export_food_csv(source, plain, names={})
    assert stats.records_exported == 1
    expected = plain.read_bytes()
    food.compress_food_csv_gzip(plain, gzip_path)
    assert plain.exists()
    food.compress_food_csv_zstd(plain, zstd_path)
    with gzip.open(gzip_path, "rb") as stream:
        assert stream.read() == expected
    with zstd_path.open("rb") as stream:
        with zstandard.ZstdDecompressor().stream_reader(stream) as reader:
            assert reader.read() == expected
    food.cleanup_food_csv(plain)
    food.cleanup_food_csv(plain)
    assert not plain.exists()
    assert gzip_path.exists() and zstd_path.exists()


def test_zstd_upload_content_type(monkeypatch, mocker):
    monkeypatch.setattr(settings, "ENABLE_S3_PUSH", 1)
    monkeypatch.setattr(settings, "ENABLE_CSV_PUSH", 1)
    client = mocker.patch.object(food, "get_minio_client")
    output = Path("en.openfoodfacts.org.products.csv.zst")
    upload_food_csv(output)
    client.return_value.fput_object.assert_called_once_with(
        settings.AWS_S3_DATASET_BUCKET,
        output.name,
        str(output),
        content_type="application/zstd",
    )


@pytest.mark.parametrize("format_name", ["gzip", "zstd"])
def test_interrupted_compression_keeps_plain_and_previous_output(
    tmp_path,
    mocker,
    format_name,
):
    source = tmp_path / "source.csv"
    source.write_bytes(b"validated CSV")
    output = tmp_path / "compressed"
    output.write_bytes(b"previous export")

    def fail_copy(source, destination, **kwargs):
        destination.write(b"partial output")
        raise OSError("write failed")

    if format_name == "gzip":
        mocker.patch.object(food.shutil, "copyfileobj", side_effect=fail_copy)
    else:
        compressor = mocker.Mock()
        compressor.copy_stream.side_effect = fail_copy
        mocker.patch.object(food.zstandard, "ZstdCompressor", return_value=compressor)
    with pytest.raises(OSError, match="write failed"):
        getattr(food, f"compress_food_csv_{format_name}")(source, output)
    assert source.read_bytes() == b"validated CSV"
    assert output.read_bytes() == b"previous export"
    assert not list(tmp_path.glob("tmp*"))


def test_export_counts_non_object_record_as_rejected(tmp_path):
    dataset_path = tmp_path / "products.jsonl"
    dataset_path.write_text('{"code":"123"}\nnull\n{"code":"456"}\n', encoding="utf-8")
    output_path = tmp_path / "products.tsv"

    stats = export_food_csv(dataset_path, output_path, names={})

    assert stats.records_read == 3
    assert stats.records_exported == 2
    assert stats.records_rejected == 1
    with output_path.open(encoding="utf-8", newline="") as stream:
        rows = csv.DictReader(stream, delimiter="\t")
        assert [row["code"] for row in rows] == ["123", "456"]
