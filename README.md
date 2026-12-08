# Open Food Facts exports

This repository contains the code that performs daily exports of the Open Food Facts database.

It fetches the JSON dumps and generate and pushes the Parquet export to [Hugging Face](https://huggingface.co/datasets/openfoodfacts/product-database).

We want to move all exports from the main off server to this new service to reduce load on the main server and to make exports more robust.

## Recent changes export

The [recent changes export](https://world.openfoodfacts.org/data/openfoodfacts_recent_changes.jsonl.gz)
is a gzip-compressed JSON Lines file published by Open Food Facts. Each line
describes a product revision rather than a complete product. Use the
[full database export](https://world.openfoodfacts.org/data) if you need a
snapshot of current products.

| Field | Meaning |
| --- | --- |
| `code` | Product barcode as a string. Keep it as text to preserve leading zeroes. |
| `rev` | Product revision number. |
| `t` | Edit timestamp in Unix seconds. |
| `diffs` | Summary details about what changed. |
| `comment` | Comment associated with the revision. |
| `userid` | Contributor identifier, which can be null. |

The compressed file is large. This example streams the first five records
without downloading the entire archive or loading it into memory:

```python
import gzip
import json
from itertools import islice
from urllib.request import urlopen

url = "https://world.openfoodfacts.org/data/openfoodfacts_recent_changes.jsonl.gz"
with urlopen(url, timeout=30) as response, gzip.open(
    response, "rt", encoding="utf-8"
) as changes:
    for line in islice(changes, 5):
        change = json.loads(line)
        print(change["code"], change["rev"], change["t"])
```

## Product history exports

Besides the current state of each product, we publish the full edit history of
Open Food Facts products: every revision of every product, and the field-level
changes between consecutive revisions, with their previous and current values.
Use them to study how products change over time (recipe reformulations,
Nutri-Score changes, label additions, ...).

Contributor identifiers are not included: user IDs are removed from the
revisions (`creator`, `editors_tags`, `last_editor`, image `uploader`, ...), so
that the history does not need to be rewritten when a contributor deletes their
account. Revision comments are kept.

All files are on AWS S3 (region `eu-west-3`) and can be downloaded without
credentials.

### Historical events dump

[`openfoodfacts_historical_events.jsonl.gz`](https://openfoodfacts-ds.s3.eu-west-3.amazonaws.com/openfoodfacts_historical_events.jsonl.gz)
contains the change history of all products in a single gzip-compressed JSON
Lines file (about 2.4 GB). It is regenerated every week, on Sunday.

Each line describes the change of one field in one revision:

```json
{"id": "3017620422003_5", "code": "3017620422003", "rev_id": 5,
 "timestamp": 1457777338, "product_type": "food", "comment": "Modification : ",
 "field": "product_name", "action": "change",
 "previous": "NUTELLA", "current": "Nutella"}
```

| Field | Meaning |
| --- | --- |
| `id` | Revision identifier, `{code}_{rev_id}`, unique across all products. |
| `code` | Product barcode as a string. Keep it as text to preserve leading zeroes. |
| `rev_id` | Revision number within the product (1 for the creation). |
| `timestamp` | Edit timestamp in Unix seconds. |
| `product_type` | `food`, `beauty`, `petfood` or `product`. |
| `comment` | Comment associated with the revision. |
| `field` | Name of the changed field, for example `brands` or `ingredients_text_fr`. Nutrition fields are named `{source}.{preparation}.{per}.nutrients.{nutrient}.{value or unit}`, for example `manufacturer.as_sold.100g.nutrients.energy-kj.value`. |
| `action` | `add`, `change` or `delete`. |
| `previous` | Value before the revision. `null` for `add`. |
| `current` | Value after the revision. `null` for `delete`. |

A revision that changes several fields gives several lines with the same `id`.
`previous` and `current` keep the JSON type of the field: most are strings or
numbers, but some are lists or objects.

This example streams the first five events without downloading the whole file:

```python
import gzip
import json
from itertools import islice
from urllib.request import urlopen

url = "https://openfoodfacts-ds.s3.eu-west-3.amazonaws.com/openfoodfacts_historical_events.jsonl.gz"
with urlopen(url, timeout=30) as response, gzip.open(
    response, "rt", encoding="utf-8"
) as events:
    for line in islice(events, 5):
        event = json.loads(line)
        print(event["code"], event["rev_id"], event["field"], event["current"])
```

With [DuckDB](https://duckdb.org/), you can query the file directly. This counts
the most frequently edited fields (the whole file is read, so it takes a while):

```sql
SELECT field, count(*) AS changes
FROM read_json(
    'https://openfoodfacts-ds.s3.eu-west-3.amazonaws.com/openfoodfacts_historical_events.jsonl.gz',
    columns = {code: 'VARCHAR', rev_id: 'INTEGER', field: 'VARCHAR'}
)
GROUP BY field
ORDER BY changes DESC
LIMIT 20;
```

### History and revisions of a single product

The same data is available per product in the `openfoodfacts-product-revisions`
bucket, at `https://openfoodfacts-product-revisions.s3.eu-west-3.amazonaws.com/`:

| Path | Content |
| --- | --- |
| `json/{code}/history.jsonl` | The change events of the product, in the format above. |
| `json/{code}/{rev}.json` | The complete product as it was at revision `{rev}`, as stored by Product Opener (with user IDs removed). |
| `json/{code}/latest.json` | A copy of the most recent revision. |

`{code}` is the barcode as stored in Open Food Facts, for example
`3017620422003`. To get the history of a product:

```bash
curl https://openfoodfacts-product-revisions.s3.eu-west-3.amazonaws.com/json/3017620422003/history.jsonl
```

To list its revisions, use the S3 listing API (1000 keys per page, continue with
`continuation-token`):

```bash
curl "https://openfoodfacts-product-revisions.s3.eu-west-3.amazonaws.com/?list-type=2&prefix=json/3017620422003/"
```

### How the history is generated

The `upload-all-revisions` command reads the product directories of Product
Opener, where each revision is stored as `{rev}.json` along with a
`changes.json` file that lists the changed fields of each revision. It uploads
the revisions that are not yet on S3, then computes the events of each new
revision by reading the changed fields in revision N-1 and revision N, and
updates `history.jsonl`. With `--recent-changes-file`, only the products listed
in the recent changes export are processed.

The weekly `publish-historical-events` job then concatenates all
`history.jsonl` files into the dump.

### Limitations

- The history is synchronized from the Product Opener data by running
  `upload-all-revisions`, not in real time. The latest revisions of a product
  may be missing; use the product API for the current state.
- Deleted products are not flagged. Filter on the barcodes of the
  [full database export](https://world.openfoodfacts.org/data) to keep only
  existing products.
- Old revisions were saved with older versions of the product schema, so some
  fields have different names or formats over time.
- `previous` and `current` are currently `null` for nutrition changes and for
  image changes (`uploaded_images`, `selected_images`). Nutrition fields such as
  `manufacturer.as_sold.100g.nutrients.energy-kj.value` name an entry
  (source, preparation, per) of the `nutrition.input_sets` list, not a path of
  keys. Until this is fixed, read the values in the `{rev}.json` revisions.

## Architecture

Two services are currently running:

- a scheduler, whose only role is to trigger the export service every day
- rq workers, that take care of all tasks: JSONL file download, Parquet export,...

The following exports are yet to migrate:

- CSV (en, fr)
- RDF (en, fr)
- daily diffs

We're also considering to move JSONL and MongoDB exports from Product Opener to this service, so that Product Opener does not handle exports anymore.

## Find the data downloads

Each data page lists the available download formats and reuse terms.

- [Open Food Facts](https://world.openfoodfacts.org/data) for food products
- [Open Beauty Facts](https://world.openbeautyfacts.org/data) for cosmetics
- [Open Products Facts](https://world.openproductsfacts.org/data) for other products
- [Open Pet Food Facts](https://world.openpetfoodfacts.org/data) for pet food

Start with a full database export if you need a slice such as products with
untaxonomized brands. JSONL has one product per line and can be streamed;
for column-oriented analysis of the food database, use the Parquet dataset
linked above.

For mobile or other offline barcode lookups, download the
[Open Food Facts mobile export](https://openfoodfacts-ds.s3.eu-west-3.amazonaws.com/openfoodfacts-mobile-dump-products.tsv.gz).
It is a gzip-compressed, tab-separated file containing barcodes, product names,
quantities, brands, and the Nutri-Score, NOVA group, and Green-Score fields.
Keep barcodes as text to preserve leading zeroes.
