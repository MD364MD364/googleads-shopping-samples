from __future__ import print_function
import sys
import json
import time
import re
import atexit
import threading
from datetime import datetime
from copy import copy
from concurrent.futures import ThreadPoolExecutor, as_completed
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from pathlib import Path
from urllib.parse import urlencode

import mariadb
import bigcommerce
import requests
from google.auth.transport.requests import Request as GoogleAuthRequest
from google.oauth2.credentials import Credentials
from requests.auth import HTTPBasicAuth
from slugify import slugify


# ---------------------------------------------------------------------------
# Merchant API configuration
# ---------------------------------------------------------------------------
MERCHANT_ID = "507522930"
MERCHANT_DATASOURCE_CA = "accounts/507522930/dataSources/10705822141"
MERCHANT_DATASOURCE_US = "accounts/507522930/dataSources/10704717236"
MERCHANT_INSERT_URL = (
    f"https://merchantapi.googleapis.com/products/v1/"
    f"accounts/{MERCHANT_ID}/productInputs:insert"
)
MERCHANT_SCOPE = "https://www.googleapis.com/auth/content"

# The OAuth token generated during setup must live beside this script.
SCRIPT_DIR = Path(__file__).resolve().parent
TOKEN_FILE = SCRIPT_DIR / "token.json"

# Persistent console logging. Everything printed to stdout/stderr is also
# appended to this file, which is useful when Task Scheduler closes the window.
LOG_DIR = SCRIPT_DIR / "merchant-logs"
LOG_FILE = LOG_DIR / "merchant-sync.log"

_log_file_handle = None
_log_lock = threading.Lock()
_original_stdout = sys.stdout
_original_stderr = sys.stderr


class TeeStream:
    def __init__(self, original_stream, log_stream):
        self.original_stream = original_stream
        self.log_stream = log_stream

    def write(self, data):
        if not data:
            return 0
        with _log_lock:
            self.original_stream.write(data)
            self.original_stream.flush()
            self.log_stream.write(data)
            self.log_stream.flush()
        return len(data)

    def flush(self):
        with _log_lock:
            self.original_stream.flush()
            self.log_stream.flush()

    @property
    def encoding(self):
        return getattr(self.original_stream, "encoding", "utf-8")

    def isatty(self):
        return False


def finish_run_logging():
    global _log_file_handle

    if _log_file_handle is None:
        return

    try:
        print(
            f"Merchant Center sync process finished: "
            f"{datetime.now().astimezone().isoformat(timespec='seconds')}"
        )
        print("=" * 80)
    except Exception:
        pass

    try:
        sys.stdout.flush()
        sys.stderr.flush()
    except Exception:
        pass

    sys.stdout = _original_stdout
    sys.stderr = _original_stderr

    try:
        _log_file_handle.close()
    except Exception:
        pass

    _log_file_handle = None


def setup_run_logging():
    global _log_file_handle

    LOG_DIR.mkdir(parents=True, exist_ok=True)
    _log_file_handle = LOG_FILE.open("a", encoding="utf-8", buffering=1)

    sys.stdout = TeeStream(_original_stdout, _log_file_handle)
    sys.stderr = TeeStream(_original_stderr, _log_file_handle)

    atexit.register(finish_run_logging)

    print()
    print("=" * 80)
    print(
        f"Merchant Center sync started: "
        f"{datetime.now().astimezone().isoformat(timespec='seconds')}"
    )
    print(f"Log file: {LOG_FILE}")
    print(f"TEST_MODE: {TEST_MODE}")
    print(f"ALL_SYNC: {ALL_SYNC}")
    print("=" * 80)

# SAFE DEFAULT: while TEST_MODE is True, ONLY SKUs listed here can be submitted.
# Leave this list empty until you are ready to choose the first test batch.
TEST_MODE = False

# FULL CATALOGUE SYNC: when TEST_MODE is False and ALL_SYNC is True, submit
# every Merchant-eligible product with googlemcavail=true instead of only rows
# currently queued with statusMerchantCenter='2'.
ALL_SYNC = False

TEST_SKUS = [
#    "EX01",
    "EX02",
    "EX02B",
    "EX02BP",
    "EX02C",
    "EX02VB",
#    "FSPINFO",
#    "SI2TEAA",
#    "TRAININGEMLB1"
]

# Test runs write the exact Merchant API request/response JSON here and DO NOT
# change statusMerchantCenter in MariaDB.
TEST_OUTPUT_DIR = SCRIPT_DIR / "merchant-test-output"
MERCHANT_BATCH_SIZE = 50
MERCHANT_MAX_WORKERS = 8
MERCHANT_REQUEST_TIMEOUT = 30

# BCU-144: Spire UDF "producthightlights" (spelled so in Spire; highlights
# separated by commas) is sent as Merchant Center product highlights. From
# 14.12 to 17.12.2026 it was "Primary Search", but search terms must not go
# there. Google accepts 2-100 highlights of up to 150 characters each and
# disapproves a product that has only one.
PRODUCT_HIGHLIGHT_UDF = 'producthightlights'
PRODUCT_HIGHLIGHT_LIMIT = 100
PRODUCT_HIGHLIGHT_MAX_CHARS = 150
PRODUCT_HIGHLIGHT_MIN_COUNT = 2


_merchant_credentials = None


def get_merchant_credentials():
    global _merchant_credentials

    if _merchant_credentials is None:
        if not TOKEN_FILE.exists():
            raise FileNotFoundError(
                f"Merchant OAuth token not found: {TOKEN_FILE}"
            )
        _merchant_credentials = Credentials.from_authorized_user_file(
            str(TOKEN_FILE),
            [MERCHANT_SCOPE],
        )

    if not _merchant_credentials.valid:
        if _merchant_credentials.expired and _merchant_credentials.refresh_token:
            _merchant_credentials.refresh(GoogleAuthRequest())
        else:
            raise RuntimeError(
                "Merchant OAuth credentials are invalid and cannot be refreshed."
            )

    return _merchant_credentials


def with_query_parameters(url, **params):
    return url + ("&" if "?" in url else "?") + urlencode(params)


def safe_filename(value):
    return re.sub(r"[^A-Za-z0-9._-]+", "_", str(value)).strip("_") or "product"


def write_test_json(sku, country, suffix, payload):
    if not TEST_MODE:
        return

    TEST_OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    path = TEST_OUTPUT_DIR / f"{safe_filename(sku)}-{country}-{suffix}.json"
    with path.open("w", encoding="utf-8") as f:
        json.dump(payload, f, indent=2, ensure_ascii=False)


def price_to_micros(value):
    amount = Decimal(str(value))
    return str(
        (amount * Decimal("1000000")).quantize(
            Decimal("1"),
            rounding=ROUND_HALF_UP,
        )
    )


def valid_positive_number(value):
    try:
        number = Decimal(str(value))
    except (InvalidOperation, TypeError, ValueError):
        return None

    if number <= 0:
        return None
    return float(number)


def content_style_product_to_merchant_input(product, country):
    """Convert the existing Content-API-style product dict into Merchant API v1.

    Keeping this conversion at the submission boundary lets the rest of the
    existing Spire/MariaDB/BigCommerce product-building code stay almost intact.
    """
    attrs = {}

    simple_fields = [
        "title",
        "description",
        "link",
        "imageLink",
        "brand",
        "color",
        "material",
        "mpn",
        "pattern",
        "googleProductCategory",
        "productTypes",
        "customLabel0",
        "customLabel1",
        "customLabel2",
        "customLabel3",
        "customLabel4",
        "itemGroupId",
        "itemGroupTitle",
        "identifierExists",
        "variantOptions",
        "productHighlights",
    ]
    for field in simple_fields:
        if field in product and product[field] not in (None, "", []):
            attrs[field] = product[field]

    availability_map = {
        "in stock": "IN_STOCK",
        "in_stock": "IN_STOCK",
        "out of stock": "OUT_OF_STOCK",
        "out_of_stock": "OUT_OF_STOCK",
        "preorder": "PREORDER",
        "backorder": "BACKORDER",
        "limited availability": "LIMITED_AVAILABILITY",
        "limited_availability": "LIMITED_AVAILABILITY",
    }
    raw_availability = str(product.get("availability", "")).strip().lower()
    if raw_availability:
        attrs["availability"] = availability_map.get(
            raw_availability,
            raw_availability.upper().replace(" ", "_"),
        )

    condition_map = {
        "new": "NEW",
        "used": "USED",
        "refurbished": "REFURBISHED",
    }
    raw_condition = str(product.get("condition", "")).strip().lower()
    if raw_condition:
        attrs["condition"] = condition_map.get(raw_condition, raw_condition.upper())

    price = product.get("price")
    if isinstance(price, dict) and price.get("value") not in (None, ""):
        attrs["price"] = {
            "amountMicros": price_to_micros(price["value"]),
            "currencyCode": price.get("currency", ""),
        }

    if product.get("gtin") not in (None, ""):
        attrs["gtins"] = [str(product["gtin"]).strip()]

    sizes = product.get("sizes")
    if isinstance(sizes, (list, tuple)) and sizes:
        size_value = str(sizes[0]).strip()
        if size_value:
            attrs["size"] = size_value
    elif product.get("size") not in (None, ""):
        attrs["size"] = str(product["size"]).strip()

    for field in ("sellOnGoogleQuantity", "minHandlingTime", "maxHandlingTime"):
        if product.get(field) not in (None, ""):
            attrs[field] = str(int(product[field]))

    for field in ("productWidth", "productHeight", "productLength"):
        dimension = product.get(field)
        if isinstance(dimension, dict):
            number = valid_positive_number(dimension.get("value"))
            unit = dimension.get("unit")
            if number is not None and unit in ("in", "cm"):
                attrs[field] = {"value": number, "unit": unit}

    weight = product.get("productWeight")
    if isinstance(weight, dict):
        number = valid_positive_number(weight.get("value"))
        unit = weight.get("unit")
        if number is not None and unit in ("g", "kg", "oz", "lb"):
            attrs["productWeight"] = {"value": number, "unit": unit}

    merchant_input = {
        "offerId": product["offerId"],
        "contentLanguage": product.get("contentLanguage", "en"),
        "feedLabel": country,
        "productAttributes": attrs,
    }

    custom_attributes = product.get("customAttributes")
    if custom_attributes:
        merchant_input["customAttributes"] = custom_attributes

    return merchant_input


def insert_merchant_product(product):
    country = str(product.get("targetCountry", "")).upper()
    if country == "CA":
        data_source = MERCHANT_DATASOURCE_CA
    elif country == "US":
        data_source = MERCHANT_DATASOURCE_US
    else:
        raise ValueError(f"Unsupported target country: {country!r}")

    body = content_style_product_to_merchant_input(product, country)
    sku = body["offerId"]
    write_test_json(sku, country, "request", body)

    creds = get_merchant_credentials()
    headers = {
        "Authorization": f"Bearer {creds.token}",
        "Content-Type": "application/json",
    }

    last_error = None
    for attempt in range(1, 4):
        try:
            response = requests.post(
                MERCHANT_INSERT_URL,
                params={"dataSource": data_source},
                headers=headers,
                json=body,
                timeout=MERCHANT_REQUEST_TIMEOUT,
            )

            try:
                response_body = response.json()
            except ValueError:
                response_body = {"rawResponse": response.text}

            write_test_json(sku, country, "response", {
                "httpStatus": response.status_code,
                "body": response_body,
            })

            if response.ok:
                return {
                    "ok": True,
                    "country": country,
                    "sku": sku,
                    "status": response.status_code,
                    "response": response_body,
                }

            last_error = (response.status_code, response_body)

            # Retry transient quota/server errors only.
            if response.status_code not in (429, 500, 502, 503, 504):
                break

            retry_after = response.headers.get("Retry-After")
            delay = float(retry_after) if retry_after else (2 ** (attempt - 1))
            time.sleep(delay)

        except requests.RequestException as e:
            last_error = (None, {"error": str(e)})
            if attempt < 3:
                time.sleep(2 ** (attempt - 1))

    return {
        "ok": False,
        "country": country,
        "sku": sku,
        "status": last_error[0] if last_error else None,
        "response": last_error[1] if last_error else {"error": "Unknown error"},
    }


def isValidNumber(numString):
    if len(numString) > 0:
        for c in numString:
            if (not c.isdigit()) and (c != '.'):
                return False
    else:
        return False
    return True


def safe_json_loads(value, default=None):
    if default is None:
        default = {}
    try:
        if value is None or value == "":
            return default
        return json.loads(value)
    except Exception:
        return default


def getExchangeRate():
    url = "https://white-key-5840.spirelan.com:10880/api/v2/companies/smidata/currencies/"
    username = "AUTOS"
    password = "Bardia&SafetyMedia@2021!"

    try:
        response = requests.get(url, auth=HTTPBasicAuth(username, password), verify=False)
        response.raise_for_status()
        data = response.json()

        usd_fixed_rate = None
        for record in data.get("records", []):
            if record.get("code") == "USD":
                usd_fixed_rate = record.get("fixedRate")
                break

        if usd_fixed_rate:
            print(f"The fixed rate for USD is: {usd_fixed_rate}")
            return float(usd_fixed_rate)
        else:
            print("USD rate not found.")
            return 0.0

    except requests.exceptions.RequestException as e:
        print("An error occurred while fetching the currency data:", e)
        return 0.0


def get_db_connection():
    return mariadb.connect(
        user="root",
        password="5LUxZA2CnEmZQ8dm",
        host="127.0.0.1",
        port=3306,
        database="safetymediaapp"
    )


def createItem(line):
    return {
        'bigc_product_id': line[1],
        'spire_product_id': line[2],
        'product_name': line[3],
        'variant_id': line[4],
        'sku': line[5],
        'description': line[6],
        'price': line[7],
        'categories': line[8],
        'parent_product_code': line[9],
        'is_featured': line[10],
        'availability': line[11],
        'standard_cost': line[12],
        'image_path': line[13],
        'image_url': line[14],
        'image_id': line[15],
        'weight': line[16],
        'buy_measure_code': line[17],
        'availability_description': line[18],
        'images': line[19],
        'visible_udf_data': line[20],
        'material_details': line[21],
        'custom_fields': line[22],
        'updated_custom_fields': line[23],
        'price_matrix': line[24],
        'bigc_variant_productid': line[25],
        'upcs_values': line[26],
        'spire_product_status': line[27],
        'status': line[28],
        'statusMerchantCenter': line[29],
        'created_at': line[30],
        'updated_at': line[31],
        'lastImageUpdate': line[32],
    }


def fixURL(rawURL):
    newURL = rawURL.replace(" ", "-")
    newURL = newURL.replace(",", "")
    newURL = newURL.replace(".", "")
    newURL = newURL.replace('"', "")
    newURL = newURL.replace('/', "")
    return slugify(newURL)


def get_first_bigc_image_url_from_images_response(images_response):
    data = images_response.get("data", [])
    if not data:
        return ""

    chosen = None
    for img in data:
        if img.get("is_thumbnail") is True:
            chosen = img
            break
    if chosen is None:
        chosen = data[0]

    for key in ["url_zoom", "url_standard", "url_thumbnail", "image_url", "url"]:
        if chosen.get(key):
            return chosen.get(key)

    return ""


def get_parent_product_image(v3client, parent_bigc_id):
    try:
        parentImages = v3client.get(f'/catalog/products/{parent_bigc_id}/images')
        return get_first_bigc_image_url_from_images_response(parentImages)
    except Exception as e:
        print(f"PARENT IMAGE LOOKUP FAILED for parent BigC ID {parent_bigc_id}: {type(e).__name__}: {e}")
        return ""


def get_single_product_image(v3client, product_id):
    try:
        images_response = v3client.get(f'/catalog/products/{product_id}/images')
        return get_first_bigc_image_url_from_images_response(images_response)
    except Exception as e:
        print(f"SINGLE PRODUCT IMAGE LOOKUP FAILED for BigC ID {product_id}: {type(e).__name__}: {e}")
        return ""


_bigc_category_cache = None
_bigc_product_type_cache = {}


def get_bigc_category_cache(v3client):
    """Return all BigCommerce categories keyed by category ID.

    BigCommerce product records only carry category IDs. Merchant Center
    productTypes needs the readable breadcrumb, so we load the category tree
    once and cache it for the run.
    """
    global _bigc_category_cache

    if _bigc_category_cache is not None:
        return _bigc_category_cache

    categories_by_id = {}
    page = 1

    while True:
        response = v3client.get(f'/catalog/categories?limit=250&page={page}')
        data = response.get('data', [])

        for category in data:
            category_id = category.get('id')
            if category_id is None:
                continue
            categories_by_id[int(category_id)] = category

        pagination = response.get('meta', {}).get('pagination', {})
        total_pages = pagination.get('total_pages')

        if not data:
            break

        if total_pages is None:
            break

        if page >= int(total_pages):
            break

        page += 1

    _bigc_category_cache = categories_by_id
    return _bigc_category_cache


def get_bigc_product_category_ids(v3client, product_id):
    if product_id in (None, ""):
        return []

    product_response = v3client.get(f'/catalog/products/{product_id}?include_fields=id,categories')
    product_data = product_response.get('data', {})
    category_ids = product_data.get('categories', [])

    if not isinstance(category_ids, list):
        return []

    return category_ids


def build_bigc_category_path(category_id, categories_by_id):
    try:
        current_id = int(category_id)
    except (TypeError, ValueError):
        return []

    path = []
    seen = set()

    while current_id and current_id not in seen:
        seen.add(current_id)
        category = categories_by_id.get(current_id)
        if not category:
            break

        name = clean_feed_text(category.get('name', ''))
        if name:
            path.append(name)

        parent_id = category.get('parent_id')
        try:
            current_id = int(parent_id or 0)
        except (TypeError, ValueError):
            break

    path.reverse()
    return path


def get_bigcommerce_product_type(v3client, product_id):
    """Build one Merchant Center productTypes value from BigCommerce breadcrumb.

    If a product has multiple category IDs, use the deepest readable path.
    If BigCommerce cannot provide a readable path, return an empty string and
    omit productTypes rather than sending numeric IDs.
    """
    cache_key = str(product_id)
    if cache_key in _bigc_product_type_cache:
        return _bigc_product_type_cache[cache_key]

    product_type = ""

    try:
        category_ids = get_bigc_product_category_ids(v3client, product_id)
        categories_by_id = get_bigc_category_cache(v3client)

        paths = []
        for category_id in category_ids:
            path = build_bigc_category_path(category_id, categories_by_id)
            if path:
                paths.append(path)

        if paths:
            best_path = max(paths, key=lambda p: len(p))
            product_type = " > ".join(best_path)[:750]

    except Exception as e:
        print(f"BIGC CATEGORY LOOKUP FAILED for BigC ID {product_id}: {type(e).__name__}: {e}")
        product_type = ""

    _bigc_product_type_cache[cache_key] = product_type
    return product_type


def apply_product_type_from_bigcommerce(product, v3client, product_id, overwrite=False):
    product_type = get_bigcommerce_product_type(v3client, product_id)
    if not product_type:
        return

    if overwrite or product.get('productTypes') in (None, "", []):
        product['productTypes'] = [product_type]


def append_custom_attribute(product, name, value):
    if value is None:
        return

    value = str(value).strip()
    if value == "":
        return

    product.setdefault('customAttributes', []).append({
        "name": name,
        "value": value
    })


def append_group_custom_attribute(product, name, group_values):
    clean_group_values = []

    for group_name, group_value in group_values:
        if group_value is None:
            continue

        group_name = str(group_name).strip()
        group_value = str(group_value).strip()

        if group_name == "" or group_value == "":
            continue

        clean_group_values.append({
            "name": group_name,
            "value": group_value
        })

    if not clean_group_values:
        return

    product.setdefault('customAttributes', []).append({
        "name": name,
        "groupValues": clean_group_values
    })


def normalize_selector_name(raw_name):
    key = str(raw_name).strip().lower()
    key = key.replace("_", " ")
    key = " ".join(key.split())

    aliases = {
        "colour": "color",
        "color": "color",
        "size": "size",
        "material": "material",
        "pattern": "pattern",
        "style": "style",
        "version": "version",
        "language": "language",
        "finish": "finish",
        "mounting": "mounting",
        "shape": "shape",
        "thickness": "thickness",
        "width": "width",
        "height": "height",
        "length": "length",
    }

    return aliases.get(key, key)


def get_variant_options_from_selector(parent_custom_fields, variant_custom_fields):
    selectorref = parent_custom_fields.get('selectorref', '')
    selectors = [s.strip() for s in selectorref.split(',') if s.strip()]

    options = []

    for index, selector_name in enumerate(selectors, start=1):
        value = variant_custom_fields.get('ref' + str(index), '')
        value = str(value).strip()

        if value == "":
            continue

        normalized_name = normalize_selector_name(selector_name)
        options.append((normalized_name, value))

    return options


def apply_google_variant_fields(product, parent_title, parent_custom_fields, variant_custom_fields):
    options = get_variant_options_from_selector(parent_custom_fields, variant_custom_fields)

    if parent_title:
        product['itemGroupTitle'] = parent_title

    for name, value in options:
        product.setdefault('variantOptions', []).append({
            "name": name,
            "value": value,
        })

        if name == "size":
            product['sizes'] = [value]
        elif name == "color":
            product['color'] = value
        elif name == "material":
            product['material'] = value
        elif name == "pattern":
            product['pattern'] = value


def clean_feed_text(value):
    if value is None:
        return ""

    value = str(value).strip()
    if value.lower() in ("none", "null"):
        return ""

    return value


def get_google_custom_label0(custom_fields, fallback_custom_fields=None):
    value = clean_feed_text(custom_fields.get('googlepromoid', ''))
    if value:
        return value

    if fallback_custom_fields is not None:
        value = clean_feed_text(fallback_custom_fields.get('googlepromoid', ''))
        if value:
            return value

    return 'no_label'


def set_google_feed_field(product, field_name, value, overwrite=False):
    value = clean_feed_text(value)
    if not value:
        return

    if overwrite or product.get(field_name) in (None, "", []):
        product[field_name] = value


def apply_google_feed_udf_fields(product, custom_fields, overwrite=False):
    set_google_feed_field(
        product,
        'googleProductCategory',
        custom_fields.get('googleproductcategory', ''),
        overwrite=overwrite,
    )

    for index in range(1, 5):
        set_google_feed_field(
            product,
            f'customLabel{index}',
            custom_fields.get(f'googlepromoid{index}', ''),
            overwrite=overwrite,
        )


def get_product_highlights(value, limit=PRODUCT_HIGHLIGHT_LIMIT):
    """First `limit` highlights from the Spire UDF, cleaned up for productHighlights.

    Returns [] when fewer than two usable terms are left, so that the field is
    not sent at all.
    """
    highlights = []
    seen = set()

    for term in clean_feed_text(value).split(','):
        term = ' '.join(term.split())
        key = term.lower()
        if not term or len(term) > PRODUCT_HIGHLIGHT_MAX_CHARS or key in seen:
            continue

        seen.add(key)
        highlights.append(term)
        if len(highlights) == limit:
            break

    if len(highlights) < PRODUCT_HIGHLIGHT_MIN_COUNT:
        return []
    return highlights


def apply_product_highlights(product, custom_fields):
    highlights = get_product_highlights(custom_fields.get(PRODUCT_HIGHLIGHT_UDF, ''))
    if highlights:
        product['productHighlights'] = highlights


def flatten_category_segments(value):
    if value is None:
        return []

    if isinstance(value, str):
        raw_value = value.strip()
        if raw_value == "":
            return []

        try:
            parsed = json.loads(raw_value)
            if not isinstance(parsed, str):
                return flatten_category_segments(parsed)
        except Exception:
            pass

        if ">" in raw_value:
            return [part.strip() for part in raw_value.split(">") if part.strip()]

        for separator in ["|", "\\", "/"]:
            if separator in raw_value:
                return [part.strip() for part in raw_value.split(separator) if part.strip()]

        return [raw_value]

    if isinstance(value, dict):
        for key in [
            'breadcrumb',
            'categoryPath',
            'category_path',
            'fullPath',
            'full_path',
            'path',
            'categories',
        ]:
            if key in value:
                segments = flatten_category_segments(value.get(key))
                if segments:
                    return segments

        for key in ['name', 'categoryName', 'category_name', 'displayName', 'display_name']:
            if clean_feed_text(value.get(key, '')):
                return [clean_feed_text(value.get(key, ''))]

        return []

    if isinstance(value, (list, tuple)):
        segments = []
        for item in value:
            segments.extend(flatten_category_segments(item))
        return segments

    return [clean_feed_text(value)]


def build_product_type_from_categories(categories):
    segments = []
    seen = set()

    for segment in flatten_category_segments(categories):
        segment = " ".join(str(segment).split()).strip(" >/")
        if not segment:
            continue

        dedupe_key = segment.lower()
        if dedupe_key in seen:
            continue

        segments.append(segment)
        seen.add(dedupe_key)

    if not segments:
        return ""

    # Do not send a product type made only of numeric category IDs.
    if all(re.fullmatch(r"\d+", segment) for segment in segments):
        return ""

    product_type = " > ".join(segments)
    return product_type[:750]


def apply_product_type_from_categories(product, categories, overwrite=False):
    product_type = build_product_type_from_categories(categories)
    if not product_type:
        return

    if overwrite or product.get('productTypes') in (None, "", []):
        product['productTypes'] = [product_type]


def main(argv):
    setup_run_logging()

    if TEST_MODE and not TEST_SKUS:
        print("TEST_MODE is enabled but TEST_SKUS is empty. Nothing will be submitted.")
        print("Add the SKUs you want to test to TEST_SKUS near the top of this file.")
        return

    queued_requests = []
    usdRate = getExchangeRate()

    v3client = bigcommerce.connection.OAuthConnection(
        client_id='gnw0dh7xzx97ck9pw4kwpthvefui412',
        store_hash='z84xkjcnbz',
        access_token='tqhvp7fmyqr438pewjwtcwi1vggxpky',
        api_path='/stores/{}/v3/{}'
    )

    def submitRequest(requestBody, isLast):
        if requestBody != '':
            queued_requests.append(requestBody)

        if (len(queued_requests) >= MERCHANT_BATCH_SIZE) or (isLast is True and len(queued_requests) > 0):
            # Refresh the OAuth access token once before this group of concurrent requests.
            get_merchant_credentials()

            batch = list(queued_requests)
            queued_requests.clear()

            results = []
            with ThreadPoolExecutor(max_workers=MERCHANT_MAX_WORKERS) as executor:
                future_map = {
                    executor.submit(insert_merchant_product, product): product
                    for product in batch
                }

                for future in as_completed(future_map):
                    original = future_map[future]
                    try:
                        results.append(future.result())
                    except Exception as e:
                        results.append({
                            "ok": False,
                            "country": original.get("targetCountry", "unknown"),
                            "sku": original.get("offerId", "unknown"),
                            "status": None,
                            "response": {"error": f"{type(e).__name__}: {e}"},
                        })

            conn4 = None
            cur4 = None
            if not TEST_MODE:
                try:
                    conn4 = get_db_connection()
                    cur4 = conn4.cursor()
                except mariadb.Error as e:
                    print(f"Error connecting to MariaDB Platform: {e}")
                    sys.exit(1)

            for result in results:
                if result["ok"]:
                    print(
                        'sent ' + result["sku"] + ' to ' + result["country"]
                        + f' (HTTP {result["status"]})'
                    )

                    # Test runs deliberately do not change the production queue state.
                    if not TEST_MODE:
                        cur4.execute(
                            "UPDATE product SET statusMerchantCenter='1' WHERE sku=?",
                            (result["sku"],)
                        )
                        conn4.commit()
                else:
                    print(
                        f'ERROR sending {result["sku"]} to {result["country"]} '
                        f'(HTTP {result["status"]})'
                    )
                    print(json.dumps(result["response"], sort_keys=True, indent=2))

            if conn4 is not None:
                conn4.close()

    try:
        conn = get_db_connection()
    except mariadb.Error as e:
        print(f"Error connecting to MariaDB Platform: {e}")
        sys.exit(1)

    totalSubmission = 0
    cur = conn.cursor()

    if TEST_MODE:
        placeholders = ",".join(["?"] * len(TEST_SKUS))
        query = f"SELECT * FROM product WHERE sku IN ({placeholders})"
        cur.execute(query, tuple(TEST_SKUS))
    else:
        if ALL_SYNC:
            cur.execute(
                "SELECT * FROM product WHERE custom_fields LIKE '%\"googlemcavail\":true%'"
            )
        else:
            cur.execute(
                "SELECT * FROM product WHERE statusMerchantCenter='2' "
                "AND custom_fields LIKE '%\"googlemcavail\":true%'"
            )

    productsAll = []
    count = 0
    for prod in cur:
        count += 1
        productsAll.append(createItem(prod))

    if TEST_MODE:
        order = {sku: index for index, sku in enumerate(TEST_SKUS)}
        productsAll.sort(key=lambda item: order.get(item['sku'], len(order)))
        found_skus = {item['sku'] for item in productsAll}
        missing_skus = [sku for sku in TEST_SKUS if sku not in found_skus]
        print(f"TEST MODE: loaded {count} selected products")
        if missing_skus:
            print(
                "Selected SKUs not loaded (missing from DB): "
                + ", ".join(missing_skus)
            )
        print(f"Exact request/response payloads will be written to: {TEST_OUTPUT_DIR}")
    else:
        if ALL_SYNC:
            print(f"ALL_SYNC enabled: loaded {count} Merchant-eligible products")
        else:
            print(count)

    conn.close()

    counter = 0
    last = False

    for prod in productsAll:
        counter += 1
        if counter == count:
            last = True

        print('Handling ' + prod['sku'])

        # Never send zero-priced products to Merchant Center.
        # This applies in both TEST_MODE and production mode.
        try:
            if Decimal(str(prod['price'])) <= 0:
                print(f"{prod['sku']} skipped: price is zero")
                continue
        except (InvalidOperation, TypeError, ValueError):
            pass

        custom_fields = safe_json_loads(prod['custom_fields'])
        visible_udf_data = safe_json_loads(prod['visible_udf_data'])
        upcs_values = safe_json_loads(prod['upcs_values'])

        # If parent, ignore. Only single products and variants need to go up.
        if custom_fields.get('primaryselector', '') != prod['sku']:
            productGeneral = {
                'offerId': prod['sku'],
                'title': prod['product_name'],
                'description': custom_fields.get('prodhtml', ''),
                'contentLanguage': 'en',
                'channel': 'online',
                'availability': 'in stock',
                'condition': 'new',
                'sellOnGoogleQuantity': 11,
                'minHandlingTime': int(custom_fields.get('RegProdDel', 1)),
                'maxHandlingTime': int(custom_fields.get('prodelrange', 0)) + int(custom_fields.get('RegProdDel', 1)),
                'productWeight': {'value': str(prod['weight']), 'unit': 'lb'}
            }

            if 'mpn' in custom_fields:
                if custom_fields.get('mpn', '') != '':
                    productGeneral['mpn'] = custom_fields.get('mpn')
                elif visible_udf_data.get('brandname', '').lower() == "safety media":
                    productGeneral['mpn'] = prod['sku']
            elif visible_udf_data.get('brandname', '').lower() == "safety media":
                productGeneral['mpn'] = prod['sku']

            if visible_udf_data.get('brandname', '') != "":
                productGeneral['brand'] = visible_udf_data.get('brandname')

            # Base product color/material. Variant selector values below can override these.
            base_color = custom_fields.get('color', '') or visible_udf_data.get('color', '')
            if str(base_color).strip() != "":
                productGeneral['color'] = str(base_color).strip()

            base_material = custom_fields.get('material', '') or visible_udf_data.get('material', '')
            if str(base_material).strip() != "":
                productGeneral['material'] = str(base_material).strip()

            productGeneral['customLabel0'] = get_google_custom_label0(custom_fields)
            apply_google_feed_udf_fields(productGeneral, custom_fields)
            apply_product_highlights(productGeneral, custom_fields)

            # Handle size
            sizeSet = False
            issueWithValues = False
            size_value = custom_fields.get('size', '')

            if (
                size_value != "" and
                size_value[0].isdigit() and
                (('"W' in size_value) or ('mmW' in size_value)) and
                (('"H' in size_value) or ('mmH' in size_value))
            ):
                a = 0
                dimensions = size_value.split('x')
                for dimension in dimensions:
                    dimUnit = ''
                    dim = ''
                    if '"' in dimension:
                        dim = dimension.split('"')[0].strip()
                        dimUnit = 'in'
                    elif 'mm' in dimension:
                        dim = dimension.split('mm')[0].strip()
                        dimUnit = 'mm'

                    if dim == '' or not isValidNumber(dim):
                        issueWithValues = True

                    match a:
                        case 0:
                            if dimUnit == 'in':
                                productGeneral['productWidth'] = {'value': dim, 'unit': 'in'}
                            elif dimUnit == 'mm':
                                productGeneral['productWidth'] = {'value': int(dim) / 10.0, 'unit': 'cm'}
                            sizeSet = True
                        case 1:
                            if dimUnit == 'in':
                                productGeneral['productHeight'] = {'value': dim, 'unit': 'in'}
                            elif dimUnit == 'mm':
                                productGeneral['productHeight'] = {'value': int(dim) / 10.0, 'unit': 'cm'}
                        case 2:
                            if dimUnit == 'in':
                                productGeneral['productLength'] = {'value': dim, 'unit': 'in'}
                            elif dimUnit == 'mm':
                                productGeneral['productLength'] = {'value': int(dim) / 10.0, 'unit': 'cm'}
                    a += 1

                if a == 2:
                    depth_value = custom_fields.get('depth')
                    if depth_value is not None and depth_value != '':
                        productGeneral['productLength'] = {'value': depth_value, 'unit': 'in'}

            if issueWithValues:
                sizeSet = False

            if (sizeSet is False) and (custom_fields.get('primaryselector', '') != ""):
                if 'productWidth' in productGeneral:
                    del productGeneral['productWidth']
                if 'productHeight' in productGeneral:
                    del productGeneral['productHeight']
                if 'productLength' in productGeneral:
                    del productGeneral['productLength']

                try:
                    conn2 = get_db_connection()
                except mariadb.Error as e:
                    print(f"Error connecting to MariaDB Platform: {e}")
                    sys.exit(1)

                cur2 = conn2.cursor()
                cur2.execute(
                    "SELECT custom_fields FROM product WHERE sku=?",
                    (prod['parent_product_code'],)
                )

                for parent in cur2:
                    parent_cf = safe_json_loads(parent[0])
                    selectorref = parent_cf.get('selectorref', '').lower()

                    if 'size' in selectorref:
                        position = selectorref[0:selectorref.index('size')].count(',') + 1
                        dropdownDimensions = custom_fields.get('ref' + str(position), '')

                        if ('w' in dropdownDimensions.lower()) and ('h' in dropdownDimensions.lower()):
                            dimCount = 0
                            dimensions = dropdownDimensions.split('x')

                            for dimension in dimensions:
                                amount = None
                                unit = None

                                if '"' in dimension:
                                    amount = float(dimension.split('"')[0].strip())
                                    unit = 'in'
                                elif 'mm' in dimension.lower():
                                    amount = float(dimension.lower().split('mm')[0].strip()) / 10
                                    unit = 'cm'
                                elif 'cm' in dimension.lower():
                                    amount = float(dimension.lower().split('cm')[0].strip())
                                    unit = 'cm'

                                if amount is not None and unit is not None:
                                    match dimCount:
                                        case 0:
                                            productGeneral['productWidth'] = {'value': amount, 'unit': unit}
                                            sizeSet = True
                                        case 1:
                                            productGeneral['productHeight'] = {'value': amount, 'unit': unit}
                                        case 2:
                                            productGeneral['productLength'] = {'value': amount, 'unit': unit}
                                dimCount += 1
                conn2.close()

            if sizeSet is False:
                productGeneral['productWidth'] = {'value': custom_fields.get('Width', ''), 'unit': 'in'}
                productGeneral['productHeight'] = {'value': custom_fields.get('Height', ''), 'unit': 'in'}
                productGeneral['productLength'] = {'value': custom_fields.get('depth', ''), 'unit': 'in'}
                sizeSet = True

            # Handle customAttributes
            totalCustoms = []
            if custom_fields.get('includes', '') != "":
                totalCustoms.append(custom_fields.get('includes'))
            if custom_fields.get('selfadhesivesticker') is True:
                totalCustoms.append('Self-Adhesive Sticker')
            if custom_fields.get('2sidedtape') is True:
                totalCustoms.append('2 Sided Tape')
            if custom_fields.get('slotholes') is True:
                totalCustoms.append('Slot Holes')
            if custom_fields.get('holes') is True:
                totalCustoms.append('Holes')
            if custom_fields.get('screws') is True:
                totalCustoms.append('Screws')
            if len(totalCustoms) != 0:
                productGeneral['customAttributes'] = [
                    {"name": "Includes", "value": ", ".join(totalCustoms)}
                ]

            # Handle material
            if custom_fields.get('material', '') != "":
                productGeneral['material'] = custom_fields.get('material')
            else:
                if custom_fields.get('primaryselector', '') != "":
                    try:
                        conn2 = get_db_connection()
                    except mariadb.Error as e:
                        print(f"Error connecting to MariaDB Platform: {e}")
                        sys.exit(1)

                    cur2 = conn2.cursor()
                    cur2.execute(
                        "SELECT custom_fields FROM product WHERE sku=?",
                        (prod['parent_product_code'],)
                    )

                    for parent in cur2:
                        parent_cf = safe_json_loads(parent[0])
                        selectorref = parent_cf.get('selectorref', '').lower()

                        if 'material' in selectorref:
                            position = selectorref[0:selectorref.index('material')].count(',') + 1
                            productGeneral['material'] = custom_fields.get('ref' + str(position), '')
                    conn2.close()

            # Variant
            if prod['variant_id'] is not None:
                try:
                    try:
                        conn3 = get_db_connection()
                    except mariadb.Error as e:
                        print(f"Error connecting to MariaDB Platform: {e}")
                        sys.exit(1)

                    cur2 = conn3.cursor()
                    cur2.execute(
                        "SELECT custom_fields, bigc_product_id, product_name, categories FROM product WHERE sku=?",
                        (prod['parent_product_code'],)
                    )

                    variantURLCA = ''
                    variantURLUS = ''
                    parentBigcID = None
                    parent_cf = {}
                    parent_title = ''
                    parent_categories = ''

                    for parent in cur2:
                        parent_cf = safe_json_loads(parent[0])
                        variantBaseURL = 'https://safetymedia.com/' + fixURL(parent_cf.get('seourl', '')).lower()
                        variantURLCA = with_query_parameters(
                            variantBaseURL,
                            sku=prod['sku'],
                            setCurrencyId=1,
                        )
                        variantURLUS = with_query_parameters(
                            variantBaseURL,
                            sku=prod['sku'],
                            setCurrencyId=2,
                        )
                        parentBigcID = parent[1]
                        parent_title = parent[2] or prod['parent_product_code']
                        parent_categories = parent[3]

                    conn3.close()

                    if parentBigcID is None:
                        raise Exception("Parent BigCommerce product ID not found")

                    variantBigCInfo = v3client.get(f'/catalog/products/{parentBigcID}/variants/{prod["variant_id"]}')
                    variant_image = variantBigCInfo.get('data', {}).get('image_url', '')
                    parent_image = get_parent_product_image(v3client, parentBigcID)
                    final_variant_image = variant_image if variant_image else parent_image

                    variantCA = copy(productGeneral)
                    variantCA['link'] = variantURLCA
                    variantCA['imageLink'] = final_variant_image
                    variantCA['targetCountry'] = 'CA'
                    variantCA['price'] = {'value': prod['price'], 'currency': 'CAD'}
                    variantCA['itemGroupId'] = prod['parent_product_code']
                    variantCA['customLabel0'] = get_google_custom_label0(custom_fields, parent_cf) + '-CA'
                    apply_google_feed_udf_fields(variantCA, parent_cf)
                    # A variant without its own highlights takes the parent's.
                    if 'productHighlights' not in variantCA:
                        apply_product_highlights(variantCA, parent_cf)
                    apply_product_type_from_bigcommerce(variantCA, v3client, parentBigcID)

                    apply_google_variant_fields(
                        variantCA,
                        parent_title,
                        parent_cf,
                        custom_fields
                    )

                    if upcs_values.get('upc', '') != '':
                        variantCA['gtin'] = upcs_values.get('upc')
                        variantCA['identifierExists'] = True
                    elif custom_fields.get('isbn', '') != '':
                        variantCA['gtin'] = custom_fields.get('isbn')
                        variantCA['identifierExists'] = True

                    if not variantCA.get('imageLink'):
                        print(f"{prod['sku']} CA skipped: no imageLink available")
                    else:
                        submitRequest(variantCA, False)
                        totalSubmission += 1

                    variantUS = copy(variantCA)
                    variantUS['link'] = variantURLUS
                    variantUS['targetCountry'] = 'US'

                    if usdRate == 0:
                        variantUS['price'] = {'value': round(float(prod['price']) / 1.25, 2), 'currency': 'USD'}
                    else:
                        variantUS['price'] = {'value': round(float(prod['price']) / float(usdRate), 2), 'currency': 'USD'}

                    variantUS['customLabel0'] = get_google_custom_label0(custom_fields, parent_cf) + '-US'

                    # Legacy behavior: eligible products always submit CA;
                    # US is also submitted unless googlemcexcludeus is explicitly true.
                    if custom_fields.get('googlemcexcludeus', False) is False:
                        if not variantUS.get('imageLink'):
                            print(f"{prod['sku']} US skipped: no imageLink available")
                        else:
                            submitRequest(variantUS, last)
                            totalSubmission += 1

                except Exception as e:
                    print(f"{prod['sku']} variant flow failed: {type(e).__name__}: {e}")

            # Single product
            else:
                if prod['parent_product_code'] != "":
                    print(prod['sku'] + " Variant should be on BigC but isn't")
                else:
                    try:
                        singleCA = copy(productGeneral)
                        singleBaseURL = 'https://safetymedia.com/' + prod['sku'] + '/' + fixURL(custom_fields.get('seourl', '')).lower()
                        singleCA['link'] = with_query_parameters(singleBaseURL, setCurrencyId=1)

                        single_image = get_single_product_image(v3client, prod['bigc_product_id'])
                        singleCA['imageLink'] = single_image
                        singleCA['targetCountry'] = 'CA'
                        singleCA['price'] = {'value': prod['price'], 'currency': 'CAD'}
                        singleCA['customLabel0'] = productGeneral['customLabel0'] + '-CA'
                        apply_product_type_from_bigcommerce(singleCA, v3client, prod['bigc_product_id'])

                        if upcs_values.get('upc', '') != '':
                            singleCA['gtin'] = upcs_values.get('upc')
                            singleCA['identifierExists'] = True
                        elif custom_fields.get('isbn', '') != '':
                            singleCA['gtin'] = custom_fields.get('isbn')
                            singleCA['identifierExists'] = True

                        if not singleCA.get('imageLink'):
                            print(f"{prod['sku']} CA skipped: no imageLink available")
                        else:
                            submitRequest(singleCA, False)
                            totalSubmission += 1

                        singleUS = copy(singleCA)
                        singleUS['link'] = with_query_parameters(singleBaseURL, setCurrencyId=2)
                        singleUS['targetCountry'] = 'US'

                        if usdRate == 0:
                            singleUS['price'] = {'value': round(float(prod['price']) / 1.25, 2), 'currency': 'USD'}
                        else:
                            singleUS['price'] = {'value': round(float(prod['price']) / float(usdRate), 2), 'currency': 'USD'}

                        singleUS['customLabel0'] = productGeneral['customLabel0'] + '-US'

                        # Legacy behavior: eligible products always submit CA;
                        # US is also submitted unless googlemcexcludeus is explicitly true.
                        if custom_fields.get('googlemcexcludeus', False) is False:
                            if not singleUS.get('imageLink'):
                                print(f"{prod['sku']} US skipped: no imageLink available")
                            else:
                                submitRequest(singleUS, last)
                                totalSubmission += 1

                    except Exception as e:
                        print(f"{prod['sku']} single-product flow failed: {type(e).__name__}: {e}")

    submitRequest('', True)
    print('Total submissions: ' + str(totalSubmission))
    quit()


if __name__ == '__main__':
    main(sys.argv)