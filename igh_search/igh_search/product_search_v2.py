import copy
import hashlib
import json
import re
import time
from datetime import datetime
from json import JSONDecodeError

import frappe
import typesense
from frappe import _
from frappe.utils import cint, cstr, flt, get_datetime, now_datetime

from igh_search.igh_search.lumen_normalization import build_lumen_overlap_filter, normalize_lumen_fields
from igh_search.igh_search.search_normalization import (
    build_price_bucket,
    build_search_keywords,
    build_searchable_text,
    build_commission_bucket,
    build_similarity_signature,
    build_spec_summary,
    build_stock_age_bucket,
    build_stock_bucket,
    compute_business_score,
    compute_popularity_score,
    compute_priority_score,
    extract_numeric_specs,
    load_glossary,
    normalize_brand,
    normalize_category,
    normalize_color_temp,
    normalize_ip_rate,
    normalize_item_code,
    normalize_text,
)


PRODUCT_V2_COLLECTION = "product_v2"
DEFAULT_ALLOWED_ROLES = ("System Manager", "Sales Manager", "Sales User")
NUMERIC_RANGE_FILTERS = {
    "rate",
    "offer_rate",
    "discount_percentage",
    "stock",
    "sold_last_30_days",
    "inventory_value",
    "priority_score",
    "popularity_score",
    "business_score",
    "power_value",
    "color_temp_kelvin",
    "ip_rating_numeric",
    "lumen_min",
    "lumen_max",
    "product_star_rating",
    "customer_count",
    "total_sold_qty_lifetime",
    "commission_percentage",
    "commission_per_unit",
}
FILTER_FIELDS = {
    "brand",
    "item_group",
    "category_list",
    "series",
    "product_type",
    "power",
    "color_temp",
    "ip_rate",
    "beam_angle",
    "mounting",
    "body_finish",
    "input_voltage",
    "output_voltage",
    "output_current",
    "lamp_type",
    "material",
    "warranty",
    "lumen_unit",
    "is_variant",
    "variant_of",
    "is_active",
    "in_stock",
    "stock_bucket",
    "price_bucket",
    "stock_age_bucket",
    "has_commission",
    "commission_bucket",
    "is_manufactured_item",
    "lumen_output",
}
SORT_FIELDS = {
    "discount_percentage",
    "rate",
    "offer_rate",
    "stock",
    "sold_last_30_days",
    "priority_score",
    "popularity_score",
    "business_score",
    "creation_ts",
    "modified_ts",
    "commission_percentage",
    "commission_per_unit",
}
SORT_FIELD_ALIASES = {
    "creation": "creation_ts",
    "creation_on": "creation_ts",
}
FACET_FIELDS = [
    "brand",
    "item_group",
    "category_list",
    "series",
    "product_type",
    "power",
    "color_temp",
    "ip_rate",
    "beam_angle",
    "mounting",
    "body_finish",
    "input_voltage",
    "output_voltage",
    "output_current",
    "lamp_type",
    "material",
    "warranty",
    "lumen_unit",
    "is_variant",
    "variant_of",
    "is_active",
    "in_stock",
    "stock_bucket",
    "price_bucket",
    "stock_age_bucket",
    "has_commission",
    "commission_bucket",
    "is_manufactured_item",
    "product_star_rating",
    "customer_count",
]

# Faceting is by far the most expensive part of a Typesense query here: on the
# ~180k-doc collection a browse query costs ~21ms of server compute with no
# facets and ~205ms with all of FACET_FIELDS. Only the fields the filter panel
# actually renders (frontend V2_FILTER_KEYS) are worth that cost.
#
# Dropped vs FACET_FIELDS, and why:
#   is_active     - always hard-filtered to 1, so the facet has exactly 1 value
#   is_variant    - not a filter in the UI
#   in_stock,
#   stock_bucket,
#   price_bucket,
#   lumen_unit    - not rendered as filter facets
#   product_star_rating,
#   customer_count - exposed as *_range filters, which don't use facet counts
SEARCH_FACET_FIELDS = [
    "brand",
    "item_group",
    "category_list",
    "series",
    "product_type",
    "power",
    "color_temp",
    "ip_rate",
    "beam_angle",
    "mounting",
    "body_finish",
    "input_voltage",
    "output_voltage",
    "output_current",
    "lamp_type",
    "material",
    "warranty",
    "variant_of",
    "is_manufactured_item",
    "stock_age_bucket",
    "has_commission",
]
SEARCH_RESULT_FIELDS = (
    "item_code",
    "item_name",
    "brand",
    "category_list",
    "series",
    "item_group",
    "product_type",
    "image",
    "stock_uom",
    "rate",
    "offer_rate",
    "discount_percentage",
    "stock",
    "in_stock",
    "stock_age_days",
    "stock_age_bucket",
    "commission_percentage",
    "commission_per_unit",
    "has_commission",
    "commission_bucket",
    "priority_score",
    "popularity_score",
    "business_score",
    "is_active",
    "variant_of",
    "parent_item_code",
    "parent_item_name",
    "power",
    "color_temp",
    "ip_rate",
    "beam_angle",
    "mounting",
    "lamp_type",
    "material",
    "body_finish",
    "warranty",
    "input_voltage",
    "output_voltage",
    "output_current",
    "lumen_raw",
    "lumen_unit",
    "lumen_min",
    "lumen_max",
    "lumen_parse_status",
    "spec_summary",
    "manual_alternative_codes",
    "manual_related_codes",
    "product_star_rating",
    "customer_count",
    "total_sold_qty_lifetime",
    "is_manufactured_item",
)

PRODUCT_V2_SCHEMA = {
    "name": PRODUCT_V2_COLLECTION,
    "fields": [
        {"name": "id", "type": "string"},
        {"name": "item_code", "type": "string", "infix": True},
        {"name": "item_code_normalized", "type": "string", "infix": True},
        {"name": "item_name", "type": "string"},
        {"name": "item_name_normalized", "type": "string"},
        {"name": "is_active", "type": "int32", "facet": True},
        {"name": "is_deleted", "type": "int32", "facet": True},
        {"name": "disabled", "type": "int32", "facet": True},
        {"name": "modified_ts", "type": "int64"},
        {"name": "creation_ts", "type": "int64"},
        {"name": "is_variant", "type": "int32", "facet": True},
        {"name": "variant_of", "type": "string", "facet": True},
        {"name": "parent_item_code", "type": "string"},
        {"name": "parent_item_name", "type": "string"},
        {"name": "parent_item_code_normalized", "type": "string"},
        {"name": "parent_item_name_normalized", "type": "string"},
        {"name": "description", "type": "string"},
        {"name": "brand", "type": "string", "facet": True},
        {"name": "category_list", "type": "string", "facet": True},
        {"name": "item_group", "type": "string", "facet": True},
        {"name": "stock_uom", "type": "string", "optional": True},
        {"name": "series", "type": "string", "optional": True, "facet": True},
        {"name": "image", "type": "string", "optional": True},
        {"name": "is_stock_item", "type": "bool", "optional": True},
        {"name": "has_variants", "type": "bool", "optional": True},
        {"name": "product_type", "type": "string", "facet": True},
        {"name": "height", "type": "string", "optional": True},
        {"name": "width", "type": "string", "optional": True},
        {"name": "depth", "type": "float", "optional": True},
        {"name": "dimension", "type": "string", "optional": True},
        {"name": "custom_moq", "type": "string", "optional": True},
        {"name": "range", "type": "string", "optional": True},
        {"name": "lamp_qty", "type": "string", "optional": True},
        {"name": "safety_class", "type": "string", "optional": True},
        {"name": "eec", "type": "string", "optional": True},
        {"name": "power", "type": "string", "facet": True},
        {"name": "color_temp", "type": "string", "facet": True},
        {"name": "ip_rate", "type": "string", "facet": True},
        {"name": "beam_angle", "type": "string", "facet": True},
        {"name": "lumen_output", "type": "string", "optional": True},
        {"name": "lumen_raw", "type": "string", "optional": True},
        {"name": "lumen_min", "type": "float", "facet": True, "optional": True},
        {"name": "lumen_max", "type": "float", "facet": True, "optional": True},
        {"name": "lumen_unit", "type": "string", "facet": True, "optional": True},
        {"name": "lumen_values", "type": "float[]", "optional": True},
        {"name": "lumen_parse_status", "type": "string", "facet": True, "optional": True},
        {"name": "reflector", "type": "string", "optional": True},
        {"name": "mounting", "type": "string", "facet": True},
        {"name": "att_heat_sink", "type": "string", "optional": True},
        {"name": "output_signal", "type": "string", "optional": True},
        {"name": "power_factor", "type": "string", "optional": True},
        {"name": "working_temp", "type": "string", "optional": True},
        {"name": "life_time", "type": "string", "optional": True},
        {"name": "body_finish", "type": "string", "facet": True},
        {"name": "input_voltage", "type": "string", "facet": True},
        {"name": "output_voltage", "type": "string", "facet": True},
        {"name": "output_current", "type": "string", "facet": True},
        {"name": "light_intensity", "type": "string", "optional": True},
        {"name": "light_source", "type": "string", "optional": True},
        {"name": "lamp_type", "type": "string", "facet": True},
        {"name": "cri", "type": "string", "optional": True},
        {"name": "efficacy", "type": "string", "optional": True},
        {"name": "operating_frequency", "type": "string", "optional": True},
        {"name": "input_signal", "type": "string", "optional": True},
        {"name": "function", "type": "string", "optional": True},
        {"name": "cut_out", "type": "string", "optional": True},
        {"name": "material", "type": "string", "facet": True},
        {"name": "shade_material", "type": "string", "optional": True},
        {"name": "shade_finish", "type": "string", "optional": True},
        {"name": "pole_dimension", "type": "string", "optional": True},
        {"name": "suspended_length", "type": "string", "optional": True},
        {"name": "warranty_type", "type": "string", "optional": True},
        {"name": "warranty", "type": "string", "facet": True},
        {"name": "warranty_in_yrs", "type": "float", "optional": True},
        {"name": "diffuser", "type": "string", "optional": True},
        {"name": "custom_esma_certified", "type": "bool", "optional": True},
        {"name": "primary_material", "type": "string", "optional": True},
        {"name": "secondary_material", "type": "string", "optional": True},
        {"name": "capacity", "type": "string", "optional": True},
        {"name": "country_of_orgin", "type": "string", "optional": True},
        {"name": "number_of_pieces", "type": "string", "optional": True},
        {"name": "leather_finish", "type": "string", "optional": True},
        {"name": "fabric_finish", "type": "string", "optional": True},
        {"name": "primary_color", "type": "string", "optional": True},
        {"name": "secondary_color", "type": "string", "optional": True},
        {"name": "remarks", "type": "string", "optional": True},
        {"name": "search_keywords", "type": "string"},
        {"name": "spec_summary", "type": "string"},
        {"name": "searchable_text", "type": "string"},
        {"name": "in_stock", "type": "int32", "facet": True},
        {"name": "rate", "type": "float", "facet": True},
        {"name": "offer_rate", "type": "float", "facet": True},
        {"name": "discount_percentage", "type": "float", "facet": True},
        {"name": "stock", "type": "float", "facet": True},
        {"name": "sold_last_30_days", "type": "float", "facet": True},
        {"name": "inventory_value", "type": "float"},
        {"name": "priority_score", "type": "float"},
        {"name": "popularity_score", "type": "float"},
        {"name": "business_score", "type": "float"},
        {"name": "power_value", "type": "float", "facet": True},
        {"name": "color_temp_kelvin", "type": "float", "facet": True},
        {"name": "ip_rating_numeric", "type": "float", "facet": True},
        {"name": "stock_bucket", "type": "string", "facet": True},
        {"name": "price_bucket", "type": "string", "facet": True},
        {"name": "stock_age_days", "type": "float", "optional": True},
        {"name": "stock_age_bucket", "type": "string", "facet": True},
        {"name": "commission_percentage", "type": "float", "facet": True, "optional": True},
        {"name": "commission_per_unit", "type": "float", "facet": True, "optional": True},
        {"name": "has_commission", "type": "int32", "facet": True, "optional": True},
        {"name": "commission_bucket", "type": "string", "facet": True, "optional": True},
        {"name": "product_star_rating", "type": "float", "facet": True, "optional": True},
        {"name": "customer_count", "type": "int32", "facet": True, "optional": True},
        {"name": "total_sold_qty_lifetime", "type": "float", "optional": True},
        {"name": "is_manufactured_item", "type": "int32", "facet": True, "optional": True},
        {"name": "manual_related_codes", "type": "string[]", "optional": True},
        {"name": "manual_alternative_codes", "type": "string[]", "optional": True},
        {"name": "manual_bought_together_codes", "type": "string[]", "optional": True},
        {"name": "bought_together", "type": "string[]", "optional": True},
        {"name": "similar_range", "type": "string[]", "optional": True},
        {"name": "related_products", "type": "string[]", "optional": True},
        {"name": "accessories", "type": "string[]", "optional": True},
        {"name": "must_use", "type": "string[]", "optional": True},
        {"name": "similarity_signature", "type": "string"},
    ],
}


def get_product_v2_schema():
    return copy.deepcopy(PRODUCT_V2_SCHEMA)


def resolve_typesense_connection():
    """Connection details for server-side Typesense calls.

    `Typesense Settings` holds the public hostname, which is also what the
    browser uses. That hostname is proxied through Cloudflare here, and the
    edge->origin hop dominates every call: measured ~205ms wall for a query
    Typesense itself reports finishing in ~25ms (search_time_ms), against a
    1.4ms ping to the edge. The backend has no reason to go out to the public
    internet and back, so let site_config point it straight at the origin:

        "igh_search_typesense_host":     "10.x.x.x"   # or internal DNS
        "igh_search_typesense_port":     8108
        "igh_search_typesense_protocol": "http"

    Only the host needs overriding; port and protocol fall back to the doc.
    The result is memoised per request so several searches in one request don't
    each re-read the settings doc and re-decrypt the API key.
    """
    cached = getattr(frappe.local, "_igh_typesense_conn", None)
    if cached:
        return cached

    settings = frappe.get_doc("Typesense Settings")
    conf = frappe.conf or {}

    host = cstr(conf.get("igh_search_typesense_host") or "").strip() or settings.host
    port = conf.get("igh_search_typesense_port") or settings.port
    protocol = cstr(conf.get("igh_search_typesense_protocol") or "").strip() or settings.protocol

    connection = {
        "host": host,
        "port": port,
        "protocol": protocol if protocol in ("http", "https") else "https",
        "api_key": settings.get_password("api_key"),
    }
    frappe.local._igh_typesense_conn = connection
    return connection


def create_typesense_client():
    connection = resolve_typesense_connection()
    conf = frappe.conf or {}
    timeout_seconds = max(
        1.0,
        min(flt(conf.get("igh_search_typesense_timeout_seconds") or 8), 25.0),
    )
    return typesense.Client(
        {
            "nodes": [
                {
                    "host": connection["host"],
                    "port": connection["port"],
                    "protocol": connection["protocol"],
                }
            ],
            "api_key": connection["api_key"],
            # The frontend proxy stops waiting after 30 seconds. One bounded
            # attempt leaves enough time for the exact-SKU ERP fallback below
            # and prevents timed-out requests from occupying Frappe workers.
            "connection_timeout_seconds": timeout_seconds,
            "num_retries": 0,
        }
    )


def get_v2_config():
    conf = frappe.conf or {}
    return {
        "dual_write": cint(conf.get("igh_search_v2_dual_write", 1)),
        "query_enabled": cint(conf.get("igh_search_v2_query_enabled", 0)),
        "default_collection": cstr(
            conf.get("igh_search_v2_default_collection", PRODUCT_V2_COLLECTION)
        ).strip()
        or PRODUCT_V2_COLLECTION,
        "query_roles": tuple(
            conf.get("igh_search_v2_query_roles", DEFAULT_ALLOWED_ROLES)
        ),
        "max_retry_count": cint(conf.get("igh_search_v2_max_retry_count", 3)),
        # Phase 3 — hybrid (keyword + semantic vector) search. OFF by default;
        # reads a parallel auto-embedding collection so the live product_v2 and
        # the /list page are untouched. Flip igh_search_hybrid_enabled to roll out.
        "hybrid_enabled": cint(conf.get("igh_search_hybrid_enabled", 0)),
        "hybrid_collection": cstr(
            conf.get("igh_search_hybrid_collection", "product_v2_hybrid")
        ).strip()
        or "product_v2_hybrid",
        "hybrid_alpha": flt(conf.get("igh_search_hybrid_alpha", 0.7)),
    }


# Seconds a search response stays in Redis. This is the ceiling on how stale the
# stock numbers on a cached result page can be — the runtime stock reconcile only
# runs on a miss — so it trades freshness for latency. Tune with
# `igh_search_response_cache_ttl` in site_config; 0 disables the cache entirely.
DEFAULT_RESPONSE_CACHE_TTL = 30


def get_response_cache_ttl():
    raw = (frappe.conf or {}).get("igh_search_response_cache_ttl")
    if raw in (None, ""):
        return DEFAULT_RESPONSE_CACHE_TTL
    return min(max(cint(raw), 0), 30)


def is_dual_write_enabled():
    return bool(get_v2_config()["dual_write"])


def is_hybrid_enabled():
    return bool(get_v2_config()["hybrid_enabled"])


def get_hybrid_collection():
    return get_v2_config()["hybrid_collection"]


def is_query_enabled():
    return bool(get_v2_config()["query_enabled"])


def get_default_collection():
    return get_v2_config()["default_collection"]


def ensure_query_access(feature_flag_override=0):
    if frappe.session.user == "Guest":
        frappe.throw(_("Authentication required"))

    if not is_query_enabled() and not cint(feature_flag_override):
        frappe.throw(_("Product search V2 is not enabled"))


def create_sync_log(trigger_type, source_doctype, source_docname, collection_name, item_codes):
    if not frappe.db.exists("DocType", "Typesense Sync Log"):
        return None

    log = frappe.get_doc(
        {
            "doctype": "Typesense Sync Log",
            "trigger_type": trigger_type,
            "source_doctype": source_doctype,
            "source_docname": source_docname,
            "collection_name": collection_name,
            "status": "Queued",
            "retry_count": 0,
            "affected_item_codes": json.dumps(sorted(item_codes or [])),
            "queued_at": now_datetime(),
        }
    )
    log.insert(ignore_permissions=True)
    return log.name


def update_sync_log(log_name, status, retry_count=None, failure_reason=None, started=False, finished=False):
    if not log_name or not frappe.db.exists("Typesense Sync Log", log_name):
        return

    updates = {"status": status}
    if retry_count is not None:
        updates["retry_count"] = retry_count
    if failure_reason is not None:
        updates["failure_reason"] = cstr(failure_reason)[:100000]
    if started:
        updates["started_at"] = now_datetime()
    if finished:
        updates["finished_at"] = now_datetime()
    frappe.db.set_value("Typesense Sync Log", log_name, updates, update_modified=False)


def get_sync_health_summary():
    if not frappe.db.exists("DocType", "Typesense Sync Log"):
        return {
            "last_successful_sync": None,
            "failed_item_list": [],
            "dead_letter_count": 0,
            "backlog_count": 0,
        }

    last_successful_sync = frappe.db.get_value(
        "Typesense Sync Log",
        {"status": "Success"},
        "finished_at",
        order_by="finished_at desc",
    )
    failed_logs = frappe.get_all(
        "Typesense Sync Log",
        filters={"status": ["in", ["Failed", "Dead Letter"]]},
        fields=["affected_item_codes", "status", "name"],
        order_by="modified desc",
        limit=20,
    )
    failed_item_list = []
    for log in failed_logs:
        failed_item_list.extend(json.loads(log.affected_item_codes or "[]"))
    return {
        "last_successful_sync": last_successful_sync,
        "failed_item_list": list(dict.fromkeys(failed_item_list)),
        "dead_letter_count": frappe.db.count(
            "Typesense Sync Log", {"status": "Dead Letter"}
        ),
        "backlog_count": frappe.db.count(
            "Typesense Sync Log", {"status": ["in", ["Queued", "Running", "Retrying"]]}
        ),
    }


def sync_typesense_synonyms(client, collection_name=PRODUCT_V2_COLLECTION):
    collection = client.collections[collection_name]
    for entry in load_glossary().get("entries", []):
        synonyms = [entry.get("canonical")] + list(entry.get("aliases", []))
        collection.synonyms.upsert(
            entry["id"],
            {
                "synonyms": [value for value in synonyms if value],
                "root": entry.get("canonical"),
            },
        )


def build_related_item_map(item_codes=None):
    if item_codes:
        rows = frappe.db.sql(
            """
            SELECT item_1, item_2, type, relate_both_ways
            FROM `tabRelated Items`
            WHERE item_1 IN %(item_codes)s OR item_2 IN %(item_codes)s
            """,
            {"item_codes": tuple(item_codes)},
            as_dict=1,
        )
    else:
        rows = frappe.get_all(
            "Related Items",
            fields=["item_1", "item_2", "type", "relate_both_ways"],
        )

    related_map = {}
    for row in rows:
        _append_relation(related_map, row.item_1, row.item_2, row.type)
        if cint(row.relate_both_ways):
            _append_relation(related_map, row.item_2, row.item_1, row.type)
    return related_map


def compute_product_v2_document(row, related_map=None):
    related_map = related_map or {}
    document = {
        "id": row["item_code"],
        "item_code": row["item_code"],
        "item_code_normalized": normalize_item_code(row["item_code"]),
        "item_name": cstr(row.get("item_name")),
        "item_name_normalized": normalize_text(row.get("item_name")),
        "is_active": 0 if cint(row.get("disabled")) or cint(row.get("item_group_disabled")) else 1,
        "is_deleted": 0,
        "disabled": cint(row.get("disabled")),
        "modified_ts": _to_timestamp(row.get("modified")),
        "creation_ts": _to_timestamp(row.get("creation_raw")),
        "is_variant": 1 if cstr(row.get("variant_of")) else 0,
        "variant_of": cstr(row.get("variant_of")),
        "parent_item_code": cstr(row.get("variant_of")),
        "parent_item_name": cstr(row.get("parent_item_name")),
        "parent_item_code_normalized": normalize_item_code(row.get("variant_of")),
        "parent_item_name_normalized": normalize_text(row.get("parent_item_name")),
        "description": cstr(
            row.get("description") or row.get("full_description") or row.get("item_description")
        ),
        "stock_uom": cstr(row.get("stock_uom")),
        "series": cstr(row.get("series")),
        "image": cstr(row.get("image") or row.get("website_image_url")),
        "brand": cstr(row.get("brand")),
        "category_list": cstr(row.get("category_list")),
        "item_group": cstr(row.get("item_group")),
        "is_stock_item": bool(row.get("is_stock_item")),
        "has_variants": bool(row.get("has_variants")),
        "product_type": cstr(row.get("product_type")),
        "height": cstr(row.get("height")),
        "width": cstr(row.get("width")),
        "depth": flt(row.get("depth")),
        "dimension": cstr(row.get("dimension")),
        "custom_moq": cstr(row.get("custom_moq")),
        "range": cstr(row.get("range")),
        "lamp_qty": cstr(row.get("lamp_qty")),
        "safety_class": cstr(row.get("safety_class")),
        "eec": cstr(row.get("eec")),
        "power": cstr(row.get("power")),
        "color_temp": normalize_color_temp(row.get("color_temp") or row.get("color_temp_")),
        "ip_rate": normalize_ip_rate(row.get("ip_rate")),
        "beam_angle": cstr(row.get("beam_angle")),
        "lumen_output": cstr(row.get("lumen_output")),
        "reflector": cstr(row.get("reflector")),
        "mounting": cstr(row.get("mounting")),
        "att_heat_sink": cstr(row.get("att_heat_sink")),
        "output_signal": cstr(row.get("output_signal")),
        "power_factor": cstr(row.get("power_factor")),
        "working_temp": cstr(row.get("working_temp")),
        "life_time": cstr(row.get("life_time")),
        "body_finish": cstr(row.get("body_finish")),
        "input_voltage": cstr(row.get("input_voltage") or row.get("input")),
        "output_voltage": cstr(row.get("output_voltage")),
        "output_current": cstr(row.get("output_current")),
        "light_intensity": cstr(row.get("light_intensity")),
        "light_source": cstr(row.get("light_source")),
        "lamp_type": cstr(row.get("lamp_type")),
        "cri": cstr(row.get("cri")),
        "efficacy": cstr(row.get("efficacy")),
        "operating_frequency": cstr(row.get("operating_frequency")),
        "input_signal": cstr(row.get("input_signal")),
        "function": cstr(row.get("function")),
        "cut_out": cstr(row.get("cut_out")),
        "material": cstr(row.get("material")),
        "shade_material": cstr(row.get("shade_material")),
        "shade_finish": cstr(row.get("shade_finish")),
        "pole_dimension": cstr(row.get("pole_dimension")),
        "suspended_length": cstr(row.get("suspended_length")),
        "warranty_type": cstr(row.get("warranty_type") or row.get("warranty_type_")),
        "warranty": cstr(row.get("warranty") or row.get("warranty_")),
        "warranty_in_yrs": flt(row.get("warranty_in_yrs")),
        "diffuser": cstr(row.get("diffuser")),
        "custom_esma_certified": bool(row.get("custom_esma_certified")),
        "primary_material": cstr(row.get("primary_material")),
        "secondary_material": cstr(row.get("secondary_material")),
        "capacity": cstr(row.get("capacity")),
        "country_of_orgin": cstr(row.get("country_of_orgin")),
        "number_of_pieces": cstr(row.get("number_of_pieces")),
        "leather_finish": cstr(row.get("leather_finish")),
        "fabric_finish": cstr(row.get("fabric_finish")),
        "primary_color": cstr(row.get("primary_color")),
        "secondary_color": cstr(row.get("secondary_color")),
        "remarks": cstr(row.get("remarks")),
        "rate": flt(row.get("rate")),
        "offer_rate": flt(row.get("offer_rate")),
        "discount_percentage": flt(row.get("discount_percentage")),
        "stock": flt(row.get("stock")),
        "sold_last_30_days": flt(row.get("sold_last_30_days")),
        "inventory_value": flt(row.get("inventory_value")),
        "stock_age_days": flt(row.get("last_external_purchase", -1)),
        "commission_percentage": flt(row.get("commission_percentage")),
        "product_star_rating": flt(row.get("product_star_rating") or 3.5),
        "customer_count": cint(row.get("customer_count") or 0),
        "total_sold_qty_lifetime": flt(row.get("total_sold_qty_lifetime") or 0),
        "is_manufactured_item": cint(row.get("is_manufactured_item") or 0),
    }

    lumen_fields = normalize_lumen_fields(row.get("lumen_output"))
    document.update(lumen_fields)
    document["search_keywords"] = build_search_keywords(document)
    document["spec_summary"] = build_spec_summary(document)
    document["searchable_text"] = build_searchable_text(document)
    document["in_stock"] = 1 if document["stock"] > 0 else 0
    document["priority_score"] = compute_priority_score(row)
    document["popularity_score"] = compute_popularity_score(row)
    document["business_score"] = compute_business_score(
        {
            **row,
            "stock": document["stock"],
            "discount_percentage": document["discount_percentage"],
        }
    )
    document.update(extract_numeric_specs(document))
    document["stock_bucket"] = build_stock_bucket(document["stock"])
    document["price_bucket"] = build_price_bucket(
        document["offer_rate"] or document["rate"]
    )
    document["stock_age_bucket"] = build_stock_age_bucket(document["stock_age_days"])

    # Per-unit commission has to be computed here rather than in SQL: rate and
    # offer_rate are merged into the row by _enrich_item_rows(), which runs
    # AFTER _execute_item_base_query(). Basis is "offer_rate or rate", matching
    # price_bucket above so the two never disagree on which price they mean.
    # This is an estimate -- real commission is charged on the invoice line's
    # net_amount, after any invoice-level discount.
    _commission_price = document["offer_rate"] or document["rate"]
    document["commission_per_unit"] = flt(
        _commission_price * document["commission_percentage"] / 100.0, 2
    )
    document["has_commission"] = 1 if document["commission_percentage"] > 0 else 0
    document["commission_bucket"] = build_commission_bucket(document["commission_percentage"])

    manual_relationships = related_map.get(document["item_code"], {})
    document["manual_related_codes"] = manual_relationships.get("related", [])
    document["manual_alternative_codes"] = manual_relationships.get("alternative", [])
    document["manual_bought_together_codes"] = manual_relationships.get(
        "bought_together", []
    )
    document["bought_together"] = _unique_strings(
        row.get("bought_together") or manual_relationships.get("bought_together", [])
    )
    document["similar_range"] = _unique_strings(row.get("similar_range"))
    document["related_products"] = _unique_strings(
        row.get("related_products") or manual_relationships.get("related", [])
    )
    document["accessories"] = _unique_strings(row.get("accessories"))
    document["must_use"] = _unique_strings(row.get("must_use"))
    document["similarity_signature"] = build_similarity_signature(document)
    return document



@frappe.whitelist()
def align_hybrid_collection_schema(dry_run=1):
    """Add fields the hybrid collection is missing, in place.

    The full sync rebuilds every other collection from PRODUCT_V2_SCHEMA but
    skips product_v2_hybrid on purpose: recreating it drops the auto-embedding
    field and triggers a multi-hour re-embed of ~190k documents. The cost of
    that exemption is that each schema change leaves the hybrid collection a
    field behind, and Typesense 404s the whole query when asked to facet,
    filter or sort on a field a collection lacks.

    Typesense supports adding fields to a live collection, so this closes the
    gap without touching the vectors. Existing documents simply have no value
    for the new fields until their next incremental upsert; every field we add
    this way must therefore be optional.

    Run with dry_run=0 to apply.
    """
    client = create_typesense_client()
    collection_name = get_hybrid_collection()

    try:
        existing = {
            f.get("name")
            for f in (client.collections[collection_name].retrieve().get("fields") or [])
        }
    except Exception as exc:
        return {"status": "error", "collection": collection_name, "message": cstr(exc)}

    # `id` is Typesense's reserved document key. It never appears in a
    # collection's field list and cannot be added as a regular field, so it
    # would otherwise show up as permanently "missing" and fail the update.
    missing = [
        copy.deepcopy(field)
        for field in PRODUCT_V2_SCHEMA["fields"]
        if field.get("name") not in existing and field.get("name") != "id"
    ]
    for field in missing:
        # A field added to a collection that already holds documents must be
        # optional -- those documents have no value for it.
        field["optional"] = True

    if not missing:
        return {"status": "ok", "collection": collection_name, "added": [], "message": "already aligned"}

    if cint(dry_run):
        return {
            "status": "dry_run",
            "collection": collection_name,
            "would_add": [f["name"] for f in missing],
        }

    try:
        client.collections[collection_name].update({"fields": missing})
    except Exception as exc:
        return {"status": "error", "collection": collection_name, "message": cstr(exc)}

    try:
        frappe.cache().delete_value("igh_search:collection_fields:" + collection_name)
    except Exception:
        pass

    return {"status": "ok", "collection": collection_name, "added": [f["name"] for f in missing]}

def delete_typesense_documents(client, collection_name, item_codes):
    if not item_codes:
        return
    item_codes = [code for code in item_codes if code]
    if not item_codes:
        return
    filters = ",".join(_backtick_quote(code) for code in item_codes)
    try:
        client.collections[collection_name].documents.delete(
            {"filter_by": f"item_code:=[{filters}]"}
        )
    except typesense.exceptions.ObjectNotFound:
        return


def collection_name_for_error(collection_name):
    return cstr(collection_name)


def get_collection_field_names(client, collection_name):
    """Field names a collection actually has. Cached 5 minutes.

    Collections in this app drift apart on purpose. The full sync rebuilds the
    main collection from PRODUCT_V2_SCHEMA, but deliberately never rebuilds
    product_v2_hybrid, because recreating it would drop the auto-embedding field
    and force a multi-hour re-embed. So the hybrid collection can lag the main
    one by one or more schema changes.

    Typesense treats facet_by / filter_by / sort_by on an unknown field as a
    hard 404 that fails the ENTIRE search, not as something it can ignore. That
    turns "we added a field" into "search is down for anyone whose query routes
    to the lagging collection". This lookup is what lets the caller degrade
    instead of breaking.

    Returns None when the collection cannot be inspected, meaning "unknown --
    do not filter anything out".
    """
    cache_key = "igh_search:collection_fields:" + cstr(collection_name)
    try:
        cached = frappe.cache().get_value(cache_key, expires=True)
    except Exception:
        cached = None
    if cached:
        return set(cached)

    try:
        info = client.collections[collection_name].retrieve()
    except Exception:
        return None

    names = {f.get("name") for f in (info.get("fields") or []) if f.get("name")}
    try:
        frappe.cache().set_value(cache_key, list(names), expires_in_sec=300)
    except Exception:
        pass
    return names


def _facet_fields_referenced(search_parameters):
    return {
        chunk.strip()
        for chunk in cstr(search_parameters.get("facet_by") or "").split(",")
        if chunk.strip()
    }


def _fields_referenced_by_search(search_parameters, parsed_filters):
    """Every collection field a prepared search depends on."""
    referenced = set(_facet_fields_referenced(search_parameters))

    for key in (parsed_filters or {}):
        field_name = key[:-6] if key.endswith("_range") else key
        if field_name in FILTER_FIELDS or field_name in NUMERIC_RANGE_FILTERS:
            referenced.add(field_name)

    for chunk in cstr(search_parameters.get("sort_by") or "").split(","):
        chunk = chunk.strip()
        if not chunk or chunk.startswith("_eval"):
            continue
        referenced.add(chunk.split(":")[0].strip())

    return {f for f in referenced if f and f != "_text_match"}


def build_filter_by(filters=None, include_inactive=0):
    filters = _coerce_json(filters) or {}
    clauses = []
    if not cint(include_inactive):
        clauses.append("is_active:=1")

    for key, value in filters.items():
        if key in FILTER_FIELDS:
            # Commission is exposed as an opt-in UI toggle. False/0 means the
            # filter is inactive; treating it as `has_commission:=0` hides all
            # commissioned catalogue items from otherwise unfiltered searches.
            if key == "has_commission" and not cint(value):
                continue
            clauses.extend(_build_filter_clause(key, value))
            continue

        field_name = key[:-6] if key.endswith("_range") else key
        if field_name in NUMERIC_RANGE_FILTERS:
            clauses.extend(_build_numeric_range_clauses(field_name, value))

    clauses.extend(_build_lumen_clauses(filters))

    return " && ".join(clause for clause in clauses if clause)


SOFT_RANGE_SENTINEL_MAX = 1000000000
SOFT_BOOST_STRING_FIELDS = (
    "ip_rate", "color_temp", "power", "beam_angle", "mounting",
    "body_finish", "material", "input_voltage", "output_current",
    "output_voltage", "lamp_type", "lumen_output",
)
# Maps a soft *_range filter key to the indexed numeric field it scores against.
SOFT_BOOST_RANGE_FIELDS = {
    "power_value_range": "power_value",
    "color_temp_kelvin_range": "color_temp_kelvin",
    "ip_rating_numeric_range": "ip_rating_numeric",
}


def _eval_quote(value):
    # Backtick-quote a filter literal for use inside _eval(); strip embedded
    # backticks so the expression can't be broken.
    return "`" + cstr(value).replace("`", "") + "`"


# Priority order for spec matches. Typesense `_eval([(f):w, ...])` is FIRST-MATCH-
# WINS, not additive, so conditions are emitted in strict priority order with
# strictly-descending weights: an item is scored by the single most important spec
# it matches. The numeric range specs (case-free, reliable) outrank string specs;
# sellability is the lowest tier so a precise spec match always beats a merely
# sellable but non-matching item. The Python compatibility reranker
# (calculate_ai_compatibility_score) then does the fine-grained additive ordering
# within the fetched page.
SOFT_BOOST_PRIORITY_RANGE = ("power_value_range", "color_temp_kelvin_range", "ip_rating_numeric_range")
SOFT_BOOST_PRIORITY_STRING = (
    "power", "color_temp", "ip_rate", "output_current", "output_voltage",
    "input_voltage", "lamp_type", "beam_angle", "mounting", "body_finish",
    "material", "lumen_output",
)


def _soft_range_expr(field, rng):
    if not isinstance(rng, dict):
        return ""
    parts = []
    low = rng.get("min")
    high = rng.get("max")
    if low not in (None, "") and flt(low) > 0:
        parts.append(f"{field}:>={flt(low)}")
    if high not in (None, "") and flt(high) < SOFT_RANGE_SENTINEL_MAX:
        parts.append(f"{field}:<={flt(high)}")
    return " && ".join(parts)


def build_soft_boost_clause(soft_boosts):
    """Build a Typesense `_eval([...])` sort expression that BOOSTS (never filters)
    docs matching the user's spec preferences, plus a final sellability tier.
    Fields absent on a doc simply don't match -> no boost, doc is kept. Conditions
    are ordered by importance with descending weights because `_eval` is
    first-match-wins (see note above)."""
    if not isinstance(soft_boosts, dict):
        return ""

    # Collect active spec conditions in priority order.
    range_conditions = []
    for range_key in SOFT_BOOST_PRIORITY_RANGE:
        expr = _soft_range_expr(SOFT_BOOST_RANGE_FIELDS[range_key], soft_boosts.get(range_key))
        if expr:
            range_conditions.append(expr)

    string_conditions = []
    for field in SOFT_BOOST_PRIORITY_STRING:
        values = _unique_strings(soft_boosts.get(field) or [])
        if values:
            joined = ",".join(_eval_quote(value) for value in values)
            string_conditions.append(f"{field}:=[{joined}]")

    tiers = []  # (expr, weight)
    # Top tier: an item matching ALL numeric specs at once (the strongest signal).
    if len(range_conditions) >= 2:
        tiers.append(("(" + " && ".join(range_conditions) + ")", 60))

    weight = 50
    for expr in range_conditions:
        tiers.append((f"({expr})", weight))
        weight -= 4
    for expr in string_conditions:
        tiers.append((f"({expr})", max(weight, 6)))
        weight -= 4
    # Sellability is the lowest tier: only decides order among items that match no
    # spec at all (so junk with rate=0 & stock=0 sinks, nothing is hidden).
    tiers.append(("(rate:>0 || stock:>0)", 2))

    body = ", ".join(f"{expr}:{w}" for expr, w in tiers)
    return f"_eval([{body}]):desc"


def _wants_facets(page, include_facets=None):
    """Whether this search should ask Typesense for facet counts.

    Default: only on the first page (counts are identical across pages of the
    same query+filter set). Pass include_facets=1/0 to force it on or off.
    """
    if include_facets not in (None, ""):
        return bool(cint(include_facets))
    return max(cint(page), 1) == 1


def search_products_v2(
    query=None,
    filters=None,
    sort_by=None,
    page=1,
    page_length=20,
    per_page=None,
    include_inactive=0,
    item_code_hint=None,
    feature_flag_override=0,
    strict_sort=0,
    soft_boosts=None,
    use_hybrid=None,
    include_facets=None,
):
    ensure_query_access(feature_flag_override=feature_flag_override)

    if cint(include_inactive) and "System Manager" not in frappe.get_roles():
        frappe.throw("Only a System Manager can include inactive products", frappe.PermissionError)
    from igh_search.igh_search.search_policy import literal_parameters
    literal_enabled = cint((frappe.conf or {}).get("igh_search_literal_enabled", 1))
    started_at = time.perf_counter()

    # Short-TTL response cache. Absorbs prod variance (Typesense / gunicorn
    # / Frappe-Cloud noise) for repeat queries: the initial '*' load,
    # common filter presets, and pagination back-and-forth. Stock freshness
    # is bounded by the TTL; reconcile runs normally on a cache miss.
    cache_ttl = get_response_cache_ttl()
    cache_key = None
    try:
        if cache_ttl:
            _cache_filters = (
                filters
                if isinstance(filters, str)
                else json.dumps(filters or {}, sort_keys=True, default=str)
            )
            _cache_payload = {
                "query": normalize_text(query),
                "site": frappe.local.site,
                "user": frappe.session.user,
                "roles": sorted(frappe.get_roles()),
                "collection": get_default_collection(),
                "literal_enabled": literal_enabled,
                "soft_boosts": soft_boosts,
                "use_hybrid": use_hybrid,
                "hybrid_enabled": is_hybrid_enabled(),
                "filters": _cache_filters,
                "sort_by": cstr(sort_by or ""),
                "page": cint(page),
                "page_length": cint(per_page or page_length),
                "include_inactive": cint(include_inactive),
                "item_code_hint": normalize_text(item_code_hint),
                "strict_sort": cint(strict_sort),
                "facets": _wants_facets(page, include_facets),
            }
            _digest = hashlib.md5(
                json.dumps(_cache_payload, sort_keys=True, default=str).encode("utf-8")
            ).hexdigest()
            cache_key = "igh_search:search:v4:" + _digest
    except Exception:
        cache_key = None

    if cache_key:
        # expires=True keeps frappe.local.cache out of the picture. Without it a
        # miss writes None into the per-request local dict, and the later
        # set_value(expires_in_sec=...) deliberately skips that dict — so every
        # further identical search in the same request re-read the cached None
        # and went back to Typesense.
        try:
            _cached = frappe.cache().get_value(cache_key, expires=True)
        except Exception:
            _cached = None
        if _cached and isinstance(_cached, dict) and _cached.get("hits") is not None:
            _qd = _cached.get("query_debug") or {}
            _qd["served_from_cache"] = True
            _cached["query_debug"] = _qd
            return _cached

    client = create_typesense_client()
    parsed_filters = parse_search_filters(filters)
    query_resolution = resolve_effective_query(query=query, item_code_hint=item_code_hint)
    multi_item_codes = parse_item_code_list(query or item_code_hint)
    query_text = "*" if multi_item_codes else query_resolution["effective_query"]
    sku_like = bool(multi_item_codes) or query_resolution["sku_like"]
    sort_resolution = resolve_sort_by(sort_by, sku_like=sku_like, strict_sort=strict_sort)

    if per_page not in (None, ""):
        page_length = per_page


    search_parameters = {
        "q": query_text,
        "query_by": "item_code_normalized,item_code,item_name_normalized,item_name,searchable_text,brand,category_list,series,parent_item_code,parent_item_name",
        "query_by_weights": "12,10,8,6,4,2,2,2,2,2",
        "filter_by": build_filter_by(filters=parsed_filters, include_inactive=include_inactive),
        "page": max(cint(page), 1),
        "per_page": max(min(cint(page_length), 100), 1),
        "sort_by": sort_resolution["final_sort"],
        "include_fields": ",".join(SEARCH_RESULT_FIELDS),
    }
    base_filter_by = build_filter_by(filters={}, include_inactive=include_inactive)
    has_effective_user_filters = search_parameters["filter_by"] != base_filter_by

    if multi_item_codes:
        normalized_codes = [normalize_item_code(code) for code in multi_item_codes]
        code_filter = "item_code_normalized:=[{0}]".format(
            ",".join(_backtick_quote(code) for code in normalized_codes)
        )
        search_parameters["filter_by"] = " && ".join(
            clause for clause in (search_parameters.get("filter_by"), code_filter) if clause
        )

    # A catalogue browse uses q="*". Sorting every document by _text_match is
    # needlessly expensive because there is no text match to rank. Use the two
    # indexed business fields instead; typed searches retain relevance-first
    # ranking below.
    if query_text == "*" and not cstr(sort_by or "").strip():
        browse_sort = "in_stock:desc,business_score:desc"
        search_parameters["sort_by"] = browse_sort
        sort_resolution["final_sort"] = browse_sort
        sort_resolution["fallback_reasons"] = list(sort_resolution["fallback_reasons"]) + ["browse_sort"]

    # Facet counts depend only on the query + filter set, never on which page of
    # results you asked for — so computing them again on page 2+ buys nothing and
    # costs ~180ms of Typesense compute. Callers paging through a result set keep
    # showing the counts from page 1. `include_facets` forces the issue either way.
    if _wants_facets(page, include_facets):
        search_parameters["facet_by"] = ",".join(SEARCH_FACET_FIELDS)

    # Soft spec/sellability boosts: prepend an _eval(...) scoring clause so that
    # items matching the user's spec preferences (and sellable items with a price
    # or stock) rank first, WITHOUT excluding anything. _eval counts as one of
    # Typesense's max 3 sort fields, so keep it + the 2 strongest existing
    # tiebreakers.
    boost_clause = build_soft_boost_clause(soft_boosts)
    if boost_clause:
        tail = [s for s in cstr(search_parameters["sort_by"]).split(",") if s.strip()][:2]
        search_parameters["sort_by"] = ",".join([boost_clause] + tail)

    literal = literal_parameters(query_text) if literal_enabled else {}
    if literal:
        search_parameters.update(literal)
    elif sku_like:
        search_parameters["prefix"] = "true,true,false,false,false,false,false,false,false,false"
        search_parameters["num_typos"] = "0,0,1,1,1,1,1,1,1,1"
        search_parameters["max_candidates"] = 10000

    # Phase 3 — hybrid (keyword + semantic vector) search. Only for real free-text
    # queries (not "*"/SKU browse) and only when the flag + caller opt-in are on.
    # Prepend the auto-embedding vector field so Typesense embeds `q` server-side
    # and rank-fuses keyword + semantic; keep positional param strings aligned.
    target_collection = get_default_collection()
    if (
        cint(use_hybrid)
        and is_hybrid_enabled()
        and query_text not in ("", "*")
        and not sku_like
        and not literal
    ):
        target_collection = get_hybrid_collection()
        search_parameters["query_by"] = "embedding," + search_parameters["query_by"]
        search_parameters["query_by_weights"] = "1," + search_parameters["query_by_weights"]
        search_parameters["exclude_fields"] = "embedding"
        if "prefix" in search_parameters:
            search_parameters["prefix"] = "false," + search_parameters["prefix"]
        if "num_typos" in search_parameters:
            search_parameters["num_typos"] = "0," + search_parameters["num_typos"]

    # Guard against collection schema drift (see get_collection_field_names).
    # Two-step degrade, cheapest first:
    #   1. If the hybrid collection cannot serve every field this search needs,
    #      fall back to the main collection -- losing semantic ranking is much
    #      better than returning a 404 for the whole query.
    #   2. Whatever collection we land on, drop facets it does not have.
    # Both are no-ops once the collections are back in step.
    _degraded = {}
    _available = get_collection_field_names(client, target_collection)
    if _available:
        _needed = _fields_referenced_by_search(search_parameters, parsed_filters)
        _missing = _needed - _available
        if _missing and target_collection != get_default_collection():
            _degraded["hybrid_disabled_missing_fields"] = sorted(_missing)
            target_collection = get_default_collection()
            for _key in ("query_by", "query_by_weights", "prefix", "num_typos"):
                if _key in search_parameters and cstr(search_parameters[_key]).startswith(
                    ("embedding,", "1,", "false,", "0,")
                ):
                    search_parameters[_key] = cstr(search_parameters[_key]).split(",", 1)[1]
            search_parameters.pop("exclude_fields", None)
            _available = get_collection_field_names(client, target_collection)

        if _available and search_parameters.get("facet_by"):
            # Facets are cosmetic: dropping one loses a sidebar count, so degrade
            # quietly rather than failing the search.
            _requested = [f.strip() for f in search_parameters["facet_by"].split(",") if f.strip()]
            _usable = [f for f in _requested if f in _available]
            if len(_usable) != len(_requested):
                _degraded["facets_dropped"] = sorted(set(_requested) - set(_usable))
            if _usable:
                search_parameters["facet_by"] = ",".join(_usable)
            else:
                search_parameters.pop("facet_by", None)

        if _available:
            # Filters and sorts are NOT cosmetic. Silently dropping a filter
            # returns unfiltered results that look plausible and are wrong --
            # strictly worse than an error. Fail loudly, and say what to do.
            _hard = (
                _fields_referenced_by_search(search_parameters, parsed_filters)
                - _facet_fields_referenced(search_parameters)
                - _available
            )
            if _hard:
                frappe.throw(
                    _(
                        "Search collection {0} has no field(s): {1}. The index is behind the "
                        "application schema -- run a full catalogue sync (and "
                        "align_hybrid_collection_schema for the hybrid collection) before "
                        "filtering or sorting on them."
                    ).format(collection_name_for_error(target_collection), ", ".join(sorted(_hard))),
                    title=_("Search index out of date"),
                )

    if _degraded:
        log_search_request("collection_schema_degrade", {
            "collection": target_collection, "degraded": _degraded,
        })

    log_search_request(
        "request",
        {
            "query": cstr(query or ""),
            "item_code_hint": cstr(item_code_hint or ""),
            "effective_query": query_text,
            "normalized_query": query_resolution["normalized_query"],
            "requested_sort": cstr(sort_by or ""),
            "aliased_sort": sort_resolution["aliased_sort"],
            "final_sort": sort_resolution["final_sort"],
            "sku_like": sku_like,
            "multi_item_codes": multi_item_codes,
            "parsed_filters": parsed_filters,
            "fallback_reasons": sort_resolution["fallback_reasons"],
            "search_parameters": search_parameters,
        },
    )

    index_started = time.perf_counter()
    exact_fallback_codes = resolve_exact_item_codes_for_fallback(
        query=query,
        item_code_hint=item_code_hint,
        multi_item_codes=multi_item_codes,
    )
    try:
        response = client.collections[target_collection].documents.search(
            search_parameters
        )
    except Exception:
        # An exact item-code lookup should remain available when Typesense is
        # briefly unreachable. ERP is authoritative for these records, and the
        # frontend clears catalogue filters before exact-code searches.
        if exact_fallback_codes and not has_effective_user_filters:
            frappe.log_error(
                frappe.get_traceback(),
                "IGH Search V2: Typesense unavailable; exact SKU fallback used",
            )
            response = build_erp_exact_item_response(
                exact_fallback_codes,
                include_inactive=include_inactive,
            )
            _degraded["exact_sku_erp_fallback"] = True
        else:
            raise
    index_ms = round((time.perf_counter() - index_started) * 1000)
    stock_started = time.perf_counter()

    stock_reconcile = {
        "freshness_source": "index",
        "checked_count": 0,
        "reconciled_count": 0,
    }
    try:
        from igh_search.igh_search.product_stock_freshness import reconcile_search_hits_stock

        # Reconcile the FULL returned page (single batched SQL via
        # get_authoritative_stock_snapshot + Redis cache), not just the top 8.
        # Lets us drop the redundant per-item stock fan-out in the Next.js
        # proxy and frontend. A positive site_config value still caps it.
        configured_top_n = cint((frappe.conf or {}).get("stock_runtime_reconcile_top_n", 0))
        top_n = configured_top_n if configured_top_n > 0 else len(response.get("hits", []))
        stock_reconcile = reconcile_search_hits_stock(
            response.get("hits", []),
            query=query,
            item_code_hint=item_code_hint,
            top_n=top_n,
        )
        response["hits"] = stock_reconcile.get("hits", response.get("hits", []))
    except Exception:
        frappe.log_error(
            frappe.get_traceback(),
            "IGH Search V2: stock runtime reconcile failed",
        )

    # Typesense ranks the complete result set; never reorder one page in isolation.
    stock_ms = round((time.perf_counter() - stock_started) * 1000)

    latency_ms = int((time.perf_counter() - started_at) * 1000)
    try:
        from igh_search.igh_search.product_stock_freshness import record_search_latency

        record_search_latency(latency_ms)
    except Exception:
        pass

    response["applied_filters"] = parsed_filters
    response["query_debug"] = {
        "normalized_query": query_resolution["normalized_query"],
        "effective_query": query_text,
        "sku_like": sku_like,
        "multi_item_codes": multi_item_codes,
        "requested_sort": cstr(sort_by or ""),
        "aliased_sort": sort_resolution["aliased_sort"],
        "applied_sort": sort_resolution["final_sort"],
        "fallback_reasons": sort_resolution["fallback_reasons"],
        "search_parameters": search_parameters,
        "latency_ms": latency_ms,
        "collection": target_collection,
        "degraded": _degraded or None,
        "stock_reconcile": {
            "freshness_source": stock_reconcile.get("freshness_source", "index"),
            "checked_count": cint(stock_reconcile.get("checked_count") or 0),
            "reconciled_count": cint(stock_reconcile.get("reconciled_count") or 0),
        },
    }
    response["freshness_ts"] = now_datetime().isoformat()
    response["timings"] = {"index_roundtrip_ms": index_ms, "stock_ms": stock_ms, "total_ms": latency_ms}
    response["matching_mode"] = (
        "exact_sku_erp_fallback"
        if _degraded.get("exact_sku_erp_fallback")
        else ("item_code_list" if multi_item_codes else ("literal" if literal else "standard"))
    )
    if cache_key:
        try:
            frappe.cache().set_value(cache_key, response, expires_in_sec=cache_ttl)
        except Exception:
            pass
    return response
def suggest_products_v2(query=None, limit=10, feature_flag_override=0):
    response = search_products_v2(
        query=query,
        page=1,
        page_length=limit,
        feature_flag_override=feature_flag_override,
    )
    suggestions = []
    for hit in response.get("hits", []):
        document = hit.get("document", {})
        suggestions.append(
            {
                "item_code": document.get("item_code"),
                "item_name": document.get("item_name"),
                "brand": document.get("brand"),
            }
        )
    return {"suggestions": suggestions, "query_debug": response.get("query_debug")}


def get_similar_products_v2(item_code, limit=10, include_manual=1, feature_flag_override=0):
    ensure_query_access(feature_flag_override=feature_flag_override)
    source_document = get_product_document(item_code, include_inactive=1)
    if not source_document:
        frappe.throw(_("Item not indexed in product_v2"))

    results = []
    seen = {item_code}
    client = create_typesense_client()

    manual_codes = []
    if cint(include_manual):
        manual_codes = (
            source_document.get("manual_alternative_codes", [])
            + source_document.get("manual_related_codes", [])
        )

    filter_clauses = [f"item_code:!={_backtick_quote(item_code)}", "is_active:=1"]
    if source_document.get("category_list"):
        filter_clauses.append(
            f'category_list:="{_escape_filter_value(source_document.get("category_list"))}"'
        )
    if source_document.get("product_type"):
        filter_clauses.append(
            f'product_type:="{_escape_filter_value(source_document.get("product_type"))}"'
        )

    # Curated codes and computed candidates in a single round trip. Both are
    # known up front — neither depends on the other's result — so there is no
    # reason to pay the ~180ms wire cost twice.
    manual_search = build_codes_search(manual_codes, include_inactive=0)
    candidate_search = {
        "collection": get_default_collection(),
        "q": "*",
        "query_by": "searchable_text",
        "filter_by": " && ".join(filter_clauses),
        "per_page": max(cint(limit) * 5, 20),
        "page": 1,
        "sort_by": "in_stock:desc,business_score:desc,stock:desc",
    }
    batch_results = typesense_multi_search(
        client, [s for s in (manual_search, candidate_search) if s]
    )

    if manual_search:
        for hit in _documents_from_result(batch_results[0] if batch_results else {}):
            code = hit.get("item_code")
            if code in seen:
                continue
            seen.add(code)
            results.append({"reason": "manual", "score": 100, "document": hit})
            if len(results) >= cint(limit):
                return {"item_code": item_code, "results": results}

    candidate_response = batch_results[-1] if batch_results else {}
    for hit in candidate_response.get("hits", []):
        document = hit.get("document", {})
        code = document.get("item_code")
        if code in seen:
            continue
        similarity_score = calculate_similarity_score(source_document, document)
        if similarity_score <= 0:
            continue
        seen.add(code)
        results.append(
            {"reason": "computed_similarity", "score": similarity_score, "document": document}
        )

    results.sort(key=lambda item: item["score"], reverse=True)
    return {"item_code": item_code, "results": results[: cint(limit)]}


# Complementary category map for cross-sell: what naturally sells WITH what. Used
# only to seed companion-category candidates; manual related codes always win.
CROSS_SELL_COMPANION_CATEGORIES = {
    "STRIP LIGHT": ["LED DRIVERS", "ALUMINIUM PROFILE", "PROFILE", "LIGHTING ACCESSORIES"],
    "NEON FLEX": ["LED DRIVERS", "LIGHTING ACCESSORIES"],
    "LED DRIVERS": ["STRIP LIGHT", "NEON FLEX", "LIGHTING ACCESSORIES"],
    "ALUMINIUM PROFILE": ["STRIP LIGHT", "LED DRIVERS", "LIGHTING ACCESSORIES"],
    "TRACK LIGHT": ["LIGHTING ACCESSORIES", "LED DRIVERS"],
    "SPOT LIGHT": ["LED DRIVERS", "LIGHTING ACCESSORIES"],
    "DOWN LIGHT": ["LED DRIVERS", "LIGHTING ACCESSORIES"],
    "PENDANT LIGHT": ["BULBS & LAMPS", "LIGHTING ACCESSORIES"],
    "CHANDELIERS": ["BULBS & LAMPS", "LIGHTING ACCESSORIES"],
}


_SEED_TAG_RE = re.compile(r"<[^>]+>")
_SEED_LABEL_RE = re.compile(
    r"\b(?:brand|category list|category|promotion|product type|item code|series)\s*:",
    re.IGNORECASE,
)
_SEED_NON_WORD_RE = re.compile(r"[^\w.&/-]+")
# A seed query is a "find me things like this one" probe. Keep it to the few
# tokens that actually distinguish the product.
SEED_QUERY_MAX_TOKENS = 12


def build_seed_query(document, include_category=True):
    """Build a compact similarity probe from a product's structured fields.

    The indexed `searchable_text` is the wrong thing to hand back to Typesense as
    a query: it is a ~430-char blob of HTML fragments (`<br>`, `&amp;`), field
    labels, the item_code repeated, and alias expansions that duplicate every
    token. Handing 400 chars of that back as `q` gives Typesense ~60 query
    tokens to resolve, and combined with this call's restrictive filter_by and
    `_eval` sort on the hybrid collection that measured **4763ms of server
    compute**, against 155ms for the compact seed below — a 31x difference, and
    the single largest cost on the product detail page.

    Pulling the same signal out of the structured fields instead gives a short,
    deduplicated, HTML-free probe with the distinguishing terms up front.
    """
    parts = [
        cstr(document.get("item_name")),
        cstr(document.get("brand")),
        cstr(document.get("product_type")),
        cstr(document.get("spec_summary")),
    ]
    if include_category:
        parts.insert(1, cstr(document.get("category_list")))

    tokens = []
    seen = set()
    for part in parts:
        if not part:
            continue
        cleaned = _SEED_TAG_RE.sub(" ", part)
        cleaned = _SEED_LABEL_RE.sub(" ", cleaned)
        for token in _SEED_NON_WORD_RE.split(cleaned):
            token = token.strip(".-/&")
            if not token:
                continue
            key = token.lower()
            # Drop pure noise: single chars and the HTML entity leftovers.
            if len(key) < 2 or key in ("amp", "nbsp", "br"):
                continue
            if key in seen:
                continue
            seen.add(key)
            tokens.append(token)
            if len(tokens) >= SEED_QUERY_MAX_TOKENS:
                return " ".join(tokens)

    return " ".join(tokens) or cstr(document.get("item_name")) or "*"


def get_product_alternatives_v2(item_code, mode="alternatives", limit=8, in_stock_only=1, feature_flag_override=0):
    """Sales-facing alternatives & cross-sell.

    mode="alternatives": closest EQUIVALENT products in the SAME category (for
      "this is out of stock / too expensive, what else fits?"). Semantic neighbours
      via hybrid (when enabled) + spec-closeness, optionally in-stock only.
    mode="cross_sell": COMPLEMENTARY products (driver for a strip, diffuser for a
      profile). Manual related/bought-together codes first, then semantic
      neighbours from companion categories.
    """
    ensure_query_access(feature_flag_override=feature_flag_override)
    source = get_product_document(item_code, include_inactive=1)
    if not source:
        frappe.throw(_("Item not indexed in product_v2"))

    mode = cstr(mode or "alternatives").strip().lower()
    limit = max(min(cint(limit) or 8, 30), 1)
    client = create_typesense_client()
    results = []
    seen = {item_code}

    # Manual relationships always lead (curated by the product team). The lookup
    # is issued below in the same multi_search as the candidate query rather than
    # on its own, so the two cost one round trip instead of two.
    manual_codes = (
        source.get("manual_alternative_codes", []) if mode == "alternatives"
        else source.get("manual_related_codes", [])
    )

    # Build the candidate filter by mode.
    filter_clauses = [f"item_code:!={_backtick_quote(item_code)}", "is_active:=1"]
    if cint(in_stock_only) and mode == "alternatives":
        filter_clauses.append("in_stock:=1")

    source_category = cstr(source.get("category_list") or "")
    if mode == "alternatives":
        if source_category:
            filter_clauses.append(f'category_list:="{_escape_filter_value(source_category)}"')
    else:  # cross_sell -> companion categories, never the same category
        companions = CROSS_SELL_COMPANION_CATEGORIES.get(source_category.upper(), [])
        manual_companions = [c for c in companions if c]
        if manual_companions:
            joined = ",".join(f'`{c}`' for c in manual_companions)
            filter_clauses.append(f"category_list:=[{joined}]")
        elif source_category:
            filter_clauses.append(f'category_list:!="{_escape_filter_value(source_category)}"')

    # Semantic candidates: use a compact description of the source item as the
    # query so hybrid surfaces meaning-similar items; keyword when hybrid is off.
    # `alternatives` already pins category via filter_by, so leave it out of the
    # query text there and spend the tokens on the distinguishing specs instead.
    seed_text = build_seed_query(source, include_category=(mode != "alternatives"))
    search_params = {
        "q": seed_text,
        "query_by": "searchable_text,item_name,category_list",
        "filter_by": " && ".join(filter_clauses),
        "per_page": max(limit * 5, 25),
        "page": 1,
        "sort_by": "_eval([(in_stock:=1 && rate:>0):2]):desc,_text_match:desc,business_score:desc",
        "include_fields": ",".join(SEARCH_RESULT_FIELDS),
    }
    use_hybrid = (
        is_hybrid_enabled()
        and seed_text not in ("", "*")
    )
    target_collection = get_default_collection()
    if use_hybrid:
        target_collection = get_hybrid_collection()
        search_params["query_by"] = "embedding," + search_params["query_by"]
        search_params["query_by_weights"] = "2,3,2,1"
        search_params["exclude_fields"] = "embedding"

    # One request carrying both the curated-codes lookup and the candidate
    # search. They target different collections when hybrid is on, which
    # multi_search handles via the per-search `collection` key.
    manual_search = build_codes_search(manual_codes, include_inactive=0)
    batch = [s for s in (manual_search, dict(search_params, collection=target_collection)) if s]

    try:
        batch_results = typesense_multi_search(client, batch)
    except Exception:
        # Hybrid hiccup -> fall back to keyword on the main collection.
        search_params.pop("query_by_weights", None)
        search_params.pop("exclude_fields", None)
        search_params["query_by"] = "searchable_text,item_name,category_list"
        batch = [s for s in (manual_search, dict(search_params, collection=get_default_collection())) if s]
        batch_results = typesense_multi_search(client, batch)

    if manual_search:
        for hit in _documents_from_result(batch_results[0] if batch_results else {}):
            code = hit.get("item_code")
            if code and code not in seen:
                seen.add(code)
                results.append({"reason": "manual", "score": 100, "document": hit})

    response = batch_results[-1] if batch_results else {}

    for hit in response.get("hits", []):
        document = hit.get("document", {})
        code = document.get("item_code")
        if not code or code in seen:
            continue
        if mode == "alternatives":
            score = calculate_similarity_score(source, document)
            if score <= 0:
                continue
            reason = "similar_spec"
        else:
            score = 50 + (10 if cint(document.get("in_stock")) else 0)
            reason = "complementary"
        seen.add(code)
        results.append({"reason": reason, "score": score, "document": document})

    results.sort(key=lambda item: item["score"], reverse=True)
    return {"item_code": item_code, "mode": mode, "results": results[:limit]}


# ─────────────────────────────────────────────────────────────────────────────
#  DRIVER INTELLIGENCE — "is a driver required?" + "find a suitable driver"
#  Conservative by design: if the fixture load spec is missing we return
#  driver_required="unknown" and suggest nothing (never guess).
# ─────────────────────────────────────────────────────────────────────────────

LED_DRIVERS_CATEGORY = "LED DRIVERS"
# Item-code/name signals that the fixture already has an integrated driver.
_INTEGRATED_DRIVER_NAME_TOKENS = ("WITH DRIVER", "WITH DR", "INTEGRATED DRIVER", "C/W DRIVER", "INC DRIVER", "INBUILT DRIVER")
_INTEGRATED_DRIVER_CODE_SUFFIXES = (".DR", ".DDIM", ".TDR", ".DALI", ".DIM")


def _parse_load_spec(text):
    """Extract a fixture's driver load from a free-text spec string such as
    '220mA/32-42VDC' or '350mA 30-40V'. Returns
    {current_ma, voltage_min, voltage_max, type} or None when nothing parseable."""
    blob = cstr(text or "")
    if not blob:
        return None
    low = blob.lower()
    current = re.search(r"(\d+(?:\.\d+)?)\s*ma\b", low)
    # voltage: a range "32-42v" or a single "24v"/"24vdc"
    vrange = re.search(r"(\d+(?:\.\d+)?)\s*-\s*(\d+(?:\.\d+)?)\s*v", low)
    vsingle = re.search(r"(\d+(?:\.\d+)?)\s*v(?:dc|ac)?\b", low)
    spec = {"current_ma": None, "voltage_min": None, "voltage_max": None, "type": None}
    if current:
        spec["current_ma"] = flt(current.group(1))
    if vrange:
        spec["voltage_min"] = flt(vrange.group(1))
        spec["voltage_max"] = flt(vrange.group(2))
    elif vsingle:
        spec["voltage_min"] = spec["voltage_max"] = flt(vsingle.group(1))
    if spec["current_ma"]:
        spec["type"] = "constant_current"  # mA-rated => CC driver
    elif spec["voltage_min"] in (12.0, 24.0, 36.0, 48.0):
        spec["type"] = "constant_voltage"  # classic CV strip voltages
    if not any(spec[k] for k in ("current_ma", "voltage_min")):
        return None
    return spec


def _has_integrated_driver(document):
    name = cstr(document.get("item_name") or "").upper()
    code = cstr(document.get("item_code") or "").upper()
    if any(tok in name for tok in _INTEGRATED_DRIVER_NAME_TOKENS):
        return True
    if any(code.endswith(suf) for suf in _INTEGRATED_DRIVER_CODE_SUFFIXES):
        return True
    return False


def analyze_driver_requirement(item_code, feature_flag_override=0):
    """Decide whether a fixture needs an external LED driver.

    Returns {item_code, driver_required: true|false|"unknown", load, reason}.
    Conservative: 'unknown' when the load spec is absent — we do not guess."""
    ensure_query_access(feature_flag_override=feature_flag_override)
    source = get_product_document(item_code, include_inactive=1)
    if not source:
        frappe.throw(_("Item not indexed in product_v2"))

    category = cstr(source.get("category_list") or "")
    # Drivers/strips/components themselves are not "fixtures needing a driver".
    if category.upper() in (LED_DRIVERS_CATEGORY, "COMPONENTS"):
        return {"item_code": item_code, "driver_required": False, "load": None,
                "reason": f"This item is a {category or 'component'}, not a fixture."}

    if _has_integrated_driver(source):
        return {"item_code": item_code, "driver_required": False, "load": None,
                "reason": "Integrated driver — the fixture name/code indicates a driver is built in."}

    load = _parse_load_spec(source.get("input_voltage")) or _parse_load_spec(source.get("item_name"))
    if not load:
        return {"item_code": item_code, "driver_required": "unknown", "load": None,
                "reason": "No load specification (mA / VDC) on this item — please verify the datasheet manually."}

    if load["type"] == "constant_current":
        reason = f"Constant-current LED load ({_fmt_ma(load['current_ma'])}{_fmt_v(load)}) — an external CC driver is required."
    elif load["type"] == "constant_voltage":
        reason = f"Constant-voltage load ({_fmt_v(load)}) — an external CV driver/power supply is required."
    else:
        reason = "Low-voltage LED load detected — an external driver is required."
    return {"item_code": item_code, "driver_required": True, "load": load, "reason": reason}


def _fmt_ma(value):
    return f"{int(value)}mA" if value else ""


def _fmt_v(load):
    lo, hi = load.get("voltage_min"), load.get("voltage_max")
    if lo and hi and lo != hi:
        return f" / {int(lo)}-{int(hi)}V"
    if lo:
        return f" / {int(lo)}V"
    return ""


def _driver_match_score(load, driver_doc):
    """Score how well a driver fits the fixture load, parsing the driver's own
    name/text (structured output_current/voltage are sparse). Returns
    (score, reasons[]); score<=0 means not a real match."""
    blob = f"{driver_doc.get('item_name','')} {driver_doc.get('searchable_text','')} {driver_doc.get('output_current','')} {driver_doc.get('output_voltage','')}"
    low = blob.lower()
    score = 0.0
    reasons = []

    # Output current: driver may list a single mA or a selectable range "900-1750mA".
    need_ma = load.get("current_ma")
    if need_ma:
        ranges = re.findall(r"(\d+(?:\.\d+)?)\s*-\s*(\d+(?:\.\d+)?)\s*ma", low)
        singles = re.findall(r"(?<!-)(?<!\d-)\b(\d+(?:\.\d+)?)\s*ma\b", low)
        matched = False
        for lo, hi in ranges:
            if flt(lo) <= need_ma <= flt(hi):
                score += 50; reasons.append(f"output {int(flt(lo))}-{int(flt(hi))}mA covers {int(need_ma)}mA"); matched = True; break
        if not matched:
            for s in singles:
                if abs(flt(s) - need_ma) <= max(need_ma * 0.05, 5):
                    score += 45; reasons.append(f"output {int(flt(s))}mA matches {int(need_ma)}mA"); matched = True; break
        if not matched and (ranges or singles):
            score -= 20  # driver states a current but it doesn't fit

    # Output voltage overlap.
    need_lo, need_hi = load.get("voltage_min"), load.get("voltage_max")
    if need_lo:
        dvr = re.search(r"(\d+(?:\.\d+)?)\s*-\s*(\d+(?:\.\d+)?)\s*v", low)
        dvs = re.search(r"\b(\d+(?:\.\d+)?)\s*v(?:dc)?\b", low)
        d_lo = d_hi = None
        if dvr:
            d_lo, d_hi = flt(dvr.group(1)), flt(dvr.group(2))
        elif dvs:
            d_lo = d_hi = flt(dvs.group(1))
        if d_lo is not None:
            if d_lo <= (need_hi or need_lo) and (d_hi or d_lo) >= need_lo:
                score += 25; reasons.append("voltage range overlaps")
            else:
                score -= 10

    score += 5 if cint(driver_doc.get("in_stock")) else 0
    return score, reasons


def find_suitable_drivers(item_code, limit=8, feature_flag_override=0):
    """Find LED drivers compatible with a fixture's load. Conservative: returns
    no suggestions when the requirement is unknown or no real spec match exists."""
    ensure_query_access(feature_flag_override=feature_flag_override)
    requirement = analyze_driver_requirement(item_code, feature_flag_override=feature_flag_override)
    if requirement.get("driver_required") is not True:
        return {"item_code": item_code, "driver_required": requirement.get("driver_required"),
                "reason": requirement.get("reason"), "load": requirement.get("load"), "drivers": []}

    load = requirement["load"]
    client = create_typesense_client()
    parts = ["LED driver"]
    if load.get("current_ma"):
        parts.append(f"{int(load['current_ma'])}mA constant current")
    if load.get("voltage_min"):
        parts.append(_fmt_v(load).replace(" / ", ""))
    seed_text = " ".join(parts)

    filter_clauses = ["is_active:=1", f'category_list:="{_escape_filter_value(LED_DRIVERS_CATEGORY)}"']
    search_params = {
        "q": seed_text,
        "query_by": "searchable_text,item_name",
        "filter_by": " && ".join(filter_clauses),
        "per_page": max(limit * 6, 40),
        "page": 1,
        "sort_by": "_eval([(in_stock:=1 && rate:>0):2]):desc,_text_match:desc,business_score:desc",
        "include_fields": ",".join(SEARCH_RESULT_FIELDS),
    }
    use_hybrid = is_hybrid_enabled()
    target_collection = get_default_collection()
    if use_hybrid:
        target_collection = get_hybrid_collection()
        search_params["query_by"] = "embedding,searchable_text,item_name"
        search_params["query_by_weights"] = "2,2,1"
        search_params["exclude_fields"] = "embedding"
    try:
        response = client.collections[target_collection].documents.search(search_params)
    except Exception:
        search_params.pop("query_by_weights", None)
        search_params.pop("exclude_fields", None)
        search_params["query_by"] = "searchable_text,item_name"
        response = client.collections[get_default_collection()].documents.search(search_params)

    scored = []
    for hit in response.get("hits", []):
        doc = hit.get("document", {})
        score, reasons = _driver_match_score(load, doc)
        if score <= 0:
            continue  # conservative: only real spec matches
        scored.append({"score": round(score, 1), "match_reason": "; ".join(reasons) or "spec compatible",
                       "document": doc})
    scored.sort(key=lambda x: x["score"], reverse=True)
    return {"item_code": item_code, "driver_required": True, "reason": requirement["reason"],
            "load": load, "drivers": scored[:limit]}


def typesense_multi_search(client, searches):
    """Run several independent searches in ONE HTTP request.

    Worth doing here because the round trip dominates: Typesense answers a
    typical query in ~20ms but the request costs ~180ms from this backend, so
    two sequential searches spend ~360ms almost entirely on the wire. Batching
    them costs one trip. Each entry carries its own `collection`, so searches
    against different collections (keyword vs hybrid) can share a request.

    Returns the per-search result list, positionally matching `searches`.
    """
    searches = [s for s in (searches or []) if s]
    if not searches:
        return []
    response = client.multi_search.perform({"searches": searches}, {})
    return response.get("results", [])


def build_codes_search(item_codes, collection=None, include_inactive=0):
    """A multi_search entry that fetches specific item codes, or None if empty."""
    item_codes = [code for code in item_codes if code]
    if not item_codes:
        return None
    joined = ",".join(_backtick_quote(code) for code in item_codes)
    filters = [f"item_code:=[{joined}]"]
    if not cint(include_inactive):
        filters.append("is_active:=1")
    return {
        "collection": collection or get_default_collection(),
        "q": "*",
        "query_by": "searchable_text",
        "filter_by": " && ".join(filters),
        "per_page": min(len(item_codes), 250),
        "page": 1,
    }


def _documents_from_result(result):
    return [hit.get("document", {}) for hit in (result or {}).get("hits", [])]


DOCUMENTS_BY_CODES_CHUNK = 150


def get_documents_by_codes(item_codes, include_inactive=0):
    item_codes = list(dict.fromkeys(code for code in item_codes if code))
    if not item_codes:
        return []
    client = create_typesense_client()
    # Codes are backtick-quoted in build_codes_search: ~3% contain filter syntax
    # characters that otherwise make Typesense reject the whole query (400).
    # POST in chunks: a single GET carrying every code exceeds the URI limit
    # (HTTP 414) on large lists, and per_page is capped at 250.
    documents = []
    for start in range(0, len(item_codes), DOCUMENTS_BY_CODES_CHUNK):
        chunk = item_codes[start : start + DOCUMENTS_BY_CODES_CHUNK]
        search = build_codes_search(chunk, include_inactive=include_inactive)
        response = client.multi_search.perform({"searches": [search]}, {})
        results = response.get("results") or []
        # multi_search answers HTTP 200 even when a search fails; raise so a
        # failure is never mistaken for "not indexed".
        if len(results) != 1 or "hits" not in results[0]:
            error = (results[0] if results else {}).get("error") or "missing search result"
            raise RuntimeError(f"Typesense code lookup failed: {error}")
        documents.extend(_documents_from_result(results[0]))
    return documents


def get_product_document(item_code, include_inactive=0):
    documents = get_documents_by_codes([item_code], include_inactive=include_inactive)
    return documents[0] if documents else None


def resolve_effective_query(query=None, item_code_hint=None):
    normalized_query = normalize_text(query)
    normalized_hint = normalize_text(item_code_hint)
    effective_query = normalized_query or normalized_hint or "*"
    return {
        "normalized_query": normalized_query,
        "normalized_item_code_hint": normalized_hint,
        "effective_query": effective_query,
        "sku_like": is_sku_like(query or item_code_hint),
    }


def rank_search_hits(hits, query_text):
    normalized_query = normalize_text(query_text)

    def sort_key(hit):
        document = hit.get("document", {})
        item_code = document.get("item_code") or ""
        normalized_code = document.get("item_code_normalized") or normalize_item_code(
            item_code
        )
        item_name = normalize_text(document.get("item_name"))
        exact_sku = normalized_code == normalize_item_code(normalized_query)
        prefix_sku = normalized_code.startswith(normalize_item_code(normalized_query))
        exact_name = item_name == normalized_query
        spec_match = 1 if normalized_query and normalized_query in normalize_text(document.get("spec_summary")) else 0
        text_match = hit.get("text_match") or 0
        return (
            1 if exact_sku else 0,
            1 if prefix_sku else 0,
            1 if exact_name else 0,
            cint(document.get("in_stock")),
            spec_match,
            flt(document.get("priority_score")),
            flt(document.get("popularity_score")),
            text_match,
        )

    return sorted(hits, key=sort_key, reverse=True)


def sanitize_sort_by(sort_by, sku_like=False, strict_sort=False):
    value = cstr(sort_by or "").strip()
    if not value:
        return "_text_match:desc,in_stock:desc,business_score:desc"

    parts = value.split(":")
    field_name = SORT_FIELD_ALIASES.get(parts[0], parts[0])
    direction = parts[1] if len(parts) > 1 else "desc"
    if field_name not in SORT_FIELDS or direction not in {"asc", "desc"}:
        return "_text_match:desc,in_stock:desc,business_score:desc"
    if cint(strict_sort):
        return f"{field_name}:{direction},in_stock:desc,business_score:desc"
    return f"_text_match:desc,{field_name}:{direction},in_stock:desc"


def resolve_sort_by(sort_by, sku_like=False, strict_sort=False):
    requested_sort = cstr(sort_by or "").strip()
    fallback_reasons = []
    aliased_sort = requested_sort
    should_rerank = False

    if not requested_sort:
        should_rerank = True
        return {
            "requested_sort": requested_sort,
            "aliased_sort": aliased_sort,
            "final_sort": sanitize_sort_by(""),
            "should_rerank": should_rerank,
            "fallback_reasons": fallback_reasons,
        }

    parts = requested_sort.split(":")
    raw_field_name = parts[0]
    field_name = SORT_FIELD_ALIASES.get(raw_field_name, raw_field_name)
    direction = parts[1] if len(parts) > 1 else "desc"
    aliased_sort = f"{field_name}:{direction}"
    if raw_field_name in SORT_FIELD_ALIASES:
        fallback_reasons.append(
            f"sort_alias:{raw_field_name}->{SORT_FIELD_ALIASES[raw_field_name]}"
        )

    if field_name not in SORT_FIELDS or direction not in {"asc", "desc"}:
        should_rerank = True
        fallback_reasons.append("unsupported_sort:fallback_to_relevance")
        return {
            "requested_sort": requested_sort,
            "aliased_sort": aliased_sort,
            "final_sort": sanitize_sort_by(""),
            "should_rerank": should_rerank,
            "fallback_reasons": fallback_reasons,
        }

    return {
        "requested_sort": requested_sort,
        "aliased_sort": aliased_sort,
        "final_sort": sanitize_sort_by(
            aliased_sort, sku_like=sku_like, strict_sort=strict_sort
        ),
        "should_rerank": False,
        "fallback_reasons": fallback_reasons,
    }


def is_sku_like(value):
    normalized = normalize_item_code(value)
    raw_value = cstr(value or "").strip().upper()
    is_compact_code = bool(re.match(r"^[A-Za-z0-9._/-]+$", raw_value))
    is_uppercase_alpha_code = bool(re.match(r"^[A-Z._/-]*[A-Z][A-Z._/-]*$", raw_value))
    return (
        bool(normalized)
        and len(normalized) >= 3
        and (
            any(char.isdigit() for char in normalized)
            or (is_compact_code and is_uppercase_alpha_code)
        )
    )


def parse_item_code_list(value, limit=100):
    """Return a unique pasted SKU list, or [] for an ordinary search query."""
    raw_value = cstr(value or "").strip()
    if not raw_value or not re.search(r"[,;\n\r]", raw_value):
        return []

    candidates = [part.strip() for part in re.split(r"[,;\n\r]+", raw_value) if part.strip()]
    if len(candidates) < 2 or len(candidates) > cint(limit):
        return []
    if not all(is_sku_like(candidate) for candidate in candidates):
        return []

    unique_codes = []
    seen = set()
    for candidate in candidates:
        normalized = normalize_item_code(candidate)
        if normalized in seen:
            continue
        seen.add(normalized)
        unique_codes.append(candidate)
    return unique_codes if len(unique_codes) >= 2 else []


def resolve_exact_item_codes_for_fallback(query=None, item_code_hint=None, multi_item_codes=None):
    """Return codes that are safe to resolve directly from ERP after an index outage."""
    if multi_item_codes:
        return list(multi_item_codes)

    candidate = cstr(item_code_hint or query or "").strip()
    if not candidate or not is_sku_like(candidate):
        return []
    return [candidate] if frappe.db.exists("Item", candidate) else []


def build_erp_exact_item_response(item_codes, include_inactive=0):
    """Build lean search hits for exact codes using authoritative ERP data."""
    item_codes = [cstr(code).strip() for code in (item_codes or []) if cstr(code).strip()]
    if not item_codes:
        return {"hits": [], "found": 0, "facet_counts": []}

    item_meta = frappe.get_meta("Item")
    optional_fields = [
        "category_list",
        "series",
        "power",
        "color_temp",
        "color_temp_",
        "ip_rate",
        "beam_angle",
        "mounting",
        "lamp_type",
        "material",
        "body_finish",
        "warranty",
        "warranty_",
        "input_voltage",
        "input",
        "output_voltage",
        "output_current",
        "lumen_output",
    ]
    fields = [
        "name",
        "item_code",
        "item_name",
        "description",
        "brand",
        "item_group",
        "stock_uom",
        "image",
        "disabled",
        "has_variants",
        "variant_of",
        "is_stock_item",
    ] + [field for field in optional_fields if item_meta.has_field(field)]
    filters = {"name": ["in", item_codes]}
    if not cint(include_inactive):
        filters["disabled"] = 0
    rows = frappe.get_all("Item", filters=filters, fields=fields, limit_page_length=len(item_codes))
    rows_by_code = {
        normalize_item_code(row.get("item_code") or row.get("name")): row for row in rows
    }

    from igh_search.igh_search.product_stock_freshness import get_authoritative_stock_snapshot

    stock_by_code = {
        normalize_item_code(code): snapshot
        for code, snapshot in get_authoritative_stock_snapshot(item_codes).items()
    }
    price_list = (
        frappe.db.get_single_value("Selling Settings", "selling_price_list")
        or "Standard Selling"
    )
    price_rows = frappe.get_all(
        "Item Price",
        filters={
            "item_code": ["in", item_codes],
            "price_list": price_list,
            "selling": 1,
        },
        fields=["item_code", "price_list_rate"],
        order_by="modified desc",
        limit_page_length=max(len(item_codes) * 3, len(item_codes)),
    )
    rate_by_code = {}
    for price_row in price_rows:
        rate_by_code.setdefault(
            normalize_item_code(price_row.get("item_code")),
            flt(price_row.get("price_list_rate")),
        )

    hits = []
    for requested_code in item_codes:
        normalized_code = normalize_item_code(requested_code)
        row = rows_by_code.get(normalized_code)
        if not row:
            continue
        code = cstr(row.get("item_code") or row.get("name") or requested_code)
        stock = stock_by_code.get(normalized_code) or {}
        total_stock = flt(stock.get("total_stock") or stock.get("stock") or 0)
        document = {
            "id": code,
            "item_code": code,
            "item_code_normalized": normalize_item_code(code),
            "item_name": cstr(row.get("item_name") or code),
            "description": cstr(row.get("description")),
            "brand": cstr(row.get("brand")),
            "category_list": cstr(row.get("category_list") or row.get("item_group")),
            "item_group": cstr(row.get("item_group")),
            "series": cstr(row.get("series")),
            "stock_uom": cstr(row.get("stock_uom") or "Nos"),
            "image": cstr(row.get("image")),
            "is_active": 0 if cint(row.get("disabled")) else 1,
            "disabled": cint(row.get("disabled")),
            "is_variant": 1 if cstr(row.get("variant_of")) else 0,
            "variant_of": cstr(row.get("variant_of")),
            "parent_item_code": cstr(row.get("variant_of")),
            "has_variants": bool(row.get("has_variants")),
            "is_stock_item": bool(row.get("is_stock_item")),
            "rate": rate_by_code.get(normalized_code, 0),
            "offer_rate": 0,
            "stock": total_stock,
            "total_stock": total_stock,
            "in_stock": 1 if total_stock > 0 else 0,
            "power": cstr(row.get("power")),
            "color_temp": normalize_color_temp(row.get("color_temp") or row.get("color_temp_")),
            "ip_rate": normalize_ip_rate(row.get("ip_rate")),
            "beam_angle": cstr(row.get("beam_angle")),
            "mounting": cstr(row.get("mounting")),
            "lamp_type": cstr(row.get("lamp_type")),
            "material": cstr(row.get("material")),
            "body_finish": cstr(row.get("body_finish")),
            "warranty": cstr(row.get("warranty") or row.get("warranty_")),
            "input_voltage": cstr(row.get("input_voltage") or row.get("input")),
            "output_voltage": cstr(row.get("output_voltage")),
            "output_current": cstr(row.get("output_current")),
            "lumen_output": cstr(row.get("lumen_output")),
        }
        document.update(normalize_lumen_fields(document.get("lumen_output")))
        document["spec_summary"] = build_spec_summary(document)
        hits.append({"document": document, "text_match": 0})

    return {"hits": hits, "found": len(hits), "facet_counts": []}


def calculate_similarity_score(source_document, candidate_document):
    score = 0
    if source_document.get("category_list") == candidate_document.get("category_list"):
        score += 25
    if source_document.get("product_type") == candidate_document.get("product_type"):
        score += 20
    if _within_band(source_document.get("power_value"), candidate_document.get("power_value"), 0.1):
        score += 15
    if _within_delta(
        source_document.get("color_temp_kelvin"),
        candidate_document.get("color_temp_kelvin"),
        500,
    ):
        score += 15
    if _within_delta(
        source_document.get("ip_rating_numeric"),
        candidate_document.get("ip_rating_numeric"),
        10,
    ):
        score += 10
    for field in ("mounting", "lamp_type", "material"):
        if normalize_text(source_document.get(field)) and normalize_text(
            source_document.get(field)
        ) == normalize_text(candidate_document.get(field)):
            score += 5
    score += 5 if cint(candidate_document.get("in_stock")) else 0
    return score


def _append_relation(related_map, source_code, target_code, relation_type):
    if not source_code or not target_code:
        return
    buckets = related_map.setdefault(
        source_code,
        {"related": [], "alternative": [], "bought_together": []},
    )
    if target_code not in buckets["related"]:
        buckets["related"].append(target_code)

    relation_type = cstr(relation_type)
    if relation_type == "Bought Together":
        if target_code not in buckets["bought_together"]:
            buckets["bought_together"].append(target_code)
        return

    if target_code not in buckets["alternative"]:
        buckets["alternative"].append(target_code)


def _to_timestamp(value):
    if not value:
        return 0
    if isinstance(value, datetime):
        return int(value.timestamp())
    return int(get_datetime(value).timestamp())


def _coerce_json(value):
    if value is None or value == "":
        return {}
    if isinstance(value, dict):
        return value
    return json.loads(value)


def _normalize_filter_list_values(values):
    normalized = []
    for value in values or []:
        if isinstance(value, dict):
            candidate = value.get("value")
            if candidate in (None, ""):
                candidate = value.get("label")
            value = candidate
        if value in (None, ""):
            continue
        normalized.append(value)
    return normalized


def parse_search_filters(filters):
    try:
        parsed = _coerce_json(filters) or {}
    except (TypeError, ValueError, JSONDecodeError):
        log_search_request(
            "invalid_filters",
            {
                "filters": filters,
                "error": "Invalid filters payload supplied to search_products_v2",
            },
        )
        frappe.throw(_("Invalid filters payload for product search V2"))

    if not isinstance(parsed, dict):
        return {}

    legacy_key_map = {
        "input": "input_voltage",
        "output": "output_voltage",
        "current": "output_current",
    }
    for old_key, new_key in legacy_key_map.items():
        if old_key in parsed and new_key not in parsed:
            parsed[new_key] = parsed.pop(old_key)

    for key in list(parsed.keys()):
        value = parsed.get(key)
        if isinstance(value, list):
            parsed[key] = _normalize_filter_list_values(value)

    return parsed


def _build_filter_clause(field_name, value):
    if isinstance(value, list):
        numeric_list_fields = {"is_manufactured_item", "customer_count", "product_star_rating", "total_sold_qty_lifetime", "has_commission"}
        if field_name in numeric_list_fields:
            int_fields = {"is_manufactured_item", "customer_count", "has_commission"}
            if field_name in int_fields:
                nums = [str(cint(item)) for item in value if item not in (None, "")]
            else:
                nums = [str(flt(item)) for item in value if item not in (None, "")]
            joined = ",".join(nums)
            return [f"{field_name}:=[{joined}]"] if joined else []

        joined = ",".join(f'"{_escape_filter_value(item)}"' for item in value if item not in (None, ""))
        return [f"{field_name}:=[{joined}]"] if joined else []
    if value in (None, ""):
        return []
    if field_name in {"is_variant", "is_active", "in_stock", "has_commission"}:
        return [f"{field_name}:={cint(value)}"]
    return [f'{field_name}:="{_escape_filter_value(value)}"']


def _build_numeric_range_clauses(field_name, value):
    if not isinstance(value, dict):
        return []
    clauses = []
    int_fields = {"customer_count", "is_manufactured_item"}
    caster = cint if field_name in int_fields else flt
    if value.get("min") not in (None, ""):
        clauses.append(f"{field_name}:>={caster(value.get('min'))}")
    if value.get("max") not in (None, ""):
        clauses.append(f"{field_name}:<={caster(value.get('max'))}")
    return clauses

def _build_lumen_clauses(filters):
    clauses = []

    explicit_clause = build_lumen_overlap_filter(
        filters.get("lumen_unit"),
        filters.get("lumen_min"),
        filters.get("lumen_max"),
    )
    if explicit_clause:
        clauses.append(explicit_clause)

    lumen_ranges = filters.get("lumen_ranges")
    if isinstance(lumen_ranges, dict):
        for unit_key, range_data in lumen_ranges.items():
            if not isinstance(range_data, dict):
                continue
            unit_clause = build_lumen_overlap_filter(
                unit_key, range_data.get("min"), range_data.get("max")
            )
            if unit_clause:
                clauses.append(unit_clause)

    if clauses:
        return [f"({' || '.join(clauses)})"]
    return []


def _within_band(source_value, candidate_value, tolerance_fraction):
    source_value = flt(source_value)
    candidate_value = flt(candidate_value)
    if not source_value or not candidate_value:
        return False
    tolerance = source_value * tolerance_fraction
    return source_value - tolerance <= candidate_value <= source_value + tolerance


def _within_delta(source_value, candidate_value, delta):
    source_value = flt(source_value)
    candidate_value = flt(candidate_value)
    if not source_value or not candidate_value:
        return False
    return abs(source_value - candidate_value) <= delta


def _escape_filter_value(value):
    return cstr(value).replace('"', '\\"')


def _backtick_quote(value):
    """Quote a filter literal with backticks so punctuation is treated as data.

    Typesense's filter grammar has no escape sequence inside a backtick-quoted
    literal, so any embedded backtick is dropped rather than escaped (same
    approach as _eval_quote).
    """
    return "`" + cstr(value).replace("`", "") + "`"


def _unique_strings(values):
    cleaned_values = []
    seen = set()
    for value in values or []:
        cleaned_value = cstr(value).strip()
        if not cleaned_value or cleaned_value in seen:
            continue
        seen.add(cleaned_value)
        cleaned_values.append(cleaned_value)
    return cleaned_values


def log_search_request(event, payload):
    try:
        frappe.logger().info(
            "V2 Product Search %s: %s",
            event,
            json.dumps(payload, ensure_ascii=True, default=str),
        )
    except Exception:
        pass
