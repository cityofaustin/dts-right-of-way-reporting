from arcgis.gis import GIS
from arcgis.features import FeatureLayer
from arcgis.geometry.filters import intersects
from sodapy import Socrata

import argparse
import datetime
import os
import logging

from config import (
    SEGMENTS_FEATURE_SERVICE_URL,
    DAPCZ_FEATURE_SERVICE_URL,
    ROW_INSPECTOR_SERVICE_URL,
    CTN_FEATURE_SERVICE_URL,
    CRITICAL_FACILITY_LAYER_URLS,
)
from utils import get_logger


# AGOL Credentials
AGOL_USERNAME = os.getenv("AGOL_USERNAME")
AGOL_PASSWORD = os.getenv("AGOL_PASSWORD")

# Socrata Credentials
SO_WEB = os.getenv("SO_WEB")
SO_TOKEN = os.getenv("SO_TOKEN")
SO_KEY = os.getenv("SO_KEY")
SO_SECRET = os.getenv("SO_SECRET")
DATASET = os.getenv("SEGMENT_DATASET")

TEXAS_CENTRAL_FT = 2277  # NAD83 / Texas Central (US ft)
FACILITY_DISTANCE_FT = 1500
UPLOAD_BATCH_SIZE = 5000


def batch_list(data, batch_size=UPLOAD_BATCH_SIZE):
    for i in range(0, len(data), batch_size):
        yield data[i : i + batch_size]


def segment_key(segment_id):
    """
    Normalize SEGMENT_ID (int, float or str) to a plain string like '3312345'.
    Returns None for IDs that aren't numeric (e.g. 'v8105132'), so callers skip them.
    """
    try:
        return str(int(float(segment_id)))
    except (TypeError, ValueError):
        return None


def build_zone_lookup(segments_layer, zone_layer, zone_field, where):
    """
    Returns {SEGMENT_ID: zone value}.

    Loops over the zone polygons (a handful) instead of the segments (thousands):
    for each zone, ask the segments layer which segments intersect it.
    If a segment touches more than one zone, the first zone wins.
    """
    zones = zone_layer.query(out_fields=zone_field, return_geometry=True)
    lookup = {}
    for zone in zones.features:
        hits = segments_layer.query(
            where=where,
            geometry_filter=intersects(zone.geometry, sr=zones.spatial_reference),
            out_fields="SEGMENT_ID",
            return_geometry=False,
        )
        for f in hits.features:
            lookup.setdefault(
                segment_key(f.attributes["SEGMENT_ID"]), zone.attributes[zone_field]
            )
    return lookup


def build_street_level_lookup(asmp_layer):
    """
    Returns {SEGMENT_ID: ASMP STREET_LEVEL}.

    CTM_CORRESPONDING_ID can hold several semicolon-separated CTM segment IDs,
    so each ASMP feature can map to many segments. First match wins.
    Levels over 100 have 100 subtracted.
    Proposed changes to street levels are designated by being in the 101-105 range
    and have `100` subtracted from them.
    """
    features = asmp_layer.query(
        where="CTM_CORRESPONDING_ID IS NOT NULL",
        out_fields="CTM_CORRESPONDING_ID, STREET_LEVEL",
        return_geometry=False,
    ).features

    lookup = {}
    for f in features:
        level = f.attributes["STREET_LEVEL"]
        if level is not None:
            level = int(level)
            if level > 100:
                level -= 100
        for seg_id in str(f.attributes["CTM_CORRESPONDING_ID"]).split(";"):
            key = segment_key(seg_id.strip())
            if key:  # skips blanks and non-numeric IDs like 'v8105132'
                lookup.setdefault(key, level)
    return lookup


def build_facility_multipoint(gis, segments_layer):
    """
    Combines every facility (schools, hospitals, fire, police, EMS) into one
    multipoint geometry. We don't care which type a segment is near, so one
    geometry is all we need. Limited to the segment layer's extent so the
    statewide schools layer doesn't pull all of Texas.
    """
    city_extent = intersects(dict(segments_layer.properties.extent))
    points = []
    skipped = 0
    for url in CRITICAL_FACILITY_LAYER_URLS:
        fs = FeatureLayer(url, gis).query(
            geometry_filter=city_extent,
            return_geometry=True,
            out_sr=TEXAS_CENTRAL_FT,
        )
        for f in fs.features:
            if f.geometry and "x" in f.geometry:
                points.append([f.geometry["x"], f.geometry["y"]])
            else:
                skipped += 1
    if skipped:
        logger.warning(f"Skipped {skipped} facility features that were not points.")
    logger.info(f"Loaded {len(points)} facility points.")
    return {"points": points, "spatialReference": {"wkid": TEXAS_CENTRAL_FT}}


def build_near_facility_set(segments_layer, multipoint, where):
    """
    Returns the set of segment OBJECTIDs within FACILITY_DISTANCE_FT of any facility.
    The server buffers the multipoint by `distance` and does the intersect.

    Uses return_ids_only because IDs come back in a single response with no
    paging; the paged follow-up requests are rejected (400) when `distance` is set.
    """
    result = segments_layer.query(
        where=where,
        geometry_filter=intersects(multipoint),
        distance=FACILITY_DISTANCE_FT,
        units="esriSRUnit_Foot",
        return_ids_only=True,
    )
    return set(result.get("objectIds") or [])


def main(args):
    gis = GIS(
        "https://austin.maps.arcgis.com", username=AGOL_USERNAME, password=AGOL_PASSWORD
    )
    segments_layer = FeatureLayer(SEGMENTS_FEATURE_SERVICE_URL, gis)
    inspector_zones = FeatureLayer(ROW_INSPECTOR_SERVICE_URL, gis)
    dapcz_zones = FeatureLayer(DAPCZ_FEATURE_SERVICE_URL, gis)
    asmp_layer = FeatureLayer(CTN_FEATURE_SERVICE_URL, gis)

    soda = Socrata(
        SO_WEB,
        SO_TOKEN,
        username=SO_KEY,
        password=SO_SECRET,
        timeout=500,
    )

    if args.replace:
        # Truncate and reload everything
        formatted_time = "1970-01-01 00:00:00"
        soda.replace(DATASET, [])
    else:
        # Only segments updated in the last 30 days
        search_date = datetime.datetime.now() - datetime.timedelta(days=30)
        formatted_time = search_date.strftime("%Y-%m-%d %H:%M:%S")

    # One filter, reused by every segments query below
    where = f"MODIFIED_DATE >= TIMESTAMP '{formatted_time}'"

    # 1. Get the segments to update. No geometry needed: all spatial work
    #    happens on the AGOL server in the lookups below.
    oid_field = segments_layer.properties.objectIdField
    segments = [
        f.attributes
        for f in segments_layer.query(
            where=where,
            out_fields=f"{oid_field}, SEGMENT_ID, FULL_STREET_NAME",
            return_geometry=False,
        ).features
    ]
    if not segments:
        logger.info("No recently updated segments, did nothing.")
        return 0
    logger.info(f"Tagging {len(segments)} recently updated segments.")

    # 2. Build every lookup once, up front.
    inspector_lookup = build_zone_lookup(
        segments_layer, inspector_zones, "ROW_INSPECTOR_ZONE_ID", where
    )
    dapcz_lookup = build_zone_lookup(segments_layer, dapcz_zones, "DAPCZ_ZONES_ID", where)
    street_levels = build_street_level_lookup(asmp_layer)
    near_facility = build_near_facility_set(
        segments_layer, build_facility_multipoint(gis, segments_layer), where
    )

    # 3. Tag each segment with plain dict/set lookups (no network calls here).
    for segment in segments:
        key = segment_key(segment["SEGMENT_ID"])
        segment["INSPECTOR_ZONE"] = inspector_lookup.get(key)
        segment["DAPCZ_ZONE"] = dapcz_lookup.get(key)
        segment["ASMP_STREET_LEVEL"] = street_levels.get(key)
        segment["NEAR_CRITICAL_FACILITY"] = segment.pop(oid_field, None) in near_facility

    # 4. Upload in large batches.
    for batch in batch_list(segments):
        res = soda.upsert(DATASET, batch)
        logger.info(f"Batch uploaded to Socrata with result: {res}")


# CLI argument definition
parser = argparse.ArgumentParser()

parser.add_argument(
    "-r",
    "--replace",
    action="store_true",
    required=False,
    help="Provide --replace to truncate and replace existing segment data stored in socrata",
)

args = parser.parse_args()

logger = get_logger(
    __name__,
    level=logging.INFO,
)

if __name__ == "__main__":
    main(args)
