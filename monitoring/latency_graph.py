import matplotlib.pyplot as plt
import datetime
from datetime import timedelta
import logging.handlers
import os
from cmr import GranuleQuery, CMR_UAT
import json
import statistics
import re
import math
from concurrent.futures import ThreadPoolExecutor, as_completed

import time
START_TIME = time.time()
# time range to be for now past month or maybe week
today = datetime.date.today()
TODAY = datetime.date.today()

# print(today)

logging.basicConfig(level=logging.DEBUG)
logging.getLogger('matplotlib').setLevel(logging.ERROR)


COLLECTIONS = ["HLSL30", "HLSS30", "OPERA_L3_DSWX-HLS_V1", "empty", "SENTINEL-1A_SLC", "OPERA_L2_RTC-S1_V1", "OPERA_L2_CSLC-S1_V1", "OPERA_L3_DSWX-S1_V1"]
# override to just do one for now
COLLECTIONS =  ["OPERA_L3_DSWX-S1_V1", "OPERA_L3_DSWX-HLS_V1", "OPERA_L2_RTC-S1_V1", "OPERA_L2_CSLC-S1_V1", "OPERA_L3_DIST-ALERT-S1_V1"]
# COLLECTIONS = ["OPERA_L2_RTC-S1_V1", "OPERA_L2_CSLC-S1_V1"]

OUT_TO_INP_DICT = {
    "DSWx-HLS": ["HLSL30", "HLSS30"],  # DSWx-HLS uses both Landsat and Sentinel-2 inputs
    "DSWx-S1": ["OPERA_L2_RTC-S1_V1"],
    "RTC-S1": ["SENTINEL-1A_SLC", "SENTINEL-1C_SLC", "SENTINEL-1D_SLC", ],
    "CSLC-S1": ["SENTINEL-1A_SLC", "SENTINEL-1C_SLC", "SENTINEL-1D_SLC", ],
    "DIST-ALERT-S1": ["OPERA_L2_RTC-S1_V1"]
}


def get_query_api(**kwargs) -> GranuleQuery:
    api = GranuleQuery(**kwargs)

    if os.getenv('EDL_TOKEN', ''):
        api.token(os.getenv('EDL_TOKEN'))
    elif os.getenv('EDL_BEARER_TOKEN', ''):
        api.bearer_token(os.getenv('EDL_BEARER_TOKEN'))

    return api

def roundup(x):
    return int(math.ceil(x / 10.0) * 10)

def get_output_products(collection, temporal_begin, updated_since, north_america_flag=False, central_america_flag=False, return_amounts=False):
    '''
    Granule query api call
    '''
    # today = string_to_datetime("2025-05-09T23:59:59Z")

    NORTH_AMERICA_POLYGON = [[-81.84375, 5.01167], [-76.5, 12.32118], [-63.84375, 19.63068],
                            [-72.84375, 28.90813], [-67.78125, 37.6233], [-48.09375, 47.74415],
                            [-52.875, 57.58387], [-34.3125, 60.39521], [-25.59375, 67.42358],
                            [-13.5, 71.35947], [-8.4375, 82.60486], [-36.84375, 87.10301],
                            [-119.25, 82.60486], [-130.21875, 74.45195], [-168.75, 72.20287],
                            [-169.3125, 64.61224], [-167.44922, 61.97351], [-168.50391, 59.47844],
                            [-178.875, 52.85668], [-178.875, 49.90476], [-144.98438, 57.35483],
                            [-128.39063, 44.70377], [-119.25, 25.58661], [-97.3125, 8.7115],
                            [-81.84375, 5.01167]]

    CENTRAL_AMERICA_POLYGON = [[-114.64453, 32.79634], [-117.35156, 32.62063], [-118.54688, 28.94831],
                              [-110.10938, 21.7965], [-108, 23.69416], [-106.59375, 18.91487],
                              [-87.96094, 11.11338], [-80.50781, 5.91239], [-78.25781, 6.26381],
                              [-76.79883, 8.43563], [-78.43359, 10.45628], [-82.21289, 10.59685],
                              [-82.01953, 14.30153], [-82.47656, 17.63308], [-86.625, 17.35194],
                              [-85.85156, 22.2718], [-95.76563, 25.99684], [-98.89453, 26.81794],
                              [-99.73828, 28.36418], [-101.32031, 30.12127], [-103.07813, 30.19155],
                              [-103.28906, 29.59414], [-104.37891, 29.94556], [-105.22266, 31.63237],
                              [-108.94922, 32.01893], [-110.91797, 31.59868], [-114.64453, 32.79634]]

    api = get_query_api()
    # ummjson format is needed because it includes the input granules
    # it says that granule query doesnt support ummjson but it kinda does but leads to some funkiness later
    api.format("umm_json")
    api.short_name(collection)
    api.revision_date(updated_since, today)
    api.temporal(temporal_begin, today)
    if north_america_flag:
        api.polygon(NORTH_AMERICA_POLYGON)
    elif central_america_flag:
        api.polygon(CENTRAL_AMERICA_POLYGON)
    if return_amounts:
        # only return the amount of products in the result
        return api.hits()
    # returns as json of all results
    return api.get_all()


def get_latest_input_granule(input_gran_list, prod_type):
    '''
    hls inputs:
    "HLS.L30.T41WPU.2025121T071630.v2.0.B02.tif",
    "HLS.L30.T41WPU.2025121T071630.v2.0.B03.tif",
    "HLS.L30.T41WPU.2025121T071630.v2.0.B04.tif",

    cslc inputs:
    S1A_IW_SLC__1SDV_20250408T191358_20250408T191425_058669_0743B7_0ADC

    rtc inputs:
    S1A_IW_SLC__1SDV_20250506T143226_20250506T143253_059075_075429_E267

    dswx-s1 inputs:
    "OPERA_L2_RTC-S1_T018-038556-IW3_20250505T233312Z_20250506T114007Z_S1A_30_v1.0.h5",
    "OPERA_L2_RTC-S1_T018-038556-IW3_20250505T233312Z_20250506T114007Z_S1A_30_v1.0_VH.tif",
    "OPERA_L2_RTC-S1_T018-038556-IW3_20250505T233312Z_20250506T114007Z_S1A_30_v1.0_VV.tif",
    "OPERA_L2_RTC-S1_T018-038556-IW3_20250505T233312Z_20250506T114007Z_S1A_30_v1.0_mask.tif"
    "OPERA_L2_RTC-S1_T018-038572-IW1_20250505T233354Z_20250506T204752Z_S1A_30_v1.0.h5",
    "OPERA_L2_RTC-S1_T018-038572-IW1_20250505T233354Z_20250506T204752Z_S1A_30_v1.0_VH.tif",
    "OPERA_L2_RTC-S1_T018-038572-IW1_20250505T233354Z_20250506T204752Z_S1A_30_v1.0_VV.tif",
    "OPERA_L2_RTC-S1_T018-038572-IW1_20250505T233354Z_20250506T204752Z_S1A_30_v1.0_mask.tif

    '''

    latest_end_time = ""
    latest_gran_id = ""
    latest_begin_time = ""
    slc_add = ""
    for gran in input_gran_list:
        # S1A_IW_SLC__1SDV_20250501T175323_20250501T175344_059004_075162_1906
        if prod_type == "CSLC-S1" or prod_type == "RTC-S1":
            if len(gran.split("_")) < 6:
                continue
            end_time = gran.split("_")[6]
            begin_time = gran.split("_")[5]
            slc_add = "-SLC"
        elif prod_type == "DSWx-HLS":
            # HLS.S30.T55HFC.2025111T001109.v2.0.Fmask.tif
            if len(gran.split(".")) < 6:
                continue
            if "HLS" not in gran:
                continue
            end_time = gran.split(".")[3]
            begin_time = end_time
        elif prod_type == "DSWx-S1":
            if len(gran.split("_")) < 5:
                continue
            end_time = gran.split("_")[5]
            begin_time = gran.split("_")[4]

        if end_time > latest_end_time:
            latest_end_time = end_time
            latest_begin_time = begin_time
            latest_gran_id = gran
    if "." in latest_gran_id:
        latest_gran_id = os.path.splitext(latest_gran_id)[0]
        if "HLS" in latest_gran_id:
            latest_gran_id = os.path.splitext(latest_gran_id)[0]
    if "SLC" in latest_gran_id:
        latest_gran_id += slc_add
    # latest_end_time = string_to_datetime(latest_end_time, gran_input=prod_type)
    # latest_begin_time = string_to_datetime(latest_begin_time, gran_input=prod_type)
    return latest_gran_id, latest_end_time, latest_begin_time


def get_granule_metadata(granule_id, short_name):
    api = get_query_api()
    api.format("umm_json")
    api.short_name(short_name)
    api.granule_ur(granule_id)
    print()
    gran_result = api.get_all()
    umm_json_result = json.loads(gran_result[0])
    #should only be one batcn and one result
    gran_dict = umm_json_result["items"][0]
    return gran_dict


def string_to_datetime(date_str, gran_input=""):
    if "HLS" in gran_input:
        # "HLS.L30.T41WPU.2025121T071630.v2.0.B02.tif"
        date_format = "%Y%jT%H%M%S"
    elif gran_input:
        # 20250408T191358
        if "Z" not in date_str:
            date_str += "Z"
        date_format = "%Y%m%dT%H%M%SZ"
    else:
        date_format = "%Y-%m-%dT%H:%M:%SZ"
        if "." in date_str:
            date_str = date_str.split(".")[0] + "Z"
    date_str = datetime.datetime.strptime(date_str, date_format)
    return date_str


def compute_granule_latency(out_revision, inp_temporal, inp_revision):
    '''
    three computations:
        output reviosion - inp_revision
        output revision - inp_temporal
        inp_revision - inp_temporal
    '''
    date_format = "%Y-%m-%dT%H:%M:%SZ"
    # "2025-05-07T08:46:21.621Z" to string
    # "2025-05-06T14:32:26Z"
    out_revision = string_to_datetime(out_revision)
    inp_temporal = string_to_datetime(inp_temporal)
    inp_revision = string_to_datetime(inp_revision)

    out_inp_rev = float((out_revision - inp_revision).total_seconds())/ (60 * 60 * 24)
    out_inp_temp = float((out_revision - inp_temporal).total_seconds())/ (60 * 60 * 24)
    inp_rev_inp_temp = float((inp_revision - inp_temporal).total_seconds())/ (60 * 60 * 24)

    return out_inp_rev, out_inp_temp, inp_rev_inp_temp



def _input_granule_reference(gran, prod_type):
    """Return (native ID, sensor begin, sensor end), or None for ancillaries."""
    if not isinstance(gran, str):
        return None
    name = os.path.basename(gran)
    if prod_type in ("CSLC-S1", "RTC-S1"):
        m = re.fullmatch(r"(S1[A-Z]_[A-Z0-9]+_SLC__[A-Z0-9]+_(\d{8}T\d{6})_(\d{8}T\d{6})_[A-Z0-9]+_[A-Z0-9]+_[A-Z0-9]+)(?:-SLC|\.SAFE|\.zip)?", name)
        if m:
            return m.group(1) + "-SLC", m.group(2), m.group(3)
    elif prod_type == "DSWx-HLS":
        m = re.fullmatch(r"(HLS\.[LS]30\.[A-Z0-9]+\.(\d{7}T\d{6})\.v\d+\.\d+)(?:\.[A-Za-z0-9_-]+\.tif|\.tif)?", name)
        if m:
            return m.group(1), m.group(2), m.group(2)
    elif prod_type == "DSWx-S1":
        m = re.fullmatch(r"(OPERA_L2_RTC-S1_[^_]+_(\d{8}T\d{6}Z)_\d{8}T\d{6}Z_[^_]+_[^_]+_v\d+\.\d+)(?:_[^.]+)?(?:\.h5|\.tif|\.tiff)?", name)
        if m:
            # Search CMR within the sensing-time window, not creation time.
            return m.group(1), m.group(2), m.group(2)
    return None



def _cmr_timestamp(value):
    """Parse timezone-qualified CMR timestamps, preserving fractional seconds."""
    if not isinstance(value, str) or not re.fullmatch(
        r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:\d{2})", value
    ):
        raise ValueError("expected timezone-qualified ISO-8601 timestamp")
    parsed = datetime.datetime.fromisoformat(value.replace("Z", "+00:00"))
    return parsed.astimezone(datetime.timezone.utc)


def _cmr_items(batch):
    """Reject malformed response envelopes rather than misreporting empty data."""
    payload = json.loads(batch)
    if not isinstance(payload, dict) or not isinstance(payload.get("items"), list):
        raise ValueError("malformed CMR response: expected items list")
    return payload["items"]


def parse_output_granules(output_results):
    """Keep every output's distinct science inputs until CMR revisions are known."""
    output_inputs = []
    prod_type = None
    cmr_output_end_time = ""
    cmr_input_begin_time = "9999999999999"
    prefixes = {"CSLC-S1": "S1", "RTC-S1": "S1",
                "DSWx-HLS": "HLS.", "DSWx-S1": "OPERA_L2_RTC-S1_"}
    for batch in output_results:
        for granule in _cmr_items(batch):
            gran_id = "<unknown>"
            try:
                gran_id = granule["meta"]["native-id"]
                current_type = gran_id.split("_")[2]
                if current_type not in prefixes:
                    raise ValueError("unsupported product type")
                revision = _cmr_timestamp(granule["meta"]["revision-date"])
                inputs = granule["umm"]["InputGranules"]
                if not isinstance(inputs, list) or not inputs:
                    raise ValueError("expected nonempty InputGranules list")
                if prod_type is not None and current_type != prod_type:
                    raise ValueError("mixed product types in collection")
            except (KeyError, TypeError, ValueError, AttributeError, IndexError) as exc:
                logging.warning("Malformed output metadata for %s: %s; skipping latency", gran_id, exc)
                continue
            references = {}
            for gran in inputs:
                if not isinstance(gran, str) or not gran.strip():
                    logging.warning("Malformed input reference %r for %s", gran, gran_id)
                    references = {}
                    break
                ref = _input_granule_reference(gran, current_type)
                if ref is None:
                    if os.path.basename(gran).startswith(prefixes[current_type]):
                        logging.warning("Cannot identify science input %r for %s", gran, gran_id)
                        references = {}
                        break
                    continue
                native, begin, end = ref
                try:
                    begin_dt = string_to_datetime(begin, gran_input=current_type)
                    end_dt = string_to_datetime(end, gran_input=current_type)
                    if begin_dt > end_dt:
                        raise ValueError("begin after end")
                except (ValueError, TypeError) as exc:
                    logging.warning("Invalid science input time for %s: %s; %s", gran_id, gran, exc)
                    references = {}
                    break
                references[native] = (begin, end)
            if not references:
                logging.warning("No complete identifiable science input set for %s; skipping latency", gran_id)
                continue
            prod_type = current_type
            for begin, end in references.values():
                cmr_input_begin_time = min(cmr_input_begin_time, begin)
                cmr_output_end_time = max(cmr_output_end_time, end)
            output_inputs.append((gran_id, revision, tuple(references)))
    return prod_type, cmr_input_begin_time, cmr_output_end_time, output_inputs


def cmr_input_search(cmr_input_begin_time, cmr_input_end_time, output_prod_type):
    '''
    search the input granules and from that parse and match the inputs.
    Supports querying multiple input collections (e.g., HLSL30 and HLSS30 for DSWx-HLS).
    '''
    collections_to_query = OUT_TO_INP_DICT[output_prod_type]

    print("input_search begin time: ", cmr_input_begin_time)
    print("input_search end time: ", cmr_input_end_time)
    cmr_input_begin_time = string_to_datetime(cmr_input_begin_time, gran_input=output_prod_type)
    cmr_input_end_time = string_to_datetime(cmr_input_end_time, gran_input=output_prod_type)

    cmr_input_begin_time = cmr_input_begin_time - timedelta(days=1)
    cmr_input_end_time = cmr_input_end_time + timedelta(days=1)

    # Query each collection and combine results
    combined_results = []
    for short_name in collections_to_query:
        print(f"Querying input collection: {short_name}")
        api = get_query_api()
        api.format("umm_json")
        api.short_name(short_name)
        api.temporal(cmr_input_begin_time, cmr_input_end_time)
        gran_batch_result = api.get_all()
        combined_results.extend(gran_batch_result)
        print(f"  Found {len(gran_batch_result)} batches from {short_name}")

    print()
    return combined_results



def parse_input_granules(gran_batch_result, inputgran_output_revision_dict, limit=None):
    """Compute one latency tuple per output using its latest input revision."""
    time_taken_dict = {
        "output_inp_revision_diff": [],
        "output_inp_temporal_diff": [],
        "inp_revision_inp_temporal_diff": []
    }
    tracking_dict = {key: {"mode": None} for key in time_taken_dict}
    needed = {granule_id for _, _, input_ids in inputgran_output_revision_dict for granule_id in input_ids}
    metadata = {}
    malformed_ids = set()
    conflicting_latest_ids = set()
    for batch in gran_batch_result:
        for granule in _cmr_items(batch):
            try:
                gran_id = granule["meta"]["native-id"]
                if not isinstance(gran_id, str) or not gran_id:
                    raise ValueError("expected nonempty native-id")
            except (KeyError, TypeError, ValueError) as exc:
                # Cannot prove whether this unidentified row is one of the needed inputs.
                logging.warning("Malformed unidentified input metadata: %s; skipping all affected latency", exc)
                return time_taken_dict
            if gran_id not in needed:
                continue
            try:
                revision_dt = _cmr_timestamp(granule["meta"]["revision-date"])
                temporal_dt = _cmr_timestamp(granule["umm"]["TemporalExtent"]["RangeDateTime"]["EndingDateTime"])
            except (KeyError, TypeError, ValueError) as exc:
                logging.warning("Malformed metadata for input %s: %s", gran_id, exc)
                # A corrupt duplicate could be the latest revision.
                malformed_ids.add(gran_id)
                continue
            previous = metadata.get(gran_id)
            if previous is None or revision_dt > previous[0]:
                metadata[gran_id] = (revision_dt, temporal_dt)
                # The newer, valid revision supersedes conflicts at older revisions.
                # Malformed records stay quarantined separately: their order may be unknown.
                conflicting_latest_ids.discard(gran_id)
            elif revision_dt == previous[0] and temporal_dt != previous[1]:
                conflicting_latest_ids.add(gran_id)
    for gran_id in sorted(conflicting_latest_ids):
        logging.warning("Conflicting latest-revision temporal metadata for input %s", gran_id)
    uncertain_ids = malformed_ids | conflicting_latest_ids
    for output_id, output_revision, input_ids in inputgran_output_revision_dict:
        missing = [gran for gran in input_ids if gran not in metadata or gran in uncertain_ids]
        if missing:
            logging.warning("Missing or ambiguous CMR metadata for %s inputs %s; skipping latency", output_id, missing)
            continue
        gran_id = max(input_ids, key=lambda gran: (metadata[gran][0], gran))
        revision, temporal = metadata[gran_id]
        latencies = (
            (output_revision - revision).total_seconds() / 86400,
            (output_revision - temporal).total_seconds() / 86400,
            (revision - temporal).total_seconds() / 86400,
        )
        if any(value < 0 for value in latencies):
            logging.warning("Negative latency for %s using latest available CMR revision of %s: %s; later revisions may postdate output", output_id, gran_id, latencies)
        if limit and any(value > limit for value in latencies):
            logging.warning("Excluding latency for %s under existing %s-day limit: %s", output_id, limit, latencies)
            continue
        for key, value in zip(time_taken_dict, latencies):
            time_taken_dict[key].append(value)
            if tracking_dict[key]["mode"] is None or value > tracking_dict[key]["mode"]:
                tracking_dict[key].update(mode=value, input_granule=gran_id, output_revision_date=output_revision)
    for key, tracker in tracking_dict.items():
        if tracker["mode"] is not None:
            print("largest " + key + " found:", tracker["mode"])
            print("designated output revision date: ", tracker["output_revision_date"])
            print("input granule " + key + ": " + tracker["input_granule"])
    return time_taken_dict


def compute_dist_s1_latency(collection, temporal_begin, updated_since, limit=None, uat=False):
    """
    Compute latency for DIST-ALERT-S1 from CMR UAT.
    InputGranules is not populated for this product in CMR UAT,
    so latency is derived from the product creation timestamp
    (embedded in the product ID) and the sensing time.

    Only revision_date is used for filtering because DIST-S1
    reprocesses historical time-series data where sensing dates
    can be years before the product creation date.

    Metrics mapped to existing framework:
      output_inp_revision_diff  -> CMR revision - product creation (DAAC delivery)
      output_inp_temporal_diff  -> CMR revision - sensing time (total latency)
      inp_revision_inp_temporal_diff -> product creation - sensing time (processing latency)
    """
    if uat:
        api = get_query_api(mode=CMR_UAT)
    else:
        api = get_query_api()
    api.format("umm_json")
    api.short_name(collection)
    api.revision_date(updated_since, today)
    output_results = api.get_all()

    time_taken_dict = {
        "output_inp_revision_diff": [],
        "output_inp_temporal_diff": [],
        "inp_revision_inp_temporal_diff": []
    }

    for batch in output_results:
        umm_json_result = json.loads(batch)
        if umm_json_result.get("hits", 0) == 0:
            continue
        for granule in umm_json_result["items"]:
            native_id = granule["meta"]["native-id"]
            revision_date = granule["meta"]["revision-date"]
            umm = granule.get("umm", {})
            temporal = umm.get("TemporalExtent", {}).get("RangeDateTime", {})
            sensing_begin = temporal.get("BeginningDateTime", "")
            if not sensing_begin:
                continue

            parts = native_id.split("_")
            if len(parts) < 6:
                continue
            creation_ts_str = parts[5]

            try:
                revision_dt = string_to_datetime(revision_date)
                sensing_dt = string_to_datetime(sensing_begin)
                creation_dt = string_to_datetime(creation_ts_str, gran_input="DIST-ALERT-S1")
            except (ValueError, TypeError) as e:
                print(e)
                continue

            out_inp_rev = (revision_dt - creation_dt).total_seconds() / (60 * 60 * 24)
            out_inp_temp = (revision_dt - sensing_dt).total_seconds() / (60 * 60 * 24)
            inp_rev_inp_temp = (creation_dt - sensing_dt).total_seconds() / (60 * 60 * 24)

            if limit:
                if out_inp_rev > limit or out_inp_temp > limit or inp_rev_inp_temp > limit:
                    print(f'Skipping product {native_id} as it exceeds limits - limit: {limit=} {out_inp_rev=} {out_inp_temp=} {inp_rev_inp_temp=}')
                    continue

            time_taken_dict["output_inp_revision_diff"].append(out_inp_rev)
            time_taken_dict["output_inp_temporal_diff"].append(out_inp_temp)
            time_taken_dict["inp_revision_inp_temporal_diff"].append(inp_rev_inp_temp)

    return "DIST-ALERT-S1", time_taken_dict


'''
def parse_input_granules(output_to_inp_dict, time_taken_dict={})
    # cmr search for all input granules. and then get metadata

    if input_granule in shared_latest_input_dict:
        input_metadata = shared_latest_input_dict[input_granule]
    else:

        # we then need to cmr search the granule and get its metadata.
        input_metadata = get_granule_metadata(input_granule, input_short_name)
        shared_latest_input_dict[input_granule] = input_metadata

    inp_revision_date = input_metadata["meta"]["revision-date"]
    inp_temporal_end = input_metadata["umm"]["TemporalExtent"]["RangeDateTime"]["EndingDateTime"]

    # compute latency
    out_inp_rev, out_inp_temp, inp_rev_inp_temp = compute_granule_latency(revision_date, inp_temporal_end, inp_revision_date)

    if not time_taken_dict:
        time_taken_dict = {
            "output_inp_revision_diff": [],
            "output_inp_temporal_diff": [],
            "inp_revision_inp_temporal_diff": []
        }

    time_taken_dict["output_inp_revision_diff"].append(out_inp_rev)
    time_taken_dict["output_inp_temporal_diff"].append(out_inp_temp)
    time_taken_dict["inp_revision_inp_temporal_diff"].append(inp_rev_inp_temp)
return time_taken_dict
'''


def histogram_plot_latency(time_taken_dict, temp_time, rev_time, fake_today=None, stacked=True, ignore_outliers=True):
    '''
    histogram seems like best way to represent the data
    rev_time = revision begin time
    temp_time = temporal begin time

    ignore outliers to get rid of max. stats
    '''
    # today = string_to_datetime("2025-05-09T23:59:59Z")
    print("temp_time", temp_time)
    print("rev_time", rev_time)

    today = TODAY
    if fake_today:
        today=fake_today
    # Use complementary colors to differential input and output
    COLORS = [
        (0.0, 0.78, 0.55),   # Light Green
        (0.0, 0.78, 0.55),
        (1.0, 0.22, 0.45),   # Compliment
        (1.0, 0.22, 0.45),
        (1.0, 0.22, 0.45),
        (0.0, 0.62, 0.95),   # Light Blue
        (1.0, 0.38, 0.05),   # ComplimentI
        (1.0, 0.38, 0.05),
        (1.0, 0.33, 0.05),
        (1.0, 0.42, 0.15)
    ]

    '''
    comp_title_to_legend_title = {
        "output_inp_revision_diff": "Output Revision Time - Input Revision Time",
        "output_inp_temporal_diff": "Output Revision Time - Input Sensing Time",
        "inp_revision_inp_temporal_diff": "Input Revision Time - Input Sensing Time"
    }
    '''

    comp_title_order = ["output_inp_revision_diff", "output_inp_temporal_diff", "inp_revision_inp_temporal_diff"]
    color_order = ["r", "g", "b"]
    num_products = len(time_taken_dict)
    c_ind = 2
    p_ind = (num_products + c_ind - 1) // c_ind
    x_scale = 1.0
    y_scale = 0.45 * p_ind
    bar_width = 0.5
    plot_size = (16 * x_scale, 9 * y_scale)
    fig = plt.figure(figsize=plot_size, dpi=100)
    fig.suptitle(f'OPERA Product Latency\n Sensing time frame: {temp_time} to: {today} Revision time frame : {rev_time} to {today}')
    plot_count = 0
    for prod_type, prod_dict in time_taken_dict.items():
        # comparison type index which will be column
        # prod_time_list = []
        max_time_list = 0
        # mean_list = []
        # max_list = []
        # title_list = []
        # c_ind = 1
        plot_count += 1
        figure_dict = {
            "output_inp_revision_diff": {
                "legend_title": "Output Revision Time - Input Revision Time",
                "color": "r"
            },
            "output_inp_temporal_diff": {
                "legend_title": "Output Revision Time - Input Sensing Time",
                "color": "g"
            },
            "inp_revision_inp_temporal_diff": {
                "legend_title": "Input Revision Time - Input Sensing Time",
                "color": "b"
            }
        }
        time_set = []
        mean_set = []
        max_set = []
        title_set = []
        color_set = []
        max_title_set = []
        mean_title_set = []
        if not prod_dict:
            ax = fig.add_subplot(p_ind, c_ind, plot_count)
            ax.set_title(prod_type + " No products found within time period")
            continue
        # for comparison_title, times_list in prod_dict.items():
        for comparison_title in comp_title_order:
            times_list = prod_dict[comparison_title]

            if len(times_list) == 0:
                print(f'No data for {prod_type} {comparison_title}, skipping')
                continue
            # plot_count += 1
            mean = statistics.fmean(times_list)
            print("comparison_title", comparison_title)
            # prod_time_dict[comparison_title]["mean"] = mean
            mean_set.append(mean)
            # mean_list.append(mean)
            print(comparison_title, prod_type)
            print(max(times_list))
            # max_list.append(max(times_list))
            # prod_time_dict[comparison_title]["max"] = max(times_list)
            max_set.append(max(times_list))
            if max(times_list) > max_time_list:
                max_time_list = max(times_list)
            # prod_time_list.append(times_list)
            # prod_time_dict[comparison_title]["times_list"] = times_list
            time_set.append(times_list)
            color_set.append(figure_dict[comparison_title]["color"])
            title_set.append(figure_dict[comparison_title]["legend_title"])

            comp_title_spaces = comparison_title.replace("_", " ").replace("temporal", "sensing")
            comp_title_spaces = ""
            mean_title = "Mean =" + comp_title_spaces + " " + str(round(mean, 3))
            mean_title_set.append(mean_title)
            if not ignore_outliers:
                max_title = "Max =" + comp_title_spaces + " " + str(round(max(times_list), 3))
                max_title_set.append(max_title)


        # max_time_list = roundup(max_time_list)
        max_time_list = int(max_time_list)
        # colors = ['r', 'b', 'g']
        ax = fig.add_subplot(p_ind, c_ind, plot_count)
        ax.set_title(prod_type + " Latency")
        print("prod_type", prod_type)
        print("mean_set", mean_set)

        if len(time_set) == 0:
            print(f'No data for {prod_type}, skipping')
            continue

        # stacked = True
        if stacked:
            ax.hist(time_set, bins=range(max_time_list + 2), alpha=0.5, edgecolor='black', color=color_set, label=title_set, histtype="barstacked")
        else:
            for ind in range(len(time_set)):
                ax.hist(time_set[ind], bins=range(max_time_list + 2), alpha=0.25, linewidth=2, edgecolor=color_set[ind], color=color_set[ind], label=title_set[ind])
        for ind in range(len(mean_set)):
            ax.axvline(mean_set[ind], color=color_set[ind], linestyle=':', linewidth=1.75, label=mean_title_set[ind])
        if not ignore_outliers:
            for ind in range(len(max_set)):
                ax.axvline(max_set[ind], color=color_set[ind], linestyle='--', linewidth=1.75, label=max_title_set[ind])


        # ax.axvline(mean_set, color=color_set, linestyle='--', linewidth=1.75, label=mean_title_set)
        # ax.axvline(max_set, color=color_set, linestyle='-.', linewidth=1.75, label=max_title_set)

        '''
        for comp_title in comp_title_order:
            print("comp_title", comp_title)

            mean = prod_time_dict[comparison_title]["mean"]
            print("mean", mean)
            max_time = prod_time_dict[comparison_title]["max"]
            times_list = prod_time_dict[comparison_title]["times_list"]
            color = prod_time_dict[comp_title]["color"]
            times_title = prod_time_dict[comp_title]["legend_title"]
            comp_title_spaces = comp_title.replace("_", " ").replace("temporal", "sensing")
            mean_title = "mean " + comp_title_spaces + " " + str(prod_time_dict[comp_title]["mean"])
            max_title = "max " + comp_title_spaces + " " + str(prod_time_dict[comp_title]["max"])
            ax.hist(times_list, bins=range(max_time_list + 2), alpha=0.5, edgecolor='black', color=color, label=times_title)
            ax.axvline(mean, color=color, linestyle='--', linewidth=1.75, label=mean_title)
            ax.axvline(max_time, color=color, linestyle='-.', linewidth=1.75, label=max_title)
        '''
        xtick_list = range(0, max_time_list + 1, 1)
        ax.set_xticks(xtick_list)
        ax.set_xlabel(f"Time taken in days")
        ax.set_ylabel("Number of Products")
        ax.set_ylim(0)
        # label_list = []
        '''
        for title in title_list:
            label_list.append(title)
        label_list.append('mean output inp revision ' + str(mean_list[0]))
        label_list.append('mean output inp temporal ' + str(mean_list[1]))
        label_list.append('mean inp revision inp temporal ' + str(mean_list[2]))
        label_list.append('max output inp revision ' + str(max_list[0]))
        label_list.append('max output inp temporal ' + str(max_list[1]))
        label_list.append('max inp revision inp temporal ' + str(max_list[2]))
        ax.legend(label_list, loc="upper right", framealpha=0.2)
        '''
        ax.legend(loc="upper right")
        fig.tight_layout(pad=1.0)
        '''
        if c_ind == 2:
            c_ind = 0
        c_ind += 1
        if p_ind == 2:
            p_ind += 1
        '''

    png_basename = 'opera_latency_query'
    png_filename = png_basename + ".png"
    plt.savefig(png_filename, bbox_inches='tight', dpi=400)
    return png_filename


def get_prod_time_taken(collection, temporal_begin, updated_since, revision_delta, limit_outliers=True):
    if 'DIST-ALERT-S1' in collection:
        limit = 5 if limit_outliers else None
        dist_updated_since = today - timedelta(days=max(revision_delta, 30))
        output_prod_type, prod_time_taken_dict = compute_dist_s1_latency(
            collection, temporal_begin, dist_updated_since, limit=limit
        )
        return prod_time_taken_dict, output_prod_type

    print(f'Get products for {collection}')
    output_results = get_output_products(collection, temporal_begin, updated_since)
    # print("output_results", output_results)
    if not output_results:
        print("hits 0")
        output_prod_type = collection
        return {}, output_prod_type
    output_prod_type, cmr_input_begin_time, cmr_input_end_time, inputgran_output_revision_dict = parse_output_granules(
        output_results)
    if not inputgran_output_revision_dict:
        return {}, output_prod_type or collection
    # prod_type, prod_time_taken_dict = parse_output_granules(output_results)
    #
    print(f'Get inputs for {output_prod_type}')
    input_batch_result_dict = cmr_input_search(cmr_input_begin_time, cmr_input_end_time, output_prod_type)
    # limit outliers
    limit = None
    if limit_outliers:
        if "OPERA_L3_DSWX-HLS" in collection:
            limit = 10
        else:
            limit = 5

    prod_time_taken_dict = parse_input_granules(input_batch_result_dict, inputgran_output_revision_dict, limit=limit)
    return prod_time_taken_dict, output_prod_type


def trigger_latency_graphs(temporal_delta=90, revision_delta=14, limit_outliers=True):
    '''
    create latency graphs
    TEMPORARILY TESTING 3 DAYS TEMPORAL CHILL
    '''

    updated_since = today - timedelta(days=revision_delta)
    temporal_begin = today - timedelta(days=temporal_delta)

    time_taken_dict = {}

    futures = []

    with ThreadPoolExecutor() as pool:
        for collection in COLLECTIONS:
            futures.append(pool.submit(get_prod_time_taken, collection, temporal_begin,
                                       updated_since, revision_delta, limit_outliers=limit_outliers))

        for future in as_completed(futures):
            prod_time_taken_dict, output_prod_type = future.result()
            time_taken_dict[output_prod_type] = prod_time_taken_dict

    with open('time_taken_dict.json', 'w') as fp:
        json.dump(time_taken_dict, fp, indent=2)

    print("temporal_begin:", temporal_begin)
    print("updated_since:", updated_since)
    png_filename = histogram_plot_latency(time_taken_dict, temporal_begin, updated_since, ignore_outliers=True)
    print("My program took", time.time() - START_TIME, "to run")

def main():
    """Produce OPERA daily products plots"""
    trigger_latency_graphs(temporal_delta=7, revision_delta=7)
    '''
    output_results = get_output_products("OPERA_L2_RTC-S1_V1", temporal_begin, updated_since)
    umm_json_result = json.loads(output_results[0])
    print(len(output_results))
    print(len(umm_json_result["items"]))
    print()
    # print(umm_json_result["items"][0]["meta"]["native-id"])
    # print(umm_json_result["items"][0]["umm"]["InputGranules"])

    print(json.dumps(umm_json_result["items"][0], indent=2))
    '''

if __name__ == '__main__':
    main()
