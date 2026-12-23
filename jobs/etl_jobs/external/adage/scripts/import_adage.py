import os
from datetime import datetime

import pandas as pd
import pandas_gbq
import requests
from google.auth.exceptions import DefaultCredentialsError
from google.cloud import secretmanager

from scripts.utils import (
    ADAGE_INVOLVED_STUDENTS_DTYPE,
    ADAGE_INVOLVED_STUDENTS_MINISTRY_DTYPE,
    BIGQUERY_RAW_DATASET,
    BQ_ADAGE_DTYPE,
    GCP_PROJECT,
    RequestReturnedNoneError,
    save_to_raw_bq,
)


def get_endpoint():
    if os.environ["ENV_SHORT_NAME"] in ("prod", "prd"):
        return "https://omogen-api-pr.phm.education.gouv.fr/adage-api/v1"

    elif os.environ["ENV_SHORT_NAME"] == "stg":
        return "https://omogen-api-tst-pr.phm.education.gouv.fr/adage-api-staging/v1"
    else:
        return "https://omogen-api-tst-pr.phm.education.gouv.fr/adage-api-test/v1"


def access_secret(project_id, secret_id, version_id="latest", default=None):
    try:
        client = secretmanager.SecretManagerServiceClient()
        name = f"projects/{project_id}/secrets/{secret_id}/versions/{version_id}"
        response = client.access_secret_version(request={"name": name})
        return response.payload.data.decode("UTF-8")
    except DefaultCredentialsError:
        return default


ENDPOINT = get_endpoint()
project_name = os.environ["GCP_PROJECT_ID"]


if os.environ["ENV_SHORT_NAME"] in ("dev", "tst"):
    API_KEY = access_secret(project_name, "adage_import_api_key")
elif os.environ["ENV_SHORT_NAME"] == "stg":
    API_KEY = access_secret(project_name, "adage_import_api_key_stg")
else:
    API_KEY = access_secret(project_name, "adage_import_api_key_prod")


def get_request(ENDPOINT, API_KEY, route, params={}):
    try:
        headers = {"X-omogen-api-key": API_KEY}
        req = requests.get(
            "{}/{}".format(ENDPOINT, route), headers=headers, params=params
        )
        if req.status_code == 200:
            return req.json()
        print(
            "Adage API {} returned HTTP {}: {}".format(
                route, req.status_code, req.text[:500]
            )
        )

    except Exception as e:
        print("An unexpected error has happened {}".format(e))
    return None


def import_adage(since_date):
    params = {"dateModificationMin": since_date.strftime("%Y-%m-%d %H:%M:%S")}

    data = get_request(ENDPOINT, API_KEY, route="partenaire-culturel", params=params)

    if data is None:
        raise RequestReturnedNoneError(
            "Adage API returned None for endpoint partenaire-culturel"
        )
    else:
        df = pd.DataFrame(data)
        df["update_date"] = datetime.now().strftime("%Y-%m-%d")
        _cols = list(df.columns)
        for k, v in BQ_ADAGE_DTYPE.items():
            if k not in _cols:
                df[k] = None
            df[k] = df[k].astype(str)

        pandas_gbq.to_gbq(
            df,
            f"""{BIGQUERY_RAW_DATASET}.adage""",
            project_id=GCP_PROJECT,
            if_exists="append",
        )


def get_current_adage_ids(now):
    # ADAGE school year ids: 7 = 2021-2022, 8 = 2022-2023, ...
    # Each year runs from 09-01 to 09-10 of the next year (overlap is intended).
    current_year = int(now[:4])
    return [
        start_year - 2014
        for start_year in (current_year - 1, current_year)
        if f"{start_year}-09-01" < now <= f"{start_year + 1}-09-10"
    ]


def get_adage_stats():
    _now = datetime.now().strftime("%Y-%m-%d")
    stats_dict = {
        "departements": "departement",
        "academies": "academie",
        "regions": "region",
    }
    ids = get_current_adage_ids(_now)

    export = []
    for _id in ids:
        results = get_request(ENDPOINT, API_KEY, route=f"stats-pass-culture/{_id}")

        if results is None:
            raise RequestReturnedNoneError(
                f"Adage API returned None for endpoint stats-pass-culture/{_id}"
            )
        else:
            for metric_name, rows in results.items():
                for metric_id, v in rows.items():
                    if v["niveaux"] != []:
                        for level in v["niveaux"].keys():
                            export.append(
                                dict(
                                    {
                                        "metric_name": metric_name,
                                        "metric_id": metric_id,
                                        "educational_year_adage_id": _id,
                                        "metric_key": v[stats_dict[metric_name]],
                                        "level": level,
                                        "involved_students": v["niveaux"][level][
                                            "eleves"
                                        ],
                                        "institutions": v["etabs"],
                                        "total_involved_students": v["niveaux"][level][
                                            "totalEleves"
                                        ],
                                        "total_institutions": v["totalEtabs"],
                                    }
                                )
                            )
                    else:
                        export.append(
                            dict(
                                {
                                    "metric_name": metric_name,
                                    "metric_id": metric_id,
                                    "educational_year_adage_id": _id,
                                    "metric_key": v[stats_dict[metric_name]],
                                    "level": None,
                                    "involved_students": v["eleves"],
                                    "institutions": v["etabs"],
                                    "total_involved_students": v["totalEleves"],
                                    "total_institutions": v["totalEtabs"],
                                }
                            )
                        )

    if not export:
        raise ValueError(f"Adage API returned no stats for school year ids {ids}")

    df = pd.DataFrame(export)
    # force types
    for k, v in ADAGE_INVOLVED_STUDENTS_DTYPE.items():
        df[k] = df[k].astype(v)
    save_to_raw_bq(df, "adage_involved_student")


STATS_MINISTRY_ROUTE = "stats-pass-culture-ministere"
STATS_MINISTRY_KEY_FIELDS = {
    "france": None,
    "departements": "departement",
    "academies": "academie",
    "regions": "region",
}


def _stats_rows(base, block):
    """One row with the block totals, plus one row per school level (students only).

    >>> block = {"eleves": 3, "etabs": 1, "totalEleves": "9", "totalEtabs": 2,
    ...          "niveaux": {"2111": {"eleves": 3, "totalEleves": "9"}}}
    >>> [(r["level"], r["involved_students"], r["institutions"])
    ...  for r in _stats_rows({}, block)]
    [(None, 3, 1), ('2111', 3, None)]
    """
    rows = [
        {
            **base,
            "level": None,
            "involved_students": block.get("eleves"),
            "institutions": block.get("etabs"),
            "total_involved_students": block.get("totalEleves"),
            "total_institutions": block.get("totalEtabs"),
        }
    ]
    # ADAGE sends an empty level detail as [] instead of {}.
    for level, values in (block.get("niveaux") or {}).items():
        rows.append(
            {
                **base,
                "level": level,
                "involved_students": values.get("eleves"),
                "institutions": None,
                "total_involved_students": values.get("totalEleves"),
                "total_institutions": None,
            }
        )
    return rows


def flatten_adage_stats_ministry(results, adage_id):
    """Flatten a stats-pass-culture-ministere response into rows.

    Each territory yields three grains, told apart by null columns:
    ministry_code null = whole territory, sector_code null = whole ministry,
    both set = ministry x sector (PU public, PR private). Student counts are
    distinct counts: they do not add up across grains.

    >>> territory = {"departement": "075", "eleves": 5, "etabs": 2,
    ...     "totalEleves": "20", "totalEtabs": 3, "niveaux": [],
    ...     "ministeres": {"06": {"ministere": "education_nationale",
    ...         "eleves": 5, "etabs": 2, "totalEleves": "20", "totalEtabs": 3,
    ...         "niveaux": [], "secteurs": {"PU": {"eleves": 5, "etabs": 2,
    ...             "totalEleves": "20", "totalEtabs": 3, "niveaux": []}}}}}
    >>> rows = flatten_adage_stats_ministry(
    ...     {"departements": {"075": territory}, "france": territory}, 11)
    >>> [(r["metric_name"], r["metric_key"], r["ministry_code"], r["sector_code"])
    ...  for r in rows]  # doctest: +NORMALIZE_WHITESPACE
    [('departements', '075', None, None), ('departements', '075', '06', None),
     ('departements', '075', '06', 'PU'), ('france', 'france', None, None),
     ('france', 'france', '06', None), ('france', 'france', '06', 'PU')]
    """
    rows = []
    for metric_name, payload in results.items():
        if metric_name not in STATS_MINISTRY_KEY_FIELDS:
            raise ValueError(f"Unexpected block {metric_name!r} in ADAGE stats")
        # The France block is a single territory, the others map id -> territory.
        territories = {"france": payload} if metric_name == "france" else payload
        key_field = STATS_MINISTRY_KEY_FIELDS[metric_name]
        for metric_id, territory in territories.items():
            base = {
                "metric_name": metric_name,
                "metric_id": metric_id,
                "educational_year_adage_id": adage_id,
                "metric_key": territory.get(key_field, metric_id)
                if key_field
                else metric_id,
                "ministry_code": None,
                "ministry_label": None,
                "sector_code": None,
            }
            rows += _stats_rows(base, territory)
            for ministry_code, ministry in (territory.get("ministeres") or {}).items():
                ministry_base = {
                    **base,
                    "ministry_code": ministry_code,
                    "ministry_label": ministry.get("ministere"),
                }
                rows += _stats_rows(ministry_base, ministry)
                for sector_code, sector in (ministry.get("secteurs") or {}).items():
                    rows += _stats_rows(
                        {**ministry_base, "sector_code": sector_code}, sector
                    )
    return rows


def get_adage_stats_by_ministry():
    """Import the stats by ministry and sector into raw adage_involved_student_ministry.

    Only ADAGE's test API serves this route for now: run it in dev only.
    """
    ids = get_current_adage_ids(datetime.now().strftime("%Y-%m-%d"))
    rows = []
    for _id in ids:
        results = get_request(ENDPOINT, API_KEY, route=f"{STATS_MINISTRY_ROUTE}/{_id}")
        if results is None:
            raise RequestReturnedNoneError(
                f"Adage API returned None for endpoint {STATS_MINISTRY_ROUTE}/{_id}"
            )
        rows += flatten_adage_stats_ministry(results, _id)

    if not rows:
        raise ValueError(f"Adage API returned no ministry stats for ids {ids}")

    df = pd.DataFrame(rows)
    for column, dtype in ADAGE_INVOLVED_STUDENTS_MINISTRY_DTYPE.items():
        if dtype == "Int64":
            df[column] = pd.to_numeric(df[column]).astype(dtype)
        else:
            df[column] = df[column].astype(dtype)
    save_to_raw_bq(df, "adage_involved_student_ministry")
