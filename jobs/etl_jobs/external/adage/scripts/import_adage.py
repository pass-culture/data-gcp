import os
from datetime import datetime

import pandas as pd
import pandas_gbq
import requests
from google.auth.exceptions import DefaultCredentialsError
from google.cloud import bigquery, secretmanager

from scripts.utils import (
    ADAGE_INVOLVED_STUDENTS_DTYPE,
    BIGQUERY_ANALYTICS_DATASET,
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
    client = bigquery.Client()
    client.query(create_adage_historical_table()).result()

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
        client.query(adding_value()).result()


def create_adage_historical_table():
    str_dtype = ",".join([f"{k} {v}" for k, v in BQ_ADAGE_DTYPE.items()])
    return f"""CREATE TABLE IF NOT EXISTS `{GCP_PROJECT}.{BIGQUERY_ANALYTICS_DATASET}.adage_historical`({str_dtype});"""


def adding_value():
    return f"""MERGE `{GCP_PROJECT}.{BIGQUERY_ANALYTICS_DATASET}.adage_historical` A
        USING (SELECT * FROM `{GCP_PROJECT}.{BIGQUERY_RAW_DATASET}.adage` qualify row_number() over (partition by id order by update_date desc) = 1) B
        ON B.id = A.id
        WHEN MATCHED THEN
            UPDATE SET
            siret = B.siret,
            venueId = B.venueId,
            regionId = B.regionId,
            academieId = B.academieId,
            statutId = B.statutId ,
            labelId = B.labelId,
            typeId = B.typeId,
            communeId = B.communeId,
            libelle = B.libelle,
            adresse = B.adresse,
            siteWeb = B.siteWeb,
            latitude = B.latitude,
            longitude = B.longitude,
            actif = B.actif,
            dateModification = B.dateModification,
            statutLibelle = B.statutLibelle,
            labelLibelle = B.labelLibelle,
            typeIcone = B.typeIcone,
            typeLibelle = B.typeLibelle,
            communeLibelle = B.communeLibelle,
            communeDepartement = B.communeDepartement,
            academieLibelle = B.academieLibelle,
            regionLibelle = B.regionLibelle,
            domaines = B.domaines
        WHEN NOT MATCHED THEN
        INSERT (id,siret,venueId,regionId,academieId,
                statutId,
                labelId,
                typeId,
                communeId,
                libelle,
                adresse,
                siteWeb,
                latitude,
                longitude,
                actif,
                dateModification,
                statutLibelle,
                labelLibelle,
                typeIcone,
                typeLibelle,
                communeLibelle,
                communeDepartement,
                academieLibelle,
                regionLibelle,
                domaines) VALUES(id,siret,venueId,regionId,academieId, statutId,labelId,
                                 typeId,
                                 communeId,
                                 libelle,
                                 adresse,
                                 siteWeb,
                                 latitude,
                                 longitude,
                                 actif,
                                 dateModification,
                                 statutLibelle,
                                 labelLibelle,
                                 typeIcone,
                                 typeLibelle,
                                 communeLibelle,
                                 communeDepartement,
                                 academieLibelle,
                                 regionLibelle,
                                 domaines)"""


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
