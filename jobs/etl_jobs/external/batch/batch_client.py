import pandas as pd
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

session = requests.Session()
retry = Retry(connect=3, backoff_factor=0.5)
adapter = HTTPAdapter(max_retries=retry)
session.mount("http://", adapter)
session.mount("https://", adapter)


class BatchAPIError(Exception):
    """Raised when a Batch API route does not return the expected payload."""


def describe_error(route, response):
    """Describes a failed call. `route` must not contain the API key."""
    return (
        f"Batch API error on GET {route}: "
        f"HTTP {response.status_code} - {response.text[:500]}"
    )


class BatchClient:
    def __init__(self, api_key, rest_api_key, operating_system):
        self.api_key = api_key
        self.rest_api_key = rest_api_key
        self.headers = {
            "Content-Type": "application/json",
            "X-Authorization": f"{self.rest_api_key}",
        }
        self.base_url = "https://api.batch.com/1.1/"
        self.operating_system = operating_system

    def _get(self, route, expected_type):
        """Calls a Batch route and returns its JSON, or raises with Batch's message."""
        response = session.get(
            f"{self.base_url}{self.api_key}/{route}", headers=self.headers
        )
        if response.status_code != 200 or not isinstance(
            response.json(), expected_type
        ):
            raise BatchAPIError(describe_error(route, response))
        return response.json()

    def get_transactional_stats(self, group_id, start_date, end_date):
        stats = self._get(
            f"transactional/stats/{group_id}?since={start_date}&until={end_date}", dict
        )
        print("response: ", stats)
        stats_df = pd.DataFrame.from_records(stats["detail"]).assign(
            group_id=group_id, update_date=pd.to_datetime("today")
        )

        return stats_df
