import json
import time

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from batch_client import BatchAPIError, describe_error
from utils import get_utm_campaign

BASE_URL = "https://api.batch.com/2.14"
MIN_SECONDS_BETWEEN_CALLS = 1.1  # limit: 1 request per second per project
ALL_PLATFORMS = "all"
METRICS = [
    "sent",
    "sent_optin",
    "delivered",
    "targeted",
    "unique_open",
    "unique_direct_open",
    "total_open",
    "unique_machine_open",
    "unique_click",
    "total_click",
    "dismissed",
    "displayed",
    "spam",
    "unsubscribe",
    "total_bounce",
    "suppressed",
    "unique_conversions",
    "total_conversions",
]


class OrchestrationsClient:
    """Client of the Batch CEP Orchestrations API (campaigns, recurring, triggers)."""

    def __init__(self, rest_api_key, project_key):
        self.session = requests.Session()
        self.session.headers.update(
            {
                "Authorization": f"Bearer {rest_api_key}",
                "X-Batch-Project": project_key,
            }
        )
        # Retries honour the `retry-after` header sent with HTTP 429.
        retry = Retry(
            total=5,
            backoff_factor=1,
            status_forcelist=[429, 500, 502, 503, 504],
            raise_on_status=False,
        )
        self.session.mount("https://", HTTPAdapter(max_retries=retry))

    def _get(self, route, params):
        time.sleep(MIN_SECONDS_BETWEEN_CALLS)
        response = self.session.get(f"{BASE_URL}/{route}", params=params, timeout=60)
        if response.status_code != 200:
            raise BatchAPIError(describe_error(f"{route} {params}", response))
        return response.json()

    def list_orchestrations(self):
        """Returns every orchestration that is not a draft, on all channels."""
        params = {"limit": 100, "status": ["running", "completed", "stopped"]}
        orchestrations = []
        while True:
            page = self._get("orchestrations/list", params)
            orchestrations.extend(page["orchestrations"])
            if not page.get("has_more"):
                return orchestrations
            params["from"] = page["next_from"]

    def get_stats(self, orchestration_id, start_date, end_date):
        return self._get(
            "orchestrations/stats",
            {
                "orchestration_id": orchestration_id,
                "from": start_date.isoformat(),
                "to": end_date.isoformat(),
                "include_platforms": "true",
            },
        )

    def get_push_campaign(self, orchestration_id):
        """Returns the content of a push campaign (refused for the other types)."""
        return self._get("orchestrations/view", {"orchestration_id": orchestration_id})


def may_have_stats_since(orchestration, start_date):
    """Tells if an orchestration can have sent messages since `start_date`."""
    is_one_shot = orchestration["type"] == "campaign"
    last_send = orchestration.get("start_time" if is_one_shot else "end_time")
    # ISO dates: the first 10 characters are the day.
    return not last_send or last_send[:10] >= start_date.isoformat()


def is_push_campaign(orchestration):
    return orchestration["type"] == "campaign" and orchestration.get("channels") == [
        "push"
    ]


def to_orchestration_row(orchestration):
    return {
        "orchestration_id": orchestration["id"],
        "type": orchestration["type"],
        "name": orchestration.get("name"),
        "status": orchestration.get("status"),
        "source": orchestration.get("source"),
        "created_date": orchestration.get("created_date"),
        "start_time": orchestration.get("start_time"),
        "end_time": orchestration.get("end_time"),
        "channels": json.dumps(orchestration.get("channels", [])),
        "platforms": json.dumps(orchestration.get("platforms", [])),
        "labels": json.dumps(orchestration.get("labels", []), ensure_ascii=False),
    }


def to_stats_rows(stats):
    """Flattens stats: one row per date, breakdown (total, version, step), platform.

    Rows overlap: filter on one `breakdown` and on `platform` before summing.
    """
    rows = []
    for detail in stats.get("details", []):
        blocks = [("total", None, detail)]
        blocks += [("version", v["version"], v) for v in detail.get("versions", [])]
        blocks += [("step", s["step_id"], s) for s in detail.get("message_steps", [])]
        for breakdown, breakdown_id, block in blocks:
            for values in [block, *block.get("platforms", [])]:
                rows.append(
                    {
                        "date": detail["date"],
                        "orchestration_id": stats["id"],
                        "breakdown": breakdown,
                        "breakdown_id": breakdown_id,
                        "platform": values.get("platform", ALL_PLATFORMS).lower(),
                        **{metric: values.get(metric) for metric in METRICS},
                    }
                )
        control_group = detail.get("control_group")
        if control_group:
            rows.append(
                {
                    "date": detail["date"],
                    "orchestration_id": stats["id"],
                    "breakdown": "control_group",
                    "breakdown_id": None,
                    "platform": ALL_PLATFORMS,
                    "targeted": control_group.get("size"),
                    "unique_conversions": control_group.get("unique_conversions"),
                    "total_conversions": control_group.get("total_conversions"),
                }
            )
    return rows


def to_message_rows(campaign):
    """Returns one row per A/B version and platform of a push campaign."""
    rows = []
    for message in campaign.get("messages", []):
        content = message.get("push_content", {})
        for platform in campaign.get("platforms", []):
            deeplink = content.get(platform, {}).get("deeplink")
            rows.append(
                {
                    "orchestration_id": campaign["id"],
                    "version": message.get("version"),
                    "platform": platform,
                    "title": content.get("title"),
                    "body": content.get("body"),
                    "deeplink": deeplink,
                    "utm_campaign": get_utm_campaign(deeplink) if deeplink else None,
                }
            )
    return rows
