"""
Generate one day of realistic ad-platform data for the fictional agency.

This is the Lambda-friendly version of pipeline/generate_sample_data.py:
it uses only the Python standard library (no pandas), and it builds ONE
day at a time instead of the whole quarter.

Each platform's payload is shaped like that platform's API response:
  * Meta       -> numbers as strings, purchases nested in `actions`
  * Google Ads -> camelCase nested objects, cost in micros
  * TikTok     -> dimensions/metrics split, timestamps instead of dates

Output is deterministic: the same date always produces the same data,
so re-running the ingest for a date overwrites identical files.

Days generated here are "normal" days. The seeded data-quality problems
only exist in the historical backfill, which comes from
pipeline/generate_sample_data.py.

All companies, campaigns and numbers are fictional.
"""

from __future__ import annotations

import random
from datetime import date

START = date(2026, 8, 17)  # first day of the historical backfill

PLATFORMS = ["meta", "google", "tiktok"]

# Fictional agency clients. aov = average order value in USD.
CLIENTS = {
    "larkspur_coffee": {"name": "Larkspur Coffee", "aov": 38},
    "hollowpine_outfitters": {"name": "Hollowpine Outfitters", "aov": 112},
    "brindle_bone_pets": {"name": "Brindle & Bone Pet Supply", "aov": 54},
    "mesa_glow_skincare": {"name": "Mesa Glow Skincare", "aov": 67},
}

PLATFORM_BASE = {
    "meta": {"cpm": 11.5, "ctr": 0.011, "cvr": 0.028},
    "google": {"cpm": 24.0, "ctr": 0.035, "cvr": 0.041},
    "tiktok": {"cpm": 7.5, "ctr": 0.008, "cvr": 0.017},
}

CAMPAIGNS = {
    "meta": [("Prospecting - Broad", ["Advantage+ Audience", "Lookalike 1%"]),
             ("Retargeting - 30 Day", ["Site Visitors", "Add to Cart"])],
    "google": [("Search - Brand", ["Brand Exact"]),
               ("Search - Non-Brand", ["Category Terms", "Competitor Terms"]),
               ("Performance Max", ["All Products"])],
    "tiktok": [("Spark Ads - UGC", ["Interest Stack", "Broad 18-44"]),
               ("Retargeting - Video Viewers", ["Viewed 50%+"])],
}

WEEKDAY = [0.95, 0.97, 0.98, 1.0, 1.04, 1.08, 1.06]  # Monday first


def _noisy(value: float, rng: random.Random, spread: float = 0.12) -> float:
    return max(0.0, value * rng.gauss(1.0, spread))


def _daily_budget(platform: str, client: str, campaign: str, group: str,
                  is_retargeting: bool) -> float:
    """Each ad group has one stable daily budget, like a real account."""
    r = random.Random(f"budget|{platform}|{client}|{campaign}|{group}")
    return r.uniform(15, 60) if is_retargeting else r.uniform(40, 160)


def _simulate(rng, platform, client, campaign, group, d):
    """(impressions, clicks, spend, purchases, revenue) for one ad group-day."""
    base = PLATFORM_BASE[platform]
    is_retargeting = "Retargeting" in campaign or "Brand" in campaign
    budget = _daily_budget(platform, client, campaign, group, is_retargeting)
    day_idx = max(0, (d - START).days)
    trend = 1 + 0.004 * min(day_idx, 180)  # gentle growth, capped
    spend = _noisy(budget * trend * WEEKDAY[d.weekday()], rng)

    cvr = base["cvr"] * (1.8 if is_retargeting else 1.0)
    ctr = base["ctr"] * (1.4 if is_retargeting else 1.0)

    impressions = int(spend / _noisy(base["cpm"], rng, 0.08) * 1000)
    clicks = int(impressions * _noisy(ctr, rng, 0.15))
    purchases = int(round(clicks * _noisy(cvr, rng, 0.25)))
    revenue = round(sum(_noisy(CLIENTS[client]["aov"], rng, 0.3)
                        for _ in range(purchases)), 2)
    return impressions, clicks, round(spend, 2), purchases, revenue


def _meta_row(client, campaign, group, d, imp, clk, spend, purch, rev):
    return {
        "account_name": CLIENTS[client]["name"],
        "campaign_name": campaign,
        "adset_name": group,
        "date_start": d.isoformat(),
        "date_stop": d.isoformat(),
        "impressions": str(imp),
        "inline_link_clicks": str(clk),
        "spend": f"{spend:.2f}",
        "actions": [{"action_type": "link_click", "value": str(clk)},
                    {"action_type": "purchase", "value": str(purch)}],
        "action_values": [{"action_type": "purchase", "value": f"{rev:.2f}"}],
    }


def _google_row(client, campaign, group, d, imp, clk, spend, purch, rev):
    return {
        "customer": {"descriptiveName": CLIENTS[client]["name"]},
        "campaign": {"name": campaign},
        "adGroup": {"name": group},
        "segments": {"date": d.isoformat()},
        "metrics": {
            "impressions": str(imp),
            "clicks": str(clk),
            "costMicros": str(int(round(spend * 1_000_000))),
            "conversions": float(purch),
            "conversionsValue": rev,
        },
    }


def _tiktok_row(client, campaign, group, d, imp, clk, spend, purch, rev):
    return {
        "dimensions": {"stat_time_day": f"{d.isoformat()} 00:00:00",
                       "advertiser_name": CLIENTS[client]["name"]},
        "metrics": {
            "campaign_name": campaign,
            "adgroup_name": group,
            "impressions": str(imp),
            "clicks": str(clk),
            "spend": f"{spend:.2f}",
            "complete_payment": str(purch),
            "total_complete_payment_value": f"{rev:.2f}",
        },
    }


_ROW_BUILDERS = {"meta": _meta_row, "google": _google_row, "tiktok": _tiktok_row}


def _wrap(platform: str, rows: list) -> dict:
    """Wrap rows the way each platform's API wraps a response."""
    if platform == "meta":
        return {"data": rows, "paging": {}}
    if platform == "google":
        return {"results": rows}
    return {"code": 0, "message": "OK",
            "data": {"list": rows, "page_info": {"page": 1}}}


def generate_day(platform: str, client: str, d: date) -> dict:
    """
    Return one API-shaped response for a single platform, client and day.

    platform: "meta", "google" or "tiktok"
    client:   a key of CLIENTS, e.g. "larkspur_coffee"
    d:        a datetime.date
    """
    if platform not in PLATFORMS:
        raise ValueError(f"Unknown platform: {platform}")
    if client not in CLIENTS:
        raise ValueError(f"Unknown client: {client}")

    rng = random.Random(f"{platform}|{client}|{d.isoformat()}")
    rows = []
    for campaign, groups in CAMPAIGNS[platform]:
        for group in groups:
            metrics = _simulate(rng, platform, client, campaign, group, d)
            rows.append(_ROW_BUILDERS[platform](client, campaign, group, d, *metrics))
    return _wrap(platform, rows)