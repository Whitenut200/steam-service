"""유저 세그먼트 시그널 (AI 코멘트 섹션 ②)

- 항목 4: 플레이타임 코호트별 추천률 — 진입장벽/이탈 시그널 (한국어 리뷰 기준)
- 항목 5(언어별 추천률 갭)는 2026-12-14 삭제 — 리뷰 원문을 한국어만 수집해 언어 비교 불가
"""
from __future__ import annotations
import os

PROJECT_ID = os.getenv("GCP_PROJECT_ID", "steam-service-492701")
DATASET = os.getenv("BQ_DATASET", "steam_data")
TABLE = f"{PROJECT_ID}.{DATASET}"

MIN_COHORT_N = 30


def get_playtime_cohorts(client, app_id: int) -> dict | None:
    """플레이타임 코호트별 추천률.

    Returns:
        {
            "버킷별": [{"bucket": "0-10h", "n": 335, "pos_ratio": 83.3}, ...],
            "전체_pos_ratio": 85.4,
            "전체_n": 2344,
        } 또는 None (데이터 부족)
    """
    query = f"""
        WITH base AS (
            SELECT
                CASE
                    WHEN playtime_at_review < 600 THEN '0-10h'
                    WHEN playtime_at_review < 3000 THEN '10-50h'
                    ELSE '50h+'
                END AS bucket,
                voted_up
            FROM `{TABLE}.reviews`
            WHERE app_id = {app_id} AND playtime_at_review IS NOT NULL
              AND language IN ('koreana', 'korean')  -- 리뷰 원문 통계는 한국어 기준
        )
        SELECT
            bucket,
            COUNT(*) AS n,
            ROUND(COUNTIF(voted_up) / COUNT(*) * 100, 1) AS pos_ratio
        FROM base
        GROUP BY bucket
        ORDER BY bucket
    """
    rows = list(client.query(query).result())
    if not rows:
        return None

    buckets = [
        {"bucket": r.bucket, "n": r.n, "pos_ratio": r.pos_ratio}
        for r in rows if r.n >= MIN_COHORT_N
    ]
    if not buckets:
        return None

    total_n = sum(b["n"] for b in buckets)
    total_pos = sum(b["n"] * b["pos_ratio"] / 100 for b in buckets)
    return {
        "버킷별": buckets,
        "전체_pos_ratio": round(total_pos / total_n * 100, 1) if total_n else None,
        "전체_n": total_n,
    }


def get_segment_signals(client, app_id: int) -> dict:
    """섹션 ② 통합 입력 dict."""
    return {
        "플레이타임_코호트": get_playtime_cohorts(client, app_id),
    }
