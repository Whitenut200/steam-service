"""Steam 유저 리뷰 수집

IUserReviewsService/GetAppReviews/v1 사용. 구 store.steampowered.com/appreviews 는
2026-10-22 종료되어 홈페이지로 302 → HTML 응답이 온다.
- 파라미터는 input_json 하나에 JSON으로, 문자열 값 대신 정수 enum
- 응답은 {"response": {...}} 로 감싸져 있고 success 플래그가 없다 (HTTP 상태로 판단)
- query_summary 는 첫 페이지 + review_type=All 일 때만 온다
"""
from __future__ import annotations
import json
import requests
import time
from datetime import datetime, timezone, timedelta
from config.settings import STEAM_REVIEW_API, REVIEW_BATCH_SIZE, MAX_REVIEWS_PER_GAME, KST

# enum 값 (Valve 문서 IUserReviewsService)
FILTER_RECENT = 1                     # 작성일 최신순
REVIEW_TYPE = {"all": 0, "positive": 1, "negative": 2}
PURCHASE_TYPE = {"steam": 0, "all": 1, "non_steam_purchase": 2}  # 기본값은 steam 이라 all 을 명시

MAX_RETRIES = 3


class ReviewApiError(RuntimeError):
    """리뷰 API가 JSON 대신 다른 응답(HTML 등)을 돌려줄 때"""


def get_reviews(
    app_id: int,
    cursor: str = "*",
    num_per_page: int = REVIEW_BATCH_SIZE,
    review_type: str = "all",
    language: str = "all",
    purchase_type: str = "all",
    date_range: tuple[int, int] | None = None,
) -> dict:
    """리뷰 한 페이지 가져오기. response 안쪽 dict 반환 (query_summary/reviews/cursor/total_matching).

    date_range=(start_ts, end_ts) 를 주면 그 사이 작성된 리뷰만 (양 끝 모두 있어야 적용됨).
    """
    payload = {
        "appid": app_id,
        "cursor": cursor,
        "num_per_page": num_per_page,
        "filter": FILTER_RECENT,
        "review_type": REVIEW_TYPE[review_type],
        "purchase_type": PURCHASE_TYPE[purchase_type],
        "languages": [language],
        # 기본값은 리뷰 폭탄(오프토픽) 리뷰를 걸러냄 — 구 API 와 같은 기준으로 맞추려면 포함
        "filter_offtopic_activity": False,
    }
    if date_range:
        payload["date_range_start"], payload["date_range_end"] = date_range
    for attempt in range(MAX_RETRIES):
        resp = requests.get(
            STEAM_REVIEW_API,
            params={"input_json": json.dumps(payload)},
            timeout=15,
            allow_redirects=False,
        )
        if resp.status_code == 429 and attempt < MAX_RETRIES - 1:
            time.sleep(5 * (attempt + 1))  # 익명 호출은 rate limit 이 낮다
            continue
        break
    resp.raise_for_status()
    if resp.status_code != 200 or "json" not in resp.headers.get("content-type", ""):
        raise ReviewApiError(
            f"리뷰 API가 JSON이 아닌 응답을 반환 (status={resp.status_code}, "
            f"content-type={resp.headers.get('content-type')}, location={resp.headers.get('location')})"
        )
    return resp.json().get("response", {})


def collect_reviews_since(
    app_id: int,
    since_timestamp: int,
    max_reviews: int = MAX_REVIEWS_PER_GAME,
    until_timestamp: int | None = None,
    language: str = "all",
) -> tuple[list, dict]:
    """특정 시간 이후 작성된 리뷰만 수집. (reviews, query_summary) 튜플 반환

    until_timestamp 를 주면 API 날짜 범위로 [since, until) 만 받는다.
    이때 query_summary 는 그 범위 안의 집계라 전체 통계가 아님 — 전체는 get_review_summary.
    """
    date_range = (since_timestamp, until_timestamp - 1) if until_timestamp else None
    all_reviews = []
    cursor = "*"
    query_summary = {}

    while len(all_reviews) < max_reviews:
        data = get_reviews(app_id, cursor=cursor, language=language, date_range=date_range)

        # 첫 페이지에서 query_summary 캡처
        if not query_summary and "query_summary" in data:
            query_summary = data["query_summary"]

        reviews = data.get("reviews", [])
        if not reviews:
            break

        found_old = False
        for r in reviews:
            # since_timestamp 이전 리뷰가 나오면 중단
            if r.get("timestamp_created", 0) < since_timestamp:
                found_old = True
                break

            author = r.get("author", {})
            all_reviews.append({
                "app_id": app_id,
                "recommendation_id": r.get("recommendationid"),
                "steam_id": author.get("steamid"),
                "playtime_forever": author.get("playtime_forever", 0),
                "playtime_at_review": author.get("playtime_at_review", 0),
                "voted_up": r.get("voted_up", False),
                "language": r.get("language", ""),
                "review_text": r.get("review", ""),
                "timestamp_created": r.get("timestamp_created", 0),
                "timestamp_updated": r.get("timestamp_updated", 0),
                "votes_up": r.get("votes_up", 0),
                "votes_funny": r.get("votes_funny", 0),
                "weighted_vote_score": float(r.get("weighted_vote_score", 0)),
            })

        if found_old:
            break

        next_cursor = data.get("cursor", "")
        # 필터가 걸린 상태에선 짧은 페이지가 끝을 뜻하지 않음 — 빈 페이지나 같은 커서일 때만 종료
        if not next_cursor or next_cursor == "*" or next_cursor == cursor:
            break
        cursor = next_cursor

        time.sleep(0.5)

    return all_reviews[:max_reviews], query_summary


def collect_yesterday_reviews(
    app_id: int, max_reviews: int = MAX_REVIEWS_PER_GAME, language: str = "all"
) -> tuple[list, dict]:
    """KST 기준 전날 리뷰만 수집. (reviews, query_summary) 튜플 반환

    language 는 리뷰 목록에만 적용 — query_summary(누적 통계)는 항상 전체 언어 기준.
    """
    kst_today = datetime.now(KST).replace(hour=0, minute=0, second=0, microsecond=0)
    kst_yesterday = kst_today - timedelta(days=1)

    since_ts = int(kst_yesterday.timestamp())
    until_ts = int(kst_today.timestamp())

    # 날짜 범위로 받아야 리뷰 많은 게임도 '오늘' 리뷰에 밀려 0건이 되지 않음
    reviews, _ = collect_reviews_since(
        app_id, since_ts, max_reviews, until_timestamp=until_ts, language=language
    )
    reviews = [r for r in reviews if since_ts <= r["timestamp_created"] < until_ts]
    # 전체 누적 통계는 날짜 범위 없이 따로 (review_summary 테이블용)
    data = get_reviews(app_id, num_per_page=1)
    return reviews, data.get("query_summary", {})


def get_review_summary(app_id: int) -> dict:
    """리뷰 요약 통계 가져오기"""
    data = get_reviews(app_id, num_per_page=1)  # query_summary 는 첫 페이지에만 옴
    summary = data.get("query_summary", {})
    return {
        "app_id": app_id,
        "total_reviews": summary.get("total_reviews", 0),
        "total_positive": summary.get("total_positive", 0),
        "total_negative": summary.get("total_negative", 0),
        "review_score": summary.get("review_score", 0),
        "review_score_desc": summary.get("review_score_desc", ""),
    }


if __name__ == "__main__":
    summary = get_review_summary(730)
    print(f"리뷰 요약: {summary}")

    reviews, summary = collect_yesterday_reviews(730, max_reviews=10)
    print(f"\n전날 리뷰 {len(reviews)}개 (summary: {summary}):")
    for r in reviews:
        vote = "추천" if r["voted_up"] else "비추천"
        text = r['review_text'][:80].encode('ascii', 'ignore').decode()
        print(f"  [{vote}] 플레이 {r['playtime_forever']//60}시간 | {text}...")
