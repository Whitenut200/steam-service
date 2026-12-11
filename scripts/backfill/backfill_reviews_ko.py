"""리뷰 백필 + 날짜별 텍스트 분석 (2026-12-11)

수집 언어는 config.settings.REVIEW_LANGUAGE (현재 전체 언어). 처음엔 한국어만 채웠고(10/5~12/9),
이후 전체 언어로 다시 돌려 다른 언어 리뷰를 추가한다 — 이미 있는 한국어 리뷰는 중복이라 건너뜀.
텍스트 분석은 한국어 리뷰만 (review_text_ko = 한국어 원문, 다른 언어는 NULL).

대시보드/AI 코멘트가 "오늘 기준" 값을 모두 낼 수 있을 만큼 과거 한국어 리뷰를 채운다.
  - 패치 영향(event_signals): 최근 60일 뉴스 ±7일 리뷰 → 리뷰 작성일 기준 67일 전부터
  - 키워드 급증: keyword_analysis 최근 35일

동작
  1) 게임마다 [start, end] 전체를 날짜 범위 1회 요청으로 받아 작성일별로 나눔
     → 날짜×게임마다 요청하는 것보다 수십 배 빠름
  2) collected_at = 작성일 다음날 01:00 KST (collect_daily 가 정상 수집했을 때와 같은 값)
     review_text_ko = 원문 (한국어라 번역 불필요, analyze 가 이 칼럼을 읽음)
  3) 이미 있는 recommendation_id 는 건너뜀 → 여러 번 돌려도 안전
  4) 게임 N개마다 load job 으로 적재 (스트리밍 아님 → 바로 DELETE/UPDATE 가능)
  5) --analyze: 수집일(collected_at 날짜)별로 analyze_daily 와 같은 방식으로 분석,
     해당 날짜 category/keyword_analysis 를 DELETE 후 INSERT

사용법
  python scripts/backfill/backfill_reviews_ko.py --start 2026-10-05 --end 2026-12-09 --dry-run --limit-games 5
  python scripts/backfill/backfill_reviews_ko.py --start 2026-10-05 --end 2026-12-09
  python scripts/backfill/backfill_reviews_ko.py --analyze-only --start 2026-10-05 --end 2026-12-10
"""
import sys
import os
_root = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, _root)
sys.path.insert(0, os.path.join(_root, "cloud_functions"))

import argparse
import time
from collections import defaultdict
from datetime import datetime, timedelta

from utils.env import init_env
init_env()

from google.cloud import bigquery
from utils.bq_helpers import get_bq_client, get_all_app_ids, PROJECT_ID, DATASET
from collectors.reviews import collect_reviews_since
from config.settings import KST, REVIEW_LANGUAGE

MAX_PER_GAME = 100_000   # 기간 전체 상한 (폭주 방지용)
FLUSH_EVERY = 50         # 게임 N개마다 적재
SLEEP_BETWEEN_GAMES = 0.5
ANALYZE_PER_GAME = 300   # analyze_daily 와 같은 상한


def parse_day(s: str) -> datetime:
    return datetime.strptime(s, "%Y-%m-%d").replace(tzinfo=KST)


def existing_ids(client, rids: list[str]) -> set[str]:
    out = set()
    for i in range(0, len(rids), 5000):
        chunk = ", ".join(f"'{r}'" for r in rids[i:i + 5000])
        q = (f"SELECT DISTINCT recommendation_id FROM `{PROJECT_ID}.{DATASET}.reviews` "
             f"WHERE recommendation_id IN ({chunk})")
        out |= {row.recommendation_id for row in client.query(q).result()}
    return out


def load_rows(client, table: str, rows: list[dict]):
    """load job 적재 (스트리밍 버퍼를 안 거침). 스키마는 기존 테이블 것을 씀."""
    if not rows:
        return
    table_id = f"{PROJECT_ID}.{DATASET}.{table}"
    cfg = bigquery.LoadJobConfig(
        write_disposition="WRITE_APPEND",
        schema=client.get_table(table_id).schema,
    )
    client.load_table_from_json(rows, table_id, job_config=cfg).result()


def flush(client, buf: list[dict], dry_run: bool) -> int:
    uniq = {r["recommendation_id"]: r for r in buf if r.get("recommendation_id")}
    if not uniq:
        return 0
    dup = existing_ids(client, list(uniq))
    new_rows = [r for rid, r in uniq.items() if rid not in dup]
    if not dry_run:
        load_rows(client, "reviews", new_rows)
    print(f"  적재 {'(dry-run) ' if dry_run else ''}{len(new_rows)}건 (기존 {len(dup)}건 제외)", flush=True)
    return len(new_rows)


def collect(client, app_ids: list[int], start: datetime, end: datetime, dry_run: bool):
    since_ts = int(start.timestamp())
    until_ts = int((end + timedelta(days=1)).timestamp())
    print(f"=== 수집: 작성일 {start:%Y-%m-%d} ~ {end:%Y-%m-%d}, {len(app_ids)}개 게임 ===", flush=True)

    t0 = time.time()
    buf, total_new, total_seen, failures = [], 0, 0, []
    per_day = defaultdict(int)
    for i, app_id in enumerate(app_ids):
        try:
            reviews, _ = collect_reviews_since(
                app_id, since_ts, MAX_PER_GAME, until_timestamp=until_ts, language=REVIEW_LANGUAGE
            )
            if len(reviews) >= MAX_PER_GAME:
                print(f"  ! 상한 도달 app_id={app_id}", flush=True)
            for r in reviews:
                ts = r["timestamp_created"]
                if not (since_ts <= ts < until_ts):
                    continue
                day = datetime.fromtimestamp(ts, KST).replace(hour=0, minute=0, second=0, microsecond=0)
                r["collected_at"] = (day + timedelta(days=1, hours=1)).isoformat()
                if r.get("language") in ("koreana", "korean"):
                    r["review_text_ko"] = r.get("review_text", "")
                per_day[day.strftime("%Y-%m-%d")] += 1
                buf.append(r)
                total_seen += 1
        except Exception as e:
            failures.append(app_id)
            print(f"  실패 app_id={app_id}: {e}", flush=True)

        if (i + 1) % FLUSH_EVERY == 0 or i + 1 == len(app_ids):
            total_new += flush(client, buf, dry_run)
            buf = []
            print(f"  [{i+1}/{len(app_ids)}] 수집 {total_seen}건, 신규 {total_new}건, "
                  f"실패 {len(failures)}개, {time.time()-t0:.0f}s", flush=True)
        time.sleep(SLEEP_BETWEEN_GAMES)

    print(f"수집 완료: {total_seen}건 (신규 {total_new}), 실패 게임 {failures}", flush=True)
    print("작성일별 건수: " + ", ".join(f"{d}:{n}" for d, n in sorted(per_day.items())), flush=True)
    return failures


def analyze_date(client, target_date: str, dry_run: bool):
    from analyzers.text_analysis import analyze_reviews

    q = f"""
        SELECT app_id, voted_up, COALESCE(review_text_ko, review_text) AS review_text_ko
        FROM `{PROJECT_ID}.{DATASET}.reviews`
        -- 한국어라 원문 = 분석 텍스트. review_text_ko 가 비어 있어도(스트리밍 적재 직후 등) 원문으로 분석
        WHERE TRIM(COALESCE(review_text_ko, review_text, '')) != ''
          AND LOWER(COALESCE(language, '')) IN ('koreana', 'korean')
          AND DATE(TIMESTAMP(collected_at), "Asia/Seoul") = DATE '{target_date}'
        QUALIFY ROW_NUMBER() OVER (PARTITION BY app_id ORDER BY recommendation_id) <= {ANALYZE_PER_GAME}
    """
    by_app = defaultdict(list)
    for r in client.query(q).result():
        by_app[r.app_id].append({"voted_up": r.voted_up, "review_text_ko": r.review_text_ko})

    cat_rows, kw_rows = [], []
    for app_id in sorted(by_app):
        res = analyze_reviews(by_app[app_id])
        tp, tn = res["total_positive"], res["total_negative"]
        for pol, cats in (("positive", res["pos_categories"]), ("negative", res["neg_categories"])):
            for (top, sub), cnt in cats.items():
                cat_rows.append({"app_id": app_id, "polarity": pol, "category": top,
                                 "subcategory": sub, "count": cnt, "collected_date": target_date})
        for pol, kws, tot in (("positive", res["pos_keywords"], tp), ("negative", res["neg_keywords"], tn)):
            for (word, tag), cnt in kws:
                kw_rows.append({"app_id": app_id, "polarity": pol, "keyword": word, "pos_tag": tag,
                                "count": cnt, "ratio": round(cnt / tot, 4) if tot else 0,
                                "collected_date": target_date})

    if not dry_run and by_app:
        for t in ("category_analysis", "keyword_analysis"):
            client.query(f"DELETE FROM `{PROJECT_ID}.{DATASET}.{t}` "
                         f"WHERE collected_date = DATE '{target_date}'").result()
        load_rows(client, "category_analysis", cat_rows)
        load_rows(client, "keyword_analysis", kw_rows)
    print(f"  분석 {target_date}: 게임 {len(by_app)}개, 리뷰 {sum(map(len, by_app.values()))}건, "
          f"카테고리 {len(cat_rows)}행, 키워드 {len(kw_rows)}행{' (dry-run)' if dry_run else ''}", flush=True)


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--start", required=True, help="리뷰 작성일 시작 (KST, YYYY-MM-DD)")
    p.add_argument("--end", required=True, help="리뷰 작성일 끝 (포함)")
    p.add_argument("--dry-run", action="store_true")
    p.add_argument("--limit-games", type=int)
    p.add_argument("--analyze", action="store_true", help="수집 후 날짜별 분석까지")
    p.add_argument("--analyze-only", action="store_true",
                   help="수집 없이 분석만 — 이때 start/end 는 수집일(collected_at 날짜) 범위")
    a = p.parse_args()

    client = get_bq_client()
    start, end = parse_day(a.start), parse_day(a.end)

    if not a.analyze_only:
        app_ids = sorted(get_all_app_ids(client))
        if a.limit_games:
            app_ids = app_ids[:a.limit_games]
        collect(client, app_ids, start, end, a.dry_run)
        # 작성일 d 의 수집일은 d+1
        start, end = start + timedelta(days=1), end + timedelta(days=1)

    if a.analyze or a.analyze_only:
        print(f"=== 분석: 수집일 {start:%Y-%m-%d} ~ {end:%Y-%m-%d} ===", flush=True)
        d = start
        while d <= end:
            analyze_date(client, d.strftime("%Y-%m-%d"), a.dry_run)
            d += timedelta(days=1)


if __name__ == "__main__":
    main()
