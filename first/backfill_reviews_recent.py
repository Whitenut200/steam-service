"""최근 N일 리뷰 백필 (기본 7일, 어제까지)

2026-10-22 Valve가 구 /appreviews API를 종료해 리뷰 수집이 멈췄던 기간을 메우는 용도.
새 GetAppReviews API의 날짜 범위 기능으로 하루 단위로 받는다.

- 하루 × 게임당 최대 100건 (collect_daily 와 같은 상한)
- collected_at 은 "그날 데이터를 정상 수집했다면" 의 시각 = 다음날 01:00 KST 로 기록
  → translate_daily / analyze_daily 가 보는 "최신 수집일" 을 건드리지 않음
  → 백필분은 자동 번역·분석 대상이 아님 (원문 기반 지표 — 리뷰 수, 추천률, 플레이타임, 언어 — 에만 반영)
- 이미 있는 recommendation_id 는 건너뜀 (여러 번 돌려도 안전)
- review_summary(전체 누적 통계)는 과거 시점 값을 복원할 수 없어 백필하지 않음
- 날짜별로 끝날 때마다 insert — 중간에 끊겨도 끝난 날짜는 저장됨

사용법:
  python first/backfill_reviews_recent.py                 # 어제 포함 최근 7일
  python first/backfill_reviews_recent.py --days 3
  python first/backfill_reviews_recent.py --end 2026-12-09 --days 7
  python first/backfill_reviews_recent.py --dry-run --limit-games 5   # 저장 없이 시험
"""
import sys
import os
_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, _root)
sys.path.insert(0, os.path.join(_root, "cloud_functions"))

import argparse
import time
from datetime import datetime, timedelta

from utils.env import init_env
init_env()

from utils.bq_helpers import get_bq_client, insert_rows, get_all_app_ids, PROJECT_ID, DATASET
from collectors.reviews import collect_reviews_since
from config.settings import KST

MAX_PER_DAY = 100
SLEEP_BETWEEN_GAMES = 0.5


def existing_ids(client, rids: list[str]) -> set[str]:
    if not rids:
        return set()
    out = set()
    for i in range(0, len(rids), 5000):
        chunk = ", ".join(f"'{r}'" for r in rids[i:i + 5000])
        q = (f"SELECT DISTINCT recommendation_id FROM `{PROJECT_ID}.{DATASET}.reviews` "
             f"WHERE recommendation_id IN ({chunk})")
        out |= {row.recommendation_id for row in client.query(q).result()}
    return out


def backfill_day(client, app_ids: list[int], day: datetime, dry_run: bool) -> dict:
    since_ts = int(day.timestamp())
    until_ts = int((day + timedelta(days=1)).timestamp())
    collected_at = (day + timedelta(days=1, hours=1)).isoformat()  # 다음날 01:00 KST
    label = day.strftime("%Y-%m-%d")

    print(f"\n=== {label} ({len(app_ids)}개 게임) ===")
    rows, failures = [], 0
    for i, app_id in enumerate(app_ids):
        try:
            reviews, _ = collect_reviews_since(app_id, since_ts, MAX_PER_DAY, until_timestamp=until_ts)
            for r in reviews:
                if since_ts <= r["timestamp_created"] < until_ts:
                    r["collected_at"] = collected_at
                    rows.append(r)
        except Exception as e:
            failures += 1
            print(f"  실패 (app_id={app_id}): {e}")
        if (i + 1) % 100 == 0:
            print(f"  [{i+1}/{len(app_ids)}] 누적 {len(rows)}건, 실패 {failures}")
        time.sleep(SLEEP_BETWEEN_GAMES)

    # 같은 리뷰가 두 번 들어오지 않게 (배치 안 + 기존 테이블)
    uniq = {r["recommendation_id"]: r for r in rows if r.get("recommendation_id")}
    dup = existing_ids(client, list(uniq))
    new_rows = [r for rid, r in uniq.items() if rid not in dup]
    print(f"  수집 {len(rows)}건 → 신규 {len(new_rows)}건 (기존 {len(dup)}건 제외), 실패 게임 {failures}개")

    if failures > len(app_ids) / 2:
        print("  !! 절반 이상 실패 — API 상태 확인 필요. 이 날짜는 저장하지 않음")
        return {"day": label, "inserted": 0, "failures": failures}

    if not dry_run:
        insert_rows(client, "reviews", new_rows, raise_on_error=True)
    return {"day": label, "inserted": 0 if dry_run else len(new_rows), "failures": failures}


def main():
    p = argparse.ArgumentParser(description="최근 N일 리뷰 백필")
    p.add_argument("--days", type=int, default=7, help="며칠치 (기본 7)")
    p.add_argument("--end", help="마지막 날짜 YYYY-MM-DD (기본: 어제, KST)")
    p.add_argument("--dry-run", action="store_true", help="BigQuery에 저장하지 않음")
    p.add_argument("--limit-games", type=int, help="시험용: 앞의 N개 게임만")
    args = p.parse_args()

    today = datetime.now(KST).replace(hour=0, minute=0, second=0, microsecond=0)
    end = (datetime.strptime(args.end, "%Y-%m-%d").replace(tzinfo=KST)
           if args.end else today - timedelta(days=1))
    if end >= today:
        sys.exit("--end 는 어제 이전이어야 합니다 (오늘은 아직 하루가 끝나지 않음)")
    days = [end - timedelta(days=k) for k in range(args.days - 1, -1, -1)]

    client = get_bq_client()
    app_ids = sorted(get_all_app_ids(client))
    if args.limit_games:
        app_ids = app_ids[:args.limit_games]

    print(f"백필 기간: {days[0]:%Y-%m-%d} ~ {days[-1]:%Y-%m-%d} (KST), 게임 {len(app_ids)}개"
          f"{' [DRY RUN]' if args.dry_run else ''}")
    t0 = time.time()
    results = [backfill_day(client, app_ids, d, args.dry_run) for d in days]

    print(f"\n=== 완료 ({(time.time() - t0) / 60:.0f}분) ===")
    for r in results:
        print(f"  {r['day']}: 저장 {r['inserted']}건, 실패 게임 {r['failures']}개")


if __name__ == "__main__":
    main()
