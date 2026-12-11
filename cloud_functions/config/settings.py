"""프로젝트 설정"""
import os
from datetime import timezone, timedelta

# 한국 시간대 (UTC+9)
KST = timezone(timedelta(hours=9))

# GCS (신규 게임 목록 전달용)
GCS_BUCKET = os.getenv("GCS_BUCKET", "steam-service-492701-data")

# Steam API
STEAM_API_BASE = "https://store.steampowered.com/api"
# 구 store.steampowered.com/appreviews/<appid>?json=1 은 2026-10-22 Valve가 종료 (홈페이지로 302)
STEAM_REVIEW_API = "https://api.steampowered.com/IUserReviewsService/GetAppReviews/v1/"
STEAM_NEWS_API = "https://api.steampowered.com/ISteamNews/GetNewsForApp/v2"
STEAM_SPY_API = "https://steamspy.com/api.php"

# IsThereAnyDeal API (과거 가격 이력)
ITAD_API_KEY = os.getenv("ITAD_API_KEY", "")
ITAD_API_BASE = "https://api.isthereanydeal.com"

# 수집 설정
REVIEW_BATCH_SIZE = 100  # 한 번에 가져올 리뷰 수
MAX_REVIEWS_PER_GAME = 300  # 게임당 최대 리뷰 수
# 일일 리뷰 수집: 전체 언어 전수 (2026-12-11~). 플레이타임·추천/비추천 집계는 전체 언어,
# 텍스트 분석(Kiwi)은 한국어 리뷰만 — 수집 시 한국어 리뷰의 review_text_ko 에 원문을 넣는다 (번역 없음).
# 상한은 폭주 방지용 — 하루 리뷰 최다 게임이 약 2천 건
REVIEW_LANGUAGE = "all"
MAX_DAILY_REVIEWS_PER_GAME = 5000
TOP_GAMES_COUNT = 500  # 수집 대상 상위 게임 수
