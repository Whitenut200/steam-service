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
# 일일 리뷰 수집은 한국어만 (2026-12-11~). 번역 없이 Kiwi 로 원문 분석.
# 상한은 폭주 방지용 — 하루 한국어 리뷰가 이만큼 되는 게임은 사실상 없음
REVIEW_LANGUAGE = "koreana"
MAX_KO_REVIEWS_PER_GAME = 2000
TOP_GAMES_COUNT = 500  # 수집 대상 상위 게임 수
