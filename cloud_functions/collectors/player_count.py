"""Steam 동시접속자수 수집"""
import requests
from typing import Optional

PLAYER_COUNT_API = "https://api.steampowered.com/ISteamUserStats/GetNumberOfCurrentPlayers/v1/"


def get_player_count(app_id: int) -> Optional[int]:
    """게임의 현재 동시접속자수 조회

    timeout은 5초. 호출자가 485개를 순차로 도는데, Steam이 간헐적으로
    스로틀링하면 몇 건만 상한까지 매달려도 함수 전체 예산을 날린다.
    (정상 응답은 실측 평균 62ms — 5초면 충분히 넉넉하다)
    """
    try:
        resp = requests.get(
            PLAYER_COUNT_API,
            params={"appid": app_id},
            timeout=5
        )
        resp.raise_for_status()
        data = resp.json()
        return data.get("response", {}).get("player_count")
    except (requests.RequestException, ValueError):
        return None


if __name__ == "__main__":
    test_ids = [730, 570, 1245620]  # CS2, Dota2, Elden Ring
    for app_id in test_ids:
        count = get_player_count(app_id)
        print(f"  app_id={app_id} | 동시접속: {count:,}명" if count else f"  app_id={app_id} | 조회 실패")
