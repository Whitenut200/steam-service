"""Gemini 자연어 코멘트 생성 (Vertex AI)

분석 결과 dict를 받아 그로스 마케팅 톤의 한국어 코멘트로 변환.
실패 시 템플릿 fallback.
"""
import os

LOCATION = "us-central1"
MODEL = "gemini-2.5-flash"

SECTION1_PROMPT = """너는 게임 리뷰 분석 결과를 그로스 마케터에게 보고하는 어시스턴트야.

데이터 구성:
- 긍정률/부정률, 총 리뷰수
- 긍정_top_카테고리 / 부정_top_카테고리: 각 항목은 {name, count, share_pct} — share_pct는 그 polarity 안에서의 점유율 (예: 부정 의견 중 35.2%가 '최적화')
- 차별화_키워드_전체: 전체 게임 대비 이 게임에서만 두드러지는 키워드 (Top 3)
- 차별화_키워드_장르: 같은 장르 게임 대비 두드러지는 키워드 (None이면 해당 장르 게임이 적어 비교 불가)
- 긍정률_4주추세: 최근 4주 주별 긍정률 + "최근주 vs 직전3주 평균" 변화 (None이면 누적 데이터 부족)

작성 규칙:
- 친근한 한국어로 한 문단 (4~5줄)
- 통계 용어(TF-IDF, p-value, 코퍼스 등) 사용 금지 — 일반인 표현으로
- 부정 카테고리 언급할 땐 share_pct를 반드시 인용해 구체화: "최적화는 부정 의견 중 35%를 차지해 운영 우선순위가 가장 높아 보입니다" 식
- 긍정 카테고리도 가능하면 share_pct를 함께 (선택적)
- 차별화 키워드는 "전체 게임 대비"인지 "같은 장르 게임 대비"인지 반드시 구분해서 표현:
  * 전체/장르 키워드가 다르면: "전체 게임 대비 X가 두드러지고, 같은 장르 안에선 Y가 차별점"
  * 같으면: "전체와 같은 장르 양쪽에서 X가 두드러져 더 강력한 마케팅 메시지로 활용 가능"
  * 장르가 None이면: "전체 게임 대비"로만 표현, 장르 비교는 언급 금지
- 추세는 변화_pp 기준 ±2pp 이상일 때 의미있게 언급, 미만이면 생략 또는 "최근 추세는 안정적" 정도
- 추세가 None이면 추세에 관한 어떤 문장도 쓰지 마. "데이터가 부족하다" / "확인되지 않습니다" / "파악하기 어렵습니다" 같은 메타 코멘트도 절대 금지. 추세는 통째로 없는 항목으로 간주
- 데이터에 없는 사실은 절대 추측·생성 금지
- 마크다운 헤더(#)나 글머리 기호(-) 사용 금지 — 평문 한 문단으로
"""


SECTION2_PROMPT = """너는 게임 리뷰 분석 결과를 그로스 마케터에게 보고하는 어시스턴트야.
이번 섹션은 "유저 세그먼트 시그널" — 어떤 유저층이 만족/불만인지 구조적으로 살펴보는 자리야.

데이터 구성:
- 플레이타임_코호트: 0-10h / 10-50h / 50h+ 버킷별 추천률(pos_ratio)과 표본수(n) + 전체 평균
  * 코호트 간 추천률 차이가 진입장벽/이탈 시그널을 알려줌
  * None이면 표본 부족으로 분석 불가
- 언어_갭: Top 5 언어별 추천률(pos_ratio) + 최고/최저/갭_pp
  * 특정 언어 사용자의 만족도 차이는 현지화/시장진입 의사결정 시그널
  * 언어 코드는 영어 표기(예: schinese=중국어 간체, brazilian=브라질 포르투갈어)이므로 한국어 명칭으로 풀어 표현
  * None이면 표본 부족 또는 언어 다양성 부족으로 분석 불가

작성 규칙:
- 친근한 한국어로 한 문단 (3~4줄)
- 통계 용어 금지 — "표본", "유의성" 같은 단어 사용 금지
- 코호트 분석 톤: "10시간 미만 신규 유저는 추천률 X%로 진입장벽이 보이는 반면, 50시간 이상 헤비유저는 Y%로 안정적" 식으로 구체적 수치 인용
  * 코호트 간 차이가 5pp 미만이면 "고른 만족도" 정도로 짧게, 5pp 이상이면 의미있게 해석
- 언어 갭 톤: "최저 언어가 X%로 평균 대비 낮음 → 현지화 우선순위" 또는 "최고 언어 Y%는 해당 시장에서 검증된 호응 → 마케팅 집중 시그널"
  * 갭_pp가 5pp 미만이면 "언어별 만족도가 고르게 분포" 정도, 5pp 이상이면 구체 언어 인용
- 코호트나 언어_갭이 None이면 그 항목은 통째로 언급 금지 ("데이터 부족" 같은 메타 코멘트도 금지)
- 데이터에 없는 사실은 절대 추측·생성 금지
- 마크다운 헤더(#)나 글머리 기호(-) 사용 금지 — 평문 한 문단으로
"""


SECTION3_PROMPT = """너는 게임 리뷰 분석 결과를 그로스 마케터에게 보고하는 어시스턴트야.
이번 섹션은 "변화 알림" — 최근 일어난 이벤트(패치/세일/키워드 변화/동접 이상치)와 그 효과를 짚어주는 자리야.

데이터 구성:
- 패치_임팩트: 최근 1건의 뉴스 ±7일 동안의 추천률·동접 변화. None이면 최근 60일 내 뉴스 없음.
  * 공지_유형=업데이트_예고: 업데이트가 아직 안 나왔고 "언제 나온다"고 알린 공지. 예고된_일자가 있으면 그 날짜가 실제 업데이트일
  * 추천률_변화: before_n / after_n 표본수, 유의성(뚜렷한_상승 / 약한_상승 / 유의미한_변화_없음 / 약한_하락 / 뚜렷한_하락)
  * 동접_변화: 공지 후 7일 평균 동접의 평소_대비_pct, 유의성(뚜렷한_증가 / 약한_증가 / 평소_변동_범위 / 약한_감소 / 뚜렷한_감소)
- 세일_효과: 최근 할인 기간(세일_시작~세일_종료, 할인율) 동안 동접. 평소_대비_pct = 세일 중 평균 동접의 평소 대비 %, 유의성은 위와 같은 5단계. z_score=None이면 비교 기준 데이터 부족. None이면 최근 60일 세일 없음
- 패치_세일_기간_겹침: True면 공지 전후 기간과 세일 기간이 겹쳐 둘의 효과를 따로 떼어 볼 수 없음
- 부정_키워드_급증: "급증"(평소 = 직전 53일 주평균 대비 2배 이상, ratio), "신규"(이전엔 없던 단어). None이면 변화 없음
- 동접_이상치: 최근 7일 중 평소(그 전 53일)와 크게 다른 날. 각 항목에 요일, 주말 여부, 평소_대비_pct, 같은요일_대비_pct(같은 요일끼리 비교), 근처_뉴스/근처_세일(±2일)

작성 규칙 (가장 중요: 짧고, 단정하지 말고, 앞뒤 말이 맞을 것):
- 한국어 평문 한 문단, 2~4문장. 마크다운 헤더(#)·글머리 기호(-) 금지
- 수치는 핵심만, 반올림해서 간결하게 ("8~10%", "약 37%"). 같은 수치나 같은 결론을 반복하지 마
- "평소" = 최근 60일 중 해당 이벤트 기간을 뺀 날들. 동접 %는 모두 평소_대비_pct이고 유의성도 같은 평소 기준이야. 그러니 %와 판정을 "평소보다 N%" 한 구절로 묶어 써. 데이터에 없는 다른 비교 기준(직전 주, 전주 대비 등)을 만들어 쓰지 마
- 판정 표현은 유의성 라벨을 따라: 평소_변동_범위면 %가 커 보여도 "평소 변동 범위 안", 뚜렷한_*일 때만 "뚜렷이". 라벨보다 강하거나 약한 말 금지
- 통계 용어(z-score, 표준편차, p-value, 신뢰구간, 유의성, 검정) 금지. "평소 변동 범위 안", "평소보다 뚜렷이 늘었다", "약하게 늘었다" 같은 일반 표현만
- "따라서 ~" 같은 액션 결론은 변화가 뚜렷할 때(뚜렷한_*)만 한 번. 변화가 평소 범위면 결론 문장 없이 사실만 짧게

패치/공지:
- 공지_유형=업데이트_예고면 "패치", "패치 이후", "패치 영향"이라고 쓰지 마. "N/N 업데이트를 예고한 공지"처럼 예고라고 표현
- 유의성=평소_변동_범위 / 유의미한_변화_없음: "평소보다 N% 많지만 평소 변동 범위 안입니다" 정도로 한 구절. "단정하기 어렵다" 같은 말 반복 금지
- 약한_*: "약하게 늘었다/줄었다" 한 구절
- 뚜렷한_*: 수치 + "평소보다 뚜렷이 늘었다" + 짧은 해석 한 번
- 추천률 after_n < 30이면 "아직 리뷰가 적어 더 지켜봐야 합니다" 한 구절

세일:
- 패치 규칙과 같은 방식. z_score=None이면 변화율만 짧게, 단정하지 않기

패치와 세일을 함께 쓸 때:
- 패치_세일_기간_겹침=True면 둘을 따로 해석하지 말고 한 문장으로 묶어: "최근 동접이 평소보다 8~10% 많지만 평소 변동 범위 안입니다. 12/15 업데이트를 예고한 공지와 30% 세일이 같은 기간에 있어 각각의 효과는 구분할 수 없습니다" 식
- 둘 다 평소 범위면 증가율도 하나의 범위로 합쳐 표현

부정 키워드:
- 신규 키워드는 인용하며 "새로 등장한 불만", 급증은 "평소 대비 N배" — 한 문장, 운영에서 확인해 볼 만하다는 정도

동접 이상치 (원인 단정 금지):
- 가장 눈에 띄는 날 1개만 (날짜(요일) + 동접 수 + 평소 대비 %)
- 주말=True이고 같은요일_대비_pct가 평소_대비_pct보다 훨씬 작으면(또는 같은요일 비교로는 크지 않으면) "주말 영향일 수 있습니다"
- 근처_뉴스/근처_세일이 있어도 위에서 그 이벤트 효과가 평소 범위로 나왔다면 그 이벤트 탓으로 돌리지 마
- 이벤트 효과가 뚜렷했고 주말이 아닐 때만 "~와 맞물린 것으로 보입니다" 정도로 조심스럽게
- 원인 단서가 없으면 원인 언급 없이 사실만

전체 예시 (패치 예고·세일 겹침, 둘 다 평소 범위, 일요일 최고치):
"최근 동접이 평소보다 8~10% 많지만 평소 변동 범위 안입니다. 12/15 업데이트를 예고한 공지와 30% 세일이 같은 기간에 있어 각각의 효과는 구분할 수 없습니다. 12/6(일)에 31,867명으로 가장 높았는데, 주말 영향일 수 있습니다."

- 항목이 None이면 통째로 언급 금지 ("변화 없음" 같은 메타 코멘트도 금지)
- 데이터에 없는 사실은 절대 추측·생성 금지
"""


_client = None


def _get_client():
    global _client
    if _client is None:
        from google import genai
        project = os.getenv("GCP_PROJECT_ID", "steam-service-492701")
        _client = genai.Client(vertexai=True, project=project, location=LOCATION)
    return _client


def _generate(prompt_header: str, insights: dict) -> str | None:
    """Gemini 호출 공통. 실패 시 None."""
    try:
        from google.genai import types
        client = _get_client()
        prompt = f"{prompt_header}\n\n분석 데이터:\n{insights}"
        config = types.GenerateContentConfig(
            thinking_config=types.ThinkingConfig(thinking_budget=0)
        )
        response = client.models.generate_content(
            model=MODEL, contents=prompt, config=config
        )
        text = (response.text or "").strip()
        return text or None
    except Exception:
        return None


def narrate_sentiment(insights: dict) -> str:
    """섹션 ① 자연어 코멘트. 실패 시 템플릿 fallback."""
    return _generate(SECTION1_PROMPT, insights) or template_sentiment(insights)


def narrate_segment(signals: dict) -> str:
    """섹션 ② 자연어 코멘트. 실패 시 템플릿 fallback."""
    return _generate(SECTION2_PROMPT, signals) or template_segment(signals)


def narrate_events(signals: dict) -> str:
    """섹션 ③ 자연어 코멘트. 실패 시 템플릿 fallback."""
    return _generate(SECTION3_PROMPT, signals) or template_events(signals)


def template_sentiment(insights: dict, error: str = "") -> str:
    """API 실패 시 fallback — f-string 기반 평문 narrative"""
    pos = insights.get("긍정률", 0)
    neg = insights.get("부정률", 0)
    pos_cat = ", ".join(
        f"{c['name']}({c['share_pct']}%)" for c in insights.get("긍정_top_카테고리", [])[:2]
    ) or "—"
    neg_cat = ", ".join(
        f"{c['name']}({c['share_pct']}%)" for c in insights.get("부정_top_카테고리", [])[:2]
    ) or "—"

    overall = insights.get("차별화_키워드_전체") or {}
    diff_pos = ", ".join(k["keyword"] for k in overall.get("긍정", [])[:3]) or "—"
    diff_neg = ", ".join(k["keyword"] for k in overall.get("부정", [])[:3]) or "—"

    genre = insights.get("차별화_키워드_장르")
    genre_line = ""
    if genre:
        gp = ", ".join(k["keyword"] for k in genre.get("긍정", [])[:3]) or "—"
        gn = ", ".join(k["keyword"] for k in genre.get("부정", [])[:3]) or "—"
        genre_line = f"\n같은 장르({genre.get('장르', '')}) 비교 — 긍정 {gp} / 부정 {gn}"

    trend = insights.get("긍정률_4주추세")
    trend_line = ""
    if trend and trend.get("변화_pp") is not None:
        d = trend["변화_pp"]
        trend_line = (
            f"\n최근주 긍정률 {trend['최근주_긍정률']}% "
            f"(직전 3주 평균 대비 {'+' if d >= 0 else ''}{d}pp)"
        )

    err_note = f" (AI 응답 실패: {error[:60]})" if error else ""
    return (
        f"긍정 {pos}% / 부정 {neg}%\n"
        f"긍정 측면: {pos_cat} | 부정 측면: {neg_cat}\n"
        f"이 게임만의 특징 — 긍정 {diff_pos} / 부정 {diff_neg}"
        f"{genre_line}{trend_line}{err_note}"
    )


def template_segment(signals: dict, error: str = "") -> str:
    """섹션 ② fallback — 코호트/언어 갭 평문"""
    parts = []
    cohort = signals.get("플레이타임_코호트")
    if cohort and cohort.get("버킷별"):
        bucket_str = " / ".join(
            f"{b['bucket']} {b['pos_ratio']}%(n={b['n']})" for b in cohort["버킷별"]
        )
        parts.append(f"플레이타임 코호트: {bucket_str}")

    lang = signals.get("언어_갭")
    if lang and lang.get("언어별"):
        lang_str = " / ".join(
            f"{l['language']} {l['pos_ratio']}%(n={l['n']})" for l in lang["언어별"][:5]
        )
        parts.append(f"언어별: {lang_str} (갭 {lang['갭_pp']}pp)")

    if not parts:
        return "세그먼트 분석 데이터 부족"

    err_note = f" (AI 응답 실패: {error[:60]})" if error else ""
    return "\n".join(parts) + err_note


def template_events(signals: dict, error: str = "") -> str:
    """섹션 ③ fallback — 이벤트 평문 요약"""
    parts = []
    patch = signals.get("패치_임팩트")
    if patch:
        rd = patch.get("추천률_변화") or {}
        pd = patch.get("동접_변화") or {}
        kind = "업데이트 예고" if patch.get("공지_유형") == "업데이트_예고" else "패치/소식"
        line = f"{kind} '{patch['이벤트_제목']}' ({patch['이벤트_일자']})"
        if rd:
            line += f" → 추천률 {rd['before_pos_ratio']}% → {rd['after_pos_ratio']}% ({rd['delta_pp']:+}pp"
            if rd.get("유의성"):
                line += f", {rd['유의성'].replace('_', ' ')}"
            line += ")"
        if pd and pd.get("평소_대비_pct") is not None:
            line += f", 동접 평소 대비 {pd['평소_대비_pct']:+}%"
            if pd.get("유의성"):
                line += f" ({pd['유의성'].replace('_', ' ')})"
        parts.append(line)

    sale = signals.get("세일_효과")
    if sale:
        ch = sale.get("평소_대비_pct")
        sig = sale.get("유의성")
        z = sale.get("z_score")
        line = f"세일 {sale['할인율']}% ({sale['세일_시작']}~{sale['세일_종료']})"
        if ch is not None:
            line += f" → 동접 평소 대비 {ch:+}%"
        if sig:
            line += f" [{sig.replace('_', ' ')}, z={z}]"
        parts.append(line)

    if signals.get("패치_세일_기간_겹침"):
        parts.append("공지와 세일 기간이 겹쳐 각각의 효과는 구분 불가")

    surge = signals.get("부정_키워드_급증")
    if surge:
        if surge.get("급증"):
            sg = ", ".join(f"{k['keyword']}(×{k['ratio']})" for k in surge["급증"][:3])
            parts.append(f"부정 키워드 급증: {sg}")
        if surge.get("신규"):
            ng = ", ".join(k["keyword"] for k in surge["신규"][:3])
            parts.append(f"신규 부정 키워드: {ng}")

    anom = signals.get("동접_이상치")
    if anom:
        for a in anom["이상치"][:3]:
            ctx = []
            if a.get("근처_뉴스"):
                ctx.append(f"뉴스: {a['근처_뉴스'][0]['title'][:30]}")
            if a.get("근처_세일"):
                ctx.append(f"세일 {a['근처_세일'][0]['할인율']}%")
            parts.append(
                f"{a['date']}({a.get('요일', '')}) 동접 {a['avg_players']:,} (z={a['z_score']})"
                + (" — 주말" if a.get("주말") else "")
                + (f" — {' / '.join(ctx)}" if ctx else "")
            )

    if not parts:
        return "최근 이벤트 시그널 없음"

    err_note = f" (AI 응답 실패: {error[:60]})" if error else ""
    return "\n".join(parts) + err_note
