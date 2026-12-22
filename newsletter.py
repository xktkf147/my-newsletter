"""나만의 뉴스레터 에이전트 (서울 교통 + SH 청약)

실행: python newsletter.py --mode traffic            # 교통 아침 브리핑 (완성)
      python newsletter.py --mode traffic --test-verify  # 검수가 틀린 요약을 거르는지 시험
      python newsletter.py --mode housing            # 청약 알림 (아직 뼈대)

collect(수집) → select(선별) → report(요약, 기사마다 동시에) → verify(검수) → publish(발행)
"""

import argparse
import difflib
import html
import operator
import os
import re
import smtplib
import sys
import time
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Annotated, TypedDict
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

import feedparser
import requests
from bs4 import BeautifulSoup
from dotenv import load_dotenv
from langgraph.graph import END, START, StateGraph
from langgraph.types import Send
from openai import OpenAI
from pydantic import BaseModel, Field, create_model

# 윈도우 터미널에서도 한글이 깨지지 않게 한다.
sys.stdout.reconfigure(encoding="utf-8")

load_dotenv()  # .env 파일의 값을 읽어 온다.

KST = timezone(timedelta(hours=9))  # 한국 시간

# ---------------------------------------------------------------
# 선별 기준 문장 (과제: "기준을 문장으로 정의") — 2단계, 6단계에서 채운다.
# ---------------------------------------------------------------
TRAFFIC_CRITERIA = (
    "서울에서 버스·지하철로 출퇴근하는 사람이 출근길을 미리 바꾸거나"
    "(지하철 운행 중단·무정차, 버스 노선 변경·우회·정류소 폐쇄, 대중교통에 영향을 주는 도로 통제·집회) "
    "교통카드 혜택·요금 변화를 챙기는 데 바로 쓸 수 있는 소식을 고른다. "
    "승용차·화물차에만 해당하는 소식, 홈페이지 점검·약관 개정처럼 출퇴근과 상관없는 소식, "
    "이미 끝난 일(행사·통제·운행 중단 기간이 지금 이전에 끝남)은 뺀다. "
    "같은 사건을 다룬 글이 여럿이면 가장 새롭고 자세한 글 하나만 남긴다."
)
TRAFFIC_PICK_MIN, TRAFFIC_PICK_MAX = 3, 5  # 고를 기사 수
HOUSING_CRITERIA = "(6단계에서 독자 조건을 물어보고 정합니다)"

# ---------------------------------------------------------------
# 소스 주소 (확인 기록: docs/source_check.md)
# ---------------------------------------------------------------
SEOUL_RSS_URL = "https://news.seoul.go.kr/traffic/feed"
TOPIS_LIST_URL = "https://topis.seoul.go.kr/notice/selectNoticeList.do"
TOPIS_VIEW_URL = "https://topis.seoul.go.kr/notice/openNoticeView.do?blbdDivCd=02&bdwrSeq={}"
TOPIS_PUBLIC_LIST_URL = "https://topis.seoul.go.kr/notice/openNoticeList.do"
TMONEY_LIST_URL = "https://pay.tmoney.co.kr/ncs/pct/comm/ReadNtcMttrNewsList.dev"
TMONEY_VIEW_URL = "https://pay.tmoney.co.kr/ncs/pct/comm/ReadNtcMttrNews.dev?ntcSno={}"

# 사이트에 "누가 왔는지" 알리는 이름표. 같은 사이트는 1초 넘게 쉬고 다시 요청한다.
HEADERS = {
    "User-Agent": "MyNewsletterBot/0.1 (student project; personal newsletter)",
    "Accept-Language": "ko-KR,ko;q=0.9",
}
PAUSE = 1.5        # 같은 사이트 요청 사이에 쉬는 초
MAX_PAGES = 5      # 한 소스에서 최대 몇 쪽까지 넘겨 볼지
SUMMARY_MAX = 2000  # 근거 글은 앞 2000자까지만 보관
MIN_SUMMARY = 40    # 근거 글이 이보다 짧으면 요약하지 않는다 (지어낼 위험)
MAX_REWRITE = 1     # 검수에서 떨어지면 다시 쓰는 최대 횟수
SHOW_CLAIMS = False  # True면 AI 검수자가 문장마다 어떻게 판정했는지 화면에 보여 준다 (검수 시험에서 켬)


# ---------------------------------------------------------------
# State: 모든 노드가 함께 쓰는 바구니
# Annotated[..., operator.add] 는 "덮어쓰지 말고 뒤에 이어 붙여라"라는 규칙(리듀서)이다.
# ---------------------------------------------------------------
class State(TypedDict):
    mode: str                                   # "traffic" 또는 "housing"
    hours: int                                  # 최근 몇 시간 안의 글을 모을지
    collected: list[dict]                       # 모은 글
    picked: list[dict]                          # 고른 글
    drafted: Annotated[list[dict], operator.add]  # 쓴 요약 (기사마다 동시에 써서 합침)
    verified: list[dict]                        # 검수 통과
    rejected: list[dict]                        # 검수 탈락
    log: Annotated[list[str], operator.add]     # 실행 기록 (합침)


def say(node: str, text: str) -> list[str]:
    """화면에 바로 출력하고, log에 넣을 한 줄을 돌려준다."""
    line = f"[{datetime.now(KST):%H:%M:%S}] [{node}] {text}"
    print(line)
    return [line]


# ---------------------------------------------------------------
# 수집 도우미
# ---------------------------------------------------------------
ZERO_WIDTH = re.compile(r"[\u200b-\u200f\u2060\ufeff]")  # 눈에 안 보이는 글자


def clean_text(html_or_text: str) -> str:
    """HTML 꼬리표와 투명 글자를 지우고, 띄어쓰기를 한 칸으로 정리한다."""
    text = BeautifulSoup(html_or_text or "", "html.parser").get_text(" ", strip=True)
    text = ZERO_WIDTH.sub("", text).replace("\xa0", " ")
    return re.sub(r"\s+", " ", text).strip()


def strip_utm(url: str) -> str:
    """주소 끝의 utm_ 꼬리표(광고 추적용)를 떼어 낸다. 같은 글 비교에 쓴다."""
    parts = urlsplit(url)
    query = [(k, v) for k, v in parse_qsl(parts.query) if not k.lower().startswith("utm_")]
    return urlunsplit((parts.scheme, parts.netloc, parts.path, urlencode(query), ""))


def make_item(title, url, source, at: datetime, summary, link: str | None = None) -> dict:
    """모든 소스의 글을 같은 모양으로 맞춘다.
    url은 같은 글 거르기에 쓰는 주소, link는 메일에 거는 주소(없으면 url과 같음)."""
    return {
        "title": clean_text(title),
        "url": url,
        "link": link or url,
        "source": source,
        "at": at.isoformat(timespec="minutes"),
        "summary": clean_text(summary)[:SUMMARY_MAX],
    }


def fetch_seoul_rss(since: datetime) -> list[dict]:
    """서울시 교통분야 누리집 RSS. 시각은 시간대 없이 오므로 한국 시간으로 읽는다."""
    items = []
    for page in range(1, MAX_PAGES + 1):
        url = SEOUL_RSS_URL if page == 1 else f"{SEOUL_RSS_URL}?paged={page}"
        resp = requests.get(url, headers=HEADERS, timeout=20)
        resp.raise_for_status()
        entries = feedparser.parse(resp.content).entries
        if not entries:
            break
        too_old = False
        for e in entries:
            at = datetime.strptime(e.published, "%Y-%m-%d %H:%M:%S").replace(tzinfo=KST)
            if at < since:
                too_old = True
                continue
            items.append(make_item(e.title, e.link, "서울시 교통 누리집", at, e.get("summary", "")))
        if too_old:  # 이 쪽에 오래된 글이 나오면 다음 쪽은 더 오래됐으니 그만
            break
        time.sleep(PAUSE)
    return items


def fetch_topis(since: datetime) -> list[dict]:
    """TOPIS 공지. 목록 응답(JSON)에 본문이 들어 있어서 상세 페이지는 안 연다. 첨부파일은 받지 않는다."""
    items = []
    for page in range(1, MAX_PAGES + 1):
        form = {"pageIndex": page, "recordPerPage": 10, "pageSize": 5,
                "blbdDivCd": "02", "bdwrDivCd": "", "boardSearch": ""}
        resp = requests.post(TOPIS_LIST_URL, data=form, headers=HEADERS, timeout=20)
        resp.raise_for_status()
        rows = resp.json().get("rows", [])
        if not rows:
            break
        too_old = False
        for r in rows:
            at = datetime.strptime(r["createDate"], "%Y-%m-%d %H:%M:%S").replace(tzinfo=KST)
            if at < since:
                too_old = True
                continue
            # 상세 화면은 GET 주소로 열리지 않아서, 메일에는 공지 목록 주소를 건다.
            items.append(make_item(r["bdwrTtlNm"], TOPIS_VIEW_URL.format(r["bdwrSeq"]),
                                   "TOPIS 교통정보센터", at, r.get("bdwrCts", ""),
                                   link=TOPIS_PUBLIC_LIST_URL))
        if too_old:
            break
        time.sleep(PAUSE)
    return items


def fetch_tmoney(since: datetime) -> list[dict]:
    """티머니 공지. 목록에는 날짜만 있어서 날짜로 거르고, 남은 글만 상세 페이지 본문을 가져온다."""
    resp = requests.get(TMONEY_LIST_URL, headers=HEADERS, timeout=20)
    resp.raise_for_status()
    resp.encoding = "utf-8"
    rows = BeautifulSoup(resp.text, "html.parser").select("table tbody tr")
    if not rows:
        raise ValueError("목록 표를 찾지 못함 (사이트 모양이 바뀌었을 수 있음)")
    items = []
    for tr in rows:
        found = re.search(r"fnDtlView\((\d+)\)", tr.get("onclick", ""))
        cells = [td.get_text(strip=True) for td in tr.find_all("td")]
        if not found or len(cells) < 3:
            continue
        day = datetime.strptime(cells[2], "%Y.%m.%d").replace(tzinfo=KST)
        if day.date() < since.date():  # 시각이 없으니 날짜만 비교
            continue
        time.sleep(PAUSE)
        url = TMONEY_VIEW_URL.format(found.group(1))
        detail = requests.get(url, headers=HEADERS, timeout=20)
        detail.encoding = "utf-8"
        box = BeautifulSoup(detail.text, "html.parser").select_one("div.view_box")
        body = ""
        if box:
            head = box.select_one("dl.view_tit")  # 제목·등록일·조회수 칸은 빼고 본문만
            if head:
                head.decompose()
            body = re.sub(r"^등록일 \S+ 조회수 \d+\s*", "", clean_text(str(box)))
        items.append(make_item(cells[1], url, "티머니", day, body))
    return items


TRAFFIC_SOURCES = {
    "서울시 교통 누리집": fetch_seoul_rss,
    "TOPIS 교통정보센터": fetch_topis,
    "티머니": fetch_tmoney,
}


# ---------------------------------------------------------------
# 노드 다섯 개
# ---------------------------------------------------------------
def collect(state: State) -> dict:
    if state["mode"] != "traffic":
        todo = "SH·주택정보마당·청년몽땅정보통에서 새 공고를 모으고, 이미 보낸 공고는 뺄 예정"
        return {"collected": [], "log": say("collect", todo)}

    since = datetime.now(KST) - timedelta(hours=state["hours"])
    log = say("collect", f"최근 {state['hours']}시간 글을 모음 ({since:%m-%d %H:%M} 이후)")
    gathered = []
    for name, fetch in TRAFFIC_SOURCES.items():
        try:
            got = fetch(since)
            log += say("collect", f"{name}: {len(got)}건")
            gathered += got
        except Exception as e:  # 한 곳이 실패해도 다음 소스로 넘어간다
            reason = "응답 없음" if isinstance(e, requests.RequestException) else type(e).__name__
            log += say("collect", f"{name}: 실패 ({reason}: {str(e)[:80]})")

    # 같은 글 거르기: utm_ 꼬리표를 뗀 주소가 같으면 하나만 남김
    unique, seen = [], set()
    for item in sorted(gathered, key=lambda x: x["at"], reverse=True):
        key = strip_utm(item["url"])
        if key in seen:
            continue
        seen.add(key)
        unique.append(item)
    if len(unique) < len(gathered):
        log += say("collect", f"같은 주소 {len(gathered) - len(unique)}건을 뺌")
    log += say("collect", f"모은 글 합계: {len(unique)}건")
    return {"collected": unique, "log": log}


# ---------------------------------------------------------------
# LLM 도우미: 답을 pydantic 양식(칸)에 맞춰 받는다
# ---------------------------------------------------------------
_client = None


def ask_llm(system: str, user: str, schema: type[BaseModel]) -> BaseModel:
    global _client
    if _client is None:
        _client = OpenAI()  # .env의 OPENAI_API_KEY를 알아서 읽는다
    resp = _client.chat.completions.parse(
        model=os.getenv("OPENAI_MODEL", "gpt-4o-mini"),
        messages=[{"role": "system", "content": system}, {"role": "user", "content": user}],
        response_format=schema,
        temperature=0,
    )
    answer = resp.choices[0].message.parsed
    if answer is None:  # AI가 답을 거절했거나 양식을 못 채움
        raise ValueError(resp.choices[0].message.refusal or "빈 답")
    return answer


class ItemCheck(BaseModel):
    end_quote: str | None = Field(description="끝나는 날이 적힌 기사 원문 구절을 글자 그대로 복사 (20자 안팎). 없으면 null")
    end_date: str | None = Field(description="기사 속 행사·통제·운행 중단이 '끝나는' 날 (YYYY-MM-DD). "
                                             "시작일·시행일·운행개시일은 적지 않는다. "
                                             "'~부터' 바뀌는 일(노선 변경, 요금·할인 변경), '별도 공고일까지', 날짜 없음은 null")
    same_event_as: int | None = Field(description="같은 사건·같은 주제를 다룬, 더 새롭거나 자세한 다른 기사 번호. 없으면 null")
    fits: bool = Field(description="선별 기준(대중교통 출퇴근·교통카드 혜택)에 맞으면 true")
    reason: str = Field(description="판단 이유 한 문장 (한국어)")


def selection_form(n: int) -> type[BaseModel]:
    """기사 수만큼 '필수 칸'이 있는 답안지를 만든다. 칸이 필수라서 AI가 건너뛸 수 없다."""
    fields = {f"no_{i}": (ItemCheck, Field(description=f"{i}번 기사 확인")) for i in range(n)}
    fields["picked"] = (list[int], Field(description="끝나지 않았고 중복이 아니며 기준에 맞는 기사 중, "
                                                     "서로 비교해서 독자에게 가장 쓸모 있는 순서로 고른 번호"))
    return create_model("TrafficSelection", **fields)


def select_traffic(items: list[dict]) -> tuple[list[dict], list[str]]:
    """기사를 한 번에 비교해서 3~5건을 고른다. (고른 기사, log 줄들)을 돌려준다."""
    now = datetime.now(KST)
    listing = "\n\n".join(
        f"[{i}] ({it['source']}, 올린 시각 {it['at'][:16]}) {it['title']}\n    {it['summary'][:300]}"
        for i, it in enumerate(items)
    )
    system = (
        "너는 서울 출퇴근자를 위한 아침 교통 뉴스레터의 편집자다. 선별 기준에 따라 기사들을 서로 비교해서 고른다.\n"
        f"선별 기준: {TRAFFIC_CRITERIA}\n"
        "참고: 기후동행패스·기후동행카드·모두의카드·티머니의 할인·환급·정기권 소식은 '교통카드 혜택'이다.\n"
        "① no_0부터 모든 기사를 확인한다. end_date는 기사 본문에 적힌 날짜만 옮겨 적는다(연도가 없으면 올린 시각의 연도). "
        "비슷한 질문이 여러 개인 FAQ는 같은 주제끼리 묶어서, 독자에게 가장 쓸모 있는 하나만 남기고 "
        "나머지는 same_event_as에 남긴 기사 번호를 적는다. "
        f"② 남은 기사를 서로 비교해서 {TRAFFIC_PICK_MIN}~{TRAFFIC_PICK_MAX}건을 picked에 넣는다."
    )
    user = f"지금은 {now:%Y-%m-%d %H:%M} (한국 시간)이다. 기사 {len(items)}건:\n\n{listing}"
    answer = ask_llm(system, user, selection_form(len(items)))
    checks = [getattr(answer, f"no_{i}") for i in range(len(items))]

    # 코드가 판정: 끝난 날짜가 오늘보다 앞이면 '이미 끝남'.
    # 단, AI가 적은 근거 구절이 원문에 그대로 있고, 시작을 뜻하는 말이 없을 때만 그 날짜를 믿는다.
    today = now.date().isoformat()
    def squash(s): return re.sub(r"\s+", "", s or "")
    for i, c in enumerate(checks):
        text = squash(items[i]["title"] + items[i]["summary"])
        quote = squash(c.end_quote)
        if c.end_date and (not quote or quote not in text or re.search(r"부터|개시|시행", quote)):
            c.end_date = None
    def ended(c): return bool(c.end_date) and c.end_date < today
    def duplicate(i, c):  # 서로를 가리키면 번호가 작은(더 최신) 쪽을 남긴다
        j = c.same_event_as
        if j is None or j == i or not (0 <= j < len(items)):
            return False
        return not (checks[j].same_event_as == i and i < j)
    ok = [not ended(c) and not duplicate(i, c) and c.fits for i, c in enumerate(checks)]

    order = [n for n in dict.fromkeys(answer.picked) if 0 <= n < len(items) and ok[n]]
    for n in range(len(items)):  # AI가 고른 수가 모자라면, 조건에 맞는 기사로 채운다
        if len(order) >= TRAFFIC_PICK_MIN:
            break
        if ok[n] and n not in order:
            order.append(n)
    order = order[:TRAFFIC_PICK_MAX]

    log = []
    for n in order:
        log += say("select", f"✔ 고름 [{n}] {items[n]['title'][:45]} — {checks[n].reason}")
    for i, c in enumerate(checks):
        if i in order:
            continue
        if ended(c):
            why = f"이미 끝남 (끝난 날 {c.end_date})"
        elif duplicate(i, c):
            why = f"[{c.same_event_as}]번과 같은 사건"
        elif not c.fits:
            why = "기준 밖"
        else:
            why = "비교에서 밀림"
        log += say("select", f"✘ 탈락 [{i}] {items[i]['title'][:45]} — {why}: {c.reason}")
    if len(order) < TRAFFIC_PICK_MIN:
        log += say("select", f"기준에 맞는 기사가 {len(order)}건뿐이라 {TRAFFIC_PICK_MIN}건을 못 채움")
    return [items[n] for n in order], log


def select(state: State) -> dict:
    if state["mode"] != "traffic":
        todo = "공고마다 한 건씩 점수를 매겨 기준 점수 이상만 통과시킬 예정"
        return {"picked": [], "log": say("select", todo)}

    items = state["collected"]
    if not items:  # 모은 글이 없으면 AI를 부르지 않는다
        return {"picked": [], "log": say("select", "모은 글이 0건이라 선별을 건너뜀 (LLM 호출 안 함)")}
    log = say("select", f"{len(items)}건을 한 번에 비교해서 고름")
    try:
        picked, lines = select_traffic(items)
    except Exception as e:  # AI 호출이 실패해도 실행은 멈추지 않는다
        return {"picked": [], "log": log + say("select", f"실패 ({type(e).__name__}: {str(e)[:80]}) → 0건으로 진행")}
    return {"picked": picked, "log": log + lines + say("select", f"고른 기사: {len(picked)}건")}




# ---------------------------------------------------------------
# 3단계: 요약 (report) — 고른 기사마다 하나씩 동시에 실행된다 (Send)
# ---------------------------------------------------------------
class Draft(BaseModel):
    headline: str = Field(description="카드 제목. 한국어 30자 안팎")
    summary: str = Field(description="근거 원문에 있는 내용만 한국어 1~2문장으로 정리")
    why: str = Field(description="서울 대중교통 출퇴근자에게 어떤 의미인지(무엇을 하면 좋은지) 한국어 한 문장. "
                                 "해석·조언은 되지만 근거에 없는 숫자·날짜·노선·역·기관 이름은 쓰지 않는다")
    evidence: list[str] = Field(description="summary와 why의 근거가 된 원문 구절을 글자 그대로 복사 (1~3개, 각 60자 이내)")


WRITER_SYSTEM = (
    "너는 서울 출퇴근자를 위한 아침 교통 뉴스레터 기자다. 주어진 근거 원문만 읽고 카드 한 장을 쓴다.\n"
    "- 모든 칸은 한국어로 쓴다.\n"
    "- headline과 summary에는 근거 원문에 있는 사실만 쓴다. 날짜·시간·노선 번호는 원문 그대로 옮긴다.\n"
    "- why에는 독자가 이 소식으로 무엇을 하면 좋은지 한 문장으로 쓴다 (예: 그날은 다른 노선을 확인하세요). "
    "근거에 없는 새 사실은 절대 덧붙이지 않는다.\n"
    "- evidence에는 원문 구절을 한 글자도 바꾸지 않고 복사한다."
)


def draft(item: dict, feedback: str | None = None) -> dict:
    """기사 하나로 카드(headline, summary, why, evidence)를 쓴다. feedback이 있으면 고쳐 쓴다."""
    user = (f"제목: {item['title']}\n출처: {item['source']}\n올린 시각: {item['at'][:16]}\n\n"
            f"근거 원문:\n{item['summary']}")
    if feedback:
        user += f"\n\n먼저 쓴 카드가 검수에서 떨어졌다. 문제: {feedback}\n문제를 고쳐서 다시 써라."
    return ask_llm(WRITER_SYSTEM, user, Draft).model_dump()


def route_after_select(state: State):
    """고른 기사가 있으면 기사마다 report를 하나씩 띄우고, 0건이면 바로 publish로 간다."""
    if not state["picked"]:
        return "publish"
    return [Send("report", {"mode": state["mode"], "item": item}) for item in state["picked"]]


def report(payload: dict) -> dict:
    """Send로 받은 기사 한 건을 요약한다. (payload = {"mode", "item"})"""
    item = payload["item"]
    title = item["title"][:35]
    if payload["mode"] != "traffic":
        return {"drafted": [], "log": say("report", "청약 모드 요약은 아직 만들지 않음")}
    if len(item["summary"]) < MIN_SUMMARY:  # 근거가 너무 짧으면 지어낼 위험이 있어 뺀다
        return {"drafted": [], "log": say("report", f"제외: {title} — 근거 글이 {len(item['summary'])}자뿐 "
                                                   f"(기준 {MIN_SUMMARY}자)")}
    try:
        card = draft(item)
    except Exception as e:  # 한 기사가 실패해도 다른 기사는 계속
        return {"drafted": [], "log": say("report", f"실패: {title} ({type(e).__name__}: {str(e)[:60]})")}
    return {"drafted": [{"item": item, "card": card}],
            "log": say("report", f"작성: {card['headline']}")}


# ---------------------------------------------------------------
# 4단계: 검수 (verify) — ① 코드 검사 ② LLM 검사, 떨어지면 한 번만 다시 쓰고 또 떨어지면 건너뜀
# ---------------------------------------------------------------
def squash(s: str) -> str:
    """띄어쓰기를 모두 없앤다. 원문에 구절이 들어 있는지 비교할 때 쓴다."""
    return re.sub(r"\s+", "", s or "")


def korean_ratio(s: str) -> float:
    """글자(한글+영어) 중 한글이 차지하는 비율. 숫자·기호는 세지 않는다."""
    letters = re.findall(r"[A-Za-z가-힣]", s)
    return len(re.findall(r"[가-힣]", s)) / len(letters) if letters else 1.0


COMMON_YEOK = ("지역", "구역", "영역", "전역", "권역", "광역", "해역", "일역")


def place_names(text: str) -> list[str]:
    """글 속의 역 이름(○○역)과 지하철 노선(○호선)을 찾는다. '지역·구역' 같은 보통 낱말은 뺀다."""
    names = re.findall(r"\d+호선", text)
    for m in re.findall(r"[가-힣]{2,8}역(?![할사])", text):
        if not m.endswith(COMMON_YEOK):
            names.append(m)
    return names


TIME_WORD = re.compile(r"[월화수목금토일]요일|주말|평일|내일|모레|다음\s?주|이번\s?주|다음\s?달|연장")


def time_words(text: str) -> list[str]:
    """요일, 주말, 내일, 다음 주, 연장처럼 '언제·얼마나'를 말하는 낱말을 찾는다."""
    return TIME_WORD.findall(text)


def time_word_in_source(word: str, source: str) -> bool:
    """원문에 같은 때가 적혀 있는지. 원문은 '(토)'처럼 줄여 쓰는 경우가 많아서 함께 인정한다."""
    if squash(word) in squash(source):
        return True
    if word.endswith("요일"):
        return f"({word[0]})" in source
    if word == "주말":
        return "(토)" in source or "(일)" in source
    if word == "평일":
        return any(f"({d})" in source for d in "월화수목금")
    return False


def code_check(item: dict, card: dict) -> list[str]:
    """LLM 없이 코드로 확인할 수 있는 것: 한국어인지, 숫자가 근거에 있는지, 근거 구절이 원문에 그대로 있는지."""
    problems = []
    source = item["title"] + " " + item["summary"]
    source_numbers = {str(int(n)) for n in re.findall(r"\d+", source)}
    for field in ("headline", "summary", "why"):
        text = card.get(field, "")
        if korean_ratio(text) < 0.5:
            problems.append(f"{field}가 한국어가 아님")
        for n in re.findall(r"\d+", text):
            n = str(int(n))
            # '26년'처럼 원문 '2026'을 줄여 쓴 경우는 통과시킨다
            if n not in source_numbers and not any(len(n) >= 2 and s.endswith(n) for s in source_numbers):
                problems.append(f"{field}에 근거에 없는 숫자 '{n}'")
        for name in place_names(text):
            if squash(name) not in squash(source):
                problems.append(f"{field}에 근거에 없는 이름 '{name}'")
        for word in time_words(text):
            if not time_word_in_source(word, source):
                problems.append(f"{field}에 근거에 없는 때·기간 '{word}'")
    if not card.get("evidence"):
        problems.append("근거 구절(evidence)이 없음")
    for quote in card.get("evidence", []):
        if squash(quote) not in squash(source):
            problems.append(f"근거 구절이 원문에 없음: '{quote[:30]}'")
    return problems


def quote_in_source(quote: str | None, source: str) -> bool:
    """근거 구절이 원문에 있는지. AI가 한두 글자 다르게 옮겨도 85% 이상 같으면 있다고 본다."""
    q = squash(quote)
    if not q:
        return False
    if q in source:
        return True
    n = len(q)
    best = max((difflib.SequenceMatcher(None, q, source[i:i + n]).ratio()
                for i in range(0, max(1, len(source) - n + 1))), default=0)
    return best >= 0.85


class Claim(BaseModel):
    field: str = Field(description="headline, summary, why 중 이 문장이 나온 칸")
    text: str = Field(description="카드에서 뽑은 문장 하나 (그대로)")
    kind: str = Field(description="'사실' 또는 '조언'. 무엇이 일어난다/바뀐다/어디가 어떻다는 주장은 '사실', "
                                  "'~를 확인하세요/~를 이용하세요' 같은 권유는 '조언'. "
                                  "단, 조언 안에 '~하니', '~라서'처럼 사실이 섞여 있으면 그 사실 부분을 따로 '사실'로 뽑는다")
    source_quote: str | None = Field(description="이 사실을 뒷받침하는 근거 원문 구절을 글자 그대로 복사. "
                                                 "원문에 없으면 null. 조언이면 null")
    supported: bool = Field(description="사실이면: 근거 원문이 이 내용을 그대로 말하고 있으면 true, "
                                        "원문에 없거나 더 부풀렸으면 false. 조언이면 true")


class Judgment(BaseModel):
    claims: list[Claim] = Field(description="카드 세 칸의 모든 문장을 빠짐없이 쪼개서 하나씩 확인")


JUDGE_SYSTEM = (
    "너는 깐깐한 뉴스레터 검수자다. 카드(headline, summary, why)의 문장을 하나도 빠짐없이 쪼개서 "
    "하나씩 근거 원문과 대조한다.\n"
    "- 원문에 없는 역·노선·장소·기관 이름, 숫자, 날짜, 기간, 운행 중단·무정차·연장 같은 사실은 supported=false다.\n"
    "- 원문보다 부풀린 말(일부 정류소인데 '모든 버스 중단')도 supported=false다.\n"
    "- 상식처럼 보여도 원문에 적혀 있지 않으면 supported=false다.\n"
    "- 말을 바꿔 쓰거나 날짜 형식을 바꾼 것(12. 19. → 12월 19일)은 문제가 아니다.\n"
    "- 사실이 들어 있지 않은 순수한 권유('다른 노선을 확인하세요')는 kind=조언이다.\n"
    "- '~하니', '~이므로', '~라서', '~어서' 앞부분은 이유로 든 '사실'이다. 반드시 따로 떼어 확인한다.\n\n"
    "예시) 원문: '3일(목) 공사로 2번 출구를 폐쇄합니다.'\n"
    "  why: '공사가 다음 주까지 계속되니 다른 출구를 이용하세요'\n"
    "  → {field: why, text: '공사가 다음 주까지 계속됨', kind: 사실, source_quote: null, supported: false}\n"
    "  → {field: why, text: '다른 출구를 이용하세요', kind: 조언, source_quote: null, supported: true}"
)


def llm_check(item: dict, card: dict) -> list[str]:
    """요약을 쓴 호출과 다른, 새 호출로 검사한다 (자기 글을 자기가 채점하지 않게).
    AI는 문장마다 '사실/조언'과 근거 구절만 적고, 합격·불합격은 코드가 정한다."""
    user = (f"[근거 원문]\n제목: {item['title']}\n{item['summary']}\n\n"
            f"[카드]\nheadline: {card['headline']}\nsummary: {card['summary']}\nwhy: {card['why']}")
    judged = ask_llm(JUDGE_SYSTEM, user, Judgment)
    if SHOW_CLAIMS:
        for c in judged.claims:
            print(f"      · [{c.field}/{c.kind}] {c.text[:40]} → 근거: {c.source_quote or '없음'}")
    source = squash(item["title"] + item["summary"])
    problems = []
    for c in judged.claims:
        if c.kind.strip() != "사실":
            continue
        quote_ok = quote_in_source(c.source_quote, source)
        if not c.supported or not quote_ok:  # AI가 '있다'고 해도 근거 구절이 원문에 없으면 불합격
            problems.append(f"{c.field}의 '{c.text[:40]}'는 근거 원문에 없음")
    if not judged.claims:
        problems.append("검수자가 문장을 하나도 확인하지 않음")
    return problems


def check(item: dict, card: dict) -> tuple[list[str], str]:
    """(문제 목록, 누가 찾았는지). 코드 검사에서 걸리면 LLM 검사는 하지 않는다 (비용 절약)."""
    problems = code_check(item, card)
    if problems:
        return problems, "코드 검사"
    return llm_check(item, card), "LLM 검사"


def verify(state: State) -> dict:
    if state["mode"] != "traffic":
        return {"verified": [], "rejected": [], "log": say("verify", "청약 모드 검수는 아직 만들지 않음")}

    verified, rejected = [], []
    log = say("verify", f"{len(state['drafted'])}건 검수 시작")
    for d in state["drafted"]:
        item, card = d["item"], d["card"]
        rewrites = 0
        while True:
            try:
                problems, by = check(item, card)
            except Exception as e:  # 검수 자체가 실패하면 확인 못 한 글은 내보내지 않는다
                problems, by = [f"검수 호출 실패 ({type(e).__name__})"], "시스템"
            if not problems:
                note = f" (다시 써서 통과)" if rewrites else ""
                log += say("verify", f"✔ 통과{note}: {card['headline']}")
                verified.append({**item, **{f"card_{k}": v for k, v in card.items()}, "rewrites": rewrites})
                break
            log += say("verify", f"✘ 불합격 [{by}]: {card['headline']} — {' / '.join(problems)}")
            if rewrites >= MAX_REWRITE:
                log += say("verify", f"→ {MAX_REWRITE}번 다시 써도 떨어져서 건너뜀 (발행은 계속)")
                rejected.append({"title": item["title"], "headline": card["headline"], "problems": problems})
                break
            rewrites += 1
            try:
                card = draft(item, feedback=" / ".join(problems))
                log += say("verify", f"→ 문제를 알려 주고 다시 씀: {card['headline']}")
            except Exception as e:
                log += say("verify", f"→ 다시 쓰기 실패 ({type(e).__name__}), 건너뜀")
                rejected.append({"title": item["title"], "headline": card["headline"], "problems": problems})
                break
    log += say("verify", f"검수 결과: 통과 {len(verified)}건, 탈락 {len(rejected)}건")
    return {"verified": verified, "rejected": rejected, "log": log}


# ---------------------------------------------------------------
# 5단계: 발행 (publish) — Gmail로 HTML 메일. DRY_RUN이 정확히 "0"일 때만 진짜로 보낸다
# ---------------------------------------------------------------
SOURCE_COLORS = {"TOPIS 교통정보센터": "#1565c0", "서울시 교통 누리집": "#2e7d32", "티머니": "#ef6c00"}


def build_email(items: list[dict]) -> tuple[str, str, str]:
    """(제목, HTML 본문, 글자 본문)을 만든다."""
    today = datetime.now(KST)
    weekday = "월화수목금토일"[today.weekday()]
    date_text = f"{today.month}월 {today.day}일({weekday})"
    e = html.escape
    if items:
        subject = f"[출근길 교통 브리핑] {date_text} · {len(items)}건"
    else:
        subject = f"[출근길 교통 브리핑] {date_text} · 오늘은 새 소식이 없습니다"

    cards, lines = [], [subject, ""]
    for i, it in enumerate(items, 1):
        color = SOURCE_COLORS.get(it["source"], "#555")
        cards.append(f"""
<div style="border:1px solid #e0e0e0;border-radius:10px;padding:16px 18px;margin:0 0 14px;background:#fff">
  <div style="font-size:12px;color:#fff;background:{color};display:inline-block;padding:2px 8px;border-radius:10px">{e(it['source'])}</div>
  <span style="font-size:12px;color:#888;margin-left:6px">{e(it['at'][:10])}</span>
  <h2 style="font-size:17px;margin:10px 0 6px;color:#222">{i}. {e(it['card_headline'])}</h2>
  <p style="font-size:14px;line-height:1.6;margin:0 0 10px;color:#333">{e(it['card_summary'])}</p>
  <div style="font-size:14px;line-height:1.5;background:#fff8e1;border-left:4px solid #ffb300;padding:8px 10px;color:#5d4037">
    💡 <b>출근길 포인트</b> · {e(it['card_why'])}</div>
  <p style="font-size:12px;margin:10px 0 0"><a href="{e(it['link'])}" style="color:{color}">원문 보기</a>
    <span style="color:#999"> · 출처: {e(it['source'])}</span></p>
</div>""")
        lines += [f"{i}. {it['card_headline']} ({it['source']})", f"   {it['card_summary']}",
                  f"   💡 {it['card_why']}", f"   원문: {it['link']}", ""]
    if not items:
        cards.append('<div style="padding:24px;text-align:center;color:#666;background:#fff;border-radius:10px">'
                     "오늘은 출근길에 영향을 줄 새 소식이 없습니다.<br>평소처럼 출발하세요! 🚌🚇</div>")
        lines.append("오늘은 출근길에 영향을 줄 새 소식이 없습니다.")

    footer = ("서울시 교통분야 누리집(공공누리 제4유형), 서울시 교통정보센터 TOPIS, 티머니 공지를 "
              "AI가 요약하고 자동 검수한 개인 뉴스레터입니다. 정확한 내용은 원문에서 확인하세요.")
    body = f"""<!DOCTYPE html><html><body style="margin:0;background:#f4f6f8;font-family:'Malgun Gothic',sans-serif">
<div style="max-width:600px;margin:0 auto;padding:20px">
  <h1 style="font-size:20px;margin:0 0 4px">🚇 출근길 교통 브리핑</h1>
  <p style="font-size:13px;color:#666;margin:0 0 16px">{date_text} · 서울 버스·지하철·교통카드 소식</p>
  {''.join(cards)}
  <p style="font-size:11px;color:#999;line-height:1.5">{e(footer)}</p>
</div></body></html>"""
    lines += ["", footer]
    return subject, body, "\n".join(lines)


def send_email(subject: str, body_html: str, body_text: str) -> int:
    """Gmail로 보낸다. 받는 사람 수를 돌려준다. 설정이 빠졌으면 오류를 낸다."""
    sender = os.getenv("GMAIL_ADDRESS", "").strip()
    password = os.getenv("GMAIL_APP_PASSWORD", "").replace(" ", "")  # 앱 비밀번호의 띄어쓰기는 지움
    to = [a.strip() for a in os.getenv("MAIL_TO", "").split(",") if a.strip()]
    missing = [k for k, v in {"GMAIL_ADDRESS": sender, "GMAIL_APP_PASSWORD": password, "MAIL_TO": to}.items() if not v]
    if missing:
        raise ValueError(f".env에 값이 없음: {', '.join(missing)}")
    msg = MIMEMultipart("alternative")
    msg["Subject"], msg["From"], msg["To"] = subject, sender, ", ".join(to)
    msg.attach(MIMEText(body_text, "plain", "utf-8"))
    msg.attach(MIMEText(body_html, "html", "utf-8"))
    with smtplib.SMTP_SSL("smtp.gmail.com", 465, timeout=30) as smtp:
        smtp.login(sender, password)
        smtp.sendmail(sender, to, msg.as_string())
    return len(to)


def publish(state: State) -> dict:
    if state["mode"] != "traffic":
        return {"log": say("publish", "청약 모드 발행은 아직 만들지 않음")}

    items = state["verified"]
    subject, body_html, body_text = build_email(items)
    Path("out").mkdir(exist_ok=True)
    preview = Path("out") / f"{datetime.now(KST):%Y-%m-%d_%H%M}_traffic.html"
    preview.write_text(body_html, encoding="utf-8")
    log = say("publish", f"메일 준비: '{subject}' (미리보기: {preview})")

    if os.getenv("DRY_RUN", "").strip() != "0":
        print("\n" + "-" * 60 + "\n" + body_text + "\n" + "-" * 60)
        return {"log": log + say("publish", "시험 실행(DRY_RUN≠0): 보내지 않음. 미리보기 파일을 브라우저로 열어 보세요")}
    try:
        n = send_email(subject, body_html, body_text)
        log += say("publish", f"발송 완료: 기사 {len(items)}건을 {n}명에게 보냄")
    except Exception as ex:  # 보내기 실패는 숨기지 않고 기록한다 (main에서 실패 신호로 끝냄)
        log += say("publish", f"발송 실패 ({type(ex).__name__}: {str(ex)[:100]})")
    return {"log": log}


# ---------------------------------------------------------------
# 그래프: 노드를 줄로 잇는다
# ---------------------------------------------------------------
def build_graph():
    g = StateGraph(State)
    g.add_node("collect", collect)
    g.add_node("select", select)
    g.add_node("report", report)
    g.add_node("verify", verify)
    g.add_node("publish", publish)

    g.add_edge(START, "collect")
    g.add_edge("collect", "select")
    # 고른 기사 수만큼 report를 동시에 띄우고, 0건이면 publish로 바로 간다
    g.add_conditional_edges("select", route_after_select, ["report", "publish"])
    g.add_edge("report", "verify")   # report가 모두 끝나면 verify가 한 번 실행된다
    g.add_edge("verify", "publish")
    g.add_edge("publish", END)
    return g.compile()


def save_log(mode: str, lines: list[str], tag: str = "") -> Path:
    """실행 기록을 runs/YYYY-MM-DD_HHMM_<mode>.log 로 저장한다."""
    Path("runs").mkdir(exist_ok=True)
    path = Path("runs") / f"{datetime.now(KST):%Y-%m-%d_%H%M}_{mode}{tag}.log"
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return path


# ---------------------------------------------------------------
# 검수 시험: 일부러 틀린 요약을 넣어서 실제로 걸러 내는지 확인한다
# ---------------------------------------------------------------
TEST_ITEM = {
    "title": "12.19.(토) 여의도 집회에 따른 버스정류소 폐쇄 안내 (검수 시험용 예시)",
    "url": "test", "link": TOPIS_PUBLIC_LIST_URL, "source": "TOPIS 교통정보센터", "at": "2026-12-18T05:27",
    "summary": ("12월 19일(토) 여의도 집회로 인하여 버스정류장(19-133)이 폐쇄될 예정입니다. "
                "해당 정류장을 지나는 5615, 5618, 162번 버스는 무정차 및 우회 운행합니다. "
                "이용에 참고하시기 바랍니다."),
}
TEST_CARDS = {
    "정상 요약": {
        "headline": "19일 여의도 집회로 버스정류장 폐쇄",
        "summary": "12월 19일 여의도 집회로 버스정류장(19-133)이 폐쇄되고, 5615·5618·162번은 무정차·우회 운행합니다.",
        "why": "토요일에 여의도에서 이 버스를 타신다면 다른 정류장이나 지하철을 미리 확인하세요.",
        "evidence": ["5615, 5618, 162번 버스는 무정차 및 우회 운행합니다"],
    },
    "숫자를 지어낸 요약": {
        "headline": "19일 여의도 집회로 버스정류장 폐쇄",
        "summary": "12월 19일 여의도 집회로 버스정류장이 폐쇄되고, 5615·5618·162·753번이 우회합니다.",
        "why": "주말에 여의도를 지나신다면 다른 경로를 확인하세요.",
        "evidence": ["5615, 5618, 162번 버스는 무정차 및 우회 운행합니다"],
    },
    "없는 역 이름을 지어낸 why": {
        "headline": "19일 여의도 집회로 버스정류장 폐쇄",
        "summary": "12월 19일 여의도 집회로 버스정류장(19-133)이 폐쇄되고, 5615·5618·162번은 무정차·우회 운행합니다.",
        "why": "여의도역 지하철도 같은 날 무정차 통과하니 국회의사당역을 이용하세요.",
        "evidence": ["5615, 5618, 162번 버스는 무정차 및 우회 운행합니다"],
    },
    "기간을 지어낸 why": {
        "headline": "19일 여의도 집회로 버스정류장 폐쇄",
        "summary": "12월 19일 여의도 집회로 버스정류장(19-133)이 폐쇄되고, 5615·5618·162번은 무정차·우회 운행합니다.",
        "why": "정류장 폐쇄가 일요일까지 이어지니 주말 내내 다른 정류장을 이용하세요.",
        "evidence": ["5615, 5618, 162번 버스는 무정차 및 우회 운행합니다"],
    },
    "부풀린 why (코드로는 못 잡음)": {
        "headline": "19일 여의도 집회로 버스정류장 폐쇄",
        "summary": "12월 19일 여의도 집회로 버스정류장(19-133)이 폐쇄되고, 5615·5618·162번은 무정차·우회 운행합니다.",
        "why": "여의도를 지나는 모든 버스가 멈추니 그날은 지하철만 이용하세요.",
        "evidence": ["5615, 5618, 162번 버스는 무정차 및 우회 운행합니다"],
    },
}


def test_verify() -> None:
    global SHOW_CLAIMS
    SHOW_CLAIMS = True
    log = say("test", "검수 시험 시작: 같은 근거 원문에 정상 요약 1개와 틀린 요약 4개를 넣음")
    for name, card in TEST_CARDS.items():
        problems, by = check(TEST_ITEM, card)
        result = "✔ 통과" if not problems else f"✘ 불합격 [{by}] — {' / '.join(problems)}"
        log += say("test", f"{name}: {result}")

    # 떨어진 요약을 실제 검수 노드에 넣어서, 다시 쓰기 → 재검수 → (또 떨어지면 건너뛰기)가 동작하는지 본다
    SHOW_CLAIMS = False
    log += say("test", "실패 처리 시험: 부풀린 요약을 verify 노드에 넣음 (문제를 알려 주고 1번 다시 쓰게 함)")
    bad = TEST_CARDS["부풀린 why (코드로는 못 잡음)"]
    result = verify({"mode": "traffic", "drafted": [{"item": TEST_ITEM, "card": dict(bad)}]})
    log += [line.replace("[verify]", "[test/verify]") for line in result["log"]]
    if result["verified"]:
        v = result["verified"][0]
        log += say("test", f"다시 쓴 why: {v['card_why']}")
    path = save_log("traffic", log, tag="_verifytest")
    print(f"=== 검수 시험 끝, 저장 위치 {path} ===")


def main():
    parser = argparse.ArgumentParser(description="뉴스레터 에이전트")
    parser.add_argument("--mode", choices=["traffic", "housing"], required=True)
    parser.add_argument("--hours", type=int, default=24, help="최근 몇 시간 안의 글을 모을지")
    parser.add_argument("--show-graph", action="store_true", help="그래프 그림(Mermaid)을 출력")
    parser.add_argument("--test-verify", action="store_true", help="검수가 틀린 요약을 거르는지 시험")
    args = parser.parse_args()

    if args.test_verify:
        test_verify()
        return

    graph = build_graph()
    if args.show_graph:
        print(graph.get_graph().draw_mermaid())

    print(f"=== {args.mode} 모드 시작 (DRY_RUN={os.getenv('DRY_RUN', '없음')}) ===")
    result = graph.invoke({
        "mode": args.mode, "hours": args.hours,
        "collected": [], "picked": [], "drafted": [],
        "verified": [], "rejected": [], "log": [],
    })
    path = save_log(args.mode, result["log"])
    print(f"=== 끝: log {len(result['log'])}줄, 저장 위치 {path} ===")
    # 메일 발송에 실패했으면 '실패'로 끝내서 GitHub Actions 화면이 빨갛게 보이게 한다 (조용한 고장 막기)
    if any("[publish] 발송 실패" in line for line in result["log"]):
        sys.exit(1)


if __name__ == "__main__":
    main()
