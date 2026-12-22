# 프로젝트: 나만의 뉴스레터 에이전트 (서울 교통 + SH 청약)

모두의연구소(MODULABS) "에이전트 팀 꾸리기" 과정의 [실습 프로젝트] 과제다.
LangGraph로 수집 → 선별 → 요약 → 검수 → 발행 다섯 노드를 잇는 뉴스레터 에이전트를 만든다.

## 사용자에 대해 (가장 중요)

- 사용자는 개발을 **완전히 처음** 하는 사람이다. 터미널, 가상환경, Git도 낯설다.
- 설명은 유치원생도 이해할 수 있게, 비유를 써서 짧게 한다.
- 영어 용어는 처음 나올 때 `단어[발음/뜻]` 형식으로 쓴다. 예: `node[노드/마디]`, `scraping[스크래핑/화면 긁어오기]`
- 한 번에 한 단계만 만든다. 만들 때마다 **실행해서 결과를 보여 주고**, 무엇이 됐는지 쉬운 말로 설명한 뒤 다음 단계로 간다.
- 명령어를 실행해야 할 때는 무엇을 하는 명령인지 한 줄로 먼저 말한다.
- 오류가 나면 무엇이 문제인지 쉬운 말로 설명하고, 직접 고친다.

## 독자와 목표

뉴스레터는 **두 종류(모드)** 이고, 그래프 구조와 노드 다섯 개는 함께 쓴다. 모드에 따라 소스·선별 기준·요약 칸·실행 주기만 바뀐다.

| 모드 | 독자 문장 | 실행 주기 |
|---|---|---|
| `traffic` (1차, 과제 제출용) | 나는 서울에서 대중교통으로 출퇴근하는 사람에게 버스·지하철·교통카드 소식을 매일 아침 7시에 보낸다. 독자는 이 소식을 보고 출근길을 미리 바꾸거나 교통카드 혜택을 챙길 수 있다. | 매일 07:00 KST |
| `housing` (2차, 추가) | 나는 서울에 사는 만 19~39세 무주택 청년에게 SH 임대주택 모집공고·당첨자 발표와 청년 주거비 지원 소식을 새 소식이 뜰 때마다 보낸다. 독자는 이 소식을 보고 신청할지 바로 정할 수 있다. | 30분마다 확인, 새 공고가 있을 때만 발송 |

**LH 공고는 쓰지 않는다.** API 키가 필요한 소스도 쓰지 않는다. 키는 OpenAI와 Gmail 앱 비밀번호만 쓴다.

## 소스 (전부 API 키 없음)

| 모드 | 소스 | 방법 | 상태 |
|---|---|---|---|
| traffic | 서울시 교통분야 누리집 `https://news.seoul.go.kr/traffic` | RSS (피드 주소는 직접 찾아 확인. 예: `/traffic/feed`) | 확인됨 |
| traffic | 서울시 교통정보센터 TOPIS 공지사항 `https://topis.seoul.go.kr/notice/openNoticeList.do` (목록 JSON: `POST /notice/selectNoticeList.do`) | scraping | 확인됨 (2026-12-21). 서울교통공사 대신 채택: 서울교통공사 긴급 공지도 `[서울교통공사]` 표시로 함께 올라옴 |
| traffic | 티머니 공지사항 `https://pay.tmoney.co.kr/ncs/pct/comm/ReadNtcMttrNewsList.dev` | scraping | 확인됨 (2026-12-21). 상세: `ReadNtcMttrNews.dev?ntcSno=<번호>` |
| ~~traffic~~ | ~~서울교통공사 홈페이지 공지사항~~ | - | 제외: 사이트가 연결을 끊어 robots.txt·약관 확인 불가 (`docs/source_check.md`) |
| housing | ~~SH 공고 게시판 `https://www.i-sh.co.kr`~~ | - | **제외**: robots.txt가 ClaudeBot·GPTBot 등 AI 수집기를 막음. 메일의 '원문 보기' 링크로만 씀 |
| housing | 서울주거포털 SH 공공임대 목록 `https://housing.seoul.go.kr/site/main/sh/publicLease/list` | scraping | 채택 (robots.txt `Allow: /`, 서버가 표로 바로 줌) |
| housing | 서울주거포털 공지사항 `https://housing.seoul.go.kr/site/main/board/notice/list` | scraping | 채택 (청년월세·이자지원 등 청년 주거비 소식) |
| housing | 청년몽땅정보통 SH 공공임대 `https://youth.seoul.go.kr/api/sh/list.do?key=2309250014` | scraping | 예비 소스 (서울주거포털과 같은 공고, robots.txt 없음, 대기 화면이 뜨면 실패로 기록하고 넘어감) |

규칙:
- scraping 전에 그 사이트의 `robots.txt`와 이용약관에서 자동 수집이 허용되는지 확인하고, 결과를 `docs/source_check.md`에 적는다. 막혀 있으면 그 소스는 빼고 사용자에게 대체 후보를 제안한다.
- 요청에는 알아볼 수 있는 User-Agent를 붙이고, 같은 사이트에 연달아 요청할 때는 1초 이상 쉰다.
- 새 소스는 길이만 재지 말고, 실제로 받은 값을 몇 건 출력해서 사람이 읽어 보게 한다.
- 가져온 원문은 요약의 근거로만 쓰고 그대로 옮겨 발행하지 않는다. 첨부파일(PDF, HWP)은 받지 않는다.

## 데이터 모양

모든 소스의 글은 처음에 같은 모양으로 맞춘다.

```
{"title", "url", "source", "at"(ISO 시각, KST), "summary"(근거로 쓸 소개 글/본문 일부)}
```

- 같은 글 거르기: traffic은 URL(utm_ 꼬리표 제거) 기준, housing은 세 곳이 같은 SH 공고를 보여 주므로 **공고 제목(공백·괄호 정리) + 공고일** 기준.
- housing의 SH 공고 목록은 상세 페이지가 없어서, 목록의 칸(청약유형·공고명·공고게시일·발표일·모집상태·담당부서)을 근거 글로 쓴다. 근거에 없는 자격·금액은 지어내지 않고 '공고문에서 확인하세요'라고 쓴다. 공지사항은 상세 페이지 본문을 가져온다.

## 그래프 구조

```
collect → select → report(Send로 기사마다 동시 실행) → verify → publish
                 ↘ (고른 기사 0건이면) ───────────────→ publish
```

State 칸: `mode`, `hours`, `collected`, `picked`, `drafted`(리듀서로 합침), `verified`, `rejected`, `log`(리듀서로 합침)

| 노드 | traffic | housing |
|---|---|---|
| collect | 최근 24시간, 소스 하나가 실패해도 계속, 실패한 소스 이름은 log에 남김 | 이미 보낸 공고(`state/seen.json`)는 제외 |
| select | 기사를 **한 번에 비교**해서 3~5건. 고른 이유와 탈락 이유를 모두 log에 남김 | 공고마다 **한 건씩 점수**(독자 조건에 맞는지: 서울, 청년·1인 가구, 무주택). 기준 점수 이상만 통과. 점수와 이유를 log에 남김 |
| report | 칸: `headline`, `summary`, `why`, `evidence`(근거 문장) | 칸: `headline`, `who`(신청 대상), `period`(신청 기간), `summary`, `why`, `evidence` |
| verify | ① 코드 검사: 날짜·금액·숫자가 근거에 있는지, 한글로 썼는지 ② LLM 검사(쓴 호출과 다른 호출): 근거에 없는 사실이 있는지. 번역·단위 변환은 문제 아님. 떨어지면 이유를 알려 주고 **한 번만** 다시 쓰고, 또 떨어지면 건너뜀. 검수 실패로 실행이 멈추면 안 됨 | 같음. 단, `period`의 날짜는 근거 원문에 그대로 있어야 함 |
| publish | Gmail SMTP로 HTML 메일 발송. 소식이 없어도 "오늘은 새 소식이 없습니다" 메일을 보냄 | 새 공고가 있을 때만 발송. 보낸 공고는 `state/seen.json`에 기록 |

- 선별 기준 문장은 코드 맨 위에 상수로 둔다 (`TRAFFIC_CRITERIA`, `HOUSING_CRITERIA`). 과제에서 "기준을 문장으로 정의"해야 하기 때문이다.
- 실행 기록(log)은 화면에 출력하고 `runs/YYYY-MM-DD_HHMM_<mode>.log`에도 저장한다. REPORT.md의 "실행 기록"에 쓴다.

## 기술 규칙

- Python 3.12. 라이브러리: `langgraph`, `openai`, `pydantic`, `requests`, `feedparser`, `beautifulsoup4`, `python-dotenv` (필요하면 `trafilatura`)
- LLM 답은 pydantic으로 칸을 정한 구조화된 출력으로 받는다.
- 모델 이름은 환경 변수 `OPENAI_MODEL`에서 읽는다. 기본값은 사용자에게 물어서 정한다.
- 실행: `python newsletter.py --mode traffic` / `python newsletter.py --mode housing`
- 환경 변수 (`.env`에 두고 코드에 절대 적지 않음):
  `OPENAI_API_KEY`, `OPENAI_MODEL`, `GMAIL_ADDRESS`, `GMAIL_APP_PASSWORD`, `MAIL_TO`, `DRY_RUN`
- `DRY_RUN`이 정확히 `0`일 때만 실제로 메일을 보낸다. 값이 없거나 다른 값이면 보낼 내용만 출력한다.
- `.env`, `runs/`의 비밀 값은 Git에 올리지 않는다. `.gitignore`와 `.env.example`을 만든다.
- 사용자가 API 키나 비밀번호를 대화창에 붙여 넣으면, 쓰지 말고 `.env`에 직접 넣으라고 안내한다.

## 과제 제출물

GitHub 저장소: `newsletter.py`, `requirements.txt`, `REPORT.md` (+ `.github/workflows/`는 선택)

REPORT.md 여섯 항목:
1. 분야와 독자
2. 소스 채택표 (검토한 소스, 채택/제외 이유, 받은 요약만 쓸지 원문을 가져올지와 이유. LH 제외, API 키 소스 제외 이유 포함)
3. 선별 방법 (기준 문장, 방법과 이유, 점수·탈락 이유 기록)
4. 전체 구조도 (Mermaid)
5. 실행 기록 (실제 발송된 메일 캡처, 검수 결과, 검수에 떨어진 요약을 처리한 기록)
6. 회고

채점 기준 (각 1점, 하나라도 빠지면 0점):
- 수집~발행이 오류 없이 한 번에 실행되고, 실제 발송 화면이 REPORT.md에 있다.
- 요약에 독자에게 주는 의미(인사이트)가 있고, 근거에 없는 내용을 찾는 검수와 실패 시 대안(다시 쓰기/건너뛰기)이 있다.
- 3개 이상 소스에서 모으고 채택 이유를 밝혔으며, 선별 기준을 문장으로 정의하고 그 근거(점수, 탈락 이유)를 남겼다.
