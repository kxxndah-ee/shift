"""
scripts/backfill_date_gaps.py
=============================
DB(media_tracker.db)의 2020~2026년 공백 기간 및 최근 누락 구간(2026-11-17~12-04)을
한국기자협회보(sec_no=63, 전 기간 언론사 인사 아카이브), 연합뉴스, 중앙일보, 뉴스1,
네이버 뉴스 API에서 전수 탐색하여 미수집 공식 [인사]/<인사> 기사를 보강 적재합니다.
"""

import os
import sys
import re
import html
import time
import datetime
import urllib3
from typing import Dict, List, Any, Set, Tuple
from concurrent.futures import ThreadPoolExecutor, as_completed

import requests
from bs4 import BeautifulSoup

urllib3.disable_warnings()

try:
    sys.stdout.reconfigure(encoding="utf-8")
except Exception:
    pass

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

from data_pipeline import (
    MediaDatabase,
    PersonnelTrackerEngine,
    PersonnelRegexParser,
    OnlineNewsTracker,
    is_media_organization,
    is_excluded_department,
    is_personnel_article_title,
    normalize_media_name,
    KNOWN_MEDIA_NAMES,
    STOPWORDS,
)

TODAY_KST = (datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(hours=9)).strftime("%Y-%m-%d")
MIN_YEAR_BACKFILL = "2020-01-01"
RECENT_CUTOFF = "2026-11-15"

MEDIA_TITLE_HINTS = [
    "일보", "신문", "방송", "뉴스", "통신", "미디어", "경제", "타임스", "타임즈",
    "헤럴드", "투데이", "데일리", "리뷰", "저널", "포스트", "매거진", "TV", "KBS",
    "MBC", "SBS", "YTN", "JTBC", "MBN", "채널A", "CBS", "BBS", "EBS", "OBS",
    "기자협회", "언론", "더벨", "딜사이트", "블로터", "디지털", "비즈", "이데일리",
    "머니", "시사", "프레시안", "오마이", "노컷", "뉴시스", "뉴스1", "연합",
]

NON_PERSONNEL_NOISE = [
    "부고", "[부고]", "<부고>", "별세", "발인", "빈소", "화촉", "결혼",
    "기자상", "언론상", "기자연수", "수상", "출판", "신간",
]


def load_naver_keys() -> Tuple[str, str]:
    cid = os.environ.get("NAVER_CLIENT_ID") or OnlineNewsTracker.DEFAULT_NAVER_CLIENT_ID
    csec = os.environ.get("NAVER_CLIENT_SECRET") or OnlineNewsTracker.DEFAULT_NAVER_CLIENT_SECRET
    secrets_path = os.path.join(PROJECT_ROOT, ".streamlit", "secrets.toml")
    if os.path.exists(secrets_path):
        try:
            txt = open(secrets_path, encoding="utf-8").read()
            m1 = re.search(r'naver_client_id\s*=\s*"([^"]+)"', txt)
            m2 = re.search(r'naver_client_secret\s*=\s*"([^"]+)"', txt)
            if m1 and m1.group(1):
                cid = m1.group(1)
            if m2 and m2.group(1):
                csec = m2.group(1)
        except Exception:
            pass
    return cid, csec


def is_media_title(title: str) -> bool:
    if not title:
        return False
    if any(n in title for n in NON_PERSONNEL_NOISE):
        return False
    if any(km in title for km in KNOWN_MEDIA_NAMES):
        return True
    return any(h in title for h in MEDIA_TITLE_HINTS)


def fetch_journalist_list_page(page: int, polite_delay: float = 0.0) -> List[Dict[str, Any]]:
    url = f"https://www.journalist.or.kr/news/section_list_all.html?sec_no=63&page={page}"
    arts: List[Dict[str, Any]] = []
    for attempt in range(2):
        try:
            if polite_delay > 0:
                time.sleep(polite_delay)
            r = requests.get(url, headers=OnlineNewsTracker.HEADERS, timeout=8, verify=False)
            if r.status_code == 403 and attempt == 0:
                time.sleep(2.5)
                continue
            if r.status_code != 200:
                return arts
            soup = BeautifulSoup(r.content, "html.parser")
            seen_local: Set[str] = set()
            for a_el in soup.find_all("a", href=True):
                href = a_el["href"]
                if "article.html?no=" not in href:
                    continue
                title = html.unescape(a_el.get_text(strip=True))
                if not title or len(title) < 4:
                    continue
                if any(bg in title for bg in NON_PERSONNEL_NOISE):
                    continue
                m_no = re.search(r"no=(\d+)", href)
                if not m_no:
                    continue
                full_url = f"https://www.journalist.or.kr/news/article.html?no={m_no.group(1)}"
                if full_url in seen_local:
                    continue
                if not is_personnel_article_title(title, url=full_url):
                    continue
                seen_local.add(full_url)
                date_text = ""
                parent = a_el.find_parent(["li", "div", "tr"])
                if parent:
                    m_dt = re.search(r"(20\d{2})\.(\d{2})\.(\d{2})", parent.get_text(" "))
                    if m_dt:
                        date_text = f"{m_dt.group(1)}-{m_dt.group(2)}-{m_dt.group(3)}"
                arts.append({
                    "title": title,
                    "url": full_url,
                    "media": "한국기자협회",
                    "date_text": date_text,
                    "source": "journalist",
                })
            break
        except Exception:
            break
    return arts


def is_valid_record(r: Dict[str, Any]) -> bool:
    pub_date = str(r.get("pub_date", "")).strip()[:10]
    if not re.match(r"^\d{4}-\d{2}-\d{2}$", pub_date):
        return False
    if pub_date < MIN_YEAR_BACKFILL or pub_date > TODAY_KST:
        return False
    m_norm = normalize_media_name(r.get("media", ""))
    if not m_norm or not is_media_organization(m_norm):
        return False
    if m_norm.endswith(("부문", "본부", "편집국", "보도국")):
        return False
    if is_excluded_department(r.get("dept", "")):
        return False
    nm = PersonnelRegexParser.clean_name(r.get("name", ""))
    if not nm or len(nm) < 2 or nm in STOPWORDS:
        return False
    if not re.match(r"^[가-힣]{2,4}$", nm):
        return False
    r["pub_date"] = pub_date
    r["media"] = m_norm
    r["name"] = nm
    return True


def main():
    t0 = time.time()
    db_path = os.path.join(PROJECT_ROOT, "media_tracker.db")
    db = MediaDatabase(db_path)
    cid, csec = load_naver_keys()

    with db.get_connection() as conn:
        c = conn.cursor()
        c.execute("SELECT COUNT(*), MAX(pub_date), COUNT(DISTINCT pub_date) FROM personnel_records")
        before_cnt, before_max, before_days = c.fetchone()
        c.execute("SELECT DISTINCT article_url FROM personnel_records WHERE article_url IS NOT NULL AND article_url != ''")
        known_urls: Set[str] = {row[0] for row in c.fetchall()}
        c.execute("SELECT pub_date, media, name, dept, rank_title FROM personnel_records")
        existing_keys: Set[Tuple[str, str, str, str, str]] = {tuple(row) for row in c.fetchall()}
        # 기존에 이미 URL이 있거나 날짜+매체 조합이 풍부한지 확인용
        c.execute("SELECT DISTINCT pub_date, media FROM personnel_records WHERE pub_date >= ?", (MIN_YEAR_BACKFILL,))
        existing_date_media: Set[Tuple[str, str]] = {tuple(row) for row in c.fetchall()}

    print(f"[Before] records={before_cnt:,}, max_date={before_max}, active_days={before_days}, known_urls={len(known_urls):,}")

    candidates: List[Dict[str, Any]] = []
    seen_urls: Set[str] = set()

    targeted = "--targeted" in sys.argv
    if targeted:
        j_pages = (
            list(range(1, 7))        # 2026-10-25 ~ 2026-12-04
            + list(range(13, 19))    # 2026-08
            + list(range(22, 33))    # 2026-04 ~ 2026-05
            + list(range(46, 59))    # 2025-08 ~ 2025-10
            + list(range(64, 73))    # 2025-05
            + list(range(225, 256))  # 2020-05 ~ 2020-08
        )
        list_workers = 2
        list_delay = 0.35
        print(f"\n--- [Step 1] 한국기자협회보(sec_no=63) 공백 집중 구간 스캔 ({len(j_pages)}p, 저속 안전 모드) ---")
    else:
        j_pages = list(range(1, 256))
        list_workers = 3
        list_delay = 0.25
        print("\n--- [Step 1] 한국기자협회보(sec_no=63) 2020~2026 전수 목록 스캔 (1~255p) ---")
    j_total = 0
    with ThreadPoolExecutor(max_workers=list_workers) as ex:
        futs = {ex.submit(fetch_journalist_list_page, pg, list_delay): pg for pg in j_pages}
        for fut in as_completed(futs):
            for a in fut.result():
                u = a["url"]
                if u in seen_urls or u in known_urls:
                    continue
                if a["date_text"] and a["date_text"] < MIN_YEAR_BACKFILL:
                    continue
                seen_urls.add(u)
                candidates.append(a)
                j_total += 1
    print(f"  한국기자협회보 미수집 신규 후보: {j_total}건")

    # 2. 연합뉴스 공식 인사 섹션 (1..25p -> 2026-10 ~ 2026-12-04)
    print("\n--- [Step 2] 연합뉴스 / 중앙일보 / 뉴스1 공식 인사 섹션 스캔 ---")
    yna_arts = OnlineNewsTracker.fetch_yonhap_personnel_section(max_pages=25, target_keyword="", seen_urls=seen_urls)
    yna_new = [a for a in yna_arts if a["url"] not in known_urls and is_media_title(a.get("title", ""))]
    print(f"  연합뉴스 신규 언론사 후보: {len(yna_new)}건 (전체 {len(yna_arts)}건 중)")
    candidates.extend(yna_new)

    ja_arts = OnlineNewsTracker.fetch_joongang_personnel_section(max_pages=12, target_keyword="", seen_urls=seen_urls)
    ja_new = [a for a in ja_arts if a["url"] not in known_urls and is_media_title(a.get("title", ""))]
    print(f"  중앙일보 신규 언론사 후보: {len(ja_new)}건 (전체 {len(ja_arts)}건 중)")
    candidates.extend(ja_new)

    n1_arts = OnlineNewsTracker.fetch_news1_personnel_section(max_pages=15, target_keyword="", seen_urls=seen_urls)
    n1_new = [a for a in n1_arts if a["url"] not in known_urls and is_media_title(a.get("title", ""))]
    print(f"  뉴스1 신규 언론사 후보: {len(n1_new)}건 (전체 {len(n1_arts)}건 중)")
    candidates.extend(n1_new)

    # 3. 네이버 뉴스 API (최근 구간 및 주요 언론사 인사 보완)
    print("\n--- [Step 3] 네이버 뉴스 API 최근 언론사 인사 수집 ---")
    naver_queries = [
        "[인사] 일보", "[인사] 신문", "[인사] 경제", "[인사] 방송",
        "[인사] 뉴스", "[인사] 투데이", "[인사] 데일리", "[인사] 타임스",
        "[인사] 미디어", "[인사] 헤럴드", "<인사> 일보", "<인사> 신문",
        "<인사> 경제", "<인사> 방송",
    ]
    naver_new = 0
    for q in naver_queries:
        try:
            arts = OnlineNewsTracker.search_online_articles(
                q, max_items=40, client_id=cid, client_secret=csec, full_history=False
            )
            for a in arts:
                u = a.get("url", "").strip()
                tit = a.get("title", "").strip()
                dt = a.get("date_text", "").strip()[:10]
                if not u or u in seen_urls or u in known_urls:
                    continue
                if not is_personnel_article_title(tit, url=u) or not is_media_title(tit):
                    continue
                if dt and dt < MIN_YEAR_BACKFILL:
                    continue
                seen_urls.add(u)
                candidates.append(a)
                naver_new += 1
        except Exception as e:
            print(f"  Naver query '{q}' error: {e}")
    print(f"  네이버 뉴스 API 신규 후보: {naver_new}건")

    print(f"\n--- [Step 4] 총 미수집 후보 {len(candidates)}건 본문 수집 및 파싱 ---")

    def fetch_and_parse(art: Dict[str, Any]) -> Tuple[List[Dict[str, Any]], bool]:
        url = art["url"]
        title = art.get("title", "")
        try:
            if "journalist.or.kr" in url:
                time.sleep(0.35)
            fetched = OnlineNewsTracker.fetch_full_text(url)
            body = fetched.get("text", "")
            pub_date = fetched.get("pub_date") or art.get("date_text") or ""
            pub_date = str(pub_date).strip()[:10]
            if not body or len(body) < 8 or not re.match(r"^\d{4}-\d{2}-\d{2}$", pub_date):
                return [], False
            if pub_date < MIN_YEAR_BACKFILL or pub_date > TODAY_KST:
                return [], False

            default_media = fetched.get("media") or art.get("media") or ""
            recs = PersonnelRegexParser.parse_article_text(
                article_text=body,
                default_media=default_media,
                article_title=title or fetched.get("title", ""),
                pub_date=pub_date,
                article_url=url,
            )
            valid = []
            for r in recs:
                if is_valid_record(r):
                    valid.append(r)
            return valid, True
        except Exception:
            return [], False

    raw_parsed: List[Dict[str, Any]] = []
    fetched_ok = 0
    done_cnt = 0
    total_cand = len(candidates)

    with ThreadPoolExecutor(max_workers=3 if targeted else 6) as ex:
        futs = [ex.submit(fetch_and_parse, a) for a in candidates]
        for fut in as_completed(futs):
            done_cnt += 1
            recs, ok = fut.result()
            if ok:
                fetched_ok += 1
            if recs:
                raw_parsed.extend(recs)
            if done_cnt % 250 == 0 or done_cnt == total_cand:
                print(f"  진행률: {done_cnt}/{total_cand} (본문성공={fetched_ok}, 추출레코드={len(raw_parsed)})")

    # 중복 제거 (기존 DB 키 + 배치 내 중복)
    new_records: List[Dict[str, Any]] = []
    batch_keys: Set[Tuple[str, str, str, str, str]] = set()
    for r in raw_parsed:
        key = (r["pub_date"], r["media"], r["name"], r.get("dept", ""), r.get("rank_title", ""))
        if key in existing_keys or key in batch_keys:
            continue
        batch_keys.add(key)
        new_records.append(r)

    print(f"\n--- [Step 5] 신규 유효 레코드 {len(new_records):,}건 DB 적재 및 클러스터링 ---")
    if new_records:
        engine = PersonnelTrackerEngine(db_path)
        res = engine.process_records(new_records, append=True)
        print(f"  엔진 처리 결과: {res}")

        # 시드 동기화
        dumped = db.dump_seed_data()
        print(f"  archive_seed.json.gz 동기화 완료: {dumped:,}건")
    else:
        print("  신규 적재할 레코드가 없습니다.")

    with db.get_connection() as conn:
        c = conn.cursor()
        c.execute("SELECT COUNT(*), MAX(pub_date), COUNT(DISTINCT pub_date) FROM personnel_records")
        after_cnt, after_max, after_days = c.fetchone()
        c.execute("SELECT COUNT(*) FROM reporters")
        rep_cnt = c.fetchone()[0]
        c.execute("SELECT COUNT(*) FROM job_changes")
        jc_cnt = c.fetchone()[0]

    elapsed = time.time() - t0
    print(
        f"\n[After] records={after_cnt:,} (+{after_cnt - before_cnt:,}), "
        f"max_date={after_max}, active_days={after_days} (+{after_days - before_days}), "
        f"reporters={rep_cnt:,}, job_changes={jc_cnt:,}, elapsed={elapsed:.1f}s"
    )


if __name__ == "__main__":
    main()
