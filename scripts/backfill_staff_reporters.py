"""
scripts/backfill_staff_reporters.py
===================================
개선된 PersonnelRegexParser(가운뎃점 나열형 인명, 괄호 복수 인명, 복합 직급 슬래시,
평기자 직급 보정, 인명 끝글자 비언론사 오인 방지)를 활용하여:
1) 로컬 media_personnel.db 의 raw_articles 전수 재파싱
2) 포털(Google News RSS / Daum News / Naver API) 및 한국기자협회보에서
   전체 주요 언론사의 평기자(기자·수습기자·취재기자·편집기자·사진기자·영상기자) 포함
   공식 [인사]/<인사> 기사를 집중 탐색·수집·적재하고 archive_seed.json.gz 를 동기화합니다.
"""

import os
import sys
import re
import time
import html
import sqlite3
import datetime
import urllib.parse
import xml.etree.ElementTree as ET
from collections import Counter
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import Any, Dict, List, Set, Tuple

import requests
import urllib3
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

NON_PERSONNEL_NOISE = [
    "부고", "[부고]", "<부고>", "별세", "발인", "빈소", "화촉", "결혼",
    "기자상", "언론상", "기자연수", "수상", "출판", "신간",
]

MAJOR_MEDIA_LIST = [
    "조선일보", "동아일보", "중앙일보", "한국일보", "경향신문", "한겨레", "국민일보",
    "서울신문", "세계일보", "문화일보", "매일경제", "한국경제", "서울경제", "헤럴드경제",
    "아시아경제", "파이낸셜뉴스", "머니투데이", "이데일리", "디지털타임스", "전자신문",
    "연합뉴스", "뉴스1", "뉴시스", "KBS", "MBC", "SBS", "YTN", "연합뉴스TV",
    "JTBC", "MBN", "채널A", "TV조선", "이투데이", "뉴스핌", "데일리안", "조선비즈",
    "딜사이트", "더벨", "부산일보", "국제신문", "아시아투데이", "이코노믹리뷰",
    "비즈워치", "블로터", "노컷뉴스", "프레시안", "미디어오늘", "한국경제TV",
]


def is_valid_record(r: Dict[str, Any]) -> bool:
    pub_date = str(r.get("pub_date", "")).strip()[:10]
    if not re.match(r"^\d{4}-\d{2}-\d{2}$", pub_date):
        return False
    if pub_date < "2000-01-01" or pub_date > TODAY_KST:
        return False
    art_title = str(r.get("article_title", "")).strip()
    if art_title and "인사" not in art_title:
        return False
    m_norm = normalize_media_name(r.get("media", ""))
    if not m_norm or not is_media_organization(m_norm):
        return False
    if m_norm in ("방송통신", "방송미디어통신", "방송통신심의", "한국신문잉크", "실시간뉴스", "교회연합신문") or m_norm.endswith(("부문", "본부", "편집국", "보도국", "위원회")):
        return False
    dept = str(r.get("dept", "")).strip()
    if len(dept) > 35 or is_excluded_department(dept):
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


def reparse_local_raw_articles(existing_keys: Set[Tuple[str, str, str, str, str]]) -> List[Dict[str, Any]]:
    raw_db = os.path.join(PROJECT_ROOT, "media_personnel.db")
    if not os.path.exists(raw_db):
        return []
    conn = sqlite3.connect(raw_db)
    cur = conn.cursor()
    rows = cur.execute("""
        SELECT article_id, media_source, title, content, publish_date, target_media, is_media_company
        FROM raw_articles
        WHERE content IS NOT NULL AND LENGTH(content) > 20
    """).fetchall()
    conn.close()

    recovered: List[Dict[str, Any]] = []
    seen_local: Set[Tuple[str, str, str, str, str]] = set()
    for art_id, src, title, content, pub_dt, target_med, is_mc in rows:
        if not title or any(n in title for n in NON_PERSONNEL_NOISE):
            continue
        if not is_personnel_article_title(title):
            continue
        dt = str(pub_dt or "").strip()[:10]
        if not re.match(r"^\d{4}-\d{2}-\d{2}$", dt):
            continue
        def_med = target_med if (target_med and is_media_organization(target_med)) else src
        recs = PersonnelRegexParser.parse_article_text(
            article_text=content,
            default_media=def_med or "",
            article_title=title,
            pub_date=dt,
            article_url=art_id if str(art_id).startswith("http") else "",
        )
        for r in recs:
            if not is_valid_record(r):
                continue
            key = (r["pub_date"], r["media"], r["name"], r.get("dept", ""), r.get("rank_title", ""))
            if key in existing_keys or key in seen_local:
                continue
            seen_local.add(key)
            recovered.append(r)
    return recovered


def search_google_rss(query: str, max_items: int = 25) -> List[Dict[str, Any]]:
    arts: List[Dict[str, Any]] = []
    try:
        rss_url = (
            "https://news.google.com/rss/search?"
            f"q={urllib.parse.quote(query)}&hl=ko&gl=KR&ceid=KR:ko"
        )
        r = requests.get(rss_url, headers=OnlineNewsTracker.HEADERS, timeout=8, verify=False)
        if r.status_code != 200:
            return arts
        root = ET.fromstring(r.content)
        for item in root.findall(".//item")[:max_items]:
            tit_el = item.find("title")
            link_el = item.find("link")
            pub_el = item.find("pubDate")
            src_el = item.find("source")
            tit = html.unescape(tit_el.text.strip()) if tit_el is not None and tit_el.text else ""
            link = link_el.text.strip() if link_el is not None and link_el.text else ""
            src = src_el.text.strip() if src_el is not None and src_el.text else ""
            if not tit or not link:
                continue
            if any(n in tit for n in NON_PERSONNEL_NOISE):
                continue
            if not is_personnel_article_title(tit, url=link):
                continue
            dt_str = ""
            if pub_el is not None and pub_el.text:
                try:
                    from email.utils import parsedate_to_datetime
                    dt_obj = parsedate_to_datetime(pub_el.text.strip())
                    dt_str = (dt_obj.astimezone(datetime.timezone(datetime.timedelta(hours=9)))).strftime("%Y-%m-%d")
                except Exception:
                    pass
            arts.append({"title": tit, "url": link, "media": src or "온라인뉴스", "date_text": dt_str})
    except Exception:
        pass
    return arts


def search_daum_news(query: str, pages: int = 2) -> List[Dict[str, Any]]:
    arts: List[Dict[str, Any]] = []
    for p in range(1, pages + 1):
        try:
            url = f"https://search.daum.net/search?w=news&q={urllib.parse.quote(query)}&p={p}"
            r = requests.get(url, headers=OnlineNewsTracker.HEADERS, timeout=8, verify=False)
            if r.status_code != 200:
                break
            soup = BeautifulSoup(r.content, "html.parser")
            for a_el in soup.select("a.tit_main, a.f_link_b, div.item-title a, strong.tit-g a"):
                href = a_el.get("href", "").strip()
                tit = html.unescape(a_el.get_text(strip=True))
                if not href or not href.startswith("http") or not tit:
                    continue
                if any(n in tit for n in NON_PERSONNEL_NOISE):
                    continue
                if not is_personnel_article_title(tit, url=href):
                    continue
                arts.append({"title": tit, "url": href, "media": "온라인뉴스", "date_text": ""})
        except Exception:
            break
    return arts


def main():
    t0 = time.time()
    db_path = os.path.join(PROJECT_ROOT, "media_tracker.db")
    db = MediaDatabase(db_path)

    with db.get_connection() as conn:
        c = conn.cursor()
        c.execute("SELECT COUNT(*), SUM(CASE WHEN rank_title IN ('기자','수습기자','취재기자','편집기자','사진기자','영상기자','평기자') THEN 1 ELSE 0 END) FROM personnel_records")
        before_cnt, before_staff = c.fetchone()
        c.execute("SELECT pub_date, media, name, dept, rank_title FROM personnel_records")
        existing_keys: Set[Tuple[str, str, str, str, str]] = {tuple(row) for row in c.fetchall()}
        c.execute("""
            SELECT DISTINCT article_url, media, pub_date, article_title
            FROM personnel_records
            WHERE article_url IS NOT NULL AND article_url != ''
              AND (article_url LIKE 'https://www.yna.co.kr/%' OR article_url LIKE 'https://www.journalist.or.kr/%' OR article_url LIKE 'http://v.daum.net/%' OR article_url LIKE 'https://v.daum.net/%')
              AND pub_date >= '2023-01-01'
            ORDER BY pub_date DESC
            LIMIT 350
        """)
        reparse_urls = c.fetchall()

    print(f"[Before] total={before_cnt:,}, staff_reporters={before_staff:,}")

    all_new: List[Dict[str, Any]] = []
    batch_keys: Set[Tuple[str, str, str, str, str]] = set()

    def add_if_new(recs: List[Dict[str, Any]]) -> int:
        added = 0
        for r in recs:
            key = (r["pub_date"], r["media"], r["name"], r.get("dept", ""), r.get("rank_title", ""))
            if key in existing_keys or key in batch_keys:
                continue
            batch_keys.add(key)
            all_new.append(r)
            added += 1
        return added

    # Phase 1: 로컬 raw_articles 전수 재파싱
    print("\n--- [Phase 1] 로컬 raw_articles (1,069건) 개선 파서 전수 재파싱 ---")
    local_recs = reparse_local_raw_articles(existing_keys)
    local_added = add_if_new(local_recs)
    local_staff = sum(1 for r in local_recs if r.get("rank_title") in ("기자", "수습기자", "취재기자", "편집기자", "사진기자", "영상기자", "평기자"))
    print(f"  로컬 재파싱 신규 복구: {local_added:,}건 (이 중 평기자 {local_staff:,}건)")

    if "--local-only" not in sys.argv:
        # Phase 2: 전 매체 평기자 포함 [인사] 기사 집중 검색 (Google News RSS + Daum News)
        print("\n--- [Phase 2] 전 매체 평기자 포함 공식 [인사] 기사 온라인 집중 탐색 ---")
        seen_urls: Set[str] = set()
        candidates: List[Dict[str, Any]] = []

        # 2-1. 기존 2023~2026 주요 URL 재파싱 대상 추가 (가운뎃점/괄호/평기자 누락 복구)
        for u, med, dt, tit in reparse_urls:
            if u not in seen_urls:
                seen_urls.add(u)
                candidates.append({"url": u, "media": med, "date_text": dt, "title": tit or f"[인사] {med}"})
        print(f"  기존 주요 기사 재파싱 대상: {len(candidates)}건")

        # 2-2. 매체별 평기자 인사 검색 쿼리 (48개 주요 매체)
        rss_queries = [
            '"[인사]" "수습기자"',
            '"[인사]" "취재기자"',
            '"[인사]" "편집기자"',
            '"[인사]" "사진기자"',
            '"[인사]" "영상기자"',
            '"[인사]" "평기자"',
            '"[인사]" "전보" "기자" 편집국',
            '"[인사]" "전보" "기자" 보도국',
        ]
        for med in MAJOR_MEDIA_LIST:
            rss_queries.append(f'"[인사]" "{med}" 기자')

        def run_rss_q(q: str) -> List[Dict[str, Any]]:
            return search_google_rss(q, max_items=18)

        rss_found = 0
        with ThreadPoolExecutor(max_workers=8) as ex:
            futs = [ex.submit(run_rss_q, q) for q in rss_queries]
            for fut in as_completed(futs):
                for a in fut.result():
                    u = a["url"]
                    if u not in seen_urls:
                        seen_urls.add(u)
                        candidates.append(a)
                        rss_found += 1
        print(f"  Google News RSS 평기자 인사 후보: {rss_found}건")

        # 2-3. 다음 뉴스 검색 (주요 매체 평기자 전보/수습기자)
        daum_queries = [
            '"[인사]" 수습기자',
            '"[인사]" 편집국 기자 전보',
            '"[인사]" 보도국 기자 전보',
            '"[인사]" 취재기자',
            '"[인사]" 편집기자',
            '"[인사]" 사진기자',
        ] + [f'"[인사]" {m} 기자' for m in MAJOR_MEDIA_LIST[:24]]

        daum_found = 0
        with ThreadPoolExecutor(max_workers=6) as ex:
            futs = [ex.submit(search_daum_news, q, 2) for q in daum_queries]
            for fut in as_completed(futs):
                for a in fut.result():
                    u = a["url"]
                    if u not in seen_urls:
                        seen_urls.add(u)
                        candidates.append(a)
                        daum_found += 1
        print(f"  다음 뉴스 평기자 인사 후보: {daum_found}건")

        print(f"\n--- [Phase 3] 총 {len(candidates)}건 본문 수집 및 개선 파서 정밀 추출 ---")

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
                if not body or len(body) < 10 or not re.match(r"^\d{4}-\d{2}-\d{2}$", pub_date):
                    return [], False
                if pub_date < "2000-01-01" or pub_date > TODAY_KST:
                    return [], False

                default_media = fetched.get("media") or art.get("media") or ""
                recs = PersonnelRegexParser.parse_article_text(
                    article_text=body,
                    default_media=default_media,
                    article_title=title or fetched.get("title", ""),
                    pub_date=pub_date,
                    article_url=url,
                )
                valid = [r for r in recs if is_valid_record(r)]
                return valid, True
            except Exception:
                return [], False

        web_recs: List[Dict[str, Any]] = []
        ok_cnt = 0
        done_cnt = 0
        total_c = len(candidates)
        with ThreadPoolExecutor(max_workers=10) as ex:
            futs = [ex.submit(fetch_and_parse, a) for a in candidates]
            for fut in as_completed(futs):
                done_cnt += 1
                recs, ok = fut.result()
                if ok:
                    ok_cnt += 1
                if recs:
                    web_recs.extend(recs)
                if done_cnt % 150 == 0 or done_cnt == total_c:
                    print(f"  진행률: {done_cnt}/{total_c} (본문성공={ok_cnt}, 추출레코드={len(web_recs):,})")

        web_added = add_if_new(web_recs)
        print(f"  온라인 탐색/재파싱 신규 레코드: {web_added:,}건")

    # Phase 4: DB 적재 및 시드 동기화
    staff_new = sum(1 for r in all_new if r.get("rank_title") in ("기자", "수습기자", "취재기자", "편집기자", "사진기자", "영상기자", "평기자"))
    print(f"\n--- [Phase 4] 총 신규 유효 레코드 {len(all_new):,}건 (이 중 평기자 {staff_new:,}건) DB 적재 ---")
    if all_new:
        top_media = Counter(r["media"] for r in all_new).most_common(15)
        print("  신규 적재 상위 매체:", top_media)
        engine = PersonnelTrackerEngine(db_path)
        res = engine.process_records(all_new, append=True)
        print(f"  엔진 처리 결과: {res}")
        dumped = db.dump_seed_data()
        print(f"  archive_seed.json.gz 동기화 완료: {dumped:,}건")
    else:
        print("  신규 적재할 레코드가 없습니다.")

    with db.get_connection() as conn:
        c = conn.cursor()
        c.execute("SELECT COUNT(*), SUM(CASE WHEN rank_title IN ('기자','수습기자','취재기자','편집기자','사진기자','영상기자','평기자') THEN 1 ELSE 0 END) FROM personnel_records")
        after_cnt, after_staff = c.fetchone()
        c.execute("SELECT COUNT(*) FROM reporters")
        rep_cnt = c.fetchone()[0]

    print(
        f"\n[After] total={after_cnt:,} (+{after_cnt - before_cnt:,}), "
        f"staff_reporters={after_staff:,} (+{after_staff - before_staff:,}), "
        f"reporters={rep_cnt:,}, elapsed={time.time() - t0:.1f}s"
    )


if __name__ == "__main__":
    main()
