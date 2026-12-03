"""
scripts/ingest_recent_two_weeks.py
==================================
최근 2주~3주간(2026-11-15 ~ 2026-12-03) 전국 언론사 공식 [인사] 기사를
연합뉴스, 한국기자협회, 뉴스1, 중앙일보, 네이버 뉴스 API에서 전수 수집하여
로컬 DB(media_tracker.db)에 적재하고 archive_seed.json.gz를 최신화합니다.
또한 이코노믹리뷰 최근 인사 기사(괄호 병기 직급 포함)를 재파싱/보완합니다.
"""

import os
import sys
import re
import time
import datetime
import urllib3
from typing import Dict, List, Any, Set
from concurrent.futures import ThreadPoolExecutor, as_completed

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
)

CUTOFF_DATE = "2026-11-15"


def load_naver_keys():
    cid = OnlineNewsTracker.DEFAULT_NAVER_CLIENT_ID
    csec = OnlineNewsTracker.DEFAULT_NAVER_CLIENT_SECRET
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
    if any(km in title for km in KNOWN_MEDIA_NAMES):
        return True
    media_hints = [
        "일보", "신문", "방송", "뉴스", "통신", "미디어", "경제", "타임스", "타임즈",
        "헤럴드", "투데이", "데일리", "리뷰", "저널", "포스트", "매거진", "TV", "KBS",
        "MBC", "SBS", "YTN", "JTBC", "MBN", "채널A", "CBS", "BBS", "EBS", "OBS",
        "기자협회", "언론", "편집", "보도"
    ]
    return any(h in title for h in media_hints)


def main():
    db = MediaDatabase(os.path.join(PROJECT_ROOT, "media_tracker.db"))
    cid, csec = load_naver_keys()

    with db.get_connection() as conn:
        c = conn.cursor()
        c.execute("SELECT COUNT(*), MAX(pub_date) FROM personnel_records")
        before_cnt, before_max = c.fetchone()
        c.execute("SELECT DISTINCT article_url FROM personnel_records WHERE article_url IS NOT NULL AND article_url != ''")
        known_urls: Set[str] = {row[0] for row in c.fetchall()}

    print(f"[Before] total_records={before_cnt}, max_date={before_max}, known_urls={len(known_urls)}")

    # 1. 4대 공식 인사 섹션 크롤링
    seen_urls: Set[str] = set()
    candidates: List[Dict[str, Any]] = []

    print("\n--- [Step 1] 4대 공식 인사 섹션 최신 기사 목록 수집 ---")
    yna_arts = OnlineNewsTracker.fetch_yonhap_personnel_section(max_pages=15, target_keyword="", seen_urls=seen_urls)
    print(f"  연합뉴스 (people/personnel, 15p): {len(yna_arts)}건")
    candidates.extend(yna_arts)

    journ_arts = OnlineNewsTracker.fetch_journalist_personnel_section(max_pages=6, target_keyword="", seen_urls=seen_urls)
    print(f"  한국기자협회 (sec_no=63, 6p): {len(journ_arts)}건")
    candidates.extend(journ_arts)

    news1_arts = OnlineNewsTracker.fetch_news1_personnel_section(max_pages=12, target_keyword="", seen_urls=seen_urls)
    print(f"  뉴스1 (life-culture/press, 12p): {len(news1_arts)}건")
    candidates.extend(news1_arts)

    ja_arts = OnlineNewsTracker.fetch_joongang_personnel_section(max_pages=6, target_keyword="", seen_urls=seen_urls)
    print(f"  중앙일보 (people/personnel, 6p): {len(ja_arts)}건")
    candidates.extend(ja_arts)

    # 2. 네이버 뉴스 API (최근 언론사 인사 + 이코노믹리뷰 보완)
    print("\n--- [Step 2] 네이버 뉴스 API 최신 언론사 인사 및 이코노믹리뷰 수집 ---")
    naver_queries = [
        "[인사] 일보",
        "[인사] 신문",
        "[인사] 경제",
        "[인사] 방송",
        "[인사] 뉴스",
        "[인사] 투데이",
        "[인사] 데일리",
        "[인사] 타임스",
        "[인사] 이코노믹리뷰",
        "이코노믹리뷰 인사 부국장",
        "<인사> 언론사",
    ]
    naver_added = 0
    for q in naver_queries:
        try:
            arts = OnlineNewsTracker.search_online_articles(
                q, max_items=30, client_id=cid, client_secret=csec, full_history=False
            )
            for a in arts:
                u = a.get("url", "").strip()
                if u and u not in seen_urls:
                    seen_urls.add(u)
                    candidates.append(a)
                    naver_added += 1
        except Exception as e:
            print(f"  Naver query '{q}' error: {e}")
    print(f"  네이버 뉴스 API 추가 후보: {naver_added}건")

    # 2-1. 한국기자협회보에서 '이코노믹리뷰' 인사 기사 보완 수집
    import urllib.parse
    import requests
    from bs4 import BeautifulSoup
    er_j_added = 0
    for pg in range(1, 4):
        try:
            u_j = f"https://www.journalist.or.kr/news/search_result.html?search={urllib.parse.quote('이코노믹리뷰')}&sort=1&page={pg}"
            rj = requests.get(u_j, headers=OnlineNewsTracker.HEADERS, timeout=5, verify=False)
            if rj.status_code != 200:
                break
            sj = BeautifulSoup(rj.content, "html.parser")
            for a_el in sj.find_all("a", href=True):
                h = a_el["href"]
                t = a_el.get_text(strip=True)
                if "article.html?no=" in h and t and is_personnel_article_title(t):
                    m_no = re.search(r"no=(\d+)", h)
                    if m_no:
                        full_u = f"https://www.journalist.or.kr/news/article.html?no={m_no.group(1)}"
                        if full_u not in seen_urls:
                            seen_urls.add(full_u)
                            candidates.append({"title": t, "url": full_u, "media": "이코노믹리뷰", "date_text": ""})
                            er_j_added += 1
        except Exception:
            pass
    print(f"  한국기자협회보 이코노믹리뷰 보완 후보: {er_j_added}건")

    # 3. 이코노믹리뷰 기존 URL(2026-10-12 등) 강제 재파싱 목록에 포함
    force_reparse_urls = {
        "https://www.yna.co.kr/view/AKR20261012082400505?section=people/personnel",
        "https://www.yna.co.kr/view/AKR20261106107800505?section=people/personnel",
    }
    for fu in force_reparse_urls:
        if fu not in seen_urls:
            seen_urls.add(fu)
            candidates.append({
                "title": "[인사] 이코노믹리뷰",
                "url": fu,
                "media": "이코노믹리뷰",
                "date_text": ""
            })

    # 후보 필터링: 언론사 관련 기사 우선 + 최근 날짜 (또는 날짜 미상/이코노믹리뷰)
    to_fetch: List[Dict[str, Any]] = []
    for a in candidates:
        u = a.get("url", "").strip()
        tit = a.get("title", "").strip()
        dt = a.get("date_text", "").strip()[:10]
        is_er = ("이코노믹리뷰" in tit) or (u in force_reparse_urls)
        if not u:
            continue
        if not is_er:
            if u in known_urls:
                continue
            if dt and dt < CUTOFF_DATE:
                continue
            if not is_media_title(tit):
                continue
        to_fetch.append(a)

    print(f"\n--- [Step 3] 본문 수집 및 파싱 대상: {len(to_fetch)}건 (전체 후보 {len(candidates)}건 중) ---")

    parsed_records: List[Dict[str, Any]] = []
    er_reparse_records: List[Dict[str, Any]] = []
    fetched_ok = 0

    def fetch_and_parse(art: Dict[str, Any]):
        url = art["url"]
        title = art.get("title", "")
        is_er = ("이코노믹리뷰" in title) or (url in force_reparse_urls)
        try:
            fetched = OnlineNewsTracker.fetch_full_text(url)
            body = fetched.get("text", "")
            pub_date = fetched.get("pub_date") or art.get("date_text") or ""
            if pub_date:
                pub_date = str(pub_date)[:10]
            if not body or len(body) < 25:
                return [], False, is_er
            if not pub_date:
                return [], False, is_er
            if not is_er and pub_date < CUTOFF_DATE:
                return [], False, is_er

            default_media = "이코노믹리뷰" if is_er else (fetched.get("media") or art.get("media") or "")
            recs = PersonnelRegexParser.parse_article_text(
                article_text=body,
                default_media=default_media,
                article_title=title or fetched.get("title", ""),
                pub_date=pub_date,
                article_url=url
            )
            valid_recs = []
            for r in recs:
                m_norm = normalize_media_name(r.get("media", ""))
                if not m_norm or not is_media_organization(m_norm):
                    continue
                if is_excluded_department(r.get("dept", "")):
                    continue
                r["media"] = m_norm
                valid_recs.append(r)
            return valid_recs, True, is_er
        except Exception:
            return [], False, is_er

    with ThreadPoolExecutor(max_workers=10) as ex:
        futs = [ex.submit(fetch_and_parse, a) for a in to_fetch]
        for fut in as_completed(futs):
            recs, ok, is_er = fut.result()
            if ok:
                fetched_ok += 1
            if recs:
                if is_er:
                    er_reparse_records.extend(recs)
                parsed_records.extend(recs)

    print(f"  본문 수집 성공: {fetched_ok}건 / 파싱된 유효 언론사 발령 레코드: {len(parsed_records)}건 (이코노믹리뷰: {len(er_reparse_records)}건)")

    if er_reparse_records:
        print("\n--- [Step 3-1] 이코노믹리뷰 재파싱 결과 미리보기 ---")
        for r in er_reparse_records[:20]:
            print(f"  {r['pub_date']} | {r['media']} | {r['dept']} | {r['rank_title']} | {r['name']} | {r['raw_text']}")

        # 기존 2026-10-12 이코노믹리뷰 구버전 파싱(괄호 누락) 레코드 정리 후 재적재
        with db.get_connection() as conn:
            c = conn.cursor()
            c.execute(
                "DELETE FROM personnel_records WHERE media = '이코노믹리뷰' AND article_url IN (?, ?)",
                (
                    "https://www.yna.co.kr/view/AKR20261012082400505?section=people/personnel",
                    "https://www.yna.co.kr/view/AKR20261106107800505?section=people/personnel",
                ),
            )
            print(f"  기존 이코노믹리뷰 2026-10-12/11-06 구버전 레코드 {c.rowcount}건 정리 완료")
            conn.commit()

    if parsed_records:
        print("\n--- [Step 4] DB 증분 병합 및 인물 클러스터링 실행 ---")
        engine = PersonnelTrackerEngine(os.path.join(PROJECT_ROOT, "media_tracker.db"))
        res = engine.process_records(parsed_records, append=True)
        print(f"  엔진 처리 결과: {res}")
    else:
        print("\n--- [Step 4] 신규 적재할 레코드가 없습니다. ---")

    with db.get_connection() as conn:
        c = conn.cursor()
        c.execute("SELECT COUNT(*), MAX(pub_date) FROM personnel_records")
        after_cnt, after_max = c.fetchone()
        c.execute("SELECT COUNT(*) FROM reporters")
        rep_cnt = c.fetchone()[0]
        c.execute("SELECT COUNT(*) FROM job_changes")
        jc_cnt = c.fetchone()[0]
        c.execute("SELECT pub_date, COUNT(*) FROM personnel_records WHERE pub_date >= '2026-11-16' GROUP BY pub_date ORDER BY pub_date DESC")
        recent_rows = c.fetchall()

    print(f"\n[After] total_records={after_cnt} (+{after_cnt - before_cnt}), max_date={after_max}, reporters={rep_cnt}, job_changes={jc_cnt}")
    print("최근 일자별 적재 현황 (2026-11-16 이후):")
    for dt, cnt in recent_rows:
        print(f"  {dt}: {cnt}건")

    print("\n--- [Step 5] archive_seed.json.gz 전체 시드 동기화 ---")
    dumped = db.dump_seed_data()
    print(f"  archive_seed.json.gz 내보내기 완료: {dumped}건")


if __name__ == "__main__":
    main()
