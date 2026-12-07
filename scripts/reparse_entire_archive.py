"""
scripts/reparse_entire_archive.py
=================================
전체 아카이브 기간(2000~2026) 동안 DB에 수록된 전체 언론사(449개사)의
모든 공식 인사 기사 URL(4,093건)을 개선된 평기자 강화 파서로 전수 재파싱하고,
주요 매체뿐 아니라 전국 지역지·전문지·인터넷언론·방송사 포함 전체 매체의
미수집 평기자 인사 기사까지 광범위 탐색하여 DB와 archive_seed.json.gz를 보강합니다.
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
    STOPWORDS,
)

TODAY_KST = (datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(hours=9)).strftime("%Y-%m-%d")

BAD_MEDIA_SET = {
    "방송통신", "방송미디어통신", "방송통신심의", "한국신문잉크", "실시간뉴스", "교회연합신문",
}
PROSE_NAME_BLACKLIST = {
    "보기", "추천한", "이사와", "시간으로", "번째", "건너온", "아니라", "목적",
    "촉구", "실사", "투명한", "회복과", "법치", "방미통위", "상임위원",
    "기자단", "취재팀", "편집팀", "보도팀", "임직원", "신입사원", "수습사원",
}
NON_PERSONNEL_NOISE = [
    "부고", "[부고]", "<부고>", "별세", "발인", "빈소", "화촉", "결혼",
    "기자상", "언론상", "기자연수", "수상", "출판", "신간",
]
STAFF_RANKS = {"기자", "수습기자", "취재기자", "편집기자", "사진기자", "영상기자", "평기자"}


def is_valid_record(r: Dict[str, Any]) -> bool:
    pub_date = str(r.get("pub_date", "")).strip()[:10]
    if not re.match(r"^\d{4}-\d{2}-\d{2}$", pub_date):
        return False
    if pub_date < "2000-01-01" or pub_date > TODAY_KST:
        return False
    art_title = str(r.get("article_title", "")).strip()
    if art_title:
        if "인사" not in art_title:
            return False
        if any(n in art_title for n in NON_PERSONNEL_NOISE):
            return False
    m_norm = normalize_media_name(r.get("media", ""))
    if not m_norm or not is_media_organization(m_norm):
        return False
    if m_norm in BAD_MEDIA_SET or m_norm.endswith(("부문", "본부", "편집국", "보도국", "위원회")):
        return False
    dept = str(r.get("dept", "")).strip()
    if not dept or len(dept) > 35 or is_excluded_department(dept):
        return False
    if any(p in dept for p in ("전체기사", "밝혔다", "열어", "무단전재", "저작권", "제보", "재배포")):
        return False
    nm = PersonnelRegexParser.clean_name(r.get("name", ""))
    if not nm or len(nm) < 2 or nm in STOPWORDS or nm in PROSE_NAME_BLACKLIST:
        return False
    if not re.match(r"^[가-힣]{2,4}$", nm):
        return False
    r["pub_date"] = pub_date
    r["media"] = m_norm
    r["name"] = nm
    return True


def fetch_article_safe(art: Dict[str, Any], is_journalist: bool = False) -> Tuple[List[Dict[str, Any]], bool]:
    url = art["url"]
    title = art.get("title", "")
    for attempt in range(2 if is_journalist else 1):
        try:
            if is_journalist:
                time.sleep(0.15 if attempt == 0 else 0.6)
            fetched = OnlineNewsTracker.fetch_full_text(url)
            body = fetched.get("text", "")
            if is_journalist and not body and attempt == 0:
                continue
            pub_date = fetched.get("pub_date") or art.get("date_text") or ""
            pub_date = str(pub_date).strip()[:10]
            if not body or len(body) < 10 or not re.match(r"^\d{4}-\d{2}-\d{2}$", pub_date):
                return [], False
            if pub_date < "2000-01-01" or pub_date > TODAY_KST:
                return [], False

            final_title = title or fetched.get("title", "")
            if final_title and ("인사" not in final_title or any(n in final_title for n in NON_PERSONNEL_NOISE)):
                return [], True

            default_media = fetched.get("media") or art.get("media") or ""
            recs = PersonnelRegexParser.parse_article_text(
                article_text=body,
                default_media=default_media,
                article_title=final_title,
                pub_date=pub_date,
                article_url=url,
            )
            valid = [r for r in recs if is_valid_record(r)]
            return valid, True
        except Exception:
            if not is_journalist:
                return [], False
    return [], False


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
            if "인사" not in tit or any(n in tit for n in NON_PERSONNEL_NOISE):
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


def main():
    t0 = time.time()
    # 네트워크 연결 사전 확인 (오프라인/차단 환경에서 4,000건 대기 방지)
    try:
        probe = requests.get("https://www.yna.co.kr/people/personnel/1", headers=OnlineNewsTracker.HEADERS, timeout=4, verify=False)
        if probe.status_code != 200:
            print(f"[Network Check] Blocked or unavailable (HTTP {probe.status_code}); aborting.")
            return 2
    except Exception as e:
        print(f"[Network Check] Network unreachable ({e}); aborting.")
        return 2

    db_path = os.path.join(PROJECT_ROOT, "media_tracker.db")
    db = MediaDatabase(db_path)

    with db.get_connection() as conn:
        c = conn.cursor()
        c.execute("""
            SELECT COUNT(*),
                   SUM(CASE WHEN rank_title IN ('기자','수습기자','취재기자','편집기자','사진기자','영상기자','평기자') THEN 1 ELSE 0 END),
                   COUNT(DISTINCT media)
            FROM personnel_records
        """)
        before_cnt, before_staff, before_media = c.fetchone()

        # 동일 일자+매체+인물이 이미 DB에 있으면 중복/직급오염 방지를 위해 건너뛰고,
        # 아카이브에 누락된 신규 인물(특히 누락된 평기자)만 빠짐없이 복구!
        c.execute("SELECT DISTINCT pub_date, media, name FROM personnel_records")
        existing_dmn: Set[Tuple[str, str, str]] = {tuple(row) for row in c.fetchall()}

        # 전체 아카이브 기간(2000~2026) 모든 고유 공식 인사 기사 URL 로드
        c.execute("""
            SELECT article_url, MIN(media), MIN(pub_date), MIN(article_title)
            FROM personnel_records
            WHERE article_url IS NOT NULL AND article_url != ''
              AND (article_title IS NULL OR article_title = '' OR article_title LIKE '%인사%')
            GROUP BY article_url
            ORDER BY MIN(pub_date) DESC
        """)
        archive_urls = c.fetchall()

        # DB 내 전체 고유 언론사 목록 (449개 중 주요/지역/전문지 포함 탐색용)
        c.execute("""
            SELECT media, COUNT(*) AS cnt
            FROM personnel_records
            GROUP BY media
            HAVING cnt >= 15
            ORDER BY cnt DESC
        """)
        all_db_media = [r[0] for r in c.fetchall() if r[0] not in BAD_MEDIA_SET]

    print(
        f"[Before] total={before_cnt:,}, staff_reporters={before_staff:,}, "
        f"media={before_media}, archive_urls={len(archive_urls):,}, active_media_15+={len(all_db_media)}"
    )

    non_j_queue: List[Dict[str, Any]] = []
    j_queue: List[Dict[str, Any]] = []
    seen_urls: Set[str] = set()

    for u, med, dt, tit in archive_urls:
        u = str(u).strip()
        if not u.startswith("http") or u in seen_urls:
            continue
        seen_urls.add(u)
        item = {"url": u, "media": med or "", "date_text": str(dt or "")[:10], "title": tit or ""}
        if "journalist.or.kr" in u:
            j_queue.append(item)
        else:
            non_j_queue.append(item)

    print(f"\n--- [Step 1] 전체 아카이브 URL 분할: 일반 포털/언론사 {len(non_j_queue):,}건 + 기자협회보 {len(j_queue):,}건 ---")

    # Step 2: 전체 DB 매체(지역지·전문지·인터넷언론·방송사 등 15건+ 전체 매체) 평기자 미수집 기사 추가 탐색
    print(f"\n--- [Step 2] 전체 {len(all_db_media)}개 매체 대상 미수집 평기자 인사 기사 탐색 (Google News RSS) ---")
    extra_queries = [
        '"[인사]" "수습기자" 신문',
        '"[인사]" "수습기자" 일보',
        '"[인사]" "수습기자" 방송',
        '"[인사]" "수습기자" 경제',
        '"[인사]" "취재기자" 편집국',
        '"[인사]" "취재기자" 보도국',
        '"[인사]" "편집기자" 편집국',
        '"[인사]" "사진기자" 편집국',
        '"[인사]" "영상기자" 보도국',
        '"[인사]" "평기자"',
        '"<인사>" "기자" 편집국',
        '"<인사>" "기자" 보도국',
        '"<인사>" "수습기자"',
    ]
    # 전체 DB 매체(상위 160개 전 매체: 전국지·경제지·방송·통신·지역일간지·전문지·인터넷언론) 대상 검색
    for med in all_db_media[:160]:
        if len(med) >= 2 and med not in BAD_MEDIA_SET:
            extra_queries.append(f'"[인사]" "{med}" 기자')

    extra_found = 0
    with ThreadPoolExecutor(max_workers=10) as ex:
        futs = [ex.submit(search_google_rss, q, 15) for q in extra_queries]
        for fut in as_completed(futs):
            for a in fut.result():
                u = a["url"]
                if u not in seen_urls:
                    seen_urls.add(u)
                    if "journalist.or.kr" in u:
                        j_queue.append(a)
                    else:
                        non_j_queue.append(a)
                    extra_found += 1
    print(f"  전체 매체 평기자 미수집 신규 URL 추가: {extra_found:,}건 (일반큐={len(non_j_queue):,}, 기자협회큐={len(j_queue):,})")

    # Step 3: 병렬 전수 재파싱 (일반 포털/언론사 14워커 + 기자협회보 WAF 안전 2워커 동시 진행)
    print("\n--- [Step 3] 전체 아카이브 URL 개선 파서 전수 재파싱 시작 ---")
    raw_parsed: List[Dict[str, Any]] = []
    ok_non_j = 0
    ok_j = 0

    def run_non_j_queue() -> Tuple[List[Dict[str, Any]], int]:
        out: List[Dict[str, Any]] = []
        ok_c = 0
        done_c = 0
        tot = len(non_j_queue)
        with ThreadPoolExecutor(max_workers=14) as ex:
            futs = [ex.submit(fetch_article_safe, a, False) for a in non_j_queue]
            for fut in as_completed(futs):
                done_c += 1
                recs, ok = fut.result()
                if ok:
                    ok_c += 1
                if recs:
                    out.extend(recs)
                if done_c % 400 == 0 or done_c == tot:
                    print(f"  [일반/포털 큐] {done_c:,}/{tot:,} (성공={ok_c:,}, 추출={len(out):,})", flush=True)
        return out, ok_c

    def run_j_queue() -> Tuple[List[Dict[str, Any]], int]:
        out: List[Dict[str, Any]] = []
        ok_c = 0
        done_c = 0
        consec_fail = 0
        tot = len(j_queue)
        for art in j_queue:
            done_c += 1
            recs, ok = fetch_article_safe(art, True)
            if ok:
                ok_c += 1
                consec_fail = 0
            else:
                consec_fail += 1
            if recs:
                out.extend(recs)
            if done_c % 100 == 0 or done_c == tot:
                print(f"  [기자협회보 큐] {done_c:,}/{tot:,} (성공={ok_c:,}, 추출={len(out):,})", flush=True)
            if consec_fail >= 15:
                print(f"  [기자협회보 큐] 연속 {consec_fail}회 차단/실패 감지 -> WAF 보호를 위해 조기 종료 ({done_c:,}/{tot:,})", flush=True)
                break
        return out, ok_c

    with ThreadPoolExecutor(max_workers=2) as master_ex:
        f_non_j = master_ex.submit(run_non_j_queue)
        f_j = master_ex.submit(run_j_queue)
        recs_non_j, ok_non_j = f_non_j.result()
        recs_j, ok_j = f_j.result()
        raw_parsed.extend(recs_non_j)
        raw_parsed.extend(recs_j)

    print(f"  전수 재파싱 완료: 일반성공={ok_non_j:,}/{len(non_j_queue):,}, 기자협회성공={ok_j:,}/{len(j_queue):,}, 총추출={len(raw_parsed):,}")

    # Step 4: 기존 DB에 누락된 신규 인물(pub_date, media, name 기준)만 정밀 필터링하여 적재
    new_records: List[Dict[str, Any]] = []
    batch_dmn: Set[Tuple[str, str, str]] = set()
    for r in raw_parsed:
        dmn = (r["pub_date"], r["media"], r["name"])
        if dmn in existing_dmn or dmn in batch_dmn:
            continue
        batch_dmn.add(dmn)
        new_records.append(r)

    new_staff_cnt = sum(1 for r in new_records if r.get("rank_title") in STAFF_RANKS)
    new_media_cnt = len({r["media"] for r in new_records})
    print(f"\n--- [Step 4] 신규 누락 복구 레코드 {len(new_records):,}건 (평기자 {new_staff_cnt:,}건 · {new_media_cnt}개 매체) DB 적재 ---")
    if new_records:
        print("  신규 복구 상위 20개 매체:", Counter(r["media"] for r in new_records).most_common(20))
        print("  신규 복구 상위 10개 직급:", Counter(r["rank_title"] for r in new_records).most_common(10))
        engine = PersonnelTrackerEngine(db_path)
        res = engine.process_records(new_records, append=True)
        print(f"  엔진 처리 결과: {res}")
        dumped = db.dump_seed_data()
        print(f"  archive_seed.json.gz 동기화 완료: {dumped:,}건")
    else:
        print("  추가 복구할 신규 레코드가 없습니다.")

    with db.get_connection() as conn:
        c = conn.cursor()
        c.execute("""
            SELECT COUNT(*),
                   SUM(CASE WHEN rank_title IN ('기자','수습기자','취재기자','편집기자','사진기자','영상기자','평기자') THEN 1 ELSE 0 END),
                   COUNT(DISTINCT media)
            FROM personnel_records
        """)
        after_cnt, after_staff, after_media = c.fetchone()
        c.execute("SELECT COUNT(*) FROM reporters")
        rep_cnt = c.fetchone()[0]
        c.execute("SELECT COUNT(*) FROM job_changes")
        jc_cnt = c.fetchone()[0]

    print(
        f"\n[After] total={after_cnt:,} (+{after_cnt - before_cnt:,}), "
        f"staff_reporters={after_staff:,} (+{after_staff - before_staff:,}), "
        f"media={after_media} (+{after_media - before_media}), "
        f"reporters={rep_cnt:,}, job_changes={jc_cnt:,}, elapsed={time.time() - t0:.1f}s"
    )


if __name__ == "__main__":
    sys.exit(main() or 0)
