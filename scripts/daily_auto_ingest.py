"""
scripts/daily_auto_ingest.py
============================
매일(또는 수동 실행 시) 당일 및 최근 N일간의 전국 언론사 공식 [인사]/<인사> 기사를
자동 수집하여 media_tracker.db에 증분 적재하고, 신규 레코드가 있을 경우
data/archive_seed.json.gz 를 자동 갱신하는 일일 영구 누적 파이프라인입니다.

- GitHub Actions(.github/workflows/daily_personnel_ingest.yml) 및 로컬 스케줄러에서
  동일하게 동작하도록 설계되었습니다.
- 로컬 DB 파일이 없는 CI 환경에서는 data/archive_seed.json.gz 로부터 DB를 자동 복원한 뒤
  신규 데이터만 안전하게 증분 병합하고 다시 시드를 내보냅니다.
"""

import os
import sys
import re
import time
import html
import argparse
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
    KNOWN_MEDIA_NAMES,
    STOPWORDS,
)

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


def get_kst_now() -> datetime.datetime:
    return datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(hours=9)


def load_naver_keys() -> Tuple[str, str]:
    cid = os.environ.get("NAVER_CLIENT_ID") or OnlineNewsTracker.DEFAULT_NAVER_CLIENT_ID
    csec = os.environ.get("NAVER_CLIENT_SECRET") or OnlineNewsTracker.DEFAULT_NAVER_CLIENT_SECRET
    secrets_path = os.path.join(PROJECT_ROOT, ".streamlit", "secrets.toml")
    if os.path.exists(secrets_path):
        try:
            txt = open(secrets_path, encoding="utf-8").read()
            m1 = re.search(r'naver_client_id\s*=\s*"([^"]+)"', txt)
            m2 = re.search(r'naver_client_secret\s*=\s*"([^"]+)"', txt)
            if m1 and m1.group(1) and not os.environ.get("NAVER_CLIENT_ID"):
                cid = m1.group(1)
            if m2 and m2.group(1) and not os.environ.get("NAVER_CLIENT_SECRET"):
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


def fetch_google_news_rss(queries: List[str], seen_urls: Set[str], days: int = 14) -> List[Dict[str, Any]]:
    """API 키 없이 동작하는 Google News RSS 보조 수집기"""
    arts: List[Dict[str, Any]] = []
    for q in queries:
        try:
            full_q = f"{q} when:{days}d"
            rss_url = (
                "https://news.google.com/rss/search?"
                f"q={urllib.parse.quote(full_q)}&hl=ko&gl=KR&ceid=KR:ko"
            )
            r = requests.get(rss_url, headers=OnlineNewsTracker.HEADERS, timeout=8, verify=False)
            if r.status_code != 200:
                continue
            root = ET.fromstring(r.content)
            for item in root.findall(".//item")[:20]:
                tit_el = item.find("title")
                link_el = item.find("link")
                pub_el = item.find("pubDate")
                src_el = item.find("source")
                tit = html.unescape(tit_el.text.strip()) if tit_el is not None and tit_el.text else ""
                link = link_el.text.strip() if link_el is not None and link_el.text else ""
                src = src_el.text.strip() if src_el is not None and src_el.text else ""
                if not tit or not link or link in seen_urls:
                    continue
                if not is_personnel_article_title(tit, url=link) or not is_media_title(tit):
                    continue
                dt_str = ""
                if pub_el is not None and pub_el.text:
                    try:
                        from email.utils import parsedate_to_datetime
                        dt_obj = parsedate_to_datetime(pub_el.text.strip())
                        dt_str = (dt_obj.astimezone(datetime.timezone(datetime.timedelta(hours=9)))).strftime("%Y-%m-%d")
                    except Exception:
                        pass
                seen_urls.add(link)
                arts.append({
                    "title": tit,
                    "url": link,
                    "media": src or "온라인뉴스",
                    "date_text": dt_str,
                })
        except Exception:
            pass
    return arts


STRICT_OFFICIAL_TITLE = re.compile(
    r"(?:\[인사\]|<인사>|【인사】|\(인사\)|〈인사〉|\[인사발령\]|<인사발령>|\[언론사\s*인사\]|◇\s*인사|◆\s*인사)"
)
PROSE_TITLE_NOISE = re.compile(
    r"(?:그룹,|임원인사…|임원인사\.\.\.|논란|추진단장에|경영리더|CEO|세대교체|연임·|자진사퇴|부적격|단행|물갈이|파격|발탁…)"
)
KOREAN_SURNAMES = set(
    "김이박최정강조윤장임한오서신권황안송전홍유고문양손배백허남심노하곽성차주우구"
    "나민진지엄채원천방공현함변염여추도소석선설마길연위표명기반라왕금옥육인맹제"
    "모탁국어은편용예경봉사부피감단도두류복빈설승시어여오옥온용우원위유육윤은음"
    "인임장전정제조좌주지진차채천초최추탁태판팽편표풍피하학한함해허현형호홍화황갈견"
)


def is_valid_record(r: Dict[str, Any], cutoff_date: str, today_kst: str) -> bool:
    pub_date = str(r.get("pub_date", "")).strip()[:10]
    if not re.match(r"^\d{4}-\d{2}-\d{2}$", pub_date):
        return False
    if pub_date < cutoff_date or pub_date > today_kst:
        return False
    art_title = str(r.get("article_title", "")).strip()
    if art_title:
        if len(art_title) > 85 or PROSE_TITLE_NOISE.search(art_title) or not STRICT_OFFICIAL_TITLE.search(art_title):
            return False
    m_norm = normalize_media_name(r.get("media", ""))
    if not m_norm or not is_media_organization(m_norm):
        return False
    if m_norm in ("방송통신", "방송미디어통신", "방송통신심의", "한국신문잉크", "실시간뉴스", "교회연합신문", "기자협회보") or m_norm.endswith(("부문", "본부", "편집국", "보도국", "위원회")):
        return False
    dept = str(r.get("dept", "")).strip()
    if not dept or len(dept) > 35 or is_excluded_department(dept):
        return False
    nm = PersonnelRegexParser.clean_name(r.get("name", ""))
    if not nm or len(nm) < 2 or nm in STOPWORDS:
        return False
    if not re.match(r"^[가-힣]{2,4}$", nm) or nm[0] not in KOREAN_SURNAMES:
        return False
    if len(nm) == 4 and nm[:2] not in ("남궁", "황보", "선우", "제갈", "사공", "독고", "서문"):
        return False
    r["pub_date"] = pub_date
    r["media"] = m_norm
    r["name"] = nm
    return True


def write_step_summary(
    today_kst: str,
    cutoff_date: str,
    before_cnt: int,
    after_cnt: int,
    new_records: List[Dict[str, Any]],
    elapsed: float,
    dry_run: bool,
):
    summary_path = os.environ.get("GITHUB_STEP_SUMMARY")
    if not summary_path:
        return
    try:
        lines = [
            f"## Daily Personnel Auto-Ingest ({today_kst} KST)",
            "",
            f"- Window: `{cutoff_date}` ~ `{today_kst}`",
            f"- Records: `{before_cnt:,}` -> `{after_cnt:,}` (`+{after_cnt - before_cnt:,}`)",
            f"- Mode: `{'dry-run' if dry_run else 'live'}` | Elapsed: `{elapsed:.1f}s`",
            "",
        ]
        if new_records:
            by_date_media = Counter((r["pub_date"], r["media"]) for r in new_records)
            lines.append("| 발령일자 | 언론사 | 신규 건수 |")
            lines.append("|---|---|---:|")
            for (dt, med), cnt in sorted(by_date_media.items(), reverse=True)[:40]:
                lines.append(f"| {dt} | {med} | {cnt} |")
        else:
            lines.append("신규 추가된 언론사 인사 발령이 없습니다.")
        lines.append("")
        with open(summary_path, "a", encoding="utf-8") as sf:
            sf.write("\n".join(lines))
    except Exception:
        pass


def main() -> int:
    parser = argparse.ArgumentParser(description="언론사 인사 일일 자동 수집 및 시드 영구 누적 파이프라인")
    parser.add_argument("--days", type=int, default=14, help="최근 탐색 일수 (기본값: 14일)")
    parser.add_argument("--db-path", type=str, default="media_tracker.db", help="SQLite DB 경로")
    parser.add_argument("--seed-path", type=str, default="data/archive_seed.json.gz", help="시드 파일 경로")
    parser.add_argument("--dry-run", action="store_true", help="DB/시드 저장 없이 수집 및 파싱 결과만 출력")
    args = parser.parse_args()

    t0 = time.time()
    kst_now = get_kst_now()
    today_kst = kst_now.strftime("%Y-%m-%d")
    cutoff_date = (kst_now - datetime.timedelta(days=max(1, args.days))).strftime("%Y-%m-%d")

    db_path = args.db_path if os.path.isabs(args.db_path) else os.path.join(PROJECT_ROOT, args.db_path)
    seed_path = args.seed_path if os.path.isabs(args.seed_path) else os.path.join(PROJECT_ROOT, args.seed_path)

    print(f"[Daily Auto-Ingest] KST={kst_now.strftime('%Y-%m-%d %H:%M:%S')} | window={cutoff_date} ~ {today_kst}")

    # CI 환경에서 DB 파일이 없으면 archive_seed.json.gz로부터 자동 복원
    db = MediaDatabase(db_path, auto_seed=True)
    if os.path.exists(seed_path):
        seed_res = db.ensure_seed_data(seed_path=seed_path)
        print(f"[Seed Hydrate] {seed_res}")

    with db.get_connection() as conn:
        c = conn.cursor()
        c.execute("SELECT COUNT(*), MAX(pub_date) FROM personnel_records")
        before_cnt, before_max = c.fetchone()
        c.execute("SELECT DISTINCT article_url FROM personnel_records WHERE article_url IS NOT NULL AND article_url != ''")
        known_urls: Set[str] = {row[0] for row in c.fetchall()}
        c.execute("SELECT pub_date, media, name, dept, rank_title FROM personnel_records")
        existing_keys: Set[Tuple[str, str, str, str, str]] = {tuple(row) for row in c.fetchall()}

    print(f"[Before] records={before_cnt:,}, max_date={before_max}, known_urls={len(known_urls):,}")

    # 안전장치: 시드가 정상 로드되지 않은 빈 DB 상태에서 덮어쓰기 방지
    if os.path.exists(seed_path) and before_cnt < 10000:
        print(f"[ERROR] Base DB record count too low ({before_cnt}); aborting to protect seed integrity.")
        return 1

    cid, csec = load_naver_keys()
    seen_urls: Set[str] = set()
    candidates: List[Dict[str, Any]] = []

    # 1. 4대 공식 인사 섹션 스캔 (기자협회보 WAF 속도 제한 방지를 위해 적정 페이지 수 유지)
    sources = [
        ("연합뉴스", lambda: OnlineNewsTracker.fetch_yonhap_personnel_section(max_pages=10, target_keyword="", seen_urls=seen_urls)),
        ("한국기자협회", lambda: OnlineNewsTracker.fetch_journalist_personnel_section(max_pages=3, target_keyword="", seen_urls=seen_urls)),
        ("뉴스1", lambda: OnlineNewsTracker.fetch_news1_personnel_section(max_pages=6, target_keyword="", seen_urls=seen_urls)),
        ("중앙일보", lambda: OnlineNewsTracker.fetch_joongang_personnel_section(max_pages=5, target_keyword="", seen_urls=seen_urls)),
    ]
    for label, fn in sources:
        try:
            arts = fn()
            added = 0
            for a in arts:
                u = a.get("url", "").strip()
                tit = a.get("title", "").strip()
                dt = str(a.get("date_text", "")).strip()[:10]
                if not u or u in known_urls:
                    continue
                if dt and dt < cutoff_date:
                    continue
                if label != "한국기자협회" and not is_media_title(tit):
                    continue
                candidates.append(a)
                added += 1
            print(f"  [{label}] 탐색 {len(arts)}건 -> 신규 후보 {added}건")
        except Exception as e:
            print(f"  [{label}] 수집 오류 (건너뜀): {e}")

    # 2. 네이버 뉴스 API
    naver_queries = [
        "[인사] 일보", "[인사] 신문", "[인사] 경제", "[인사] 방송",
        "[인사] 뉴스", "[인사] 투데이", "[인사] 데일리", "[인사] 타임스",
        "[인사] 미디어", "[인사] 헤럴드", "<인사> 일보", "<인사> 신문",
    ]
    naver_added = 0
    for q in naver_queries:
        try:
            arts = OnlineNewsTracker.search_online_articles(
                q, max_items=25, client_id=cid, client_secret=csec, full_history=False
            )
            for a in arts:
                u = a.get("url", "").strip()
                tit = a.get("title", "").strip()
                dt = str(a.get("date_text", "")).strip()[:10]
                if not u or u in seen_urls or u in known_urls:
                    continue
                if dt and dt < cutoff_date:
                    continue
                if not is_personnel_article_title(tit, url=u) or not is_media_title(tit):
                    continue
                seen_urls.add(u)
                candidates.append(a)
                naver_added += 1
        except Exception:
            pass
    print(f"  [네이버 뉴스 API] 신규 후보 {naver_added}건")

    # 3. Google News RSS 보조 수집
    rss_queries = ['"[인사]" 일보', '"[인사]" 신문', '"[인사]" 경제', '"[인사]" 방송', '"[인사]" 뉴스']
    rss_arts = fetch_google_news_rss(rss_queries, seen_urls=seen_urls, days=max(1, args.days))
    rss_new = [a for a in rss_arts if a["url"] not in known_urls]
    candidates.extend(rss_new)
    print(f"  [Google News RSS] 신규 후보 {len(rss_new)}건")

    print(f"\n[Fetch & Parse] 총 {len(candidates)}건 본문 수집 및 분석 시작...")

    def fetch_and_parse(art: Dict[str, Any]) -> Tuple[List[Dict[str, Any]], bool]:
        url = art["url"]
        title = art.get("title", "")
        try:
            if "journalist.or.kr" in url:
                time.sleep(0.3)
            fetched = OnlineNewsTracker.fetch_full_text(url)
            body = fetched.get("text", "")
            pub_date = fetched.get("pub_date") or art.get("date_text") or ""
            pub_date = str(pub_date).strip()[:10]
            # 1인 단신 인사 기사(예: ▲보도본부장 홍길동)는 본문이 10~24자일 수 있으므로 8자 기준 적용
            if not body or len(body) < 8 or not re.match(r"^\d{4}-\d{2}-\d{2}$", pub_date):
                return [], False
            if pub_date < cutoff_date or pub_date > today_kst:
                return [], False

            default_media = fetched.get("media") or art.get("media") or ""
            recs = PersonnelRegexParser.parse_article_text(
                article_text=body,
                default_media=default_media,
                article_title=title or fetched.get("title", ""),
                pub_date=pub_date,
                article_url=url,
            )
            valid = [r for r in recs if is_valid_record(r, cutoff_date, today_kst)]
            return valid, True
        except Exception:
            return [], False

    raw_parsed: List[Dict[str, Any]] = []
    fetched_ok = 0
    if candidates:
        with ThreadPoolExecutor(max_workers=4) as ex:
            futs = [ex.submit(fetch_and_parse, a) for a in candidates]
            for fut in as_completed(futs):
                recs, ok = fut.result()
                if ok:
                    fetched_ok += 1
                if recs:
                    raw_parsed.extend(recs)

    new_records: List[Dict[str, Any]] = []
    batch_keys: Set[Tuple[str, str, str, str, str]] = set()
    for r in raw_parsed:
        key = (r["pub_date"], r["media"], r["name"], r.get("dept", ""), r.get("rank_title", ""))
        if key in existing_keys or key in batch_keys:
            continue
        batch_keys.add(key)
        new_records.append(r)

    print(f"  본문 수집 성공: {fetched_ok}건 / 신규 유효 언론사 발령: {len(new_records)}건")

    after_cnt = before_cnt
    if new_records and not args.dry_run:
        engine = PersonnelTrackerEngine(db_path)
        res = engine.process_records(new_records, append=True)
        print(f"  [DB Merge] {res}")

        with db.get_connection() as conn:
            c = conn.cursor()
            c.execute("SELECT COUNT(*), MAX(pub_date) FROM personnel_records")
            after_cnt, after_max = c.fetchone()

        if after_cnt > before_cnt:
            dumped = db.dump_seed_data(seed_path=seed_path)
            print(f"  [Seed Sync] {seed_path} 갱신 완료 ({dumped:,}건, max_date={after_max})")
        else:
            print("  [Seed Sync] 실질 증가 레코드 없음 (시드 덮어쓰기 생략)")
    elif args.dry_run:
        print("  [Dry-Run] DB 및 시드 갱신을 생략합니다.")
        for r in new_records[:25]:
            print(f"    {r['pub_date']} | {r['media']} | {r['dept']} | {r['rank_title']} | {r['name']}")
    else:
        print("  신규 적재할 레코드가 없습니다. 기존 시드를 유지합니다.")

    elapsed = time.time() - t0
    write_step_summary(today_kst, cutoff_date, before_cnt, after_cnt, new_records, elapsed, args.dry_run)
    print(f"[Done] records={before_cnt:,} -> {after_cnt:,} (+{after_cnt - before_cnt:,}), elapsed={elapsed:.1f}s")
    return 0


if __name__ == "__main__":
    sys.exit(main())
