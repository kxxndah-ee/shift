"""
scripts/comprehensive_economicreview_backfill.py
================================================
이코노믹리뷰(econovill.com) 2005~2026년 공식 인사 발령 기사 정밀 전수 백필 스크립트.
- 한국기자협회보(journalist.or.kr)
- Daum 뉴스 연도별 검색 (2005~2026)
- Naver 뉴스 구간별 검색 (2005~2026)
- 이코노믹리뷰 자체 사이트(econovill.com)
본문 전용 컨테이너 추출 + 푸터/사이드바 절단 + 한국 성씨 기반 정밀 필터링으로
노이즈 없이 순수 '이코노믹리뷰 자체 인사'만 DB 및 시드에 적재합니다.
"""

import os
import sys
import re
import urllib.parse
import urllib3
import requests
from bs4 import BeautifulSoup
from typing import Dict, List, Any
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
    is_excluded_department,
    normalize_media_name,
)

HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
}

# 한국 주요 성씨 (99.9% 커버)
KOREAN_SURNAMES = set(
    "김이박최정강조윤장임한오서신권황안송전홍류고문양손배백허유남심노하곽성차주우구라민진지엄채원천방공현함변염여추도소석선설마길연위표명기반왕금옥육인맹제모탁국어은편용예경봉사부황보제갈남궁선우서문독고"
)

INVALID_NAMES = {
    "기사입력", "구글", "선호", "출처로", "추가", "편집", "편집인", "편집국", "산업부", "경제부",
    "신규임용", "상임위원", "직급", "폐지", "경영진", "로봇기업", "반도체", "공급망", "의존은",
    "위험", "중국과", "가속화", "되는", "전력화", "교역", "감소로", "이어진다", "대규모", "산업",
    "프로젝트", "온실가스", "감축", "목표", "이행에", "새로운", "과제로", "대두", "어떻게", "인재를",
    "뽑아야", "하나", "차선", "상태", "살핀다", "연구", "방향", "모색", "로보틱스", "승진", "전보",
    "보임", "발령", "선임", "임명", "이사", "전무", "상무", "부사장", "사장", "국장", "부국장",
    "부장", "차장", "팀장", "기자", "대표", "대표이사", "본사", "총괄", "데일리", "리뷰", "뉴스",
    "이코노믹", "언론사", "미디어", "신문", "방송", "온라인", "디지털", "콘텐츠", "마케팅",
    "기획", "전략", "사업", "영업", "광고", "경영", "지원", "관리", "홍보", "대외", "협력",
}

all_articles: Dict[str, Dict[str, Any]] = {}


def add_art(url: str, title: str, src: str, date_hint: str = ""):
    if not url or not title:
        return
    u = url.strip()
    if u in all_articles:
        return
    if any(b in title for b in ["부고", "[부고]", "<부고>", "별세", "화촉", "결혼"]):
        return
    all_articles[u] = {
        "url": u,
        "title": title.strip(),
        "source": src,
        "date_hint": date_hint.strip()
    }


def is_er_personnel_title(t: str) -> bool:
    if not t:
        return False
    has_er = "이코노믹리뷰" in t
    has_kw = any(k in t for k in ["[인사]", "<인사>", "인사", "선임", "승진", "보임", "전보", "임명", "대표이사", "편집국장", "부국장"])
    is_digest = any(k in t for k in ["[인사]", "<인사>", "인사"]) and (has_er or "오늘의 인사" in t or "일 인사" in t or "언론사" in t or "外" in t)
    return (has_er and has_kw) or is_digest


def is_valid_korean_person_name(name: str) -> bool:
    if not name:
        return False
    n = name.strip()
    if not re.fullmatch(r"[가-힣]{2,4}", n):
        return False
    if n in INVALID_NAMES:
        return False
    if n[0] not in KOREAN_SURNAMES:
        return False
    if any(n.endswith(sfx) for sfx in ["으로", "에서", "까지", "부터", "하는", "되는", "이다", "한다", "했다", "있는", "없는", "보다", "에게", "에는", "에도", "이나", "지만"]):
        return False
    return True


def is_valid_dept(dept: str) -> bool:
    if not dept:
        return True
    d = dept.strip()
    if len(d) > 22:
        return False
    bad_markers = [
        "[단독]", "…", "?", "!", "매체", "기업", "중국", "미국", "현대차", "KT",
        "고위공무원", "행정심판", "위원회", "석유", "로보월드", "AI ", "ICES",
        "구글", "기사입력", "저작권", "무단", "많이 본", "관련기사", "추천기사",
        "2010", "2011", "2012", "2013", "2014", "2015", "2016", "2017", "2018", "2019", "2020"
    ]
    if any(bm in d for bm in bad_markers):
        return False
    return True


def trim_article_footer(body: str) -> str:
    stop_markers = [
        "저작권자", "무단 전재", "무단전재", "구글 뉴스", "구글뉴스", "관련기사",
        "많이 본 뉴스", "많이본뉴스", "추천기사", "이 기사를 추천", "기자의 다른 기사",
        "Copyright", "COPYRIGHT", "재배포 금지", "이상 끝", "◆ 이코노믹리뷰 외"
    ]
    lines = body.splitlines()
    clean_lines = []
    for ln in lines:
        s = ln.strip()
        if any(sm in s for sm in stop_markers):
            break
        clean_lines.append(ln)
    return "\n".join(clean_lines)


def main():
    print("=== [1단계] 이코노믹리뷰(2005~2026) 후보 인사 기사 전수 수집 시작 ===")

    # 0. 확정 핵심 기사 URL
    seed_urls = [
        ("https://www.yna.co.kr/view/AKR20261123060700505?section=people/personnel", "[인사] 이코노믹리뷰", "yna", "2026-11-23"),
        ("https://www.yna.co.kr/view/AKR20261106107800505?section=people/personnel", "[인사] 이코노믹리뷰", "yna", "2026-11-06"),
        ("https://www.yna.co.kr/view/AKR20261012082400505?section=people/personnel", "[인사] 이코노믹리뷰", "yna", "2026-10-12"),
        ("https://www.journalist.or.kr/news/article.html?no=25083", "1월3~4일 인사", "journalist", "2011-01-05"),
        ("https://www.journalist.or.kr/news/article.html?no=24145", "9월6일 인사", "journalist", "2010-09-06"),
    ]
    for u, t, s, d in seed_urls:
        add_art(u, t, s, d)

    # 1. 한국기자협회보 (journalist.or.kr)
    print("1. 한국기자협회(journalist.or.kr) 이코노믹리뷰 수집...")
    for page in range(1, 15):
        url = f"https://www.journalist.or.kr/news/search_result.html?search={urllib.parse.quote('이코노믹리뷰')}&sort=1&page={page}"
        try:
            r = requests.get(url, headers=HEADERS, timeout=5, verify=False)
            if r.status_code != 200:
                break
            soup = BeautifulSoup(r.content, "html.parser")
            found = 0
            for a in soup.find_all("a", href=True):
                h = a["href"]
                t = a.get_text(strip=True)
                if "article.html?no=" in h and t and is_er_personnel_title(t):
                    m_no = re.search(r"no=(\d+)", h)
                    if m_no:
                        full_u = f"https://www.journalist.or.kr/news/article.html?no={m_no.group(1)}"
                        add_art(full_u, t, "journalist")
                        found += 1
            if found == 0 and page > 2:
                break
        except Exception:
            break
    print(f"   -> 기자협회보 완료 (누적: {len(all_articles)}건)")

    # 2. Daum News 연도별(2005~2026) 수집
    print("2. Daum News 연도별(2005~2026) 이코노믹리뷰 수집...")
    daum_queries = [
        "[인사] 이코노믹리뷰",
        "[인사]이코노믹리뷰",
        "이코노믹리뷰 인사",
        "이코노믹리뷰 부국장",
        "이코노믹리뷰 편집국장",
        "이코노믹리뷰 선임",
        "이코노믹리뷰 승진",
    ]

    def fetch_daum_task(args):
        yr, q = args
        found_items = []
        for p in range(1, 3):
            url = f"https://search.daum.net/search?w=news&nil_search=btn&DA=STC&enc=utf8&cluster=y&cluster_page=1&q={urllib.parse.quote(q)}&sd={yr}0101000000&ed={yr}1231235959&period=u&p={p}"
            try:
                r = requests.get(url, headers=HEADERS, timeout=4, verify=False)
                if r.status_code != 200:
                    break
                soup = BeautifulSoup(r.content, "html.parser")
                items = soup.select('a.tit_main, a.f_link_b, a[data-tiara-layer="article_title"]')
                if not items:
                    break
                for a in items:
                    t = a.get_text(strip=True)
                    h = a.get("href", "")
                    if is_er_personnel_title(t) and "이코노믹리뷰" in t:
                        found_items.append((h, t, f"{yr}-01-01"))
            except Exception:
                break
        return found_items

    daum_tasks = [(yr, q) for yr in range(2005, 2027) for q in daum_queries]
    with ThreadPoolExecutor(max_workers=8) as ex:
        for res in ex.map(fetch_daum_task, daum_tasks):
            for h, t, dh in res:
                add_art(h, t, "daum", dh)
    print(f"   -> Daum 완료 (누적: {len(all_articles)}건)")

    # 3. Naver News 구간별 수집 (2005~2026)
    print("3. Naver News 구간별(2005~2026) 이코노믹리뷰 수집...")
    naver_queries = [
        '"[인사] 이코노믹리뷰"',
        '"[인사]이코노믹리뷰"',
        '"이코노믹리뷰" "[인사]"',
        '"이코노믹리뷰" 인사 편집국',
        '"이코노믹리뷰" 부국장 인사',
        '"이코노믹리뷰" 국장 인사',
        '"이코노믹리뷰" 대표이사 선임',
        '"이코노믹리뷰" 부사장 인사',
    ]
    intervals = [
        (2005, 2009), (2010, 2012), (2013, 2015),
        (2016, 2018), (2019, 2021), (2022, 2024), (2025, 2026)
    ]

    def fetch_naver_task(args):
        sy, ey, nq = args
        found_items = []
        for start_idx in [1, 11]:
            url = f"https://search.naver.com/search.naver?where=news&query={urllib.parse.quote(nq)}&sort=0&pd=3&ds={sy}.01.01&de={ey}.12.31&nso=so:r,p:from{sy}0101to{ey}1231,a:all&start={start_idx}"
            try:
                r = requests.get(url, headers=HEADERS, timeout=4, verify=False)
                if r.status_code != 200:
                    continue
                soup = BeautifulSoup(r.content, "html.parser")
                for a in soup.select('a.news_tit, a.W5fYO2_0xMDeLrlx, a[href*="news.naver.com"], a[href*="econovill.com"]'):
                    h = a.get("href", "")
                    t = a.get_text(strip=True).replace("새 창 열림", "").replace("새창열림", "").strip()
                    if not h or not t or len(t) > 90:
                        continue
                    if is_er_personnel_title(t) and "이코노믹리뷰" in t:
                        found_items.append((h, t, f"{sy}-01-01"))
            except Exception:
                pass
        return found_items

    naver_tasks = [(sy, ey, nq) for (sy, ey) in intervals for nq in naver_queries]
    with ThreadPoolExecutor(max_workers=8) as ex:
        for res in ex.map(fetch_naver_task, naver_tasks):
            for h, t, dh in res:
                add_art(h, t, "naver", dh)
    print(f"   -> Naver 완료 (누적: {len(all_articles)}건)")

    print(f"\n=== [2단계] 총 {len(all_articles)}건 후보 기사 정밀 본문 추출 및 파싱 ===")

    def extract_strict_date(url: str, soup: BeautifulSoup) -> str:
        m = re.search(r"AKR(20[0-2]\d)(\d{2})(\d{2})", url)
        if m:
            return f"{m.group(1)}-{m.group(2)}-{m.group(3)}"
        m = re.search(r"/v/(20[0-2]\d)(\d{2})(\d{2})", url)
        if m:
            return f"{m.group(1)}-{m.group(2)}-{m.group(3)}"
        for meta_prop in ["article:published_time", "og:regDate", "pubdate", "sailthru.date", "date", "dd:published_time"]:
            meta = soup.select_one(f"meta[property='{meta_prop}'], meta[name='{meta_prop}']")
            if meta and meta.get("content"):
                dm = re.search(r"(20[0-2]\d)[.\-/년]\s*(\d{1,2})[.\-/월]\s*(\d{1,2})", meta["content"])
                if dm:
                    return f"{dm.group(1)}-{int(dm.group(2)):02d}-{int(dm.group(3)):02d}"
        for sel in [
            ".media_end_head_info_datestamp_time", "._ARTICLE_DATE_TIME",
            "span.num_date", "span.data_info", "span.date", ".dates",
            ".article_info", ".txt_info", ".info-text", "ul.infomation li", ".news_date", "time"
        ]:
            for elem in soup.select(sel):
                dm = re.search(r"(20[0-2]\d)[.\-/년]\s*(\d{1,2})[.\-/월]\s*(\d{1,2})", elem.get_text())
                if dm:
                    return f"{dm.group(1)}-{int(dm.group(2)):02d}-{int(dm.group(3)):02d}"
        return ""

    def extract_strict_body(soup: BeautifulSoup) -> str:
        for tag in soup(["script", "style", "noscript", "header", "footer", "nav", "aside", "form", "iframe"]):
            tag.decompose()
        bad_cls = [
            "media_end_linked", "newsct_footer", "share", "reply", "comment",
            "copyright", "recommend", "footer", "sns", "btn_wrap", "related",
            "popular", "ranking", "hot_news", "side", "aside", "sub_news",
            "rel_news", "article_relation", "box_news", "list_news", "banner"
        ]
        for div in list(soup.find_all(class_=True)):
            cls_str = " ".join(div.get("class", [])).lower()
            if any(bc in cls_str for bc in bad_cls):
                div.decompose()

        strict_selectors = [
            "#article-view-content-div",
            "#newsct_article",
            "#articleBodyContents",
            "#articleBody",
            "section.article_view",
            "div.article_view",
            "#mArticle",
            "div.story-news",
            "div.article_txt",
            "div.article-body",
            "div.article_body",
            "#article_body",
            "div.view_con",
            "div.cnt_view",
            "div.read_body",
            "div.news_view",
            "article.article-veiw-body",
            "article",
        ]
        for sel in strict_selectors:
            b = soup.select_one(sel)
            if b:
                txt = trim_article_footer(b.get_text(separator="\n"))
                if 20 <= len(txt.strip()) <= 8000:
                    return txt
        return ""

    def process_art(art_info: Dict[str, Any]) -> List[Dict[str, Any]]:
        u = art_info["url"]
        t = art_info["title"]
        dh = art_info.get("date_hint", "")
        try:
            r = requests.get(u, headers=HEADERS, timeout=6, verify=False)
            if r.status_code != 200:
                return []
            soup = BeautifulSoup(r.content, "html.parser")
            pub_date = extract_strict_date(u, soup)
            if not pub_date:
                # YNA/Journalist 등 이미 정확한 날짜가 있는 시드만 허용
                if art_info["source"] in ("yna", "journalist") and dh and not dh.endswith("-01-01"):
                    pub_date = dh
                else:
                    return []
            body = extract_strict_body(soup)
            if not body:
                # OnlineNewsTracker 정밀 추출 폴백
                fetched = OnlineNewsTracker.fetch_full_text(u)
                body = trim_article_footer(fetched.get("text", ""))
                if not pub_date and fetched.get("pub_date"):
                    pub_date = str(fetched["pub_date"])[:10]
            if not body or len(body.strip()) < 20:
                return []
            if "이코노믹리뷰" not in t and "이코노믹리뷰" not in body:
                return []

            non_er_title_check = re.sub(r"[\[\(<【]?\s*인사\s*[\]\)>】]?", "", t).strip()
            if "이코노믹리뷰" not in non_er_title_check and "이코노믹리뷰" not in body[:200]:
                default_med = ""
            else:
                default_med = "이코노믹리뷰"

            recs = PersonnelRegexParser.parse_article_text(
                article_text=body,
                default_media=default_med,
                article_title=t,
                pub_date=pub_date,
                article_url=u
            )
            valid = []
            for rec in recs:
                m_norm = normalize_media_name(rec.get("media", ""))
                if m_norm != "이코노믹리뷰":
                    continue
                if is_excluded_department(rec.get("dept", "")):
                    continue
                if not is_valid_korean_person_name(rec.get("name", "")):
                    continue
                if not is_valid_dept(rec.get("dept", "")):
                    continue
                rec["media"] = "이코노믹리뷰"
                valid.append(rec)
            return valid
        except Exception:
            return []

    extracted_records: List[Dict[str, Any]] = []
    with ThreadPoolExecutor(max_workers=10) as ex:
        futs = [ex.submit(process_art, info) for info in all_articles.values()]
        for fut in as_completed(futs):
            res = fut.result()
            if res:
                extracted_records.extend(res)

    print(f"정밀 필터링 완료된 이코노믹리뷰 순수 인사 레코드: {len(extracted_records)}건")
    for r in sorted(extracted_records, key=lambda x: x.get("pub_date", ""), reverse=True)[:40]:
        print(f"  {r['pub_date']} | {r['dept']} | {r['rank_title']} | {r['name']} | {r['article_title'][:35]}")

    if extracted_records:
        print("\n=== [3단계] 이코노믹리뷰 기존 노이즈 제거 후 깨끗하게 DB 병합 및 시드 동기화 ===")
        db_path = os.path.join(PROJECT_ROOT, "media_tracker.db")
        db = MediaDatabase(db_path)
        with db.get_connection() as conn:
            c = conn.cursor()
            c.execute("DELETE FROM personnel_records WHERE media = '이코노믹리뷰'")
            print(f"  기존 이코노믹리뷰 레코드 {c.rowcount}건 정리 완료 (깨끗하게 재구축)")
            conn.commit()

        engine = PersonnelTrackerEngine(db_path)
        res = engine.process_records(extracted_records, append=True)
        print("엔진 처리 결과:", res)

        with db.get_connection() as conn:
            c = conn.cursor()
            c.execute("SELECT SUBSTR(pub_date,1,4) as yr, COUNT(*) FROM personnel_records WHERE media = '이코노믹리뷰' GROUP BY yr ORDER BY yr")
            print("\n이코노믹리뷰 연도별 적재 현황:")
            total_er = 0
            for yr, cnt in c.fetchall():
                print(f"  {yr}년: {cnt}건")
                total_er += cnt
            print(f"  합계: {total_er}건")

            c.execute("SELECT pub_date, dept, rank_title, name FROM personnel_records WHERE media = '이코노믹리뷰' AND (rank_title LIKE '%부국장%' OR dept LIKE '%부국장%') ORDER BY pub_date DESC")
            bg_rows = c.fetchall()
            print(f"\n이코노믹리뷰 부국장 발령 기록 ({len(bg_rows)}건):")
            for row in bg_rows:
                print(" ", tuple(row))

        dumped = db.dump_seed_data()
        print(f"\narchive_seed.json.gz 동기화 완료: {dumped}건")
    else:
        print("신규 추출된 이코노믹리뷰 레코드가 없습니다.")


if __name__ == "__main__":
    main()
