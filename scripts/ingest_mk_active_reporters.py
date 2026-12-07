"""
scripts/ingest_mk_active_reporters.py
=====================================
매일경제신문은 대외 공식 [인사] 공고에 차장대우 이상 승진·보직 인사만 발표하고
편집국 평기자(기자) 전보·입사 인사는 외부 배포하지 않는 관행이 있어,
네이버 매일경제 공식 기자페이지(https://media.naver.com/journalists/009)에서
현직 기자 전원(약 295명)을 조회하여 DB에 누락된 매일경제 평기자를 전수 보강합니다.

- 이미 매일경제 소속으로 DB에 등록된 기자의 공식 [인사] 이력은 보존(중복 삽입 안 함)
- 누락된 현직 매일경제 평기자만 멱등(idempotent) 누적 반영
- 매일경제 과거 파싱 잔여 노이즈(경기/경남 오탐 3건) 함께 정리
- 완료 후 배포용 시드(data/archive_seed.json.gz) 재생성
"""

import os
import re
import sys
import time
import datetime
import sqlite3
import concurrent.futures
from typing import Dict, Any, List, Optional

import requests
from bs4 import BeautifulSoup

ROOT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT_DIR not in sys.path:
    sys.path.insert(0, ROOT_DIR)

from data_pipeline import (
    MediaDatabase,
    classify_domain,
    is_media_organization,
    is_excluded_department,
)

DB_PATH = os.path.join(ROOT_DIR, "media_tracker.db")
TODAY_KST = (
    datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(hours=9)
).strftime("%Y-%m-%d")

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
    ),
    "Accept-Language": "ko-KR,ko;q=0.9",
}

VALID_SURNAMES = set(
    "김이박최정강조윤장임한오서신권황안송류유전홍고문양손배백허남심노하곽성차주우구라민진지엄채원천방공현함변염여추도소석선설마길연위표명기반왕금옥육인맹제모탁국어은편용예경봉사부나빈피태복갈감승음견황보제갈남궁선우독고"
)

NON_PERSON_KEYWORDS = {
    "매일경제", "매경", "매경닷컴", "매경이코노미", "스타투데이", "편집국", "편집부",
    "디지털", "뉴스룸", "뉴스팀", "취재팀", "온라인", "특별취재", "인턴", "객원",
    "사진부", "영상", "미디어", "경제부", "사회부", "정치부", "산업부", "증권부",
    "금융부", "부동산부", "국제부", "문화부", "스포츠부", "오피니언", "논설실",
}

EXPLICIT_DEPT_PATTERNS = [
    "벤처중소기업부", "디지털테크부", "글로벌경제부", "컨슈머마켓부", "문화스포츠부",
    "디지털뉴스부", "콘텐츠기획부", "중소기업부", "자본시장부", "건설부동산부",
    "기업경영팀", "모바일부", "오피니언부", "스타투데이", "지식부",
    "경제부", "금융부", "증권부", "부동산부", "산업부", "정치부", "사회부",
    "국제부", "유통부", "과학기술부", "바이오부", "IT부", "문화부", "스포츠부",
    "편집부", "사진부", "영상부", "영남본부", "중부본부", "호남본부", "전국부",
    "주간국", "월간국", "논설실",
]

SECTION_TO_DEPT = {
    "경제": "경제/산업 취재",
    "정치": "정치부",
    "사회": "사회부",
    "IT/과학": "IT/과학 취재",
    "생활/문화": "문화/생활 취재",
    "세계": "국제/세계 취재",
    "엔터": "스타투데이",
    "연예": "스타투데이",
    "스포츠": "스포츠 취재",
    "오피니언": "오피니언",
}


def is_valid_korean_name(name: str) -> bool:
    if not name or not re.fullmatch(r"[가-힣]{2,4}", name):
        return False
    if name in NON_PERSON_KEYWORDS or is_media_organization(name):
        return False
    if any(kw in name for kw in ("팀", "부", "국", "실", "사", "뉴스", "기자", "매경", "센터")):
        # Allow legitimate 2-3 char names ending in 부/사/실/진/국 only if not desk-like
        if len(name) >= 4 or any(w in name for w in ("뉴스", "기자", "매경", "취재", "편집", "센터", "인턴")):
            return False
    return name[0] in VALID_SURNAMES


def fetch_all_mk_journalists() -> List[Dict[str, Any]]:
    journalists: Dict[str, Dict[str, Any]] = {}
    for page in range(1, 20):
        url = f"https://media.naver.com/journalists/009?page={page}"
        resp = None
        for attempt in range(2):
            try:
                resp = requests.get(url, headers=HEADERS, timeout=12, verify=False)
                if resp.status_code == 200:
                    break
            except Exception:
                time.sleep(0.5)
        if not resp or resp.status_code != 200:
            break
        soup = BeautifulSoup(resp.content, "html.parser")
        cards = soup.select("li.journalist_list_content_item")
        if not cards:
            cards = [li for li in soup.select("li") if li.select_one("a[href*='/journalist/009/']")]
        added = 0
        for li in cards:
            a = li.select_one("a[href*='/journalist/009/']")
            if not a:
                continue
            href = a.get("href", "")
            m = re.search(r"/journalist/009/(\d+)", href)
            if not m:
                continue
            jid = m.group(1)
            if jid in journalists:
                continue
            name_el = li.select_one(".journalist_list_content_name") or a
            raw_name = name_el.get_text(" ", strip=True)
            clean_name = re.sub(
                r"\s*(기자|특파원|논설위원|전문기자|선임기자|에디터|칼럼니스트|PD|아나운서).*$",
                "",
                raw_name,
            ).strip()
            sec_el = (
                li.select_one(".journalist_list_content_tag")
                or li.select_one("[class*='category']")
                or li.select_one("[class*='section']")
            )
            sec_txt = sec_el.get_text(" ", strip=True) if sec_el else ""
            if not sec_txt:
                for p in li.get_text(" | ", strip=True).split("|"):
                    pt = p.strip()
                    if pt in SECTION_TO_DEPT:
                        sec_txt = pt
                        break
            art_a = li.select_one("a[href*='n.news.naver.com']")
            art_title = art_a.get_text(" ", strip=True) if art_a else ""
            journalists[jid] = {
                "jid": jid,
                "name": clean_name,
                "raw_name": raw_name,
                "section": sec_txt,
                "profile_url": f"https://media.naver.com/journalist/009/{jid}",
                "sample_title": art_title,
            }
            added += 1
        if added == 0:
            break
        time.sleep(0.15)
    return list(journalists.values())


def enrich_profile_detail(item: Dict[str, Any]) -> Dict[str, Any]:
    out = dict(item)
    bio_text = ""
    latest_date = TODAY_KST
    try:
        r = requests.get(item["profile_url"], headers=HEADERS, timeout=10, verify=False)
        if r.status_code == 200:
            soup = BeautifulSoup(r.content, "html.parser")
            prof = soup.select_one(".media_reporter_profile")
            if prof:
                bio_text = prof.get_text(" ", strip=True)
            # Extract latest article date if formatted as YYYY.MM.DD
            date_el = soup.select_one(".press_edit_news_date")
            if date_el:
                dt_txt = date_el.get_text(" ", strip=True)
                dm = re.search(r"(\d{4})\.(\d{2})\.(\d{2})", dt_txt)
                if dm:
                    latest_date = f"{dm.group(1)}-{dm.group(2)}-{dm.group(3)}"
    except Exception:
        pass

    dept = ""
    for dp in EXPLICIT_DEPT_PATTERNS:
        if dp in bio_text:
            dept = dp
            break
    if not dept:
        if "사진기자" in bio_text or "[포토]" in item.get("sample_title", ""):
            dept = "사진부"
        elif "특파원" in bio_text or "특파원" in item.get("raw_name", ""):
            dept = "국제/특파원"
        else:
            dept = SECTION_TO_DEPT.get(item.get("section", ""), "편집국 취재")

    if is_excluded_department(dept):
        dept = "편집국 취재"

    rank_title = "특파원" if "특파원" in item.get("raw_name", "") else "기자"
    domain_hint = f"{dept} {item.get('section', '')} {item.get('sample_title', '')}"
    domain = classify_domain(domain_hint)
    if domain == "일반" and item.get("section") == "경제":
        domain = "경제/산업/금융"
    elif domain == "일반" and item.get("section") == "정치":
        domain = "정치/외교"
    elif domain == "일반" and item.get("section") == "사회":
        domain = "사회/법조"
    elif domain == "일반" and item.get("section") == "IT/과학":
        domain = "IT/과학/테크"
    elif domain == "일반" and item.get("section") in ("생활/문화", "엔터", "연예", "스포츠"):
        domain = "문화/스포츠/연예"
    elif domain == "일반" and item.get("section") == "세계":
        domain = "국제/글로벌"

    out["dept"] = dept
    out["rank_title"] = rank_title
    out["domain"] = domain
    out["pub_date"] = latest_date
    out["bio_snippet"] = bio_text[:100]
    return out


def main() -> None:
    print("1. Fetching all active 매일경제 journalists from Naver...")
    all_j = fetch_all_mk_journalists()
    valid_j = [j for j in all_j if is_valid_korean_name(j["name"])]
    skipped_j = [j["raw_name"] for j in all_j if not is_valid_korean_name(j["name"])]
    print(f"   Fetched={len(all_j)}, Valid Korean names={len(valid_j)}, Skipped non-person={len(skipped_j)}")
    if skipped_j:
        print(f"   Skipped sample: {skipped_j[:15]}")

    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()

    # 2. Clean 3 stray parser noise rows in 매일경제
    noise_names = ("경기", "경남", "경기서부", "담당", "부국장대")
    c.execute(
        f"DELETE FROM personnel_records WHERE media LIKE '%매일경제%' AND name IN ({','.join('?' * len(noise_names))})",
        noise_names,
    )
    deleted_noise = c.rowcount
    c.execute(
        f"DELETE FROM reporters WHERE current_media LIKE '%매일경제%' AND name IN ({','.join('?' * len(noise_names))})",
        noise_names,
    )
    print(f"2. Cleaned stray 매일경제 noise rows: {deleted_noise}")

    # Remove any prior run's Naver-directory rows so script is cleanly idempotent
    c.execute("DELETE FROM personnel_records WHERE media = '매일경제' AND raw_text LIKE '매일경제 현직 기자 확인%'")

    # Find names already present in 매일경제 official [인사] records
    existing_mk_names = {
        r[0]
        for r in c.execute(
            "SELECT DISTINCT name FROM personnel_records WHERE media = '매일경제' OR media = '매경'"
        ).fetchall()
    }
    missing = [j for j in valid_j if j["name"] not in existing_mk_names]
    # Deduplicate by name in case a reporter has two Naver IDs
    dedup_missing: Dict[str, Dict[str, Any]] = {}
    for j in missing:
        if j["name"] not in dedup_missing:
            dedup_missing[j["name"]] = j
    missing_list = list(dedup_missing.values())
    print(f"3. Already in 매일경제 DB: {len(valid_j) - len(missing)}, Missing active staff reporters to add: {len(missing_list)}")

    # 4. Enrich each missing reporter's department/date from Naver profile page
    enriched: List[Dict[str, Any]] = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=6) as ex:
        futs = [ex.submit(enrich_profile_detail, j) for j in missing_list]
        for idx, fut in enumerate(concurrent.futures.as_completed(futs), 1):
            enriched.append(fut.result())
            if idx % 40 == 0 or idx == len(missing_list):
                print(f"   Enriched {idx}/{len(missing_list)} profiles...")

    # 5. Insert records & reporters cleanly
    inserted_records = 0
    inserted_reporters = 0
    for item in sorted(enriched, key=lambda x: x["name"]):
        name = item["name"]
        rep_id = f"{name}_c1_매일경"
        # Ensure we don't collide with an existing reporter_id of a different media
        existing_rid = c.execute(
            "SELECT reporter_id, current_media FROM reporters WHERE reporter_id = ?",
            (rep_id,),
        ).fetchone()
        if existing_rid and existing_rid[1] != "매일경제":
            rep_id = f"{name}_mk_{item['jid']}"

        sample_snip = item.get("sample_title", "").replace("\n", " ").strip()[:50]
        raw_txt = f"매일경제 현직 기자 확인 ({item['dept']}, 네이버 기자페이지 · 최근 기사: {sample_snip})"
        c.execute(
            """
            INSERT INTO personnel_records
            (pub_date, media, dept, domain, rank_title, rank_level, name, action_type, email, raw_text, reporter_id, article_title, article_url)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                item["pub_date"],
                "매일경제",
                item["dept"],
                item["domain"],
                item["rank_title"],
                2,
                name,
                "재직·취재 확인",
                "",
                raw_txt,
                rep_id,
                "",
                item["profile_url"],
            ),
        )
        inserted_records += 1

        c.execute(
            """
            INSERT OR REPLACE INTO reporters
            (reporter_id, name, email, current_media, current_dept, current_rank, first_seen, last_seen, display_label)
            VALUES (?, ?, '', '매일경제', ?, ?, ?, ?, ?)
            """,
            (
                rep_id,
                name,
                item["dept"],
                item["rank_title"],
                item["pub_date"],
                item["pub_date"],
                f"{name} : 매일경제 {item['dept']}",
            ),
        )
        inserted_reporters += 1

    conn.commit()
    conn.close()

    # 6. Rebuild seed archive
    db = MediaDatabase(db_path=DB_PATH)
    seed_cnt = db.dump_seed_data()
    stats = db.get_stats()
    print(f"4. Done! Inserted {inserted_records} 매일경제 staff reporter records ({inserted_reporters} reporters).")
    print(f"   Rebuilt seed ({seed_cnt} records): {stats}")


if __name__ == "__main__":
    main()
