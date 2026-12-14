"""
scripts/ingest_hankyung_20261211.py
===================================
2026년 12월 11일자 한국경제신문(16명)·한경닷컴(1명)·한국경제TV(1명) 공식 인사발령
총 18명을 정제·중복 제거하여 media_tracker.db에 멱등 적재하고
배포용 시드(data/archive_seed.json.gz)를 동기화합니다.
"""

import os
import sys
from typing import List, Optional, Tuple

try:
    sys.stdout.reconfigure(encoding="utf-8")
except Exception:
    pass

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

from data_pipeline import (
    MediaDatabase,
    classify_domain,
    parse_rank_level,
)

PUB_DATE = "2026-12-11"

# (media, name, dept, rank_title, rank_level, action_type, domain, article_title, raw_text)
OFFICIAL_ENTRIES: List[Tuple[str, str, str, str, int, str, str, str, str]] = [
    # ◈ 한국경제신문 (16명, 전보)
    ("한국경제", "조진형", "기획조정실 데이터전략부", "부장(한경에이셀 공동대표 내정)", parse_rank_level("부장"), "전보", "IT/과학/테크", "[인사] 한국경제신문", "기획조정실 데이터전략부장 겸 한경에이셀 공동대표(내정) 조진형"),
    ("한국경제", "오상헌", "미래전략실", "실장", parse_rank_level("실장"), "전보", "경제/산업/금융", "[인사] 한국경제신문", "미래전략실장 오상헌"),
    ("한국경제", "이태훈", "논설위원실", "논설위원", parse_rank_level("논설위원"), "전보", "일반", "[인사] 한국경제신문", "논설위원실 논설위원 이태훈"),
    ("한국경제", "강동균", "편집국 콘텐츠총괄", "부국장", parse_rank_level("부국장"), "전보", "일반", "[인사] 한국경제신문", "편집국 콘텐츠총괄 부국장 강동균"),
    ("한국경제", "이상열", "편집국 겸 글로벌포럼사무국", "부국장(글로벌포럼사무국장 겸임)", parse_rank_level("부국장"), "전보", "국제/글로벌", "[인사] 한국경제신문", "편집국 부국장 겸 글로벌포럼사무국장 이상열"),
    ("한국경제", "노경목", "정치부", "부장", parse_rank_level("부장"), "전보", "정치/외교", "[인사] 한국경제신문", "편집국 정치부장 노경목"),
    ("한국경제", "임도원", "경제부", "부장", parse_rank_level("부장"), "전보", "경제/산업/금융", "[인사] 한국경제신문", "편집국 경제부장 임도원"),
    ("한국경제", "박종서", "금융부", "부장", parse_rank_level("부장"), "전보", "경제/산업/금융", "[인사] 한국경제신문", "편집국 금융부장 박종서"),
    ("한국경제", "이호기", "사회부", "부장", parse_rank_level("부장"), "전보", "사회/법조", "[인사] 한국경제신문", "편집국 사회부장 이호기"),
    ("한국경제", "좌동욱", "국제부", "부장", parse_rank_level("부장"), "전보", "국제/글로벌", "[인사] 한국경제신문", "편집국 국제부장 좌동욱"),
    ("한국경제", "안재광", "유통산업부", "부장", parse_rank_level("부장"), "전보", "경제/산업/금융", "[인사] 한국경제신문", "편집국 유통산업부장 안재광"),
    ("한국경제", "정인설", "AI·반도체부", "부장", parse_rank_level("부장"), "전보", "IT/과학/테크", "[인사] 한국경제신문", "편집국 AI·반도체부장 정인설"),
    ("한국경제", "정영효", "중기·바이오부", "부장", parse_rank_level("부장"), "전보", "바이오/헬스케어", "[인사] 한국경제신문", "편집국 중기·바이오부장 정영효"),
    ("한국경제", "이태호", "마켓인사이트부", "부장", parse_rank_level("부장"), "전보", "경제/산업/금융", "[인사] 한국경제신문", "편집국 마켓인사이트부장 이태호"),
    ("한국경제", "전설리", "문화스포츠부", "부장", parse_rank_level("부장"), "전보", "문화/스포츠/연예", "[인사] 한국경제신문", "편집국 문화스포츠부장 전설리"),
    ("한국경제", "이고운", "오피니언부", "부장", parse_rank_level("부장"), "전보", "일반", "[인사] 한국경제신문", "편집국 오피니언부장 이고운"),
    # ◈ 한경닷컴 (1명)
    ("한경닷컴", "김재후", "뉴스국", "국장", parse_rank_level("국장"), "전보", "일반", "[인사] 한경닷컴", "한경닷컴 뉴스국장 김재후"),
    # ◈ 한국경제TV (1명)
    ("한국경제TV", "송형석", "보도국 글로벌마켓부", "부장", parse_rank_level("부장"), "전보", "경제/산업/금융", "[인사] 한국경제TV", "한국경제TV 보도국 글로벌마켓부장 송형석"),
]

assert len(OFFICIAL_ENTRIES) == 18


def main() -> None:
    db_path = os.path.join(PROJECT_ROOT, "media_tracker.db")
    db = MediaDatabase(db_path, auto_seed=True)

    target_names = [e[1] for e in OFFICIAL_ENTRIES]

    with db.get_connection() as conn:
        c = conn.cursor()

        # 기존 자동수집 기사의 원문 URL이 있으면 보존
        url_row = c.execute(
            """
            SELECT article_url FROM personnel_records
            WHERE pub_date = ? AND media IN ('한국경제', '한경닷컴', '한국경제TV') AND COALESCE(article_url, '') != ''
            LIMIT 1
            """,
            (PUB_DATE,),
        ).fetchone()
        preserved_url = url_row[0] if url_row else ""

        # 대상자 18명의 기존 2026-12-11 한국경제 계열 중복/약식 레코드만 정리 (타 한국경제TV 김민수·신용훈·조현석 보존)
        placeholders = ",".join("?" * len(target_names))
        # 삭제 전 각 대상자의 기존 reporter_id 맵 확보
        prior_rids = {}
        for nm in target_names:
            r = c.execute(
                """
                SELECT reporter_id FROM reporters
                WHERE name = ? AND current_media IN ('한국경제', '한경닷컴', '한국경제TV')
                ORDER BY CASE WHEN reporter_id LIKE '%_c%' THEN 0 ELSE 1 END, first_seen ASC
                LIMIT 1
                """,
                (nm,),
            ).fetchone()
            if r:
                prior_rids[nm] = r[0]

        c.execute(
            f"""
            DELETE FROM personnel_records
            WHERE pub_date = ?
              AND media IN ('한국경제', '한경닷컴', '한국경제TV')
              AND name IN ({placeholders})
            """,
            [PUB_DATE] + target_names,
        )
        print(f"Cleared {c.rowcount} prior/duplicate 2026-12-11 Hankyung rows for 18 appointees (preserved_url={bool(preserved_url)})")

        # 18명 공식 레코드 적재
        touched_rids: List[str] = []
        for med, name, dept, rank_t, rank_l, act, dom, art_tit, raw_txt in OFFICIAL_ENTRIES:
            domain = dom or classify_domain(dept)
            rep_id = prior_rids.get(name) or f"{name}_hk_2026"
            c.execute(
                """
                INSERT INTO personnel_records
                (pub_date, media, dept, domain, rank_title, rank_level, name, action_type, email, raw_text, reporter_id, article_title, article_url)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, '', ?, ?, ?, ?)
                """,
                (PUB_DATE, med, dept, domain, rank_t, rank_l, name, act, raw_txt, rep_id, art_tit, preserved_url),
            )
            touched_rids.append(rep_id)

        # 대상자 18명의 고아 중복 reporters 행(레코드 0건인 _hk_2026 등) 정리
        c.execute(
            f"""
            DELETE FROM reporters
            WHERE name IN ({placeholders})
              AND current_media IN ('한국경제', '한경닷컴', '한국경제TV')
              AND NOT EXISTS (SELECT 1 FROM personnel_records pr WHERE pr.reporter_id = reporters.reporter_id)
            """,
            target_names,
        )
        if c.rowcount:
            print(f"Cleaned {c.rowcount} orphan duplicate reporter rows")

        # reporters 마스터 테이블 정합성 동기화
        for rid in sorted(set(touched_rids)):
            latest = c.execute(
                """
                SELECT name, media, dept, rank_title, pub_date
                FROM personnel_records
                WHERE reporter_id = ?
                ORDER BY pub_date DESC, id DESC
                LIMIT 1
                """,
                (rid,),
            ).fetchone()
            first_dt = c.execute(
                "SELECT MIN(pub_date) FROM personnel_records WHERE reporter_id = ?",
                (rid,),
            ).fetchone()[0]
            if latest:
                nm, med, dp, rk, last_dt = latest
                c.execute(
                    """
                    INSERT OR REPLACE INTO reporters
                    (reporter_id, name, email, current_media, current_dept, current_rank, first_seen, last_seen, display_label)
                    VALUES (?, ?, '', ?, ?, ?, ?, ?, ?)
                    """,
                    (rid, nm, med, dp, rk, first_dt, last_dt, f"{nm} : {med} {dp}"),
                )

        conn.commit()

    seed_cnt = db.dump_seed_data()
    stats = db.get_stats()
    print(f"Rebuilt seed ({seed_cnt} records): {stats}")

    with db.get_connection() as conn:
        c = conn.cursor()
        rows = c.execute(
            f"""
            SELECT pub_date, media, action_type, dept, rank_title, name, reporter_id
            FROM personnel_records
            WHERE pub_date = ? AND media IN ('한국경제', '한경닷컴', '한국경제TV') AND name IN ({placeholders})
            ORDER BY media, id
            """,
            [PUB_DATE] + target_names,
        ).fetchall()
        print(f"\nVerified {len(rows)} official 2026-12-11 Hankyung group records:")
        for r in rows:
            print(" ", tuple(r))
        assert len(rows) == 18


if __name__ == "__main__":
    main()
