"""
scripts/ingest_hankyung_20261211.py
===================================
한국경제신문 2026-12-11자 부장 인사(9명 보임·전보, 산업부·증권부 부장 유임)를
media_tracker.db에 멱등 적재하고, 기존 한국경제 재직자 7명의 경력 ID를 연계한 뒤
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
    normalize_media_name,
)

PUB_DATE = "2026-12-11"
MEDIA = normalize_media_name("한국경제")
ARTICLE_TITLE = "[인사] 한국경제"
RANK_TITLE = "부장"
RANK_LEVEL = parse_rank_level("부장")

# (name, dept, action_type, domain_override, raw_text)
RAW_ENTRIES: List[Tuple[str, str, str, str, str]] = [
    ("이호기", "사회부", "전보", "사회/법조", "한국경제 사회부장 이호기"),
    ("임도원", "경제부", "전보", "경제/산업/금융", "한국경제 경제부장 임도원"),
    ("이태호", "마켓인사이트부(MI)", "전보", "경제/산업/금융", "한국경제 마켓인사이트부(MI) 부장 이태호"),
    ("안재광", "유통부", "보임", "경제/산업/금융", "한국경제 유통부장 안재광"),
    ("전설리", "문화부", "전보", "문화/스포츠/연예", "한국경제 문화부장 전설리"),
    ("박종서", "금융부", "전보", "경제/산업/금융", "한국경제 금융부장 박종서"),
    ("노경목", "정치부", "전보", "정치/외교", "한국경제 정치부장 노경목"),
    ("정인설", "AI반도체부", "전보", "IT/과학/테크", "한국경제 AI반도체부장 정인설"),
    ("정영효", "중기바이오부", "보임", "바이오/헬스케어", "한국경제 중기바이오부장 정영효"),
]


def main() -> None:
    db_path = os.path.join(PROJECT_ROOT, "media_tracker.db")
    db = MediaDatabase(db_path, auto_seed=True)

    with db.get_connection() as conn:
        c = conn.cursor()

        # 1. 멱등성 보장
        c.execute(
            "DELETE FROM personnel_records WHERE media = ? AND pub_date = ? AND article_title = ?",
            (MEDIA, PUB_DATE, ARTICLE_TITLE),
        )
        if c.rowcount:
            print(f"Cleared {c.rowcount} prior {MEDIA} {PUB_DATE} rows (idempotency)")

        touched_rids: List[str] = []
        reused = 0
        created = 0

        for name, dept, action_type, dom_override, raw_text in RAW_ENTRIES:
            domain = dom_override or classify_domain(dept)
            existing = c.execute(
                """
                SELECT reporter_id
                FROM reporters
                WHERE name = ? AND current_media = ?
                ORDER BY last_seen DESC
                LIMIT 1
                """,
                (name, MEDIA),
            ).fetchone()

            if existing:
                rep_id = existing[0]
                reused += 1
            else:
                rep_id = f"{name}_hk_2026"
                created += 1

            c.execute(
                """
                INSERT INTO personnel_records
                (pub_date, media, dept, domain, rank_title, rank_level, name, action_type, email, raw_text, reporter_id, article_title, article_url)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, '', ?, ?, ?, '')
                """,
                (PUB_DATE, MEDIA, dept, domain, RANK_TITLE, RANK_LEVEL, name, action_type, raw_text, rep_id, ARTICLE_TITLE),
            )
            touched_rids.append(rep_id)

        # 2. reporters 테이블 동기화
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
        print(f"Inserted {len(RAW_ENTRIES)} 한국경제 records (reused IDs: {reused}, new IDs: {created})")

    seed_cnt = db.dump_seed_data()
    stats = db.get_stats()
    print(f"Rebuilt seed ({seed_cnt} records): {stats}")

    # 3. 검증 출력
    with db.get_connection() as conn:
        c = conn.cursor()
        print("\nVerified 2026-12-11 한국경제 records:")
        for r in c.execute(
            """
            SELECT pub_date, media, action_type, dept, rank_title, name, reporter_id
            FROM personnel_records
            WHERE media = ? AND pub_date = ? AND article_title = ?
            ORDER BY id
            """,
            (MEDIA, PUB_DATE, ARTICLE_TITLE),
        ).fetchall():
            print(" ", tuple(r))


if __name__ == "__main__":
    main()
