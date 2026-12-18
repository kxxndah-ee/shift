"""
scripts/ingest_etoday_20261218.py
=================================
2026년 12월 18일자 이투데이 인사이동 및 보직발령(5명)을 media_tracker.db에
멱등 적재하고 배포용 시드(data/archive_seed.json.gz)를 동기화합니다.
"""

import os
import sys
from typing import Dict, List, Optional, Tuple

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
    normalize_media_name,
    parse_rank_level,
)

PUB_DATE = "2026-12-18"
MEDIA = normalize_media_name("이투데이")
ARTICLE_TITLE = "[인사] 이투데이"

# 기존 DB에서 이투데이 동일인으로 검증된 reporter_id 매핑
VERIFIED_EXISTING_IDS: Dict[str, str] = {
    "문선영": "문선영_c3_이투데",
    "구성헌": "구성헌_c1_이투데",
    "송영록": "송영록_c1_이투데",
}

# (prev_role, name, new_dept, domain_override, rank_title, rank_level_override, action_type, note)
APPOINTMENTS: List[Tuple[str, str, str, str, str, Optional[int], str, str]] = [
    (
        "정치사회부",
        "문선영",
        "정치경제부",
        "",
        "부장(부장대우)",
        6,
        "전보·보직",
        "",
    ),
    (
        "마켓부장",
        "구성헌",
        "금융부",
        "경제/산업/금융",
        "부장",
        6,
        "전보·보직",
        "",
    ),
    (
        "금융부장",
        "송영록",
        "마켓부",
        "경제/산업/금융",
        "부장(부장대우·금융에디터)",
        6,
        "전보·보직",
        "금융에디터유지",
    ),
    (
        "생활문화부 문화팀",
        "송석주",
        "콘텐츠혁신부 컬처팀",
        "문화/스포츠",
        "기자",
        2,
        "전보",
        "",
    ),
    (
        "광고국",
        "김성용",
        "경영기획실 AX추진부",
        "기획/논설/편집",
        "부장(부국장)",
        7,
        "전보·보직",
        "",
    ),
]

assert len(APPOINTMENTS) == 5


def main() -> None:
    db_path = os.path.join(PROJECT_ROOT, "media_tracker.db")
    db = MediaDatabase(db_path, auto_seed=True)

    with db.get_connection() as conn:
        c = conn.cursor()

        # 1. 멱등성 보장
        c.execute(
            """
            DELETE FROM personnel_records
            WHERE pub_date = ?
              AND media = ?
              AND article_title = ?
            """,
            (PUB_DATE, MEDIA, ARTICLE_TITLE),
        )
        if c.rowcount:
            print(f"Cleared {c.rowcount} prior {PUB_DATE} {MEDIA} rows")

        touched_rids: List[str] = []
        reused = 0
        created = 0

        for (
            prev_role,
            name,
            new_dept,
            dom_override,
            rank_title,
            rk_override,
            action_type,
            note,
        ) in APPOINTMENTS:
            domain = dom_override or classify_domain(new_dept)
            rank_level = (
                rk_override if rk_override is not None else parse_rank_level(rank_title)
            )

            if name in VERIFIED_EXISTING_IDS:
                rep_id = VERIFIED_EXISTING_IDS[name]
                reused += 1
            else:
                rep_id = f"{name}_{MEDIA[:3]}_20261218"
                created += 1

            raw_parts = [
                f"{MEDIA} {prev_role} → {new_dept} {name} {rank_title} ({action_type})"
            ]
            if note:
                raw_parts.append(f"[{note}]")
            raw_text = " ".join(raw_parts)
            assert "->" not in raw_text

            c.execute(
                """
                INSERT INTO personnel_records
                (pub_date, media, dept, domain, rank_title, rank_level, name, action_type, email, raw_text, reporter_id, article_title, article_url)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, '', ?, ?, ?, '')
                """,
                (
                    PUB_DATE,
                    MEDIA,
                    new_dept,
                    domain,
                    rank_title,
                    rank_level,
                    name,
                    action_type,
                    raw_text,
                    rep_id,
                    ARTICLE_TITLE,
                ),
            )
            touched_rids.append(rep_id)

        # 2. reporters 마스터 동기화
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
        print(
            f"Inserted {len(APPOINTMENTS)} {MEDIA} records "
            f"(reused IDs: {reused}, new IDs: {created})"
        )

    seed_cnt = db.dump_seed_data()
    stats = db.get_stats()
    print(f"Rebuilt seed ({seed_cnt} records): {stats}")


if __name__ == "__main__":
    main()
