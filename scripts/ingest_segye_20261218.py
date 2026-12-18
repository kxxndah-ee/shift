"""
scripts/ingest_segye_20261218.py
================================
2026년 12월 18일자(발표 기준) 세계일보 인사발령(전보·보직 변경 9명, 퇴사/세계일보제작단 2명 = 총 11명)을
media_tracker.db에 멱등 적재하고 배포용 시드(data/archive_seed.json.gz)를 동기화합니다.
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
    is_excluded_department,
    normalize_media_name,
    parse_rank_level,
)

PUB_DATE = "2026-12-18"
MEDIA = normalize_media_name("세계일보")
ARTICLE_TITLE = "[인사] 세계일보"

# 기존 DB에서 세계일보 동일인으로 검증된 reporter_id 매핑
VERIFIED_EXISTING_IDS: Dict[str, str] = {
    "엄형준": "엄형준_c2_세계일",
    "이재호": "이재호_c3_KBS",
    "주춘렬": "주춘렬_c1_세계일",
    "김기동": "김기동_c1_세계일",
    "최형록": "최형록_c1_세계일",
    "조형국": "조형국_c2_세계일",
    "이천종": "이천종_c1_세계일",
    "김정훈": "김정훈_c4_세계일",
    "신규택": "신규택_c1_세계일",
}

# (prev_role, name, new_dept, domain_override, rank_title, rank_level_override, action_type, effective_note)
APPOINTMENTS: List[Tuple[str, str, str, str, str, Optional[int], str, str]] = [
    # ◆ 전보 및 보직 변경 (9명, 2026. 12. 20부)
    (
        "경영전략본부장",
        "엄형준",
        "미래성장본부·AX추진단",
        "기획/논설/편집",
        "본부장(전무·AX추진단장 겸임)",
        9,
        "전보·보직",
        "2026.12.20부",
    ),
    (
        "",
        "이재호",
        "경영관리본부·기획국",
        "기획/논설/편집",
        "본부장(기획국장 겸임·부장)",
        8,
        "전보·보직",
        "2026.12.20부",
    ),
    (
        "논설위원실 수석논설위원",
        "주춘렬",
        "논설위원실",
        "기획/논설/편집",
        "논설실장(부장)",
        7,
        "전보·보직",
        "2026.12.20부",
    ),
    (
        "논설실장",
        "김기동",
        "편집국",
        "기획/논설/편집",
        "편집국장(부장)",
        8,
        "전보·보직",
        "2026.12.20부",
    ),
    (
        "대외협력국 대외협력팀장",
        "최형록",
        "대외협력국",
        "기획/논설/편집",
        "국장직무대행(차장)",
        8,
        "전보·보직",
        "2026.12.20부",
    ),
    (
        "대외협력국 글로벌비전팀장",
        "조형국",
        "조사국",
        "기획/논설/편집",
        "조사국장(부장대우)",
        8,
        "전보·보직",
        "2026.12.20부",
    ),
    (
        "편집국장",
        "이천종",
        "논설위원실",
        "기획/논설/편집",
        "논설위원(부장)",
        7,
        "전보·보직",
        "2026.12.20부",
    ),
    (
        "독자서비스국 지방팀장",
        "김명훈",
        "독자서비스국 수도권팀",
        "기획/논설/편집",
        "부장대우",
        5,
        "전보",
        "2026.12.20부",
    ),
    (
        "조사국장",
        "김정훈",
        "독자서비스국 부산지사",
        "사회/법조",
        "지사장(부장대우)",
        6,
        "전보·보직",
        "2026.12.20부",
    ),
    # ◆ 퇴사(의원면직) 및 세계일보제작단 전출
    (
        "대외협력국장 (의원면직)",
        "신규택",
        "세계일보제작단 경영관리국",
        "기획/논설/편집",
        "국장(부국장)",
        8,
        "전출·보직",
        "대외협력국장 면·의원면직 후 세계일보제작단 경영관리국장, 2026.12.20부",
    ),
    # ◆ 퇴사 (의원면직)
    (
        "AI혁신미디어국 디지털뉴스부",
        "허은선",
        "AI혁신미디어국 디지털뉴스부",
        "IT/과학/바이오",
        "인턴기자",
        1,
        "퇴사",
        "의원면직, 2026.12.15부",
    ),
]

assert len(APPOINTMENTS) == 11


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
            eff_note,
        ) in APPOINTMENTS:
            assert not is_excluded_department(new_dept), f"Excluded dept: {new_dept}"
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

            if action_type == "퇴사":
                raw_text = f"{MEDIA} {prev_role} {name} {rank_title} (퇴사 · {eff_note})"
            elif prev_role:
                raw_text = f"{MEDIA} {prev_role} → {new_dept} {name} {rank_title} ({action_type}, {eff_note})"
            else:
                raw_text = f"{MEDIA} {new_dept} {name} {rank_title} ({action_type}, {eff_note})"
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
