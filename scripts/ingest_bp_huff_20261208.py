"""
scripts/ingest_bp_huff_20261208.py
=================================
2026-12-08 공고(시행일 2026-12-07) 비즈니스포스트(8명) 및 허프포스트코리아(1명) 인사를
media_tracker.db에 멱등 적재하고, 사내 보직·보임 대상자의 타 매체 동명이인 오병합을 방지한 뒤
배포용 시드(data/archive_seed.json.gz)를 동기화합니다.
"""

import os
import sys
from typing import Any, Dict, List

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
    classify_domain,
    parse_rank_level,
    normalize_media_name,
)

PUB_DATE = "2026-12-08"

# (media, name, dept, rank_title, rank_level, action_type, article_title, raw_text)
RAW_ENTRIES = [
    # 1. 임원·국장급 보임 (시행일 2026-12-07)
    (
        "비즈니스포스트", "조태진", "논설실", "논설주간", parse_rank_level("논설주간"),
        "보임", "[인사] 비즈니스포스트",
        "조태진 비즈니스포스트 논설주간 (시행일 2026-12-07)",
    ),
    (
        "비즈니스포스트", "이지형", "편집국", "편집국장", parse_rank_level("편집국장"),
        "보임", "[인사] 비즈니스포스트",
        "이지형 비즈니스포스트 편집국장 (시행일 2026-12-07)",
    ),
    (
        "허프포스트코리아", "김승용", "편집국", "편집국장", parse_rank_level("편집국장"),
        "보임", "[인사] 허프포스트코리아",
        "김승용 허프포스트코리아 편집국장 (시행일 2026-12-07)",
    ),
    # 2. 비즈니스포스트 편집국 부장 보직
    (
        "비즈니스포스트", "남희헌", "산업1부", "부장", parse_rank_level("부장"),
        "보직", "[인사] 비즈니스포스트",
        "편집국 산업1부 부장 남희헌",
    ),
    (
        "비즈니스포스트", "나병현", "산업2부", "부장", parse_rank_level("부장"),
        "보직", "[인사] 비즈니스포스트",
        "편집국 산업2부 부장 나병현",
    ),
    (
        "비즈니스포스트", "이한재", "금융부", "부장", parse_rank_level("부장"),
        "보직", "[인사] 비즈니스포스트",
        "편집국 금융부 부장 이한재",
    ),
    (
        "비즈니스포스트", "부광우", "자본시장부 겸 정책경제부", "부장", parse_rank_level("부장"),
        "보직", "[인사] 비즈니스포스트",
        "편집국 자본시장부 부장 겸 정책경제부 부장 부광우",
    ),
    (
        "비즈니스포스트", "김용원", "건설&에너지부 겸 글로벌&기후대응부", "부장", parse_rank_level("부장"),
        "보직", "[인사] 비즈니스포스트",
        "편집국 건설&에너지부 부장 겸 글로벌&기후대응부 부장 김용원",
    ),
    (
        "비즈니스포스트", "박혜린", "유통부", "부장", parse_rank_level("부장"),
        "보직", "[인사] 비즈니스포스트",
        "편집국 유통부 부장 박혜린",
    ),
]


def main() -> None:
    db_path = os.path.join(PROJECT_ROOT, "media_tracker.db")
    # auto_seed=True ensures local DB syncs any newer seed pulled from origin/main first
    db = MediaDatabase(db_path, auto_seed=True)

    # 1. 멱등성 보장: 동일 일자·매체 기존 수동 적재분 제거
    with db.get_connection() as conn:
        c = conn.cursor()
        for med, tit in (
            ("비즈니스포스트", "[인사] 비즈니스포스트"),
            ("허프포스트코리아", "[인사] 허프포스트코리아"),
        ):
            c.execute(
                "DELETE FROM personnel_records WHERE media = ? AND pub_date = ? AND article_title = ?",
                (med, PUB_DATE, tit),
            )
            if c.rowcount:
                print(f"Cleared {c.rowcount} prior {med} {PUB_DATE} rows")
        conn.commit()

    # 2. 레코드 구성 및 엔진 처리
    records: List[Dict[str, Any]] = []
    for media_raw, name, dept, rank_title, rank_lvl, action_type, art_title, raw_text in RAW_ENTRIES:
        med = normalize_media_name(media_raw)
        records.append({
            "pub_date": PUB_DATE,
            "media": med,
            "dept": dept,
            "domain": classify_domain(dept),
            "rank_title": rank_title,
            "rank_level": rank_lvl if rank_lvl is not None else parse_rank_level(rank_title),
            "name": name,
            "action_type": action_type,
            "email": "",
            "raw_text": raw_text,
            "article_title": art_title,
            "article_url": "",
        })

    engine = PersonnelTrackerEngine(db_path)
    res = engine.process_records(records, append=True)
    print("Engine process result:", res)

    # 3. 타 매체 동명이인 오병합 방지 (단, 기존 동일 매체 소속자 예: 조태진 비즈니스포스트는 연속 유지)
    entry_map = {
        (normalize_media_name(m), nm): (dp, rk, act)
        for m, nm, dp, rk, _, act, _, _ in RAW_ENTRIES
    }
    with db.get_connection() as conn:
        c = conn.cursor()
        rows_added = c.execute(
            """
            SELECT media, name, reporter_id, action_type
            FROM personnel_records
            WHERE pub_date = ? AND media IN ('비즈니스포스트', '허프포스트코리아')
            """,
            (PUB_DATE,),
        ).fetchall()

        for med, nm, old_rid, old_act in rows_added:
            if (med, nm) not in entry_map:
                continue
            dp, rk, true_act = entry_map[(med, nm)]
            other_media_cnt = c.execute(
                "SELECT COUNT(*) FROM personnel_records WHERE reporter_id = ? AND media != ?",
                (old_rid, med),
            ).fetchone()[0]
            same_media_prev = c.execute(
                "SELECT COUNT(*) FROM personnel_records WHERE reporter_id = ? AND media = ? AND pub_date < ?",
                (old_rid, med, PUB_DATE),
            ).fetchone()[0]

            if other_media_cnt > 0 and same_media_prev == 0:
                new_rid = f"{nm}_{med[:3]}_2026"
                c.execute(
                    "UPDATE personnel_records SET action_type = ?, reporter_id = ? WHERE media = ? AND pub_date = ? AND name = ?",
                    (true_act, new_rid, med, PUB_DATE, nm),
                )
                c.execute(
                    "DELETE FROM job_changes WHERE name = ? AND to_media = ? AND to_date = ?",
                    (nm, med, PUB_DATE),
                )
                c.execute(
                    """
                    INSERT OR REPLACE INTO reporters
                    (reporter_id, name, email, current_media, current_dept, current_rank, first_seen, last_seen, display_label)
                    VALUES (?, ?, '', ?, ?, ?, ?, ?, ?)
                    """,
                    (new_rid, nm, med, dp, rk, PUB_DATE, PUB_DATE, f"{nm} : {med} {dp}"),
                )
                # 원 소속 타 매체 reporter의 current_media 등이 덮어써졌으면 복구
                orig_latest = c.execute(
                    """
                    SELECT media, dept, rank_title, MIN(pub_date), MAX(pub_date)
                    FROM personnel_records
                    WHERE reporter_id = ?
                    ORDER BY pub_date DESC, id DESC
                    LIMIT 1
                    """,
                    (old_rid,),
                ).fetchone()
                if orig_latest and orig_latest[0]:
                    o_last_row = c.execute(
                        "SELECT media, dept, rank_title, pub_date FROM personnel_records WHERE reporter_id = ? ORDER BY pub_date DESC, id DESC LIMIT 1",
                        (old_rid,),
                    ).fetchone()
                    o_min_dt = c.execute(
                        "SELECT MIN(pub_date) FROM personnel_records WHERE reporter_id = ?",
                        (old_rid,),
                    ).fetchone()[0]
                    c.execute(
                        """
                        UPDATE reporters
                        SET current_media = ?, current_dept = ?, current_rank = ?,
                            first_seen = ?, last_seen = ?, display_label = ?
                        WHERE reporter_id = ?
                        """,
                        (
                            o_last_row[0], o_last_row[1], o_last_row[2],
                            o_min_dt, o_last_row[3], f"{nm} : {o_last_row[0]} {o_last_row[1]}",
                            old_rid,
                        ),
                    )
                print(f"  Isolated homonym for {nm} ({med}) -> {new_rid} (restored {old_rid})")

        conn.commit()

    # 4. 배포 시드(data/archive_seed.json.gz) 동기화
    seed_cnt = db.dump_seed_data()
    stats = db.get_stats()
    print(f"Rebuilt seed ({seed_cnt} records): {stats}")

    # 5. 검증 출력
    with db.get_connection() as conn:
        c = conn.cursor()
        verify_rows = c.execute(
            """
            SELECT pub_date, media, action_type, dept, rank_title, name, reporter_id
            FROM personnel_records
            WHERE pub_date = ? AND media IN ('비즈니스포스트', '허프포스트코리아')
            ORDER BY media, id
            """,
            (PUB_DATE,),
        ).fetchall()
        print(f"\nVerified {len(verify_rows)} records for {PUB_DATE}:")
        for vr in verify_rows:
            print(" ", vr)


if __name__ == "__main__":
    main()
