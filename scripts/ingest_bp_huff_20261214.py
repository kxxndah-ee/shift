"""
scripts/ingest_bp_huff_20261214.py
==================================
2026년 12월 14일자(시행일) 비즈니스포스트(25명)·허프포스트코리아(13명)
편집국 부서별 인력 배치/전보 총 38명을 media_tracker.db에 멱등 적재하고
배포용 시드(data/archive_seed.json.gz)를 동기화합니다.
"""

import os
import sys
from typing import List, Tuple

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

PUB_DATE = "2026-12-14"

# (media, dept, domain, names)
DEPT_GROUPS: List[Tuple[str, str, str, List[str]]] = [
    # ■ 비즈니스포스트 [편집국] (25명)
    ("비즈니스포스트", "산업부", "경제/산업/금융", ["장은파", "김예원", "조경래", "최재원", "김나영"]),
    ("비즈니스포스트", "신성장&IT부", "IT/과학/테크", ["김재섭", "윤인선", "김지영", "이솔"]),
    ("비즈니스포스트", "금융부", "경제/산업/금융", ["정희경", "조혜경", "전해리", "권동규"]),
    ("비즈니스포스트", "자본시장부", "경제/산업/금융", ["김민정", "박재용"]),
    ("비즈니스포스트", "정책경제부", "경제/산업/금융", ["허원석", "권석천"]),
    ("비즈니스포스트", "건설&에너지부", "건설/부동산", ["김환", "김주은"]),
    ("비즈니스포스트", "글로벌&기후대응부", "국제/글로벌", ["이근호", "손용호"]),
    ("비즈니스포스트", "유통소비자부", "경제/산업/금융", ["신재희", "조성근", "조수연", "전주원"]),
    # ■ 허프포스트코리아 [편집국] (13명)
    ("허프포스트코리아", "정치국제부", "정치/외교", ["김대철", "양아라", "서규식", "강서원", "박태열"]),
    ("허프포스트코리아", "금융소비자부", "경제/산업/금융", ["조승리", "안수진", "이서윤"]),
    ("허프포스트코리아", "산업부", "경제/산업/금융", ["장상유", "이승열", "이승호", "유자인", "고예신"]),
]

TOTAL_EXPECTED = sum(len(g[3]) for g in DEPT_GROUPS)
assert TOTAL_EXPECTED == 38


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
              AND media IN ('비즈니스포스트', '허프포스트코리아')
              AND article_title IN ('[인사] 비즈니스포스트', '[인사] 허프포스트코리아')
            """,
            (PUB_DATE,),
        )
        if c.rowcount:
            print(f"Cleared {c.rowcount} prior {PUB_DATE} BP/HuffPost rows")

        touched_rids: List[str] = []
        reused = 0
        created = 0

        for med_raw, dept, dom_override, names in DEPT_GROUPS:
            med = normalize_media_name(med_raw)
            art_title = f"[인사] {med}"
            domain = dom_override or classify_domain(dept)

            for name in names:
                existing = c.execute(
                    """
                    SELECT reporter_id, current_rank
                    FROM reporters
                    WHERE name = ? AND current_media = ?
                    ORDER BY last_seen DESC
                    LIMIT 1
                    """,
                    (name, med),
                ).fetchone()

                if existing:
                    rep_id = existing[0]
                    # 기존 동일 매체에서 확인된 상위 직급(차장 등)이 있으면 유지, 없으면 기자
                    prev_rk = existing[1] or "기자"
                    rank_title = prev_rk if parse_rank_level(prev_rk) > 2 else "기자"
                    reused += 1
                else:
                    rep_id = f"{name}_{med[:3]}_20261214"
                    rank_title = "기자"
                    created += 1

                rank_level = parse_rank_level(rank_title)
                raw_text = f"{med} 편집국 {dept} {name} {rank_title} (시행일 2026-12-14, 부서별 인력 배치·전보)"

                c.execute(
                    """
                    INSERT INTO personnel_records
                    (pub_date, media, dept, domain, rank_title, rank_level, name, action_type, email, raw_text, reporter_id, article_title, article_url)
                    VALUES (?, ?, ?, ?, ?, ?, ?, '배치·전보', '', ?, ?, ?, '')
                    """,
                    (PUB_DATE, med, dept, domain, rank_title, rank_level, name, raw_text, rep_id, art_title),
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
        print(f"Inserted {TOTAL_EXPECTED} BP/HuffPost records (reused IDs: {reused}, new IDs: {created})")

    seed_cnt = db.dump_seed_data()
    stats = db.get_stats()
    print(f"Rebuilt seed ({seed_cnt} records): {stats}")


if __name__ == "__main__":
    main()
