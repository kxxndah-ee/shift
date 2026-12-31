"""
scripts/ingest_munhwa_20261231.py
=================================
2026년 12월 31일자(발표 기준, 2027년 1월 1일자 시행) 문화일보 정기 승진 인사발령(총 24명)을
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

PUB_DATE = "2026-12-31"
MEDIA = normalize_media_name("문화일보")
ARTICLE_TITLE = "[인사] 문화일보"

# 기존 DB에서 문화일보 동일인으로 검증된 reporter_id 매핑
VERIFIED_EXISTING_IDS: Dict[str, str] = {
    "한태일": "한태일_c1_문화일",
    "김충남": "김충남_c1_문화일",
    "오남석": "오남석_c1_문화일",
    "김석": "김석_c4_문화일",
    "신보영": "신보영_c1_문화일",
}

# (prev_rank, name, dept, domain_override, new_rank, rank_level_override, action_type, detail_note)
APPOINTMENTS: List[Tuple[str, str, str, str, str, Optional[int], str, str]] = [
    # 페이지 2-1 (17명)
    (
        "부장",
        "한태일",
        "제작국 윤전1팀",
        "일반",
        "부국장대우(제작국장대행 겸 윤전1팀장)",
        7,
        "승진",
        "제작국 제작국장대행(윤전1팀·윤전2팀 담당) 겸 윤전1팀장, 부장 → 부국장대우, 2027년 1월 1일자",
    ),
    (
        "부장대우",
        "김충남",
        "논설위원실",
        "기획/논설/편집",
        "부장(논설위원)",
        6,
        "승진",
        "논설위원실 논설위원, 부장대우 → 부장, 2027년 1월 1일자",
    ),
    (
        "부장대우",
        "오남석",
        "편집국 정치부",
        "정치/행정",
        "부장",
        6,
        "승진",
        "편집국 정치부장, 부장대우 → 부장, 2027년 1월 1일자",
    ),
    (
        "부장대우",
        "김석",
        "편집국 경제부",
        "경제/금융/증권",
        "부장",
        6,
        "승진",
        "편집국 경제부장, 부장대우 → 부장, 2027년 1월 1일자",
    ),
    (
        "부장대우",
        "신보영",
        "편집국 사회부",
        "사회/법조",
        "부장",
        6,
        "승진",
        "편집국 사회부장, 부장대우 → 부장, 2027년 1월 1일자",
    ),
    (
        "부장대우",
        "박천학",
        "편집국 전국부(대구주재)",
        "사회/법조",
        "부장",
        6,
        "승진",
        "부장대우 → 부장, 2027년 1월 1일자",
    ),
    (
        "부장대우",
        "김창희",
        "편집국 전국부(대전주재)",
        "사회/법조",
        "부장",
        6,
        "승진",
        "부장대우 → 부장, 2027년 1월 1일자",
    ),
    (
        "부장대우",
        "곽시열",
        "편집국 전국부(울산주재)",
        "사회/법조",
        "부장",
        6,
        "승진",
        "부장대우 → 부장, 2027년 1월 1일자",
    ),
    (
        "부장대우",
        "하차석",
        "제작국 윤전1팀",
        "일반",
        "부장",
        6,
        "승진",
        "부장대우 → 부장, 2027년 1월 1일자",
    ),
    (
        "차장",
        "윤철호",
        "편집국 편집부",
        "기획/논설/편집",
        "부장대우",
        5,
        "승진",
        "차장 → 부장대우, 2027년 1월 1일자",
    ),
    (
        "차장",
        "박정민",
        "편집국 경제부",
        "경제/금융/증권",
        "부장대우",
        5,
        "승진",
        "차장 → 부장대우, 2027년 1월 1일자",
    ),
    (
        "차장",
        "이용권",
        "편집국 산업부",
        "산업/기업/부동산",
        "부장대우",
        5,
        "승진",
        "차장 → 부장대우, 2027년 1월 1일자",
    ),
    (
        "차장",
        "조성진",
        "편집국 사회부",
        "사회/법조",
        "부장대우",
        5,
        "승진",
        "차장 → 부장대우, 2027년 1월 1일자",
    ),
    (
        "차장",
        "홍충언",
        "제작국 윤전1팀",
        "일반",
        "부장대우",
        5,
        "승진",
        "차장 → 부장대우, 2027년 1월 1일자",
    ),
    (
        "차장대우",
        "김현정",
        "편집국 편집부 교열팀",
        "기획/논설/편집",
        "차장(교열팀장)",
        4,
        "승진",
        "편집국 편집부 교열팀장, 차장대우 → 차장, 2027년 1월 1일자",
    ),
    (
        "차장대우",
        "김대우",
        "편집국 전국부(광주주재)",
        "사회/법조",
        "차장",
        4,
        "승진",
        "차장대우 → 차장, 2027년 1월 1일자",
    ),
    (
        "차장대우",
        "정세영",
        "편집국 체육부",
        "문화/스포츠/연예",
        "차장",
        4,
        "승진",
        "차장대우 → 차장, 2027년 1월 1일자",
    ),
    # 페이지 2-2 (7명)
    (
        "사원",
        "전승훈",
        "편집국 편집부 편집미술팀",
        "기획/논설/편집",
        "차장대우",
        3,
        "승진",
        "사원 → 차장대우, 2027년 1월 1일자",
    ),
    (
        "사원",
        "윤정선",
        "편집국 정치부",
        "정치/행정",
        "차장대우",
        3,
        "승진",
        "사원 → 차장대우, 2027년 1월 1일자",
    ),
    (
        "사원",
        "장병철",
        "편집국 사회부",
        "사회/법조",
        "차장대우",
        3,
        "승진",
        "사원 → 차장대우, 2027년 1월 1일자",
    ),
    (
        "사원",
        "김영주",
        "편집국 국제부",
        "국제/외교",
        "차장대우",
        3,
        "승진",
        "사원 → 차장대우, 2027년 1월 1일자",
    ),
    (
        "사원",
        "이근홍",
        "편집국 디지털콘텐츠부",
        "IT/과학/바이오",
        "차장대우",
        3,
        "승진",
        "사원 → 차장대우, 2027년 1월 1일자",
    ),
    (
        "과장",
        "곽걸",
        "독자마케팅국 수도권1팀",
        "일반",
        "차장대우",
        3,
        "승진",
        "과장 → 차장대우, 2027년 1월 1일자",
    ),
    (
        "사원",
        "천문기",
        "독자마케팅국 국장석(노조상근)",
        "일반",
        "과장",
        3,
        "승진",
        "사원 → 과장, 2027년 1월 1일자",
    ),
]

assert len(APPOINTMENTS) == 24


def main(dump_seed: bool = True) -> None:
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
            prev_rank,
            name,
            dept,
            dom_override,
            new_rank,
            rk_override,
            action_type,
            detail_note,
        ) in APPOINTMENTS:
            assert not is_excluded_department(dept), f"Excluded dept: {dept}"
            domain = dom_override or classify_domain(dept)
            rank_level = (
                rk_override if rk_override is not None else parse_rank_level(new_rank)
            )

            if name in VERIFIED_EXISTING_IDS:
                rep_id = VERIFIED_EXISTING_IDS[name]
                reused += 1
            else:
                rep_id = f"{name}_{MEDIA[:3]}_20261231"
                created += 1

            raw_text = f"{MEDIA} {dept} {name} {new_rank} ({action_type} · {detail_note})"
            assert "->" not in raw_text, f"ASCII arrow found: {raw_text}"

            c.execute(
                """
                INSERT INTO personnel_records
                (pub_date, media, dept, domain, rank_title, rank_level, name, action_type, email, raw_text, reporter_id, article_title, article_url)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, '', ?, ?, ?, '')
                """,
                (
                    PUB_DATE,
                    MEDIA,
                    dept,
                    domain,
                    new_rank,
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
            f"Inserted {len(APPOINTMENTS)} {MEDIA} ({PUB_DATE}) records "
            f"(reused IDs: {reused}, new IDs: {created})"
        )

    if dump_seed:
        seed_cnt = db.dump_seed_data()
        stats = db.get_stats()
        print(f"Rebuilt seed ({seed_cnt} records): {stats}")


if __name__ == "__main__":
    main()
