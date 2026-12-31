"""
scripts/ingest_ajunews_20261231.py
==================================
2026년 12월 31일자(발표 기준, 2027년 01월 01일자 시행) 아주경제 정기 인사발령
(총괄사장 1명, 부문경영책임 3명, 전보 5명, 승진 및 직책임명 5명, 전출 2명, 명칭변경 4명 = 총 20명)을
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
MEDIA = normalize_media_name("아주경제")
ARTICLE_TITLE = "[인사] 아주경제"

# 기존 DB에서 아주경제 동일인으로 검증된 reporter_id 매핑
# (동명이인 보호: 김지헌[헤럴드경제], 한지연[매일경제], 이낙규[YTN], 임규진[채널A/이투데이] 등은 분리)
VERIFIED_EXISTING_IDS: Dict[str, str] = {
    "전운": "전운_c2_아주경",
    "이도윤": "이도윤_c2_아주경",
    "명진규": "명진규_c2_아주경",
    "이재호": "이재호_c7_아주경",
    "박용준": "박용준_c4_아주경",
    "정재환": "정재환_c3_아주경",
}

# (prev_role, name, new_dept, domain_override, rank_title, rank_level_override, action_type, effective_note)
APPOINTMENTS: List[Tuple[str, str, str, str, str, Optional[int], str, str]] = [
    # ○ 총괄사장 (1명)
    (
        "",
        "곽영길",
        "아주미디어그룹",
        "기획/논설/편집",
        "총괄사장(대표 책임 크리에이터)",
        10,
        "보직",
        "2027년 01월 01일자",
    ),
    # ○ 부문경영책임 (3명)
    (
        "편집국장·AX본부장",
        "전운",
        "디지털뉴스룸",
        "기획/논설/편집",
        "대표 크리에이터 겸 국장",
        8,
        "보직",
        "부문경영책임, 2027년 01월 01일자",
    ),
    (
        "",
        "임규진",
        "ABC",
        "기획/논설/편집",
        "대표 크리에이터",
        9,
        "보직",
        "부문경영책임, 2027년 01월 01일자",
    ),
    (
        "",
        "양규현",
        "아주일보·낀떼아주",
        "기획/논설/편집",
        "대표 크리에이터",
        9,
        "보직",
        "부문경영책임, 2027년 01월 01일자",
    ),
    # [전보] (5명, 2027년 01월 01일자)
    (
        "재테크에디터 겸 증권부장",
        "이도윤",
        "산업부",
        "산업/기업/부동산",
        "산업에디터 겸 산업부장",
        6,
        "전보",
        "2027년 01월 01일자",
    ),
    (
        "산업에디터 겸 AI부장",
        "명진규",
        "증권부",
        "경제/금융/증권",
        "재테크에디터 겸 증권부장",
        6,
        "전보",
        "2027년 01월 01일자",
    ),
    (
        "산업부 부장",
        "이재호",
        "금융부",
        "경제/금융/증권",
        "금융부장",
        6,
        "전보",
        "2027년 01월 01일자",
    ),
    (
        "건설부동산부 부장직대(차장)",
        "박용준",
        "사회부",
        "사회/법조",
        "부장직대(차장)",
        5,
        "전보",
        "2027년 01월 01일자",
    ),
    (
        "편집부 부국장",
        "정재환",
        "논설실",
        "기획/논설/편집",
        "논설고문(부국장)",
        7,
        "전보",
        "2027년 01월 01일자",
    ),
    # [승진 및 직책임명] (5명, 2027년 01월 01일자)
    (
        "편집부 차장(부장직대)",
        "이낙규",
        "편집부",
        "기획/논설/편집",
        "부장대우",
        5,
        "승진",
        "2027년 01월 01일자",
    ),
    (
        "증권부 차장대우",
        "한지연",
        "건설부동산부",
        "산업/기업/부동산",
        "부장직대(차장대우)",
        5,
        "승진·직책임명",
        "2027년 01월 01일자",
    ),
    (
        "산업부 차장대우",
        "강일용",
        "AI부",
        "IT/과학/바이오",
        "부장직대(차장대우)",
        5,
        "승진·직책임명",
        "2027년 01월 01일자",
    ),
    (
        "AI부 차장대우",
        "김성현",
        "증권부",
        "경제/금융/증권",
        "IB팀장(차장대우)",
        5,
        "승진·직책임명",
        "2027년 01월 01일자",
    ),
    (
        "산업부 기자",
        "조성준",
        "산업부",
        "산업/기업/부동산",
        "차장대우",
        3,
        "승진",
        "2027년 01월 01일자",
    ),
    # [전출] (2명, 2027년 01월 01일자 — 그룹 계열 동방뉴스코퍼레이션 AI연구소 전출)
    (
        "AX본부 개발팀 차장",
        "김지헌",
        "동방뉴스코퍼레이션 AI연구소",
        "IT/과학/바이오",
        "차장",
        4,
        "전출",
        "2027년 01월 01일자",
    ),
    (
        "AX본부 개발팀 차장",
        "이혜성",
        "동방뉴스코퍼레이션 AI연구소",
        "IT/과학/바이오",
        "차장",
        4,
        "전출",
        "2027년 01월 01일자",
    ),
    # [명칭변경] AX본부 개발팀 → AX본부 플랫폼 서비스팀 (4명, 2027년 01월 01일자)
    (
        "AX본부 개발팀 차장",
        "이종수",
        "AX본부 플랫폼서비스팀",
        "IT/과학/바이오",
        "차장",
        4,
        "명칭변경",
        "AX본부 개발팀 → AX본부 플랫폼서비스팀, 2027년 01월 01일자",
    ),
    (
        "AX본부 개발팀 과장",
        "김철민",
        "AX본부 플랫폼서비스팀",
        "IT/과학/바이오",
        "과장",
        3,
        "명칭변경",
        "AX본부 개발팀 → AX본부 플랫폼서비스팀, 2027년 01월 01일자",
    ),
    (
        "AX본부 개발팀 과장",
        "임현희",
        "AX본부 플랫폼서비스팀",
        "IT/과학/바이오",
        "과장",
        3,
        "명칭변경",
        "AX본부 개발팀 → AX본부 플랫폼서비스팀, 2027년 01월 01일자",
    ),
    (
        "동방뉴스 AI연구소 과장",
        "신동규",
        "AX본부 플랫폼서비스팀",
        "IT/과학/바이오",
        "과장",
        3,
        "명칭변경",
        "동방뉴스 AI연구소 → AX본부 플랫폼서비스팀, 2027년 01월 01일자",
    ),
]

assert len(APPOINTMENTS) == 20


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
                rep_id = f"{name}_{MEDIA[:3]}_20261231"
                created += 1

            if prev_role:
                raw_text = f"{MEDIA} {prev_role} → {new_dept} {name} {rank_title} ({action_type}, {eff_note})"
            else:
                raw_text = f"{MEDIA} {new_dept} {name} {rank_title} ({action_type}, {eff_note})"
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
            f"Inserted {len(APPOINTMENTS)} {MEDIA} ({PUB_DATE}) records "
            f"(reused IDs: {reused}, new IDs: {created})"
        )

    if dump_seed:
        seed_cnt = db.dump_seed_data()
        stats = db.get_stats()
        print(f"Rebuilt seed ({seed_cnt} records): {stats}")


if __name__ == "__main__":
    main()
