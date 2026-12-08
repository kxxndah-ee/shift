"""
scripts/ingest_bp_huff_20261208.py
=================================
2026-12-08 공고(시행일 2026-12-07) 비즈니스포스트 및 허프포스트코리아 인사(총 10명)와
확인된 직전 보직·매체 이동(이지형, 김승용, 박혜린) 및 조직개편(허프포스트코리아 경제부 -> 산업부/금융부 분리,
배민 출입처 산업부 소속, 산업부장 조장우)을 media_tracker.db에 멱등 적재하고
배포용 시드(data/archive_seed.json.gz)를 동기화합니다.
"""

import os
import sys
import sqlite3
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
    classify_domain,
    parse_rank_level,
    normalize_media_name,
)

PUB_DATE = "2026-12-08"
PRIOR_DATE = "2026-12-06"  # 시행일(2026-12-07) 직전 보직 기준일

# (reporter_id, pub_date, media, dept, rank_title, rank_level, name, action_type, article_title, raw_text)
CURATED_RECORDS = [
    # 1. 조태진 (비즈니스포스트 기존 편집국장 -> 논설주간)
    (
        "조태진_c3_비즈니", PUB_DATE, "비즈니스포스트", "논설실", "논설주간", parse_rank_level("논설주간"),
        "조태진", "보임", "[인사] 비즈니스포스트",
        "조태진 비즈니스포스트 논설주간 (시행일 2026-12-07)",
    ),
    # 2. 이지형 (허프포스트코리아 국장 -> 비즈니스포스트 편집국장)
    (
        "이지형_c3_비즈니", PRIOR_DATE, "허프포스트코리아", "편집국", "국장", parse_rank_level("국장"),
        "이지형", "직전 보직", "[인사] 비즈니스포스트",
        "허프포스트코리아 국장 (2026-12-08 비즈니스포스트 편집국장 이동 직전 보직)",
    ),
    (
        "이지형_c3_비즈니", PUB_DATE, "비즈니스포스트", "편집국", "편집국장", parse_rank_level("편집국장"),
        "이지형", "이직: 허프포스트코리아 -> 비즈니스포스트", "[인사] 비즈니스포스트",
        "허프포스트코리아 이지형 국장 -> 비즈니스포스트 편집국장 (시행일 2026-12-07)",
    ),
    # 3. 김승용 (비즈니스포스트 산업부 부장 -> 허프포스트코리아 편집국장)
    (
        "김승용_c4_허프포", PRIOR_DATE, "비즈니스포스트", "산업부", "부장", parse_rank_level("부장"),
        "김승용", "직전 보직", "[인사] 허프포스트코리아",
        "비즈니스포스트 산업부 부장 (2026-12-08 허프포스트코리아 편집국장 승진·이동 직전 보직)",
    ),
    (
        "김승용_c4_허프포", PUB_DATE, "허프포스트코리아", "편집국", "편집국장", parse_rank_level("편집국장"),
        "김승용", "이직: 비즈니스포스트 -> 허프포스트코리아", "[인사] 허프포스트코리아",
        "비즈니스포스트 산업부 김승용 부장 -> 허프포스트코리아 편집국장 (시행일 2026-12-07)",
    ),
    # 4. 조장우 (허프포스트코리아 산업부장 - 경제부 -> 산업부/금융부 분리, 배민 산업부 소속)
    (
        "조장우_c1_허프포", PUB_DATE, "허프포스트코리아", "산업부", "부장", parse_rank_level("부장"),
        "조장우", "보임", "[인사] 허프포스트코리아",
        "허프포스트코리아 산업부장 조장우 (경제부 -> 산업부/금융부 분리, 배민 출입처 산업부 소속)",
    ),
    # 5. 비즈니스포스트 편집국 부장급 보직/전보/승진
    (
        "남희헌_c1_비즈니", PUB_DATE, "비즈니스포스트", "산업1부", "부장", parse_rank_level("부장"),
        "남희헌", "전보", "[인사] 비즈니스포스트",
        "비즈니스포스트 편집국 산업1부 부장 남희헌 (전보·보직)",
    ),
    (
        "나병현_c1_비즈니", PUB_DATE, "비즈니스포스트", "산업2부", "부장", parse_rank_level("부장"),
        "나병현", "보직", "[인사] 비즈니스포스트",
        "비즈니스포스트 편집국 산업2부 부장 나병현",
    ),
    (
        "이한재_c2_비즈니", PUB_DATE, "비즈니스포스트", "금융부", "부장", parse_rank_level("부장"),
        "이한재", "보직", "[인사] 비즈니스포스트",
        "비즈니스포스트 편집국 금융부 부장 이한재",
    ),
    (
        "부광우_비즈니_2026", PUB_DATE, "비즈니스포스트", "자본시장부 겸 정책경제부", "부장", parse_rank_level("부장"),
        "부광우", "보직", "[인사] 비즈니스포스트",
        "비즈니스포스트 편집국 자본시장부 부장 겸 정책경제부 부장 부광우",
    ),
    (
        "김용원_c4_비즈니", PUB_DATE, "비즈니스포스트", "건설&에너지부 겸 글로벌&기후대응부", "부장", parse_rank_level("부장"),
        "김용원", "보직", "[인사] 비즈니스포스트",
        "비즈니스포스트 편집국 건설&에너지부 부장 겸 글로벌&기후대응부 부장 김용원",
    ),
    # 6. 박혜린 (비즈니스포스트 금융부 차장 -> 유통부 부장 승진)
    (
        "박혜린_c1_비즈니", PRIOR_DATE, "비즈니스포스트", "금융부", "차장", parse_rank_level("차장"),
        "박혜린", "직전 보직", "[인사] 비즈니스포스트",
        "비즈니스포스트 금융부 박혜린 차장 (2026-12-08 유통부 부장 승진 직전 보직)",
    ),
    (
        "박혜린_c1_비즈니", PUB_DATE, "비즈니스포스트", "유통부", "부장", parse_rank_level("부장"),
        "박혜린", "승진", "[인사] 비즈니스포스트",
        "비즈니스포스트 금융부 박혜린 차장 -> 유통부 부장 승진",
    ),
]

CURATED_JOB_CHANGES = [
    (
        "이지형_c3_비즈니", "이지형",
        "허프포스트코리아", "편집국", "국장", PRIOR_DATE,
        "비즈니스포스트", "편집국", "편집국장", PUB_DATE,
        2, 1.0,
        "2026-12-08 인사 공고 확인 (허프포스트코리아 국장 -> 비즈니스포스트 편집국장)",
    ),
    (
        "김승용_c4_허프포", "김승용",
        "비즈니스포스트", "산업부", "부장", PRIOR_DATE,
        "허프포스트코리아", "편집국", "편집국장", PUB_DATE,
        2, 1.0,
        "2026-12-08 인사 공고 확인 (비즈니스포스트 산업부 부장 -> 허프포스트코리아 편집국장)",
    ),
]


def main() -> None:
    db_path = os.path.join(PROJECT_ROOT, "media_tracker.db")
    db = MediaDatabase(db_path, auto_seed=True)

    target_rids = sorted({r[0] for r in CURATED_RECORDS})

    with db.get_connection() as conn:
        c = conn.cursor()

        # 1. 멱등 삭제: 해당 일자(2026-12-06/08) 비즈니스포스트·허프포스트코리아 레코드 제거 후 재적재
        c.execute(
            """
            DELETE FROM personnel_records
            WHERE pub_date IN (?, ?)
              AND media IN ('비즈니스포스트', '허프포스트코리아')
            """,
            (PRIOR_DATE, PUB_DATE),
        )
        print(f"Cleared {c.rowcount} prior 2026-12-06/08 BP/HuffPost rows (idempotency)")

        # 2. 정제 레코드 적재
        for rid, pdate, med_raw, dept, rank_t, rank_l, name, act, art_tit, raw_txt in CURATED_RECORDS:
            med = normalize_media_name(med_raw)
            dom = classify_domain(dept)
            if dept == "산업부" and dom == "일반":
                dom = "경제/산업/금융"
            c.execute(
                """
                INSERT INTO personnel_records
                (pub_date, media, dept, domain, rank_title, rank_level, name, action_type, email, raw_text, reporter_id, article_title, article_url)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, '', ?, ?, ?, '')
                """,
                (pdate, med, dept, dom, rank_t, rank_l, name, act, raw_txt, rid, art_tit),
            )

        # 3. reporters 마스터 테이블 정합성 동기화
        for rid in target_rids:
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

        # 4. job_changes 테이블 멱등 갱신
        c.execute(
            "DELETE FROM job_changes WHERE to_date = ? AND reporter_id IN ('이지형_c3_비즈니', '김승용_c4_허프포')",
            (PUB_DATE,),
        )
        for jc in CURATED_JOB_CHANGES:
            c.execute(
                """
                INSERT INTO job_changes
                (reporter_id, name, from_media, from_dept, from_rank, from_date,
                 to_media, to_dept, to_rank, to_date, days_gap, confidence_score, detected_reason)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                jc,
            )

        conn.commit()

    # 5. 배포용 시드 재생성
    seed_cnt = db.dump_seed_data()
    stats = db.get_stats()
    print(f"Rebuilt seed ({seed_cnt} records): {stats}")

    # 6. 검증 출력
    with db.get_connection() as conn:
        c = conn.cursor()
        print("\nVerified 2026-12-06/08 records:")
        for r in c.execute(
            """
            SELECT pub_date, media, action_type, dept, rank_title, name, reporter_id
            FROM personnel_records
            WHERE pub_date IN (?, ?) AND media IN ('비즈니스포스트', '허프포스트코리아')
            ORDER BY name, pub_date DESC
            """,
            (PRIOR_DATE, PUB_DATE),
        ).fetchall():
            print(" ", tuple(r))


if __name__ == "__main__":
    main()
