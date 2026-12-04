"""
scripts/ingest_herald_20261204.py
=================================
헤럴드경제 2026-12-04자 인사발령 (2. 직책변경 - 1) 헤경편집국, 20명) 공식 명단을
media_tracker.db에 적재하고, 사내 인사 대상자의 타 매체 동명이인 오병합을 방지한 뒤
data/archive_seed.json.gz를 동기화합니다.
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
)

PUB_DATE = "2026-12-04"
MEDIA = "헤럴드경제"
ARTICLE_TITLE = "[인사] 헤럴드경제"
ARTICLE_URL = ""
ACTION_TYPE = "직책변경"

# (name, dept, rank_title, rank_level_override, raw_text)
RAW_ENTRIES = [
    ("박병국", "뉴스콘텐츠부문 정치부 정치팀", "팀장", None, "헤경편집국 뉴스콘텐츠부문 정치부 정치팀장 (발령일 2026.12.07)"),
    ("김현일", "뉴스콘텐츠부문 사회부 사회팀", "팀장", None, "헤경편집국 뉴스콘텐츠부문 사회부 사회팀장 (발령일 2026.12.07)"),
    ("정윤희", "뉴스콘텐츠부문 산업부 재계팀", "팀장", None, "헤경편집국 뉴스콘텐츠부문 산업부 재계팀장 (발령일 2026.12.07)"),
    ("박준규", "뉴스콘텐츠부문 미래산업부", "팀장", None, "헤경편집국 뉴스콘텐츠부문 미래산업부 팀장 (발령일 2026.12.07)"),
    ("양대근", "뉴스콘텐츠부문 금융부 금융팀·디지털자산팀", "팀장(겸임)", parse_rank_level("팀장"), "헤경편집국 뉴스콘텐츠부문 금융부 금융팀장 겸 디지털자산팀장 (발령일 2026.12.07)"),
    ("박세정", "뉴스콘텐츠부문 증권부 증권팀", "팀장", None, "헤경편집국 뉴스콘텐츠부문 증권부 증권팀장 (발령일 2026.12.07)"),
    ("김지헌", "뉴스콘텐츠부문 특별취재팀", "팀장", None, "헤경편집국 뉴스콘텐츠부문 특별취재팀장 (발령일 2026.12.07)"),
    ("박혜원", "뉴스콘텐츠부문 정치부 정치팀", "기자", None, "헤경편집국 뉴스콘텐츠부문 정치부 정치팀 / 기자 (발령일 2026.12.07)"),
    ("정호원", "뉴스콘텐츠부문 정치부 외교안보팀", "기자", None, "헤경편집국 뉴스콘텐츠부문 정치부 외교안보팀 / 기자 (발령일 2026.12.07)"),
    ("박연수", "뉴스콘텐츠부문 사회부 사회팀", "기자", None, "헤경편집국 뉴스콘텐츠부문 사회부 사회팀 / 기자 (발령일 2026.12.07)"),
    ("김용재", "뉴스콘텐츠부문 산업부 재계팀", "기자", None, "헤경편집국 뉴스콘텐츠부문 산업부 재계팀 / 기자 (발령일 2026.12.07)"),
    ("이영기", "뉴스콘텐츠부문 산업부 재계팀", "기자", None, "헤경편집국 뉴스콘텐츠부문 산업부 재계팀 / 기자 (발령일 2026.12.07)"),
    ("신혜원", "뉴스콘텐츠부문 산업부 재계팀", "기자", None, "헤경편집국 뉴스콘텐츠부문 산업부 재계팀 / 기자 (발령일 2026.12.07)"),
    ("주소현", "뉴스콘텐츠부문 금융부 금융팀", "기자", None, "헤경편집국 뉴스콘텐츠부문 금융부 금융팀 / 기자 (발령일 2026.12.07)"),
    ("김영철", "뉴스콘텐츠부문 건설부동산부", "기자", None, "헤경편집국 뉴스콘텐츠부문 건설부동산부 / 기자 (발령일 2026.12.07)"),
    ("정목희", "뉴스콘텐츠부문 소비자경제부 컨슈머팀", "기자", None, "헤경편집국 뉴스콘텐츠부문 소비자경제부 컨슈머팀 / 기자 (발령일 2026.12.07)"),
    ("나은정", "뉴스콘텐츠부문 국제부", "기자(차장)", parse_rank_level("차장"), "헤경편집국 뉴스콘텐츠부문 국제부 / 기자(차장) (발령일 2026.12.07)"),
    ("김유진", "뉴스콘텐츠부문 국제부", "기자", None, "헤경편집국 뉴스콘텐츠부문 국제부 / 기자 (발령일 2026.12.07)"),
    ("김광우", "뉴스콘텐츠부문 특별취재팀", "기자", None, "헤경편집국 뉴스콘텐츠부문 특별취재팀 / 기자 (발령일 2026.12.07)"),
    ("김희량", "뉴스콘텐츠부문 특별취재팀", "기자", None, "헤경편집국 뉴스콘텐츠부문 특별취재팀 / 기자 (발령일 2026.12.07)"),
]


def main():
    db_path = os.path.join(PROJECT_ROOT, "media_tracker.db")
    db = MediaDatabase(db_path)

    # 동일 일자 재실행 시 멱등성 보장 + 헤럴드경제에 잘못 유입된 비언론사(LX하우시스/삼양홀딩스) 노이즈 정리
    with db.get_connection() as conn:
        c = conn.cursor()
        c.execute(
            "DELETE FROM personnel_records WHERE media = ? AND pub_date = ? AND article_title = ?",
            (MEDIA, PUB_DATE, ARTICLE_TITLE),
        )
        print(f"Cleared {c.rowcount} prior {MEDIA} {PUB_DATE} rows (idempotency)")

        c.execute("""
            DELETE FROM personnel_records
            WHERE media = '헤럴드경제'
              AND (
                  dept LIKE '%창호·기능소재%'
                  OR dept IN ('최고인사책임자', '창호영업담당', '기능소재사업담당', '자동차소재영업담당', '삼양홀딩스')
                  OR name IN ('사업부문', '인재', '발탁')
              )
        """)
        if c.rowcount > 0:
            print(f"Cleaned {c.rowcount} non-media corporate noise rows in 헤럴드경제")
        conn.commit()

    records: List[Dict[str, Any]] = []
    for name, dept, rank_title, rank_lvl, raw_text in RAW_ENTRIES:
        records.append({
            "pub_date": PUB_DATE,
            "media": MEDIA,
            "dept": dept,
            "domain": classify_domain(dept),
            "rank_title": rank_title,
            "rank_level": rank_lvl if rank_lvl is not None else parse_rank_level(rank_title),
            "name": name,
            "action_type": ACTION_TYPE,
            "email": "",
            "raw_text": raw_text,
            "article_title": ARTICLE_TITLE,
            "article_url": ARTICLE_URL,
        })

    engine = PersonnelTrackerEngine(db_path)
    res = engine.process_records(records, append=True)
    print("Engine process result:", res)

    # 전원 헤럴드경제 사내 직책변경 대상이므로 타 매체 동명이인과 오병합된 '이직' 태그 보정
    entry_map = {nm: (dp, rk) for nm, dp, rk, _, _ in RAW_ENTRIES}
    with db.get_connection() as conn:
        c = conn.cursor()
        c.execute(
            "SELECT name, reporter_id, action_type FROM personnel_records WHERE media = ? AND pub_date = ?",
            (MEDIA, PUB_DATE),
        )
        rows = c.fetchall()
        for nm, old_rid, old_act in rows:
            # 기존 헤럴드경제 이력이 있는 reporter_id인지 확인
            c.execute(
                "SELECT COUNT(*) FROM personnel_records WHERE reporter_id = ? AND media != ?",
                (old_rid, MEDIA),
            )
            other_media_cnt = c.fetchone()[0]
            if ("이직" in str(old_act)) or other_media_cnt > 0:
                dp, rk = entry_map[nm]
                # 기존 헤럴드경제 전용 reporter_id가 있으면 재사용, 없으면 신규 부여
                c.execute("""
                    SELECT reporter_id FROM personnel_records
                    WHERE media = ? AND name = ? AND pub_date < ?
                    GROUP BY reporter_id
                    ORDER BY MAX(pub_date) DESC LIMIT 1
                """, (MEDIA, nm, PUB_DATE))
                prev_row = c.fetchone()
                new_rid = prev_row[0] if prev_row else f"{nm}_herald_2026"
                c.execute(
                    "UPDATE personnel_records SET action_type = ?, reporter_id = ? WHERE media = ? AND pub_date = ? AND name = ?",
                    (ACTION_TYPE, new_rid, MEDIA, PUB_DATE, nm),
                )
                c.execute(
                    "DELETE FROM job_changes WHERE name = ? AND to_media = ? AND to_date = ?",
                    (nm, MEDIA, PUB_DATE),
                )
                c.execute("""
                    INSERT OR REPLACE INTO reporters (
                        reporter_id, name, email, current_media, current_dept, current_rank,
                        first_seen, last_seen, display_label
                    )
                    VALUES (
                        ?, ?, '', ?, ?, ?,
                        COALESCE((SELECT MIN(pub_date) FROM personnel_records WHERE reporter_id = ?), ?),
                        ?,
                        ?
                    )
                """, (new_rid, nm, MEDIA, dp, rk, new_rid, PUB_DATE, PUB_DATE, f"{nm} : {MEDIA} {dp}"))
                print(f"  Safeguarded internal Herald cluster for {nm}: {old_rid} ({old_act}) -> {new_rid} ({ACTION_TYPE})")
        conn.commit()

        c.execute("SELECT COUNT(*), MIN(pub_date), MAX(pub_date) FROM personnel_records WHERE media = ?", (MEDIA,))
        print("헤럴드경제 total stats:", tuple(c.fetchone()))
        c.execute(
            "SELECT pub_date, action_type, dept, rank_title, name, reporter_id FROM personnel_records WHERE media = ? AND pub_date = ? ORDER BY id ASC",
            (MEDIA, PUB_DATE),
        )
        print(f"헤럴드경제 {PUB_DATE} ingested rows ({len(RAW_ENTRIES)} expected):")
        for row in c.fetchall():
            print(" ", tuple(row))

    dumped = db.dump_seed_data()
    print(f"archive_seed.json.gz synced: {dumped:,} records")


if __name__ == "__main__":
    main()
