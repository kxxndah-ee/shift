"""
scripts/ingest_bloter_20261207.py
=================================
블로터/넘버스 편집국 조직개편 및 인사 (2026-12-07자, 총 16명: 승진 1, 신규 보임 1, 전보 14)를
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
    normalize_media_name,
)

PUB_DATE = "2026-12-07"
MEDIA = normalize_media_name("블로터")
ARTICLE_TITLE = "[인사] 블로터"
ARTICLE_URL = ""

# (name, dept, rank_title, rank_level_override, action_type, raw_text)
RAW_ENTRIES = [
    # 2. 승진 (1명)
    ("이가영", "미래산업부", "차장", parse_rank_level("차장"), "승진", "이가영 미래산업부 차장 (블로터/넘버스 편집국)"),
    # 3. 신규 보임 (1명)
    ("장유미", "ICT부", "부장", parse_rank_level("부장"), "보임", "장유미 ICT부장 (신규 보임, 블로터/넘버스 편집국)"),
    # 4. 전보 (14명)
    ("길진홍", "금융부", "부장(부국장)", parse_rank_level("부국장"), "전보", "길진홍 금융부장(부국장) (블로터/넘버스 편집국)"),
    ("박현준", "AI테크부", "부장", parse_rank_level("부장"), "전보", "박현준 AI테크부장 (블로터/넘버스 편집국)"),
    ("신병근", "산업부", "부장", parse_rank_level("부장"), "전보", "신병근 산업부장 (블로터/넘버스 편집국)"),
    ("김가영", "AI테크부", "기자", parse_rank_level("기자"), "전보", "김가영 AI테크부 기자 (블로터/넘버스 편집국)"),
    ("이채연", "AI테크부", "기자", parse_rank_level("기자"), "전보", "이채연 AI테크부 기자 (블로터/넘버스 편집국)"),
    ("강준혁", "AI테크부", "기자", parse_rank_level("기자"), "전보", "강준혁 AI테크부 기자 (블로터/넘버스 편집국)"),
    ("류수재", "산업부(건설부동산)", "기자", parse_rank_level("기자"), "전보", "류수재 산업부(건설부동산) 기자 (블로터/넘버스 편집국)"),
    ("이유리", "금융부", "기자", parse_rank_level("기자"), "전보", "이유리 금융부 기자 (블로터/넘버스 편집국)"),
    ("박준한", "유통산업부", "기자", parse_rank_level("기자"), "전보", "박준한 유통산업부 기자 (블로터/넘버스 편집국)"),
    ("강기목", "ICT부", "기자", parse_rank_level("기자"), "전보", "강기목 ICT부 기자 (블로터/넘버스 편집국)"),
    ("최민수", "미래산업부", "기자", parse_rank_level("기자"), "전보", "최민수 미래산업부 기자 (블로터/넘버스 편집국)"),
    ("한은정", "금융부", "수습기자", parse_rank_level("수습기자"), "전보", "한은정 금융부 기자(수습) (블로터/넘버스 편집국)"),
    ("김한솔", "자본시장부", "수습기자", parse_rank_level("수습기자"), "전보", "김한솔 자본시장부 기자(수습) (블로터/넘버스 편집국)"),
    ("윤승재", "IB부", "수습기자", parse_rank_level("수습기자"), "전보", "윤승재 IB부 기자(수습) (블로터/넘버스 편집국)"),
]


def main():
    db_path = os.path.join(PROJECT_ROOT, "media_tracker.db")
    db = MediaDatabase(db_path)

    with db.get_connection() as conn:
        c = conn.cursor()
        c.execute(
            "DELETE FROM personnel_records WHERE media = ? AND pub_date = ? AND article_title = ?",
            (MEDIA, PUB_DATE, ARTICLE_TITLE),
        )
        print(f"Cleared {c.rowcount} prior {MEDIA} {PUB_DATE} rows (idempotency)")
        conn.commit()

    records: List[Dict[str, Any]] = []
    for name, dept, rank_title, rank_lvl, action_type, raw_text in RAW_ENTRIES:
        records.append({
            "pub_date": PUB_DATE,
            "media": MEDIA,
            "dept": dept,
            "domain": classify_domain(dept),
            "rank_title": rank_title,
            "rank_level": rank_lvl if rank_lvl is not None else parse_rank_level(rank_title),
            "name": name,
            "action_type": action_type,
            "email": "",
            "raw_text": raw_text,
            "article_title": ARTICLE_TITLE,
            "article_url": ARTICLE_URL,
        })

    engine = PersonnelTrackerEngine(db_path)
    res = engine.process_records(records, append=True)
    print("Engine process result:", res)

    # 사내 승진/보임/전보 대상자 타 매체 동명이인 오병합 방지
    entry_map = {nm: (dp, rk, act) for nm, dp, rk, _, act, _ in RAW_ENTRIES}
    with db.get_connection() as conn:
        c = conn.cursor()
        c.execute(
            "SELECT name, reporter_id, action_type FROM personnel_records WHERE media = ? AND pub_date = ?",
            (MEDIA, PUB_DATE),
        )
        for nm, old_rid, old_act in c.fetchall():
            c.execute(
                "SELECT COUNT(*) FROM personnel_records WHERE reporter_id = ? AND media != ?",
                (old_rid, MEDIA),
            )
            other_media_cnt = c.fetchone()[0]
            if ("이직" in str(old_act)) or other_media_cnt > 0:
                dp, rk, true_act = entry_map[nm]
                new_rid = f"{nm}_bloter_2026"
                c.execute(
                    "UPDATE personnel_records SET action_type = ?, reporter_id = ? WHERE media = ? AND pub_date = ? AND name = ?",
                    (true_act, new_rid, MEDIA, PUB_DATE, nm),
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
                    VALUES (?, ?, '', ?, ?, ?, ?, ?, ?)
                """, (new_rid, nm, MEDIA, dp, rk, PUB_DATE, PUB_DATE, f"{nm} : {MEDIA} {dp}"))
                print(f"  Safeguarded internal Bloter cluster for {nm}: {old_rid} ({old_act}) -> {new_rid} ({true_act})")
        conn.commit()

        c.execute(
            "SELECT pub_date, action_type, dept, rank_title, name, reporter_id FROM personnel_records WHERE media = ? AND pub_date = ? ORDER BY id ASC",
            (MEDIA, PUB_DATE),
        )
        rows = c.fetchall()
        print(f"\n블로터 {PUB_DATE} ingested rows ({len(rows)}):")
        for r in rows:
            print(" ", tuple(r))

    dumped = db.dump_seed_data()
    print(f"\narchive_seed.json.gz synced: {dumped:,} records")


if __name__ == "__main__":
    main()
