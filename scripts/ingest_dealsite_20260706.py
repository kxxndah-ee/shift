"""
scripts/ingest_dealsite_20260706.py
===================================
딜사이트미디어 2026-07-06자 인사발령 공고 (딜사이트 21명 + 딜사이트경제TV 9명, 총 30명)를
media_tracker.db에 적재하고, 사내 인사 대상자(입사 제외)의 타 매체 동명이인 오병합을 방지합니다.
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

PUB_DATE = "2026-07-06"
ARTICLE_TITLE = "[인사] 딜사이트미디어"
ARTICLE_URL = ""

# (media, name, dept, rank_title, rank_level_override, action_type, raw_text)
RAW_ENTRIES = [
    # ◈ 딜사이트 [전보] (18명)
    ("딜사이트", "주명호", "산업1부 재계팀", "차장/팀장", parse_rank_level("차장"), "전보", "주명호 편집국 산업1부 재계팀 차장/팀장"),
    ("딜사이트", "김태은", "산업1부 중화학팀", "수습기자", parse_rank_level("수습기자"), "전보", "김태은 편집국 산업1부 중화학팀 수습기자"),
    ("딜사이트", "배지원", "산업2부 건설부동산팀", "차장/팀장", parse_rank_level("차장"), "전보", "배지원 편집국 산업2부 건설부동산팀 차장/팀장"),
    ("딜사이트", "신지하", "산업2부 물류팀", "차장/팀장", parse_rank_level("차장"), "전보", "신지하 편집국 산업2부 물류팀 차장/팀장"),
    ("딜사이트", "이세정", "금융부 은행팀", "차장/팀장", parse_rank_level("차장"), "전보", "이세정 편집국 금융부 은행팀 차장/팀장"),
    ("딜사이트", "민승기", "성장기업부 기업분석팀", "차장/팀장", parse_rank_level("차장"), "전보", "민승기 편집국 성장기업부 기업분석팀 차장/팀장"),
    ("딜사이트", "권녕찬", "성장기업부 기업분석팀", "기자", parse_rank_level("기자"), "전보", "권녕찬 편집국 성장기업부 기업분석팀 기자"),
    ("딜사이트", "박준우", "성장기업부 기업분석팀", "기자", parse_rank_level("기자"), "전보", "박준우 편집국 성장기업부 기업분석팀 기자"),
    ("딜사이트", "노만영", "성장기업부 기업분석팀", "기자", parse_rank_level("기자"), "전보", "노만영 편집국 성장기업부 기업분석팀 기자"),
    ("딜사이트", "박관훈", "성장기업부 테크팀", "차장/팀장", parse_rank_level("차장"), "전보", "박관훈 편집국 성장기업부 테크팀 차장/팀장"),
    ("딜사이트", "전한울", "성장기업부 테크팀", "기자", parse_rank_level("기자"), "전보", "전한울 편집국 성장기업부 테크팀 기자"),
    ("딜사이트", "이태민", "성장기업부 테크팀", "기자", parse_rank_level("기자"), "전보", "이태민 편집국 성장기업부 테크팀 기자"),
    ("딜사이트", "조은지", "성장기업부 테크팀", "기자", parse_rank_level("기자"), "전보", "조은지 편집국 성장기업부 테크팀 기자"),
    ("딜사이트", "박성준", "자본시장부 VC팀", "차장/팀장", parse_rank_level("차장"), "전보", "박성준 편집국 자본시장부 VC팀 차장/팀장"),
    ("딜사이트", "김현진", "자본시장부 증권팀", "기자", parse_rank_level("기자"), "전보", "김현진 편집국 자본시장부 증권팀 기자(딜사이트티브이 파견 후 복직)"),
    ("딜사이트", "이규원", "뉴미디어부 뉴미디어팀", "기자", parse_rank_level("기자"), "전보", "이규원 편집국 뉴미디어부 뉴미디어팀 기자"),
    ("딜사이트", "김수진", "뉴미디어부 뉴미디어팀", "기자", parse_rank_level("기자"), "전보", "김수진 편집국 뉴미디어부 뉴미디어팀 기자"),
    ("딜사이트", "오현영", "뉴미디어부 뉴미디어팀", "기자", parse_rank_level("기자"), "전보", "오현영 편집국 뉴미디어부 뉴미디어팀 기자"),
    # ◈ 딜사이트 [보임] (1명)
    ("딜사이트", "윤종학", "자본시장부 증권팀", "기자/팀장", parse_rank_level("팀장"), "보임", "윤종학 편집국 자본시장부 증권팀 기자/팀장"),
    # ◈ 딜사이트 [전보/보임] (2명)
    ("딜사이트", "이동훈", "뉴미디어부", "부장", parse_rank_level("부장"), "전보/보임", "이동훈 편집국 뉴미디어부 부장"),
    ("딜사이트", "김민영", "뉴미디어부 뉴미디어팀", "차장/팀장", parse_rank_level("차장"), "전보/보임", "김민영 편집국 뉴미디어부 뉴미디어팀 차장/팀장"),
    # ◈ 딜사이트경제TV [입사] (1명)
    ("딜사이트", "유인호", "딜사이트경제TV 보도본부 산업1부", "부국장", parse_rank_level("부국장"), "입사", "유인호 딜사이트경제TV 보도본부 산업1부 부국장"),
    # ◈ 딜사이트경제TV [승진] (3명)
    ("딜사이트", "박민철", "딜사이트경제TV 보도본부 산업2부", "부국장", parse_rank_level("부국장"), "승진", "박민철 딜사이트경제TV 보도본부 산업2부 부국장"),
    ("딜사이트", "김국헌", "딜사이트경제TV 보도본부 금융부 제2금융팀", "차장", parse_rank_level("차장"), "승진", "김국헌 딜사이트경제TV 보도본부 금융부 제2금융팀 차장"),
    ("딜사이트", "안지혁", "딜사이트경제TV 경영관리부 고객지원팀", "차장", parse_rank_level("차장"), "승진", "안지혁 딜사이트경제TV 경영관리부 고객지원팀 차장"),
    # ◈ 딜사이트경제TV [전보] (5명)
    ("딜사이트", "이호정", "딜사이트경제TV 보도본부 금융부", "부국장", parse_rank_level("부국장"), "전보", "이호정 딜사이트경제TV 보도본부 금융부 부국장"),
    ("딜사이트", "임지수", "딜사이트경제TV 보도본부 방송편집부", "부국장", parse_rank_level("부국장"), "전보", "임지수 딜사이트경제TV 보도본부 방송편집부 부국장"),
    ("딜사이트", "이태웅", "딜사이트경제TV 보도본부 금융부 은행팀", "기자", parse_rank_level("기자"), "전보", "이태웅 딜사이트경제TV 보도본부 금융부 은행팀 기자"),
    ("딜사이트", "주혜지", "딜사이트경제TV 보도본부 산업1부 재계팀", "기자", parse_rank_level("기자"), "전보", "주혜지 딜사이트경제TV 보도본부 산업1부 재계팀 기자"),
    ("딜사이트", "박세현", "딜사이트경제TV 보도본부 산업2부 건설부동산팀", "기자", parse_rank_level("기자"), "전보", "박세현 딜사이트경제TV 보도본부 산업2부 건설부동산팀 기자"),
]


def main():
    db_path = os.path.join(PROJECT_ROOT, "media_tracker.db")
    db = MediaDatabase(db_path)

    with db.get_connection() as conn:
        c = conn.cursor()
        c.execute(
            "DELETE FROM personnel_records WHERE media = '딜사이트' AND pub_date = ? AND article_title = ?",
            (PUB_DATE, ARTICLE_TITLE),
        )
        print(f"Cleared {c.rowcount} prior 딜사이트 {PUB_DATE} rows (idempotency)")
        conn.commit()

    records: List[Dict[str, Any]] = []
    for med, name, dept, rank_title, rank_lvl, action_type, raw_text in RAW_ENTRIES:
        records.append({
            "pub_date": PUB_DATE,
            "media": normalize_media_name(med),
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

    # 사내 전보/승진/보임 대상자(입사 제외)의 타 매체 동명이인 오병합 방지
    internal_map = {
        nm: (dp, rk, act)
        for _, nm, dp, rk, _, act, _ in RAW_ENTRIES
        if act != "입사"
    }
    with db.get_connection() as conn:
        c = conn.cursor()
        c.execute(
            "SELECT name, reporter_id, action_type FROM personnel_records WHERE media = '딜사이트' AND pub_date = ?",
            (PUB_DATE,),
        )
        for nm, old_rid, old_act in c.fetchall():
            if nm not in internal_map:
                continue
            c.execute(
                "SELECT COUNT(*) FROM personnel_records WHERE reporter_id = ? AND media != '딜사이트'",
                (old_rid,),
            )
            other_media_cnt = c.fetchone()[0]
            if ("이직" in str(old_act)) or other_media_cnt > 0:
                dp, rk, true_act = internal_map[nm]
                c.execute("""
                    SELECT reporter_id FROM personnel_records
                    WHERE media = '딜사이트' AND name = ? AND reporter_id != ?
                    GROUP BY reporter_id
                    ORDER BY MAX(pub_date) DESC LIMIT 1
                """, (nm, old_rid))
                prev_row = c.fetchone()
                new_rid = prev_row[0] if prev_row else f"{nm}_dealsite_2026"
                c.execute(
                    "UPDATE personnel_records SET action_type = ?, reporter_id = ? WHERE media = '딜사이트' AND pub_date = ? AND name = ?",
                    (true_act, new_rid, PUB_DATE, nm),
                )
                c.execute(
                    "DELETE FROM job_changes WHERE name = ? AND (to_media = '딜사이트' OR from_media = '딜사이트') AND (to_date = ? OR from_date = ?)",
                    (nm, PUB_DATE, PUB_DATE),
                )
                c.execute("""
                    INSERT OR REPLACE INTO reporters (
                        reporter_id, name, email, current_media, current_dept, current_rank,
                        first_seen, last_seen, display_label
                    )
                    SELECT
                        ?, ?, '', '딜사이트',
                        (SELECT dept FROM personnel_records WHERE reporter_id = ? ORDER BY pub_date DESC, id DESC LIMIT 1),
                        (SELECT rank_title FROM personnel_records WHERE reporter_id = ? ORDER BY pub_date DESC, id DESC LIMIT 1),
                        MIN(pub_date), MAX(pub_date),
                        ? || ' : 딜사이트 ' || (SELECT dept FROM personnel_records WHERE reporter_id = ? ORDER BY pub_date DESC, id DESC LIMIT 1)
                    FROM personnel_records WHERE reporter_id = ?
                """, (new_rid, nm, new_rid, new_rid, nm, new_rid, new_rid))
                print(f"  Safeguarded internal DealSite cluster for {nm}: {old_rid} ({old_act}) -> {new_rid} ({true_act})")
        conn.commit()

        c.execute("SELECT pub_date, media, dept, rank_title, name, action_type, reporter_id FROM personnel_records WHERE name = '권녕찬'")
        print("권녕찬 verification:", [tuple(r) for r in c.fetchall()])
        c.execute("SELECT COUNT(*) FROM personnel_records WHERE media = '딜사이트' AND pub_date = ?", (PUB_DATE,))
        print(f"딜사이트 {PUB_DATE} total rows:", c.fetchone()[0])

    dumped = db.dump_seed_data()
    print(f"archive_seed.json.gz synced: {dumped:,} records")


if __name__ == "__main__":
    main()
