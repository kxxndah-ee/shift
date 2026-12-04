"""
scripts/ingest_dealsite_20261203.py
===================================
2026-12-03일자 딜사이트 공식 인사발령(고유 37명: 사간발령 3명, 승진 13명, 입사 8명, 전보 18명 중
중복 표기 5명 단일화 통합)을 로컬 DB(media_tracker.db)에 정밀 적재하고
data/archive_seed.json.gz를 동기화합니다.
"""

import os
import sys
from typing import List, Dict, Any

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
    is_excluded_department,
)

PUB_DATE = "2026-12-03"
MEDIA = "딜사이트"
ARTICLE_TITLE = "[인사] 딜사이트"
ARTICLE_URL = ""

# (name, dept, rank_title, rank_level, action_type, raw_text)
# 총 37명 (사간발령 3 + 승진 13 + 입사 8 + 전보 18 - 중복 기재 5명[이진아, 이성희, 민승기, 한영훈, 이광호])
RAW_ENTRIES = [
    # 1. 사간발령 (3명)
    ("박성준", "딜사이트TV 건설부동산팀", "차장/팀장", 5, "사간발령", "발령전: 편집국 자본시장부 VC팀 차장/팀장 -> 발령후: 딜사이트티브이 보도국 건설부동산부 건설부동산팀 차장/팀장 박성준"),
    ("신지하", "딜사이트TV 금융부 제2금융팀", "차장/팀장", 5, "사간발령", "발령전: 편집국 산업2부 물류팀 차장/팀장 -> 발령후: 딜사이트티브이 보도국 금융부 제2금융팀 차장/팀장 신지하"),
    ("이진아", "딜사이트TV 고객지원팀", "차장", 4, "사간발령/승진", "발령전: 경영관리본부 고객지원팀 과장 -> 발령후: 딜사이트티브이 경영관리본부 경영관리부 고객지원팀 차장 이진아 [승진·사간발령]"),

    # 2. 승진 (12명; 이진아는 사간발령/승진으로 통합)
    ("김민기", "산업부", "부장", 6, "승진", "발령전: 편집국 산업1부 차장/부장직무대행 -> 발령후: 편집국 산업부 부장 김민기 [산업1부->산업부 전자팀·중화학물류팀 재편]"),
    ("이성희", "유통부", "부장", 6, "승진/전보", "발령전: 편집국 산업2부 차장/부장직무대행 -> 발령후: 편집국 유통부 부장 이성희 [승진·전보, 산업3부->유통부 변경]"),
    ("민승기", "제약바이오부", "부장", 6, "승진/전보", "발령전: 편집국 성장기업부 기업분석팀 차장/팀장 -> 발령후: 편집국 제약바이오부 부장 민승기 [승진·전보, 산업3부 제약팀->제약바이오부 승격]"),
    ("성현철", "정보서비스2부", "부장", 6, "승진", "발령전: 정보서비스본부 정보서비스2부 차장 -> 발령후: 정보서비스본부 정보서비스2부 부장 성현철"),
    ("이상호", "유통부 유통팀", "차장/팀장", 5, "승진", "발령전: 편집국 산업3부 유통팀 기자 -> 발령후: 편집국 유통부 유통팀 차장/팀장 이상호 [산업3부->유통부 변경]"),
    ("김진호", "제약바이오부 제약바이오팀", "차장/팀장", 5, "승진", "발령전: 편집국 산업3부 제약팀 기자 -> 발령후: 편집국 제약바이오부 제약바이오팀 차장/팀장 김진호 [제약바이오부 승격·재편]"),
    ("임초롱", "금융부 금융정책팀", "차장/팀장", 5, "승진", "발령전: 편집국 금융부 은행팀 기자 -> 발령후: 편집국 금융부 금융정책팀 차장/팀장 임초롱 [은행팀->금융정책팀 변경]"),
    ("한영훈", "성장기업부 기업분석팀", "차장/팀장", 5, "승진/전보", "발령전: 편집국 금융부 2금융팀 기자 -> 발령후: 편집국 성장기업부 기업분석팀 차장/팀장 한영훈 [승진·전보]"),
    ("윤종학", "자본시장부 증권팀", "차장/팀장", 5, "승진", "발령전: 편집국 자본시장부 증권팀 기자/팀장 -> 발령후: 편집국 자본시장부 증권팀 차장/팀장 윤종학"),
    ("이광호", "자본시장부 VC팀", "차장/팀장", 5, "승진/전보", "발령전: 편집국 성장기업부 기업분석팀 기자 -> 발령후: 편집국 자본시장부 VC팀 차장/팀장 이광호 [승진·전보]"),
    ("최혜진", "경영관리본부 경영지원팀", "대리", 2, "승진", "발령전: 경영관리본부 경영지원팀 사원 -> 발령후: 경영관리본부 경영지원팀 대리 최혜진"),
    ("장혜성", "경영관리본부 고객지원팀", "대리", 2, "승진", "발령전: 경영관리본부 고객지원팀 사원 -> 발령후: 경영관리본부 고객지원팀 대리 장혜성"),

    # 3. 입사 (8명; 사간발령)
    ("임지수", "금융부", "부국장/부장", 7, "입사", "발령전: 데일리임팩트 보도국 방송편집부 부국장/부장 -> 발령후: 편집국 금융부 부국장/부장 임지수 [사간발령]"),
    ("김봉태", "경영관리본부 경영지원팀", "상무/팀장", 9, "입사", "발령전: 딜사이트티브이 경영관리본부 경영관리부 경영지원팀 상무/부장 -> 발령후: 경영관리본부 경영지원팀 상무/팀장 김봉태 [사간발령]"),
    ("허재원", "경영관리본부 사업지원실", "실장", 7, "입사", "발령전: 딜사이트티브이 보도본부 미래전략실 실장 -> 발령후: 경영관리본부 사업지원실 실장 허재원 [사간발령·딜사이트에스 겸직, 사업지원팀->사업지원실 승격]"),
    ("김국헌", "금융부 금융정책팀", "차장", 4, "입사", "발령전: 딜사이트티브이 보도국 금융부 제2금융팀 차장 -> 발령후: 편집국 금융부 금융정책팀 차장 김국헌 [사간발령]"),
    ("안지혁", "경영관리본부 사업지원실", "차장", 4, "입사", "발령전: 딜사이트티브이 경영관리본부 경영관리부 고객지원팀 차장 -> 발령후: 경영관리본부 사업지원실 차장 안지혁 [사간발령]"),
    ("장라현", "경영관리본부 경영지원팀", "과장", 3, "입사", "발령전: 딜사이트티브이 경영관리본부 경영관리부 경영지원팀 과장 -> 발령후: 경영관리본부 경영지원팀 과장 장라현 [사간발령]"),
    ("장인호", "경영관리본부 경영지원팀", "대리", 2, "입사", "발령전: 딜사이트티브이 경영관리본부 경영관리부 경영지원팀 대리 -> 발령후: 경영관리본부 경영지원팀 대리 장인호 [사간발령]"),
    ("이유림", "경영관리본부 경영지원팀", "대리", 2, "입사", "발령전: 딜사이트티브이 경영관리본부 경영관리부 경영지원팀 대리 -> 발령후: 경영관리본부 경영지원팀 대리 이유림 [사간발령]"),

    # 4. 전보 (14명; 이성희·민승기·한영훈·이광호는 승진/전보로 통합)
    ("정호창", "전문위원실·법무실", "부국장/실장", 7, "전보", "발령전: 편집국 전문위원실 부국장/실장 -> 발령후: 경영관리본부 법무실 부국장/실장 정호창 [겸직·법무실 신설]"),
    ("유범종", "건설부동산부", "부장", 6, "전보", "발령전: 편집국 산업3부 부장 -> 발령후: 편집국 건설부동산부 부장 유범종 [산업2부->건설부동산부 변경]"),
    ("한정훈", "정보서비스1부", "부장", 6, "전보", "발령전: 정보서비스본부 정보서비스2부 부장 -> 발령후: 정보서비스본부 정보서비스1부 부장 한정훈"),
    ("이세정", "금융부 금융시장팀", "차장/팀장", 5, "전보", "발령전: 편집국 금융부 은행팀 차장/팀장 -> 발령후: 편집국 금융부 금융시장팀 차장/팀장 이세정 [2금융팀->금융시장팀 변경]"),
    ("김은성", "경영관리본부 고객지원팀", "과장", 3, "전보", "발령전: 경영관리본부 경영지원팀 과장 -> 발령후: 경영관리본부 고객지원팀 과장 김은성"),
    ("차화영", "산업부 전자팀", "기자", 2, "전보", "발령전: 편집국 금융부 은행팀 기자 -> 발령후: 편집국 산업부 전자팀 기자 차화영 [산업1부->산업부 전자팀 재편]"),
    ("최유라", "산업부 중화학물류팀", "기자", 2, "전보", "발령전: 편집국 산업2부 물류팀 기자 -> 발령후: 편집국 산업부 중화학물류팀 기자 최유라 [산업2부 물류팀 폐지·재편]"),
    ("김광미", "유통부 유통팀", "기자", 2, "전보", "발령전: 편집국 자본시장부 증권팀 기자 -> 발령후: 편집국 유통부 유통팀 기자 김광미"),
    ("한진리", "금융부 금융시장팀", "기자", 2, "전보", "발령전: 편집국 금융부 은행팀 기자 -> 발령후: 편집국 금융부 금융시장팀 기자 한진리"),
    ("변한석", "금융부 금융시장팀", "기자", 2, "전보", "발령전: 편집국 산업1부 재계팀 기자 -> 발령후: 편집국 금융부 금융시장팀 기자 변한석"),
    ("김정희", "성장기업부 기업분석팀", "기자", 2, "전보", "발령전: 편집국 산업2부 물류팀 기자 -> 발령후: 편집국 성장기업부 기업분석팀 기자 김정희"),
    ("이솜이", "성장기업부 IT콘텐츠팀", "기자", 2, "전보", "발령전: 편집국 금융부 2금융팀 기자 -> 발령후: 편집국 성장기업부 IT콘텐츠팀 기자 이솜이 [테크팀->IT콘텐츠팀 변경]"),
    ("최령", "성장기업부 IT콘텐츠팀", "기자", 2, "전보", "발령전: 편집국 산업1부 재계팀 기자 -> 발령후: 편집국 성장기업부 IT콘텐츠팀 기자 최령 [테크팀->IT콘텐츠팀 변경]"),
    ("정다혜", "경영관리본부 사업지원실", "사원", 1, "전보", "발령전: 경영관리본부 고객지원팀 사원 -> 발령후: 경영관리본부 사업지원실 사원 정다혜 [사업지원팀->사업지원실 승격]"),
]


def main():
    assert len(RAW_ENTRIES) == 37, f"Expected 37 unique entries, got {len(RAW_ENTRIES)}"
    for nm, dp, rk, rl, act, rt in RAW_ENTRIES:
        assert not is_excluded_department(dp), f"Dept excluded: {dp}"

    db_path = os.path.join(PROJECT_ROOT, "media_tracker.db")
    db = MediaDatabase(db_path)

    # 1. 기존 2026-12-03 중복 정리 + 2026 딜사이트 사이드바 노이즈 정리
    with db.get_connection() as conn:
        c = conn.cursor()
        c.execute("DELETE FROM personnel_records WHERE media = ? AND pub_date = ?", (MEDIA, PUB_DATE))
        if c.rowcount:
            print(f"Removed {c.rowcount} existing {MEDIA} {PUB_DATE} rows")
        c.execute("""
            DELETE FROM personnel_records
            WHERE media = '딜사이트'
              AND (
                  dept LIKE '%…%' OR dept LIKE '%?%' OR dept LIKE '%넷플릭스%'
                  OR dept LIKE '%박지윤%' OR dept LIKE '%외국 갈게%' OR dept LIKE '%소송 일부%'
                  OR name IN ('피플팀', '이혼', '아내', '버는', '상간', '체포', '운영하다', '접대업소', '여성', '터졌다', '폭로', '스토킹', '여대생')
              )
        """)
        print(f"Cleaned {c.rowcount} sidebar noise rows in 딜사이트")
        conn.commit()

    records: List[Dict[str, Any]] = []
    for name, dept, rank_title, rank_lvl, action_type, raw_text in RAW_ENTRIES:
        records.append({
            "pub_date": PUB_DATE,
            "media": MEDIA,
            "dept": dept,
            "domain": classify_domain(dept),
            "rank_title": rank_title,
            "rank_level": rank_lvl or parse_rank_level(rank_title),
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

    # 사내 승진자 중 타 매체 동명이인과 오병합된 이직 태그 보정
    internal_map = {nm: (dp, rk, act) for nm, dp, rk, _, act, _ in RAW_ENTRIES if act != "입사"}
    with db.get_connection() as conn:
        c = conn.cursor()
        c.execute("SELECT name, reporter_id, action_type FROM personnel_records WHERE media = ? AND pub_date = ? AND action_type LIKE '이직%'", (MEDIA, PUB_DATE))
        for nm, old_rid, old_act in c.fetchall():
            if nm in internal_map:
                dp, rk, true_act = internal_map[nm]
                new_rid = f"{nm}_dealsite_2026"
                c.execute("UPDATE personnel_records SET action_type = ?, reporter_id = ? WHERE media = ? AND pub_date = ? AND name = ?", (true_act, new_rid, MEDIA, PUB_DATE, nm))
                c.execute("DELETE FROM job_changes WHERE name = ? AND to_media = ? AND to_date = ?", (nm, MEDIA, PUB_DATE))
                c.execute("""
                    INSERT OR REPLACE INTO reporters (reporter_id, name, email, current_media, current_dept, current_rank, first_seen, last_seen, display_label)
                    VALUES (?, ?, '', ?, ?, ?, ?, ?, ?)
                """, (new_rid, nm, MEDIA, dp, rk, PUB_DATE, PUB_DATE, f"{nm} : {MEDIA} {dp}"))
                print(f"  Restored internal DealSite cluster for {nm}: {old_act} -> {true_act}")
        conn.commit()

    with db.get_connection() as conn:
        c = conn.cursor()
        c.execute("SELECT COUNT(*), MIN(pub_date), MAX(pub_date) FROM personnel_records WHERE media = ?", (MEDIA,))
        print("딜사이트 total stats after ingest:", tuple(c.fetchone()))
        c.execute("SELECT action_type, COUNT(*) FROM personnel_records WHERE media = ? AND pub_date = ? GROUP BY action_type", (MEDIA, PUB_DATE))
        print("딜사이트 2026-12-03 by action_type:", [tuple(r) for r in c.fetchall()])

    dumped = db.dump_seed_data()
    print(f"archive_seed.json.gz synced: {dumped} records")


if __name__ == "__main__":
    main()
