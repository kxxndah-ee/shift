"""
scripts/ingest_thebell_20261203.py
==================================
2026-12-03일자 더벨 공식 인사발령(총 41명: 승진 7명, 보임 4명, 전보 30명)을
로컬 DB(media_tracker.db)에 정밀 적재하고 data/archive_seed.json.gz를 동기화합니다.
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
)

PUB_DATE = "2026-12-03"
MEDIA = "더벨"
ARTICLE_TITLE = "[인사] 더벨"
ARTICLE_URL = ""

# (name, dept, rank_title, rank_level_override, action_type, raw_text)
RAW_ENTRIES = [
    # 1. 승진 (7명)
    ("이승우", "편집국 콘텐츠전략실", "부국장·실장(수석에디터)", 7, "승진", "편집국 부국장 겸 콘텐츠전략실 실장 (수석에디터) 이승우 [편집기획부->콘텐츠전략실 부서명 변경]"),
    ("김일문", "편집국 제약바이오부", "부국장·부장", 7, "승진", "편집국 부국장 겸 제약바이오부 부장 김일문"),
    ("허인혜", "SR본부", "차장", 4, "승진", "편집국 SR본부 차장 허인혜"),
    ("이돈섭", "SR본부", "차장", 4, "승진", "편집국 SR본부 차장 이돈섭"),
    ("윤준영", "산업1부", "차장", 4, "승진", "편집국 산업1부 차장 윤준영"),
    ("이지은", "마케팅2팀", "대리", 2, "승진", "마케팅2팀 대리 이지은"),
    ("조은비", "경영지원팀", "대리", 2, "승진", "경영지원팀 대리 조은비"),

    # 2. 보임 (4명)
    ("고설봉", "산업1부", "부장직무대행", 6, "보임", "편집국 산업1부 부장직무대행 고설봉"),
    ("양원철", "AX실", "실장(이사)", 9, "보임", "AX실 실장 (이사) 양원철 [AX실 신설]"),
    ("고진영", "AX실 AI전략팀", "팀장(차장)", 5, "보임", "AX실 AI전략팀 팀장 (차장) 고진영 [AI전략TF->AI전략팀 개편]"),
    ("이선주", "AX실 데이터콘텐츠팀", "팀장(과장)", 5, "보임", "AX실 데이터콘텐츠팀 팀장 (과장) 이선주 [ICT랩2팀->데이터콘텐츠팀 개편]"),

    # 3. 전보 (30명)
    ("황철", "편집국 SME부", "부국장·부장", 7, "전보", "편집국 부국장 겸 SME부 부장 황철"),
    ("김장환", "자본시장부", "부장", 6, "전보", "편집국 자본시장부 부장 김장환"),
    ("이윤정", "M&A부", "부장", 6, "전보", "편집국 M&A부 부장 이윤정"),
    ("박창현", "금융부", "부장", 6, "전보", "편집국 금융부 부장 박창현"),
    ("신민규", "산업3부", "부장", 6, "전보", "편집국 산업3부 부장 신민규"),
    ("최은진", "산업2부", "부장", 6, "전보", "편집국 산업2부 부장 최은진"),

    ("이명관", "벤처캐피탈부", "차장", 4, "전보", "편집국 벤처캐피탈부 차장 이명관"),
    ("최윤신", "자산관리부", "차장", 4, "전보", "편집국 자산관리부 차장 최윤신"),

    ("유정화", "SR본부", "기자", 2, "전보", "편집국 SR본부 기자 유정화"),
    ("최현서", "SR본부", "기자", 2, "전보", "편집국 SR본부 기자 최현서"),
    ("김경찬", "산업2부", "기자", 2, "전보", "편집국 산업2부 기자 김경찬"),
    ("김지원", "문화콘텐츠산업팀", "기자", 2, "전보", "편집국 문화콘텐츠산업팀 기자 김지원"),
    ("손현지", "산업3부", "기자", 2, "전보", "편집국 산업3부 기자 손현지"),
    ("이기정", "금융부", "기자", 2, "전보", "편집국 금융부 기자 이기정"),
    ("이재용", "M&A부", "기자", 2, "전보", "편집국 M&A부 기자 이재용"),
    ("김혜중", "벤처캐피탈부", "기자", 2, "전보", "편집국 벤처캐피탈부 기자 김혜중"),
    ("김태영", "SME부", "기자", 2, "전보", "편집국 SME부 기자 김태영"),
    ("박완준", "SME부", "기자", 2, "전보", "편집국 SME부 기자 박완준"),
    ("이종현", "SME부", "기자", 2, "전보", "편집국 SME부 기자 이종현"),
    ("안정문", "콘텐츠전략실", "기자", 2, "전보", "편집국 콘텐츠전략실 기자 안정문 [편집기획부->콘텐츠전략실 부서명 변경]"),

    ("박샘이", "콘텐츠전략실", "과장", 3, "전보", "편집국 콘텐츠전략실 과장 박샘이 [편집기획부->콘텐츠전략실 부서명 변경]"),
    ("김혜원", "콘텐츠전략실", "대리", 2, "전보", "편집국 콘텐츠전략실 대리 김혜원 [편집기획부->콘텐츠전략실 부서명 변경]"),

    ("최필우", "AX실 AI전략팀", "차장(파견)", 4, "전보", "AX실 AI전략팀 차장 (파견) 최필우 [AI전략TF->AI전략팀 개편]"),
    ("노윤주", "AX실 AI전략팀", "기자(파견)", 2, "전보", "AX실 AI전략팀 기자 (파견) 노윤주 [AI전략TF->AI전략팀 개편]"),
    ("윤성이", "AX실 AI전략팀", "과장", 3, "전보", "AX실 AI전략팀 과장 윤성이 [AI전략TF->AI전략팀 개편]"),
    ("장인서", "AX실 데이터콘텐츠팀", "사원", 1, "전보", "AX실 데이터콘텐츠팀 사원 장인서 [ICT랩2팀->데이터콘텐츠팀 개편]"),
    ("최수현", "AX실 데이터콘텐츠팀", "사원", 1, "전보", "AX실 데이터콘텐츠팀 사원 최수현 [ICT랩2팀->데이터콘텐츠팀 개편]"),
    ("심지현", "AX실 데이터콘텐츠팀", "사원", 1, "전보", "AX실 데이터콘텐츠팀 사원 심지현 [ICT랩2팀->데이터콘텐츠팀 개편]"),
    ("김지예", "AX실 데이터콘텐츠팀", "사원", 1, "전보", "AX실 데이터콘텐츠팀 사원 김지예 [ICT랩2팀->데이터콘텐츠팀 개편]"),

    ("이슬", "마케팅1팀", "과장", 3, "전보", "마케팅1팀 과장 이슬"),
]


def main():
    assert len(RAW_ENTRIES) == 41, f"Expected 41 entries, got {len(RAW_ENTRIES)}"
    db_path = os.path.join(PROJECT_ROOT, "media_tracker.db")
    db = MediaDatabase(db_path)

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

    # 동일 일자(2026-12-03) 기존 더벨 레코드가 있으면 중복 방지를 위해 정리 후 재적재
    with db.get_connection() as conn:
        c = conn.cursor()
        c.execute("DELETE FROM personnel_records WHERE media = ? AND pub_date = ?", (MEDIA, PUB_DATE))
        if c.rowcount:
            print(f"Removed {c.rowcount} existing {MEDIA} {PUB_DATE} rows before clean insert")
        conn.commit()

    engine = PersonnelTrackerEngine(db_path)
    res = engine.process_records(records, append=True)
    print("Engine process result:", res)

    with db.get_connection() as conn:
        c = conn.cursor()
        c.execute("SELECT COUNT(*), MIN(pub_date), MAX(pub_date) FROM personnel_records WHERE media = ?", (MEDIA,))
        print("더벨 total stats after ingest:", tuple(c.fetchone()))
        c.execute("SELECT action_type, COUNT(*) FROM personnel_records WHERE media = ? AND pub_date = ? GROUP BY action_type", (MEDIA, PUB_DATE))
        print("더벨 2026-12-03 by action_type:", [tuple(r) for r in c.fetchall()])

    dumped = db.dump_seed_data()
    print(f"archive_seed.json.gz synced: {dumped} records")


if __name__ == "__main__":
    main()
