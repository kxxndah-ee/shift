"""
scripts/ingest_etoday_20270101.py
=================================
2027년 1월 1일자 이투데이(및 이투데이피엔씨) 정기 인사명령(승진 39명, 인사이동 7명, 신규채용 1명,
정기자 전환 3명[김주리는 인사이동·정기자 전환 통합] = 총 50명)을 media_tracker.db에 멱등 적재하고
배포용 시드(data/archive_seed.json.gz)를 동기화합니다.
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

PUB_DATE = "2027-01-01"
MEDIA = normalize_media_name("이투데이")
ARTICLE_TITLE = "[인사] 이투데이"

# 기존 DB에서 이투데이 동일인으로 검증된 reporter_id 매핑
# (동명이인 보호: 이투데이 '김지영 기자'는 '김지영_c11_MBN[정치경제부 세종본부 차장]'과 분리,
#  '박정민'은 타매체 이력이 섞인 '박정민_c4_강원C'와 분리, '이준호(이투데이피엔씨)'도 분리)
VERIFIED_EXISTING_IDS: Dict[str, str] = {
    "이초희": "이초희_c1_아시아",
    "진성수": "진성수_c1_이투데",
    "김동선": "김동선_c4_이투데",
    "송병기": "송병기_c2_이투데",
    "이완주": "이완주_c1_이투데",
    "장대명": "장대명_c1_이투데",
    "조충현": "조충현_c2_이투데",
    "송영록": "송영록_c1_이투데",
    "문선영": "문선영_c3_이투데",
    "곽도흔": "곽도흔_c1_이투데",
    "이달호": "이달호_c1_이투데",
    "김재영": "김재영_c7_이투데",
    "윤석천": "윤석천_c1_이투데",
    "박문형": "박문형_c1_이투데",
    "신미라": "신미라_c1_이투데",
    "박명훈": "박명훈_c1_이투데",
    "김영준": "김영준_c5_이투데",
    "박한서": "박한서_c1_이투데",
    "신미영": "신미영_c1_이투데",
    "김범근": "김범근_c1_이투데",
    "김우람": "김우람_c1_이투데",
    "신태현": "신태현_c1_이투데",
    "노승길": "노승길_c1_이투데",
    "손현경": "손현경_c1_이투데",
    "이진영": "이진영_c3_이투데",
    "김성현": "김성현_c6_kbc",
    "윤보현": "윤보현_c4_이투데",
    "기정아": "기정아_c1_이투데",
    "서병곤": "서병곤_c1_이투데",
    "이은지": "이은지_c6_이투데",
    "권보경": "권보경_c1_이투데",
    "임은진": "임은진_c1_이투데",
}

# (custom_rid_or_none, name, dept, domain_override, rank_title, rank_level_override, action_type, detail_note)
APPOINTMENTS: List[Tuple[Optional[str], str, str, str, str, Optional[int], str, str]] = [
    # 1. 인사 : 승진 — <이투데이> (36명)
    # 이사대우 → 이사 (1명)
    (None, "이초희", "편집국", "기획/논설/편집", "이사", 9, "승진", "이사대우 → 이사 승진, 2027.01.01부"),
    # 국장대우 → 국장 (1명)
    (None, "진성수", "광고국", "일반", "국장", 8, "승진", "국장대우 → 국장 승진, 2027.01.01부"),
    # 부국장대우 → 부국장 (3명)
    (None, "김동선", "사회경제부", "경제/금융/증권", "부국장", 7, "승진", "부국장대우 → 부국장 승진, 2027.01.01부"),
    (None, "송병기", "바이오혁신부", "IT/과학/바이오", "부국장", 7, "승진", "부국장대우 → 부국장 승진, 2027.01.01부"),
    (None, "이완주", "마케팅본부", "일반", "부국장", 7, "승진", "부국장대우 → 부국장 승진, 2027.01.01부"),
    # 부국장대우 (2명)
    (None, "장대명", "종합편집부", "기획/논설/편집", "부국장대우", 7, "승진", "부국장대우 승진, 2027.01.01부"),
    (None, "조충현", "본사", "일반", "부국장대우", 7, "승진", "부국장대우 승진, 2027.01.01부"),
    # 부장대우 → 부장 (4명)
    (None, "송영록", "마켓부", "경제/금융/증권", "부장", 6, "승진", "부장대우 → 부장 승진, 2027.01.01부"),
    (None, "문선영", "정치경제부", "정치/행정", "부장", 6, "승진", "부장대우 → 부장 승진, 2027.01.01부"),
    (None, "곽도흔", "정치경제부 세종본부", "정치/행정", "부장", 6, "승진", "부장대우 → 부장 승진, 2027.01.01부"),
    (None, "이달호", "마케팅본부", "일반", "부장", 6, "승진", "부장대우 → 부장 승진, 2027.01.01부"),
    # 부장대우 (7명)
    (None, "김재영", "종합편집부", "기획/논설/편집", "부장대우", 5, "승진", "부장대우 승진, 2027.01.01부"),
    (None, "윤석천", "종합편집부", "기획/논설/편집", "부장대우", 5, "승진", "부장대우 승진, 2027.01.01부"),
    (None, "박문형", "종합편집부", "기획/논설/편집", "부장대우", 5, "승진", "부장대우 승진, 2027.01.01부"),
    (None, "신미라", "종합편집부", "기획/논설/편집", "부장대우", 5, "승진", "부장대우 승진, 2027.01.01부"),
    (None, "박명훈", "종합편집부", "기획/논설/편집", "부장대우", 5, "승진", "부장대우 승진, 2027.01.01부"),
    (None, "김영준", "사업1부", "일반", "부장대우", 5, "승진", "부장대우 승진, 2027.01.01부"),
    (None, "박한서", "디지털마케팅부", "IT/과학/바이오", "부장대우", 5, "승진", "부장대우 승진, 2027.01.01부"),
    # 차장대우 → 차장 (10명)
    (None, "신미영", "종합편집부", "기획/논설/편집", "차장", 4, "승진", "차장대우 → 차장 승진, 2027.01.01부"),
    (None, "김범근", "본사", "일반", "차장", 4, "승진", "차장대우 → 차장 승진, 2027.01.01부"),
    (None, "김우람", "마켓인사이트부", "경제/금융/증권", "차장", 4, "승진", "차장대우 → 차장 승진, 2027.01.01부"),
    (None, "신태현", "콘텐츠혁신부문 사진팀", "기획/논설/편집", "차장", 4, "승진", "차장대우 → 차장 승진, 2027.01.01부"),
    (None, "노승길", "정치경제부 세종본부", "정치/행정", "차장", 4, "승진", "차장대우 → 차장 승진, 2027.01.01부"),
    (None, "손현경", "사회경제부", "경제/금융/증권", "차장", 4, "승진", "차장대우 → 차장 승진, 2027.01.01부"),
    (None, "이진영", "국제경제부", "국제/외교", "차장", 4, "승진", "차장대우 → 차장 승진, 2027.01.01부"),
    ("박정민_이투데_20270101", "박정민", "경영지원실", "일반", "차장", 4, "승진", "차장대우 → 차장 승진, 2027.01.01부"),
    (None, "김성현", "콘텐츠혁신부문", "IT/과학/바이오", "차장", 4, "승진", "차장대우 → 차장 승진, 2027.01.01부"),
    (None, "윤보현", "콘텐츠혁신", "IT/과학/바이오", "차장", 4, "승진", "차장대우 → 차장 승진, 2027.01.01부"),
    # 차장대우 (5명)
    (None, "기정아", "디지털마케팅부", "IT/과학/바이오", "차장대우", 3, "승진", "차장대우 승진, 2027.01.01부"),
    (None, "서병곤", "경제정책부 세종본부", "경제/금융/증권", "차장대우", 3, "승진", "차장대우 승진, 2027.01.01부"),
    (None, "이은지", "종합편집부", "기획/논설/편집", "차장대우", 3, "승진", "차장대우 승진, 2027.01.01부"),
    (None, "권보경", "경영지원실", "일반", "차장대우", 3, "승진", "차장대우 승진, 2027.01.01부"),
    (None, "임은진", "디지털개발부", "IT/과학/바이오", "차장대우", 3, "승진", "차장대우 승진, 2027.01.01부"),
    # 과장 (2명)
    ("김소희_이투데_20270101", "김소희", "본사", "일반", "과장", 3, "승진", "과장 승진, 2027.01.01부"),
    ("이슬기_이투데_20270101", "이슬기", "본사", "일반", "과장", 3, "승진", "과장 승진, 2027.01.01부"),
    # 대리 (1명)
    ("김유정_이투데_20270101", "김유정", "본사", "일반", "대리", 2, "승진", "대리 승진, 2027.01.01부"),

    # 1. 인사 : 승진 — <이투데이피엔씨> (3명)
    ("이준호_이투데_피엔씨_20270101", "이준호", "이투데이피엔씨", "일반", "부국장", 7, "승진", "이투데이피엔씨 부국장대우 → 부국장 승진, 2027.01.01부"),
    ("전혜정_이투데_피엔씨_20270101", "전혜정", "이투데이피엔씨", "일반", "차장", 4, "승진", "이투데이피엔씨 차장대우 → 차장 승진, 2027.01.01부"),
    ("손효정_이투데_피엔씨_20270101", "손효정", "이투데이피엔씨", "일반", "차장", 4, "승진", "이투데이피엔씨 차장대우 → 차장 승진, 2027.01.01부"),

    # 2. 인사 : 인사이동 (7명)
    ("김서영_이투데_20270101", "김서영", "사회경제부", "경제/금융/증권", "차장", 4, "전보", "정치경제부 → 사회경제부, 2027.01.01부"),
    ("정수천_이투데_20270101", "정수천", "부동산부", "산업/기업/부동산", "기자", 2, "전보", "마켓부 → 부동산부, 2027.01.01부"),
    ("김지영_이투데_마켓부_20270101", "김지영", "마켓부", "경제/금융/증권", "기자", 2, "전보", "부동산부 → 마켓부, 2027.01.01부"),
    ("김민서_이투데_20270101", "김민서", "생활경제부", "유통/소비자/생활", "기자", 2, "전보", "산업부 → 생활경제부, 2027.01.01부"),
    ("정영인_이투데_20270101", "정영인", "산업부", "산업/기업/부동산", "기자", 2, "전보", "생활경제부 → 산업부, 2027.01.01부"),
    ("천상우_이투데_20270101", "천상우", "바이오혁신부", "IT/과학/바이오", "기자", 2, "전보", "부동산부 → 바이오혁신부, 2027.01.01부"),
    ("김주리_이투데_20270101", "김주리", "정치경제부", "정치/행정", "기자", 2, "전보·정기자 전환", "자본전략부 → 정치경제부 · 20기 수습기자 정기자 전환, 2027.01.01부"),

    # 3. 인사 : 신규채용 (1명)
    ("전호성_이투데_20270101", "전호성", "경제정책부 세종본부", "경제/금융/증권", "선임기자", 6, "신규", "신규채용, 2027.01.01부"),

    # 4. 인사 : 정기자 전환 [20기 수습기자] (김주리 외 3명)
    ("김가영_이투데_20270101", "김가영", "마켓부", "경제/금융/증권", "기자", 2, "정기자 전환", "20기 수습기자 정기자 전환, 2027.01.01부"),
    ("박재훈_이투데_20270101", "박재훈", "산업부", "산업/기업/부동산", "기자", 2, "정기자 전환", "20기 수습기자 정기자 전환, 2027.01.01부"),
    ("이현지_이투데_20270101", "이현지", "생활경제부", "유통/소비자/생활", "기자", 2, "정기자 전환", "20기 수습기자 정기자 전환, 2027.01.01부"),
]

assert len(APPOINTMENTS) == 50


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
            custom_rid,
            name,
            dept,
            dom_override,
            rank_title,
            rk_override,
            action_type,
            detail_note,
        ) in APPOINTMENTS:
            assert not is_excluded_department(dept), f"Excluded dept: {dept}"
            domain = dom_override or classify_domain(dept)
            rank_level = (
                rk_override if rk_override is not None else parse_rank_level(rank_title)
            )

            if custom_rid:
                rep_id = custom_rid
                created += 1
            elif name in VERIFIED_EXISTING_IDS:
                rep_id = VERIFIED_EXISTING_IDS[name]
                reused += 1
            else:
                rep_id = f"{name}_{MEDIA[:3]}_20270101"
                created += 1

            raw_text = f"{MEDIA} {dept} {name} {rank_title} ({action_type} · {detail_note})"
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
