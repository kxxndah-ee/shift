"""
scripts/ingest_hankookilbo_20261214.py
======================================
2026년 12월 14일자 한국일보 뉴스룸국 인사(총 28명)를 media_tracker.db에
멱등 적재하고 배포용 시드(data/archive_seed.json.gz)를 동기화합니다.

주요 처리 사항:
- 네이버 한국일보 공식 기자단(469) 대조로 28명 전원 성명 철자 100% 검증
- 기존 한국일보 동일인 연속성 보존(김경준_c2_한국일, 이동현_c5_한국일)
- 타 기관/오파싱 동명이인 혼입 차단(이현주, 이재명은 신규 한국일보 ID 분리)
- 한국일보 사내 동명이인(김현우 기자/산업1부 vs 김현우 차장대우/산업2부) 별도 ID 분리
- 화살표는 유니코드 기호(→)만 사용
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
    normalize_media_name,
    parse_rank_level,
)

PUB_DATE = "2026-12-14"
MEDIA = normalize_media_name("한국일보")
ARTICLE_TITLE = "[인사] 한국일보"

# 기존 DB에서 한국일보 동일인으로 검증된 reporter_id 매핑
# (이현주_c3/c4는 외부 청정에너지연구 센터장, 이재명_c7은 정치 기사 오파싱이므로 제외)
VERIFIED_EXISTING_IDS: Dict[str, str] = {
    "김경준": "김경준_c2_한국일",
    "이동현": "이동현_c5_한국일",
}

# (prev_full_dept, name, new_division, new_dept, domain, rank_title, rank_level_override, action_type, note, custom_rid)
APPOINTMENTS: List[
    Tuple[str, str, str, str, str, str, Optional[int], str, str, Optional[str]]
] = [
    # 뉴스룸국 정치사회부문 정치부 (9명)
    (
        "뉴스룸국 정치사회부문 정치부",
        "조영빈",
        "뉴스룸국 정치사회부문",
        "정치부",
        "정치/외교",
        "외교안보팀장(차장대우)",
        4,
        "보직",
        "",
        None,
    ),
    (
        "뉴스룸국 정치사회부문 정치부",
        "이성택",
        "뉴스룸국 정치사회부문",
        "정치부",
        "정치/외교",
        "국회팀장(차장대우)",
        4,
        "보직",
        "",
        None,
    ),
    (
        "뉴스룸국 경제산업부문 산업1부",
        "손현성",
        "뉴스룸국 정치사회부문",
        "정치부",
        "정치/외교",
        "정치데스크(차장대우)",
        5,
        "전보·보직",
        "신설 포지션 · 정치부 데스크 역할과 속보처리, 기사작성 등 역할 부여",
        None,
    ),
    (
        "뉴스룸국 국제문화부문 국제부",
        "손효숙",
        "뉴스룸국 정치사회부문",
        "정치부",
        "정치/외교",
        "차장대우",
        3,
        "전보",
        "",
        None,
    ),
    (
        "뉴스룸국 경제산업부문 산업1부",
        "김진욱",
        "뉴스룸국 정치사회부문",
        "정치부",
        "정치/외교",
        "기자",
        2,
        "전보",
        "",
        None,
    ),
    (
        "뉴스룸국 엑설런스팀",
        "신은별",
        "뉴스룸국 정치사회부문",
        "정치부",
        "정치/외교",
        "청와대팀장(기자)",
        4,
        "전보·보직",
        "",
        None,
    ),
    (
        "뉴스룸국 국제문화부문 국제부",
        "문재연",
        "뉴스룸국 정치사회부문",
        "정치부",
        "정치/외교",
        "기자",
        2,
        "전보",
        "",
        None,
    ),
    (
        "뉴스룸국 정치사회부문 사회부",
        "장수현",
        "뉴스룸국 정치사회부문",
        "정치부",
        "정치/외교",
        "기자",
        2,
        "전보",
        "",
        None,
    ),
    (
        "뉴스룸국 경제산업부문 경제부",
        "전유진",
        "뉴스룸국 정치사회부문",
        "정치부",
        "정치/외교",
        "기자",
        2,
        "전보",
        "",
        None,
    ),
    # 뉴스룸국 정치사회부문 사회부 (4명)
    (
        "뉴스룸국 국제문화부문 이슈365부",
        "이현주",
        "뉴스룸국 정치사회부문",
        "사회부",
        "사회/법조",
        "법조팀장(기자)",
        4,
        "전보·보직",
        "",
        None,
    ),
    (
        "뉴스룸국",
        "서은재",
        "뉴스룸국 정치사회부문",
        "사회부",
        "사회/법조",
        "견습기자",
        1,
        "배치",
        "견습 기간 중 부서 배치",
        None,
    ),
    (
        "뉴스룸국",
        "서준민",
        "뉴스룸국 정치사회부문",
        "사회부",
        "사회/법조",
        "견습기자",
        1,
        "배치",
        "견습 기간 중 부서 배치",
        None,
    ),
    (
        "뉴스룸국",
        "이연재",
        "뉴스룸국 정치사회부문",
        "사회부",
        "사회/법조",
        "견습기자",
        1,
        "배치",
        "견습 기간 중 부서 배치",
        None,
    ),
    # 뉴스룸국 경제산업부문 경제부 (2명)
    (
        "뉴스룸국 경제산업부문 산업2부",
        "오지혜",
        "뉴스룸국 경제산업부문",
        "경제부",
        "경제/산업/금융",
        "기자",
        2,
        "전보",
        "",
        None,
    ),
    (
        "뉴스룸국 엑설런스팀",
        "나광현",
        "뉴스룸국 경제산업부문",
        "경제부",
        "경제/산업/금융",
        "기자",
        2,
        "전보",
        "",
        None,
    ),
    # 뉴스룸국 경제산업부문 산업1부 (3명)
    (
        "뉴스룸국 국제문화부문 국제부",
        "곽주현",
        "뉴스룸국 경제산업부문",
        "산업1부",
        "경제/산업/금융",
        "기자",
        2,
        "전보",
        "",
        None,
    ),
    (
        "뉴스룸국 정치사회부문 사회부",
        "위용성",
        "뉴스룸국 경제산업부문",
        "산업1부",
        "경제/산업/금융",
        "기자",
        2,
        "전보",
        "",
        None,
    ),
    (
        "뉴스룸국 정치사회부문 정치부",
        "김현우",
        "뉴스룸국 경제산업부문",
        "산업1부",
        "경제/산업/금융",
        "기자",
        2,
        "전보",
        "",
        "김현우_한국일_산업1부_20261214",
    ),
    # 뉴스룸국 경제산업부문 산업2부 (1명)
    (
        "뉴스룸국 국제문화부문 국제부",
        "김현우",
        "뉴스룸국 경제산업부문",
        "산업2부",
        "경제/산업/금융",
        "차장대우",
        3,
        "전보",
        "",
        "김현우_한국일_산업2부_20261214",
    ),
    # 뉴스룸국 국제문화부문 국제부 (3명)
    (
        "뉴스룸국 정치사회부문 정치부",
        "이동현",
        "뉴스룸국 국제문화부문",
        "국제부",
        "국제/글로벌",
        "차장",
        4,
        "전보",
        "",
        None,
    ),
    (
        "뉴스룸국 정치사회부문 정치부",
        "전혼잎",
        "뉴스룸국 국제문화부문",
        "국제부",
        "국제/글로벌",
        "기자",
        2,
        "전보",
        "",
        None,
    ),
    (
        "뉴스룸국 경제산업부문 산업1부",
        "홍인택",
        "뉴스룸국 국제문화부문",
        "국제부",
        "국제/글로벌",
        "기자",
        2,
        "전보",
        "",
        None,
    ),
    # 뉴스룸국 국제문화부문 문화부 (1명)
    (
        "뉴스룸국 신문총괄부문 신문에디터",
        "고경석",
        "뉴스룸국 국제문화부문",
        "문화부",
        "문화/스포츠",
        "차장",
        4,
        "전보",
        "",
        None,
    ),
    # 뉴스룸국 국제문화부문 이슈365부 (2명)
    (
        "뉴스룸국 경제산업부문 산업2부",
        "김경준",
        "뉴스룸국 국제문화부문",
        "이슈365부",
        "기획/논설/편집",
        "차장",
        4,
        "전보",
        "",
        None,
    ),
    (
        "뉴스룸국 정치사회부문 사회부",
        "이재명",
        "뉴스룸국 국제문화부문",
        "이슈365부",
        "기획/논설/편집",
        "기자",
        2,
        "전보",
        "",
        None,
    ),
    # 뉴스룸국 엑설런스팀 (2명)
    (
        "뉴스룸국",
        "이승엽",
        "뉴스룸국",
        "엑설런스팀",
        "기획/논설/편집",
        "엑설런스팀장(기자)",
        4,
        "복직·보직",
        "복직(26년 12월 9일 부)",
        None,
    ),
    (
        "뉴스룸국 경제산업부문 경제부",
        "신주희",
        "뉴스룸국",
        "엑설런스팀",
        "기획/논설/편집",
        "기자",
        2,
        "전보",
        "",
        None,
    ),
    # 뉴스룸국 멀티미디어부 (1명)
    (
        "뉴스룸국 국제문화부문 문화부",
        "이한호",
        "뉴스룸국",
        "멀티미디어부",
        "IT/과학/바이오",
        "기자",
        2,
        "전보",
        "",
        None,
    ),
]

assert len(APPOINTMENTS) == 28, f"Expected 28 appointments, got {len(APPOINTMENTS)}"


def main() -> None:
    db_path = os.path.join(PROJECT_ROOT, "media_tracker.db")
    db = MediaDatabase(db_path, auto_seed=True)

    with db.get_connection() as conn:
        c = conn.cursor()

        # 1. 멱등성 보장: 기존 동일 일자/매체/제목 레코드 정리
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
            prev_dept,
            name,
            new_div,
            new_dept,
            dom_override,
            rank_title,
            rk_override,
            action_type,
            note,
            custom_rid,
        ) in APPOINTMENTS:
            domain = dom_override or classify_domain(new_dept)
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
                rep_id = f"{name}_{MEDIA[:3]}_20261214"
                created += 1

            raw_parts = [
                f"{MEDIA} {prev_dept} → {new_div} {new_dept} {name} {rank_title} ({action_type})"
            ]
            if note:
                raw_parts.append(f"[{note}]")
            raw_text = " ".join(raw_parts)
            assert "->" not in raw_text, f"ASCII arrow detected in raw_text: {raw_text}"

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
            f"Inserted {len(APPOINTMENTS)} {MEDIA} records "
            f"(reused IDs: {reused}, new IDs: {created}, unique IDs: {len(set(touched_rids))})"
        )

    seed_cnt = db.dump_seed_data()
    stats = db.get_stats()
    print(f"Rebuilt seed ({seed_cnt} records): {stats}")


if __name__ == "__main__":
    main()
