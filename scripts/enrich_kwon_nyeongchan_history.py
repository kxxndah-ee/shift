"""
scripts/enrich_kwon_nyeongchan_history.py
=========================================
권녕찬 기자(딜사이트 성장기업부 기업분석팀)의 실제 작성 기사 출고 기록으로 검증된
과거 소속 언론사(일요서울, EBN, 딜사이트) 활동 및 이직 이력을
SQLite DB(media_tracker.db)와 배포용 시드(data/archive_seed.json.gz)에 영구 반영합니다.
"""

import os
import sys
import sqlite3

ROOT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT_DIR not in sys.path:
    sys.path.insert(0, ROOT_DIR)

from data_pipeline import MediaDatabase

DB_PATH = os.path.join(ROOT_DIR, "media_tracker.db")
REPORTER_ID = "권녕찬_c1_딜사이"
NAME = "권녕찬"

VERIFIED_HISTORY_RECORDS = [
    {
        "pub_date": "2016-04-01",
        "media": "일요서울",
        "dept": "취재/보도",
        "domain": "경제/산업/금융",
        "rank_title": "기자",
        "rank_level": 2,
        "name": NAME,
        "action_type": "기사 활동 확인",
        "email": "",
        "raw_text": "작성 기사 기반 활동 확인 (일요서울, 2016-04-01 ~ 2018-07-31, 33건)",
        "reporter_id": REPORTER_ID,
        "article_title": "",
        "article_url": "https://news.google.com/rss/articles/CBMib0FVX3lxTE1WejZhZFF3Si1SVE5BT3pTUFowZV84cEh5V2VGaHZkb1pfOFFTTlc1anloY2paRmw3U2Q5M3RsNTdvczlPZjNvbmxTUDFEeFcxeUtiXzVkOGZxU2xBUDJvNnFNUWxneWZLZFJ6ekFQWQ?oc=5",
    },
    {
        "pub_date": "2019-01-25",
        "media": "EBN",
        "dept": "취재/보도",
        "domain": "경제/산업/금융",
        "rank_title": "기자",
        "rank_level": 2,
        "name": NAME,
        "action_type": "이직: 일요서울 -> EBN",
        "email": "",
        "raw_text": "작성 기사 기반 이직·활동 확인 (EBN, 2019-01-25 ~ 2019-06-19, 4건)",
        "reporter_id": REPORTER_ID,
        "article_title": "",
        "article_url": "https://news.google.com/rss/articles/CBMiZ0FVX3lxTE5FSlplNWhZOVBtUmJXbEV4YnJoNTh4T3JtZVlfZnl5THA2MDV3SmpWdmUxUWlTWGdBbXg3dkFFOEFFQm8wTThWa0FSMllJY2tVZ1gyblhXTG1VaHNsSGhZZXhmVk03UDQ?oc=5",
    },
    {
        "pub_date": "2021-10-18",
        "media": "딜사이트",
        "dept": "취재/보도",
        "domain": "경제/산업/금융",
        "rank_title": "기자",
        "rank_level": 2,
        "name": NAME,
        "action_type": "이직: EBN -> 딜사이트",
        "email": "",
        "raw_text": "작성 기사 기반 이직·활동 확인 (딜사이트, 2021-10-18 ~ 2026-06-02, 90건)",
        "reporter_id": REPORTER_ID,
        "article_title": "",
        "article_url": "https://news.google.com/rss/articles/CBMiT0FVX3lxTFBFQTZwZnpnSkxCNUdZM0o5dUxyWDNKRzd6UzBlM0Vqakw2QnIwdENWWEZHd2U4UjRPbXkzdFpPV0hsVTlvLWZuYUt1bkNVYVU?oc=5",
    },
]

VERIFIED_JOB_CHANGES = [
    (
        REPORTER_ID, NAME,
        "일요서울", "취재/보도", "기자", "2018-07-31",
        "EBN", "취재/보도", "기자", "2019-01-25",
        178, 0.92,
        "작성 기사 기반 매체 이동 확인 (일요서울 33건 -> EBN 4건)",
    ),
    (
        REPORTER_ID, NAME,
        "EBN", "취재/보도", "기자", "2019-06-19",
        "딜사이트", "취재/보도", "기자", "2021-10-18",
        852, 0.95,
        "작성 기사 기반 매체 이동 확인 (EBN 4건 -> 딜사이트 90건)",
    ),
]


def main() -> None:
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()

    # 1. 기존 검증 기사 기반 보완 레코드만 멱등 제거 (공식 [인사] 2026-07-06 딜사이트 전보 레코드 보존)
    c.execute(
        """
        DELETE FROM personnel_records
        WHERE reporter_id = ?
          AND (raw_text LIKE '작성 기사 기반%' OR pub_date IN ('2016-04-01', '2019-01-25', '2021-10-18'))
        """,
        (REPORTER_ID,),
    )

    for rec in VERIFIED_HISTORY_RECORDS:
        c.execute(
            """
            INSERT INTO personnel_records
            (pub_date, media, dept, domain, rank_title, rank_level, name, action_type, email, raw_text, reporter_id, article_title, article_url)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                rec["pub_date"], rec["media"], rec["dept"], rec["domain"],
                rec["rank_title"], rec["rank_level"], rec["name"], rec["action_type"],
                rec["email"], rec["raw_text"], rec["reporter_id"],
                rec["article_title"], rec["article_url"],
            ),
        )

    # 2. reporters 테이블 first_seen / last_seen 동기화
    c.execute(
        """
        UPDATE reporters
        SET first_seen = '2016-04-01',
            last_seen = '2026-07-06',
            current_media = '딜사이트',
            current_dept = '성장기업부 기업분석팀',
            current_rank = '기자',
            display_label = '권녕찬 : 딜사이트 성장기업부 기업분석팀'
        WHERE reporter_id = ?
        """,
        (REPORTER_ID,),
    )

    # 3. job_changes 테이블 멱등 갱신
    c.execute("DELETE FROM job_changes WHERE reporter_id = ? OR name = ?", (REPORTER_ID, NAME))
    for jc in VERIFIED_JOB_CHANGES:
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
    conn.close()

    # 4. 배포용 시드(data/archive_seed.json.gz) 재생성
    db = MediaDatabase(db_path=DB_PATH)
    seed_path = db.dump_seed_data()
    stats = db.get_stats()
    print(f"Updated DB & seed ({seed_path}): {stats}")


if __name__ == "__main__":
    main()
