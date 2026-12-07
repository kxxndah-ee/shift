"""
scripts/sanitize_db_integrity.py
================================
전체 DB(media_tracker.db)의 구조적 정합성을 일괄 점검·개선하고 archive_seed.json.gz를 동기화합니다.
1. 분리/별칭 매체명 표준화 (매일방송->MBN, 문화방송/MBC문화방송->MBC, DealSite경제TV->딜사이트 등)
2. 내부 부문명 및 기호/인명 혼입 오염 매체명(〃, ″, 구독신청, 화제의 뉴스, 센터장 ... 등) 복구 또는 정제
3. 병합 후 발생하는 정확 중복 레코드 제거
4. 물리적 불가능 이직(days_gap <= 0 또는 동일 매체 간 이직) 제거 및 action_type 보정
5. reporters 테이블의 first_seen / last_seen / current_media / current_dept / current_rank 전수 재동기화
"""

import os
import sys
import re
import sqlite3
from collections import Counter

try:
    sys.stdout.reconfigure(encoding="utf-8")
except Exception:
    pass

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

from data_pipeline import (
    MediaDatabase,
    normalize_media_name,
    is_media_organization,
)

# 명백히 광고/사이드바/파싱 깨짐인 가짜 매체명 (재귀속 불가 시 삭제)
PURE_GARBAGE_MEDIA = {
    "서울신문 구독신청",
    "화제의 뉴스",
    "스포츠뉴스는 M",
    "POP 콘서트' 방송",
}

# 내부 부문명 -> 실제 모체 매체 매핑 (기사 원문 확인 완료)
DIVISION_REMAP = {
    "신문제작부문": "헤럴드경제",
    "방송부문": "TV조선",
    "미디어디자인부문": "중앙일보",
    "CBS 본": "CBS기독교방송",
    "중앙미디어네트워크＜승격＞": "중앙미디어네트워크",
    "SBS 미디어 홀딩스": "SBS 미디어홀딩스",
}

# 기사 제목에서 실제 매체를 안전하게 추출하는 패턴
TITLE_MEDIA_RE = re.compile(r"(?:\[인사\]|<인사>|【인사】|\(인사\)|〈인사〉)\s*([가-힣A-Za-z0-9·]+)")


def is_corrupted_line_as_media(m: str) -> bool:
    if not m:
        return True
    if m in PURE_GARBAGE_MEDIA or m in ("뉴스서비스부문",):
        return True
    if "〃" in m or "″" in m or "－" in m or ":" in m:
        return True
    # '재난미디어센터장 이웅수', '뉴스디자인팀 최남진', '방송감사역 김석희' 등 직책/부서 + 공백 + 인명 패턴
    if re.search(r"(?:센터장|감사역|에디터|주간|사장|팀|실|부|국)\s+[가-힣]{1,4}(?:\s+[가-힣]{1,2})?$", m):
        return True
    if m.endswith((" e", " R", " M", "씨－")) or re.search(r"[一-龥]", m):
        return True
    if m.endswith(("부문", "본부", "편집국", "보도국", "위원회", "센터장")):
        return True
    return False


def main():
    db_path = os.path.join(PROJECT_ROOT, "media_tracker.db")
    db = MediaDatabase(db_path)

    with db.get_connection() as conn:
        c = conn.cursor()
        before_recs = c.execute("SELECT COUNT(*) FROM personnel_records").fetchone()[0]
        before_reps = c.execute("SELECT COUNT(*) FROM reporters").fetchone()[0]
        before_jcs = c.execute("SELECT COUNT(*) FROM job_changes").fetchone()[0]
        print(f"[Before] records={before_recs:,}, reporters={before_reps:,}, job_changes={before_jcs:,}")

        # 1. 매체명 표준화 + 내부 부문명 복구 + 오염 매체명 재귀속/정제
        rows = c.execute("SELECT id, media, article_title FROM personnel_records").fetchall()
        updates = []
        deletes = []
        stats = Counter()

        for rid, med, tit in rows:
            med_s = str(med or "").strip()
            tit_s = str(tit or "").strip()

            if med_s in PURE_GARBAGE_MEDIA:
                deletes.append(rid)
                stats["deleted_pure_garbage_media"] += 1
                continue

            if med_s in DIVISION_REMAP:
                updates.append((DIVISION_REMAP[med_s], rid))
                stats["remapped_division"] += 1
                continue

            if is_corrupted_line_as_media(med_s):
                # 기사 제목에서 실제 언론사명 추출 시도
                recovered_m = ""
                mt = TITLE_MEDIA_RE.search(tit_s)
                if mt:
                    cand = normalize_media_name(mt.group(1).strip())
                    if is_media_organization(cand) and not is_corrupted_line_as_media(cand):
                        recovered_m = cand
                if recovered_m:
                    updates.append((recovered_m, rid))
                    stats["recovered_from_title"] += 1
                else:
                    deletes.append(rid)
                    stats["deleted_corrupted_line_media"] += 1
                continue

            norm_m = normalize_media_name(med_s)
            if norm_m != med_s:
                updates.append((norm_m, rid))
                stats["normalized_alias"] += 1

        print("Media sanitization stats:", dict(stats))
        for new_m, rid in updates:
            c.execute("UPDATE personnel_records SET media = ? WHERE id = ?", (new_m, rid))
        for i in range(0, len(deletes), 500):
            chunk = deletes[i:i+500]
            c.execute(f"DELETE FROM personnel_records WHERE id IN ({','.join('?' for _ in chunk)})", chunk)

        # 2. 매체 통합(예: 매일방송 -> MBN) 후 생긴 정확 중복 행 제거 (최소 id 보존)
        c.execute("""
            DELETE FROM personnel_records
            WHERE id NOT IN (
                SELECT MIN(id)
                FROM personnel_records
                GROUP BY pub_date, media, name, COALESCE(dept, ''), COALESCE(rank_title, '')
            )
        """)
        dedup_cnt = c.rowcount
        print(f"Deduplicated {dedup_cnt:,} exact duplicate rows after alias merge")

        # 3. job_changes 매체명 정규화 + 동일 일자(days_gap <= 0) / 동일 매체(from==to) / 오염 매체 이직 정리
        jc_rows = c.execute("SELECT id, from_media, to_media, days_gap, reporter_id, to_date FROM job_changes").fetchall()
        jc_del = []
        jc_upd = []
        bad_jc_action_targets = []
        for jid, fm, tm, gap, r_id, td in jc_rows:
            nfm = DIVISION_REMAP.get(fm, normalize_media_name(fm))
            ntm = DIVISION_REMAP.get(tm, normalize_media_name(tm))
            if gap is None or gap <= 0 or nfm == ntm or is_corrupted_line_as_media(nfm) or is_corrupted_line_as_media(ntm):
                jc_del.append(jid)
                bad_jc_action_targets.append((r_id, td))
            elif nfm != fm or ntm != tm:
                jc_upd.append((nfm, ntm, jid))

        for i in range(0, len(jc_del), 500):
            chunk = jc_del[i:i+500]
            c.execute(f"DELETE FROM job_changes WHERE id IN ({','.join('?' for _ in chunk)})", chunk)
        for nfm, ntm, jid in jc_upd:
            c.execute("UPDATE job_changes SET from_media = ?, to_media = ? WHERE id = ?", (nfm, ntm, jid))
        for r_id, td in bad_jc_action_targets:
            c.execute(
                "UPDATE personnel_records SET action_type = '발령' WHERE reporter_id = ? AND pub_date = ? AND action_type LIKE '이직:%'",
                (r_id, td),
            )
        print(f"Cleaned job_changes: deleted={len(jc_del):,} (same-day/self/corrupted), normalized={len(jc_upd):,}")

        # 4. reporters 테이블 전수 재동기화 (고아 삭제 + first_seen/last_seen/current_* 정확 반영)
        c.execute("DELETE FROM reporters WHERE reporter_id NOT IN (SELECT DISTINCT reporter_id FROM personnel_records WHERE reporter_id IS NOT NULL)")
        del_ghosts = c.rowcount
        c.execute("""
            UPDATE reporters
            SET
                first_seen = (SELECT MIN(pub_date) FROM personnel_records pr WHERE pr.reporter_id = reporters.reporter_id),
                last_seen  = (SELECT MAX(pub_date) FROM personnel_records pr WHERE pr.reporter_id = reporters.reporter_id),
                current_media = (SELECT pr.media FROM personnel_records pr WHERE pr.reporter_id = reporters.reporter_id ORDER BY pr.pub_date DESC, pr.id DESC LIMIT 1),
                current_dept  = (SELECT pr.dept FROM personnel_records pr WHERE pr.reporter_id = reporters.reporter_id ORDER BY pr.pub_date DESC, pr.id DESC LIMIT 1),
                current_rank  = (SELECT pr.rank_title FROM personnel_records pr WHERE pr.reporter_id = reporters.reporter_id ORDER BY pr.pub_date DESC, pr.id DESC LIMIT 1)
        """)
        c.execute("""
            UPDATE reporters
            SET display_label = name || ' : ' || COALESCE(current_media, '') || ' ' || COALESCE(current_dept, '')
        """)
        c.execute("DELETE FROM job_changes WHERE reporter_id NOT IN (SELECT reporter_id FROM reporters)")
        del_orphan_jcs = c.rowcount
        conn.commit()

        after_recs = c.execute("SELECT COUNT(*) FROM personnel_records").fetchone()[0]
        after_reps = c.execute("SELECT COUNT(*) FROM reporters").fetchone()[0]
        after_jcs = c.execute("SELECT COUNT(*) FROM job_changes").fetchone()[0]
        mbn_cnt = c.execute("SELECT COUNT(*) FROM personnel_records WHERE media = 'MBN'").fetchone()[0]
        mbc_cnt = c.execute("SELECT COUNT(*) FROM personnel_records WHERE media = 'MBC'").fetchone()[0]
        print(f"Resynced reporters (deleted ghosts={del_ghosts}, orphan_jcs={del_orphan_jcs})")
        print(f"[After] records={after_recs:,}, reporters={after_reps:,}, job_changes={after_jcs:,} | MBN={mbn_cnt}, MBC={mbc_cnt}")

    dumped = db.dump_seed_data()
    print(f"archive_seed.json.gz synced: {dumped:,} records")


if __name__ == "__main__":
    main()
