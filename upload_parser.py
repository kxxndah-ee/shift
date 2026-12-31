"""
upload_parser.py
================
이미지(PNG/JPG/WEBP), PDF(텍스트/스캔), 텍스트(직접 입력/TXT), 표 파일(CSV/Excel) 등
모든 형식의 언론사 인사 자료를 자동 추출·구조화하여 media_tracker.db 및 시드 파일에
적재하는 통합 파서 모듈.
"""

from __future__ import annotations

import base64
import datetime
import io
import json
import os
import re
import shutil
import tempfile
from typing import Any, Dict, List, Optional, Tuple

import numpy as np
import pandas as pd
import requests
from PIL import Image, ImageEnhance, ImageOps

from data_pipeline import (
    MediaDatabase,
    PersonnelRegexParser,
    RANK_HIERARCHY,
    SORTED_RANKS,
    classify_domain,
    is_excluded_department,
    normalize_media_name,
    parse_rank_level,
)

# Optional heavy/system libraries loaded gracefully
try:
    import pymupdf as fitz
except Exception:
    try:
        import fitz  # PyMuPDF legacy alias
    except Exception:
        fitz = None

try:
    from pypdf import PdfReader
except Exception:
    PdfReader = None

try:
    import pytesseract
    from pytesseract import Output as TesseractOutput
except Exception:
    pytesseract = None
    TesseractOutput = None

try:
    from rapidocr import RapidOCR, LangRec, OCRVersion, ModelType
except Exception:
    RapidOCR = None
    LangRec = None
    OCRVersion = None
    ModelType = None

_RAPIDOCR_ENGINE = None


# 직급 약어 정규화 맵
RANK_ABBREV_MAP: Dict[str, str] = {
    "차대": "차장대우",
    "부대": "부장대우",
    "국대": "국장대우",
    "부국대": "부국장대우",
    "사원": "기자",
    "시원": "기자",
    "수습": "수습기자",
    "견습": "견습기자",
    "견습기사": "견습기자",
    "건습기사": "견습기자",
    "건습기자": "견습기자",
    "견습기자": "견습기자",
    "차상": "차장",
}

# 한글 성명 정규식 (2~4자 순수 한글, 부서/직급/일반명사 노이즈 배제)
KOREAN_NAME_RE = re.compile(r"^[가-힣]{2,4}$")
COMPOUND_SURNAMES = ("남궁", "황보", "제갈", "사공", "선우", "독고", "동방", "서문")
VALID_KOREAN_SURNAMES = set(
    "김이박최정강조윤장임한오서신권황안송류전홍고문양손배백허유남심노하곽성차주우구"
    "민진지엄채원천방공현함변염여추도소석선설마길연위표명기반라왕금옥육인맹제모탁국"
    "어은편용예경봉사부황가복태호빈감단음좌피간갈견계구금기단당대도두라맹목반범변빈"
    "상서석선설성소손송수순시신심안양어엄여연염예오옥온옹왕우운원위유육윤은음응이인"
    "임장전점정제조종좌주지진차창채천초최추탁탄태판팽편평포표풍피하한함해허현형호홍"
    "화환황후"
)
NON_NAME_WORDS = {
    "부장", "차장", "기자", "국장", "팀장", "실장", "위원", "사원", "차대", "부대",
    "수습", "견습", "데스크", "편집국", "보도국", "뉴스룸", "광고국", "인사", "전보",
    "승진", "보직", "발령", "배치", "복직", "신규", "대상자", "성명", "이름", "부서",
    "소속", "직위", "직급", "비고", "유지", "그대로", "신설", "변경", "조직", "개편",
    "부문", "정치부", "사회부", "경제부", "산업부", "금융부", "국제부", "문화부",
    "증권부", "유통부", "마켓부", "편집부", "사진부", "미디어", "에디터", "논설",
    "경영", "기획", "대표", "사장", "이사", "상무", "전무", "본부장", "센터장",
    "정치", "사회", "경제", "산업", "금융", "국제", "문화", "증권", "유통", "스포츠",
    "건설", "부동산", "에너지", "글로벌", "정책", "디지털", "콘텐츠", "혁신", "컬처",
    "생활", "미래", "자본", "시장", "중기", "벤처", "테크", "반도체", "바이오",
    "공지사항", "안내", "제목", "작성자", "조회수", "목록", "첨부파일", "인사발령",
    "조직개편", "부서명", "발령사항", "시행일자", "임원", "경영진", "광고", "편집",
    "마케팅", "독자", "조사", "영상", "사진", "본사", "지사", "센터", "변경에", "따른",
    "이상", "대표이사", "보직발령", "인사이동", "의원면직", "직무대행", "시행일",
    "명령서", "인사명령", "신규입사", "부서이동", "입사일", "변경전", "변경후",
    "경명", "정명", "정평",
}

ACTION_HEADERS = {
    "승진": "승진",
    "전보": "전보",
    "보직": "보직",
    "신규 보임": "보직",
    "신규보임": "보직",
    "보직발령": "보직",
    "인사이동": "전보",
    "인사이동 및 보직발령": "전보·보직",
    "전보·보직": "전보·보직",
    "임명": "임명",
    "선임": "선임",
    "위촉": "위촉",
    "채용": "신규",
    "신규": "신규",
    "배치": "배치",
    "복직": "복직",
    "파견": "파견",
    "겸임": "겸임",
}

# 결합된 보직 문자열(예: "정치경제부장", "경영기획실 AX추진부장", "외교안보팀장") 분리용 접미사
COMBINED_ROLE_SUFFIXES = [
    "부국장대우", "부국장직대", "부국장급", "부국장",
    "편집국장", "보도국장", "조사국장", "기획국장", "광고국장", "국장대우", "국장급", "국장",
    "본부장대우", "본부장", "부문장", "센터장", "논설실장", "실장대우", "실장", "단장", "소장",
    "지사장", "지국장",
    "부장대우", "부장직대", "부장급", "부장",
    "차장대우", "차장직대", "차장급", "차장",
    "팀장대우", "팀장직대", "팀장급", "팀장", "파트장", "데스크", "에디터",
    "수석기자", "선임기자", "전문기자", "수습기자", "견습기자", "인턴기자", "기자",
    "논설주간", "논설위원", "편집위원", "전문위원", "기획위원",
    "대표이사", "대표", "부사장", "사장", "전무", "상무", "이사",
]


def _normalize_arrows(text: str) -> str:
    if not text:
        return ""
    return re.sub(r"\s*-{1,2}>\s*", " → ", str(text))


def _normalize_rank_token(token: str) -> str:
    t = str(token or "").strip()
    if not t or t == "-":
        return ""
    # '부국장(대우)' -> '부국장대우', '부장(대우)' -> '부장대우', '차장(대우)' -> '차장대우'
    t = re.sub(r"\(\s*대우\s*\)", "대우", t)
    return RANK_ABBREV_MAP.get(t, t)


def _is_valid_korean_name(token: str) -> bool:
    t = str(token or "").strip()
    if not KOREAN_NAME_RE.match(t):
        return False
    if t in NON_NAME_WORDS or t in RANK_HIERARCHY or t in COMBINED_ROLE_SUFFIXES:
        return False
    if len(t) == 4 and not t.startswith(COMPOUND_SURNAMES):
        return False
    if t[0] not in VALID_KOREAN_SURNAMES:
        return False
    if t.endswith(("에", "의", "을", "를", "은", "는", "로", "및", "등", "부", "팀", "처", "과", "부장", "차장", "팀장", "국장", "실장", "대우", "발령", "인사", "변경", "본부", "센터")):
        return False
    if t.endswith(("국", "실")) and (len(t) == 4 or t in ("편집국", "보도국", "광고국", "조사국", "기획국", "제작국", "뉴스국", "출판국", "사업국", "전략실", "기획실", "논설실", "비서실", "홍보실")):
        return False
    return True


def split_dept_and_rank(phrase: str, fallback_rank: str = "") -> Tuple[str, str]:
    """
    '정치경제부장' -> ('정치경제부', '부장')
    '경영기획실 AX추진부장' -> ('경영기획실 AX추진부', '부장')
    '콘텐츠혁신부 컬처팀' -> ('콘텐츠혁신부 컬처팀', fallback_rank or '기자')
    '편집국장' -> ('편집국', '국장')
    """
    text = re.sub(r"\s+", " ", str(phrase or "")).strip()
    fb = _normalize_rank_token(fallback_rank)
    if not text or text == "-":
        return "", fb or "기자"

    # 괄호 안 직급 보조 추출 (예: '금융부장(부국장)')
    paren_rank = ""
    m_paren = re.search(r"\(([^()]{1,20})\)\s*$", text)
    if m_paren:
        inner = _normalize_rank_token(m_paren.group(1))
        if inner in RANK_HIERARCHY or any(k in inner for k in ("부장", "차장", "국장", "팀장", "수습", "견습", "대우", "에디터", "겸", "내정", "직무대행", "대행")):
            paren_rank = inner
            text = text[:m_paren.start()].strip()

    # 0) 문구 자체가 순수 직급/고정 보직인 경우
    _fixed_role_dept = {
        "편집국장": ("편집국", "편집국장"),
        "보도국장": ("보도국", "보도국장"),
        "조사국장": ("조사국", "조사국장"),
        "기획국장": ("기획국", "기획국장"),
        "광고국장": ("광고국", "광고국장"),
        "논설실장": ("논설위원실", "논설실장"),
    }
    if text in _fixed_role_dept:
        d_fix, r_fix = _fixed_role_dept[text]
        return d_fix, _combine_ranks(r_fix, paren_rank or fb)

    norm_whole = _normalize_rank_token(text)
    if norm_whole in RANK_HIERARCHY or norm_whole in COMBINED_ROLE_SUFFIXES:
        return "", _combine_ranks(norm_whole, paren_rank or fb)

    # 1) 공백으로 분리된 마지막 토큰이 직급인 경우
    parts = text.split()
    if len(parts) >= 2:
        last_norm = _normalize_rank_token(parts[-1])
        if last_norm in RANK_HIERARCHY or last_norm in ("부장대우", "차장대우", "견습기자", "수습기자", "에디터"):
            dept = " ".join(parts[:-1]).strip()
            rank = _combine_ranks(last_norm, paren_rank or fb)
            return dept, rank

    # 2) 접미사가 부서명에 바로 붙은 경우 (예: 정치경제부장, 금융부장, 편집국장, AX추진부장)
    for suf in COMBINED_ROLE_SUFFIXES:
        if text.endswith(suf) and len(text) > len(suf):
            prefix = text[: -len(suf)].strip()
            if suf.startswith("부장"):
                dept = prefix if prefix.endswith(("부", "팀", "실", "국", "센터")) else f"{prefix}부"
            elif suf.startswith("팀장"):
                dept = prefix if prefix.endswith(("팀", "부", "실")) else f"{prefix}팀"
            elif suf.startswith("국장") or suf.startswith("부국장"):
                dept = prefix if prefix.endswith(("국", "본부", "실")) else f"{prefix}국"
            elif suf.startswith("실장"):
                dept = prefix if prefix.endswith("실") else f"{prefix}실"
            elif suf.startswith("본부장"):
                dept = prefix if prefix.endswith("본부") else f"{prefix}본부"
            elif suf == "지사장":
                dept = prefix if prefix.endswith("지사") else f"{prefix}지사"
            elif suf == "지국장":
                dept = prefix if prefix.endswith("지국") else f"{prefix}지국"
            elif suf.startswith("센터장"):
                dept = prefix if prefix.endswith("센터") else f"{prefix}센터"
            else:
                dept = prefix
            rank = _combine_ranks(suf, paren_rank or fb)
            return dept.strip(), rank

    # 3) 순수 부서명인 경우
    rank = _combine_ranks(paren_rank, fb) if (paren_rank or fb) else "기자"
    return text, rank


def _combine_ranks(primary: str, secondary: str) -> str:
    p = _normalize_rank_token(primary)
    s = _normalize_rank_token(secondary)
    if not p:
        return s or "기자"
    if not s or p == s or s == "기자":
        return p
    if p == "기자":
        return s
    if s in p:
        return p
    return f"{p}({s})"


def detect_date_from_text(text: str) -> Optional[str]:
    """텍스트에서 발령일/시행일(YYYY-MM-DD)을 자동 탐지합니다."""
    if not text:
        return None
    # 시행일 / 발령일 우선
    patterns = [
        r"(?:시행일|발령일|일자)\s*[:：]?\s*(20\d{2})\s*[년.\-/]\s*(\d{1,2})\s*[월.\-/]\s*(\d{1,2})",
        r"(20\d{2})\s*년\s*(\d{1,2})\s*월\s*(\d{1,2})\s*일",
        r"(20\d{2})[.\-/](\d{1,2})[.\-/](\d{1,2})",
    ]
    for pat in patterns:
        m = re.search(pat, text)
        if m:
            y, mo, d = int(m.group(1)), int(m.group(2)), int(m.group(3))
            if 2000 <= y <= 2035 and 1 <= mo <= 12 and 1 <= d <= 31:
                return f"{y:04d}-{mo:02d}-{d:02d}"
    return None


def detect_media_from_text(text: str) -> str:
    """텍스트 헤더/푸터에서 언론사명을 자동 탐지합니다."""
    if not text:
        return ""
    lines = [ln.strip() for ln in text.splitlines() if ln.strip()]
    for ln in lines[:15]:
        # [인사] 한국일보 / [인사발령] 블로터 / ■ 비즈니스포스트 / ◈한국경제신문
        m = re.search(r"(?:\[인사[^\]]*\]|^[■◈◆▶▷●\*])\s*([가-힣A-Za-z0-9&·]+)", ln)
        if m:
            cand = re.sub(r"(?:편집국|보도국|뉴스룸국|인사|인사발령|조직개편|신문)$", "", m.group(1)).strip()
            if len(cand) >= 2 and cand not in ("공지사항", "인사", "전보", "승진", "보직"):
                return normalize_media_name(m.group(1))
    # 하단 서명줄: '(주)뉴스웨이', '세계일보 대표이사' 등
    for ln in reversed(lines[-5:]):
        m_co = re.match(r"^(?:\(주\)|㈜)\s*([가-힣A-Za-z0-9&·]{2,15})$", ln)
        if m_co:
            return normalize_media_name(m_co.group(1))
        m_ceo = re.match(r"^([가-힣A-Za-z0-9&·]{2,15})\s*대표이사$", ln)
        if m_ceo:
            return normalize_media_name(m_ceo.group(1))
    return ""


# =====================================================================
# 1. OCR / PDF / 파일 텍스트 추출 엔진 (3-Tier Fallback)
# =====================================================================

def _preprocess_image_for_ocr(img: Image.Image) -> Image.Image:
    """한글 표/캡처 OCR 인식률을 높이기 위해 업스케일 및 대비 보정을 적용합니다."""
    im = img.convert("RGB")
    w, h = im.size
    if w < 1400:
        scale = min(2.5, 1600.0 / max(w, 1))
        im = im.resize((int(w * scale), int(h * scale)), Image.LANCZOS)
    gray = ImageOps.grayscale(im)
    gray = ImageOps.autocontrast(gray, cutoff=1)
    gray = ImageEnhance.Sharpness(gray).enhance(1.6)
    return gray


def _reconstruct_rows_from_tesseract_data(data: Dict[str, List[Any]]) -> str:
    """pytesseract image_to_data 좌표를 기반으로 표 행(row)과 열(column)을 복원합니다."""
    words = []
    n = len(data.get("text", []))
    for i in range(n):
        txt = str(data["text"][i] or "").strip()
        if not txt:
            continue
        try:
            conf = float(data["conf"][i])
        except Exception:
            conf = 0.0
        if conf < 15:
            continue
        x = int(data["left"][i])
        y = int(data["top"][i])
        w = int(data["width"][i])
        h = int(data["height"][i])
        words.append((y + h / 2.0, x, w, h, txt))

    if not words:
        return ""

    # y좌표 기준으로 행 클러스터링
    words.sort(key=lambda t: (t[0], t[1]))
    median_h = sorted(w[3] for w in words)[len(words) // 2]
    row_tol = max(10.0, median_h * 0.65)

    rows: List[List[Tuple[float, int, int, int, str]]] = []
    for item in words:
        if not rows:
            rows.append([item])
        else:
            avg_y = sum(x[0] for x in rows[-1]) / len(rows[-1])
            if abs(item[0] - avg_y) <= row_tol:
                rows[-1].append(item)
            else:
                rows.append([item])

    lines: List[str] = []
    col_gap = max(28.0, median_h * 1.8)
    for row in rows:
        row.sort(key=lambda t: t[1])
        cells: List[str] = []
        cur_cell: List[str] = [row[0][4]]
        prev_right = row[0][1] + row[0][2]
        for item in row[1:]:
            gap = item[1] - prev_right
            if gap > col_gap:
                cells.append(" ".join(cur_cell))
                cur_cell = [item[4]]
            else:
                cur_cell.append(item[4])
            prev_right = max(prev_right, item[1] + item[2])
        cells.append(" ".join(cur_cell))
        if len(cells) >= 2:
            lines.append(" | ".join(cells))
        else:
            lines.append(cells[0])
    return "\n".join(lines)


def _find_tesseract_binary() -> Optional[str]:
    found = shutil.which("tesseract")
    if found:
        return found
    for cand in (
        r"C:\Program Files\Tesseract-OCR\tesseract.exe",
        r"C:\Program Files (x86)\Tesseract-OCR\tesseract.exe",
        "/usr/bin/tesseract",
        "/usr/local/bin/tesseract",
    ):
        if os.path.exists(cand):
            return cand
    return None


def _post_with_ssl_fallback(url: str, **kwargs) -> requests.Response:
    try:
        return requests.post(url, **kwargs)
    except requests.exceptions.SSLError:
        kwargs["verify"] = False
        return requests.post(url, **kwargs)


def extract_with_gemini_vision(
    image_bytes: bytes,
    mime_type: str,
    api_key: str,
    default_media: str = "",
    default_date: str = "",
) -> Tuple[List[Dict[str, str]], str, str]:
    """
    Gemini Vision API(REST)를 통해 이미지/PDF에서 언론사 인사 표를 직접 구조화 JSON으로 추출합니다.
    반환: (records_list, raw_summary_text, engine_label)
    """
    url = (
        "https://generativelanguage.googleapis.com/v1beta/models/"
        f"gemini-2.5-flash:generateContent?key={api_key}"
    )
    b64 = base64.b64encode(image_bytes).decode("ascii")
    prompt = (
        "너는 한국 언론사 인사 발령 공지 분석 전문가다. 첨부된 이미지/문서에서 모든 인사 발령 대상자를 "
        "오타 없이 정확히 추출하여 JSON 객체만 반환하라.\n"
        "규칙:\n"
        "1. 표의 모든 행을 누락 없이 추출한다. (병합 셀의 부서명·직급도 각 인물 행에 펼친다)\n"
        "2. 약어 정규화: 차대→차장대우, 부대→부장대우, 사원→기자, 견습기사→견습기자.\n"
        "3. 발령 후 보직이 '정치경제부장'처럼 부서+직급 결합형이면 dept='정치경제부', rank_title='부장' "
        "(기존 직위가 부장대우면 '부장(부장대우)') 형태로 깔끔하게 분리한다.\n"
        "4. 화살표는 반드시 유니코드 '→'만 사용한다.\n"
        f"5. 문서에 매체명이 없으면 기본값 '{default_media}', 일자가 없으면 기본값 '{default_date}'를 사용한다.\n"
        '출력 JSON 스키마: {"media": "언론사명", "pub_date": "YYYY-MM-DD", "raw_text": "원문 요약", '
        '"records": [{"media": "", "pub_date": "", "name": "", "dept": "", "rank_title": "", "action_type": "", "note": ""}]}'
    )
    payload = {
        "contents": [
            {
                "parts": [
                    {"text": prompt},
                    {"inline_data": {"mime_type": mime_type, "data": b64}},
                ]
            }
        ],
        "generationConfig": {
            "temperature": 0.0,
            "responseMimeType": "application/json",
        },
    }
    resp = _post_with_ssl_fallback(url, json=payload, timeout=45)
    resp.raise_for_status()
    body = resp.json()
    text_out = body["candidates"][0]["content"]["parts"][0]["text"]
    parsed = json.loads(text_out)
    doc_media = normalize_media_name(parsed.get("media") or default_media)
    doc_date = parsed.get("pub_date") or default_date
    raw_txt = _normalize_arrows(parsed.get("raw_text") or "")
    out_rows: List[Dict[str, str]] = []
    for r in parsed.get("records", []):
        nm = str(r.get("name") or "").strip()
        if not nm:
            continue
        out_rows.append(
            {
                "pub_date": str(r.get("pub_date") or doc_date).strip(),
                "media": normalize_media_name(r.get("media") or doc_media),
                "name": nm,
                "dept": str(r.get("dept") or "").strip(),
                "rank_title": _normalize_rank_token(r.get("rank_title") or "기자") or "기자",
                "action_type": str(r.get("action_type") or "전보").strip(),
                "note": _normalize_arrows(str(r.get("note") or "").strip()),
            }
        )
    return out_rows, raw_txt, "Gemini Vision AI"


def _clean_ocr_korean_spacing(text: str) -> str:
    """한국어 OCR 결과의 흔한 띄어쓰기/단일획 노이즈를 보정합니다."""
    if not text:
        return ""
    s = _normalize_arrows(text)
    # '명편집국장' -> '명 편집국장', '명의원면직' -> '명 의원면직', '면편집국장' -> '면 편집국장'
    s = re.sub(r"(?m)(^|\|\s*)(명|면)(?=[가-힣A-Za-z]{2,})", r"\1\2 ", s)
    # '생활문화부문화팀' -> '생활문화부 문화팀', '경영기획실AX추진부장' -> '경영기획실 AX추진부장'
    s = re.sub(r"([가-힣]{2,}(?:부|실|국|본부|부문))(?=[A-Z가-힣]{2,}(?:팀|부|실|국|단|센터|부장|팀장|국장|실장))", r"\1 ", s)
    # '건설부 동산부' -> '건설부동산부', '건설부동산부부 동산팀' -> '건설부동산부 부동산팀'
    s = s.replace("건설부 동산부", "건설부동산부")
    s = s.replace("건설부동산부부 동산팀", "건설부동산부 부동산팀")
    s = s.replace("부부 동산팀", "부 부동산팀")
    # 'ICT-BIO부IT팀' -> 'ICT·BIO부 IT팀'
    s = re.sub(r"([A-Za-z·\-]+부)([A-Z가-힣]{2,}(?:팀|부)?)", r"\1 \2", s)
    # 'A혁신미디어국' -> 'AI혁신미디어국'
    s = re.sub(r"\bA(?=혁신|테크|반도체|미디어|전략)", "AI", s)
    # '-부 장' -> '-부장', '-전 무' -> '-전무'
    s = re.sub(r"(^|\|\s*)-?\s*(전|부|차|국|실|팀)\s+(무|장)\b", r"\1-\2\3", s)
    return s


def _split_name_and_rank_cell(cell: str) -> Tuple[str, str]:
    """
    '문선영 부장대우' 또는 '문선영부장대우' / '구성헌부장' / '송석주기자' 셀에서
    (성명, 직급)을 정확히 분리합니다. 성명이 아니면 ('', '') 반환.
    """
    c = re.sub(r"\s+", " ", str(cell or "")).strip()
    if not c:
        return "", ""

    # 1) 공백으로 분리된 경우: '문선영 부장대우', '김성용 부국장'
    parts = c.split()
    if len(parts) >= 2 and _is_valid_korean_name(parts[0]):
        rk = _normalize_rank_token(" ".join(parts[1:]))
        if rk in RANK_HIERARCHY or rk in COMBINED_ROLE_SUFFIXES or any(k in rk for k in ("부장", "차장", "국장", "팀장", "기자", "위원", "에디터", "대우", "사장", "전무", "상무", "이사")):
            return parts[0], rk

    # 2) 띄어쓰기 없이 붙은 경우: '문선영부장대우', '구성헌부장', '송석주기자'
    c_nospace = c.replace(" ", "")
    for suf in COMBINED_ROLE_SUFFIXES:
        if c_nospace.endswith(suf) and len(c_nospace) > len(suf):
            cand_nm = c_nospace[: -len(suf)]
            if _is_valid_korean_name(cand_nm):
                return cand_nm, _normalize_rank_token(suf)

    return "", ""


def _ensure_korean_rec_model_path() -> Optional[str]:
    """
    Streamlit Cloud 등 site-packages가 읽기 전용일 수 있는 환경에서도 동작하도록
    korean_PP-OCRv5_rec_mobile.onnx를 쓰기 가능한 캐시 디렉터리에 확보합니다.
    """
    model_name = "korean_PP-OCRv5_rec_mobile.onnx"
    # 1) rapidocr 패키지 기본 models 폴더에 이미 캐시되어 있으면 그대로 사용
    try:
        import rapidocr as _rpkg
        pkg_model = os.path.join(os.path.dirname(_rpkg.__file__), "models", model_name)
        if os.path.exists(pkg_model) and os.path.getsize(pkg_model) > 1_000_000:
            return pkg_model
    except Exception:
        pass

    # 2) 쓰기 가능한 임시 캐시 디렉터리(/tmp/rapidocr_models 등) 확인 및 다운로드
    cache_dir = os.path.join(tempfile.gettempdir(), "rapidocr_models")
    os.makedirs(cache_dir, exist_ok=True)
    cached_path = os.path.join(cache_dir, model_name)
    if os.path.exists(cached_path) and os.path.getsize(cached_path) > 1_000_000:
        return cached_path

    url = f"https://www.modelscope.cn/models/RapidAI/RapidOCR/resolve/v3.10.0/onnx/PP-OCRv5/rec/{model_name}"
    try:
        try:
            r = requests.get(url, stream=True, timeout=60)
        except requests.exceptions.SSLError:
            r = requests.get(url, stream=True, timeout=60, verify=False)
        r.raise_for_status()
        tmp_path = cached_path + ".part"
        with open(tmp_path, "wb") as f:
            for chunk in r.iter_content(chunk_size=65536):
                if chunk:
                    f.write(chunk)
        os.replace(tmp_path, cached_path)
        return cached_path
    except Exception:
        return None


def _get_rapidocr_engine():
    """RapidOCR 한국어 PP-OCRv5 ONNX 싱글톤 엔진을 로드합니다 (오프라인·고정밀)."""
    global _RAPIDOCR_ENGINE
    if _RAPIDOCR_ENGINE is not None:
        return _RAPIDOCR_ENGINE
    if RapidOCR is None:
        raise RuntimeError("rapidocr 미설치")
    params: Dict[str, Any] = {
        "Global.use_cls": False,
        "Det.box_thresh": 0.35,
        "Det.unclip_ratio": 1.8,
        "Rec.lang_type": LangRec.KOREAN,
        "Rec.ocr_version": OCRVersion.PPOCRV5,
        "Rec.model_type": ModelType.MOBILE,
    }
    rec_path = _ensure_korean_rec_model_path()
    if rec_path:
        params["Rec.model_path"] = rec_path
    _RAPIDOCR_ENGINE = RapidOCR(params=params)
    return _RAPIDOCR_ENGINE


def _reconstruct_rows_from_boxes(boxes, txts, scores) -> str:
    """RapidOCR 2D 바운딩박스를 행·열(|) 구조로 정밀 복원합니다."""
    items = []
    chrome_noise = {"<", ">", ":", "O", "o", "0", "III", "Ⅲ||", "|||", "··.", "..."}
    for b, t, s in zip(boxes, txts, scores):
        txt = str(t or "").strip()
        if not txt or float(s or 0.0) < 0.55:
            continue
        if txt in chrome_noise:
            continue
        if re.match(r"^(?:SKT|KT|LG\s*U\+|5G|LTE)\s*\d{1,2}:\d{2}$", txt, re.I):
            continue
        if re.match(r"^[C0-9]{2,3}$", txt) and len(txt) <= 3:
            continue
        xs = [float(p[0]) for p in b]
        ys = [float(p[1]) for p in b]
        x0, x1 = min(xs), max(xs)
        y0, y1 = min(ys), max(ys)
        h = max(1.0, y1 - y0)
        items.append(((y0 + y1) / 2.0, x0, x1, h, txt))

    if not items:
        return ""

    items.sort(key=lambda it: (it[0], it[1]))
    heights = sorted(it[3] for it in items)
    med_h = heights[len(heights) // 2]
    row_tol = max(10.0, med_h * 0.55)

    rows: List[List[Tuple[float, float, float, float, str]]] = []
    for it in items:
        if not rows:
            rows.append([it])
        else:
            avg_y = sum(r[0] for r in rows[-1]) / len(rows[-1])
            if abs(it[0] - avg_y) <= row_tol:
                rows[-1].append(it)
            else:
                rows.append([it])

    col_gap = max(24.0, med_h * 1.1)
    lines: List[str] = []
    for row in rows:
        row.sort(key=lambda it: it[1])
        cells: List[str] = []
        cur_cell: List[str] = [row[0][4]]
        prev_x1 = row[0][2]
        for it in row[1:]:
            if it[1] - prev_x1 >= col_gap:
                cells.append(" ".join(cur_cell))
                cur_cell = [it[4]]
            else:
                cur_cell.append(it[4])
            prev_x1 = max(prev_x1, it[2])
        cells.append(" ".join(cur_cell))
        lines.append(" | ".join(cells) if len(cells) >= 2 else cells[0])

    return _clean_ocr_korean_spacing("\n".join(lines))


def extract_text_with_rapidocr(image_bytes: bytes) -> Tuple[str, str]:
    """RapidOCR PP-OCRv5 한국어 모델로 이미지에서 표/목록 텍스트를 고정밀 추출합니다."""
    engine = _get_rapidocr_engine()
    img = Image.open(io.BytesIO(image_bytes)).convert("RGB")
    w, h = img.size
    if w < 1800:
        scale = min(2.5, 1800.0 / max(w, 1))
        img = img.resize((int(w * scale), int(h * scale)), Image.LANCZOS)
    arr = np.array(img)
    res = engine(arr)
    if not res or not res.txts:
        raise RuntimeError("RapidOCR에서 텍스트를 감지하지 못했습니다.")
    structured = _reconstruct_rows_from_boxes(res.boxes, res.txts, res.scores)
    return structured, "RapidOCR PP-OCRv5 (한국어)"


def extract_text_with_tesseract(image_bytes: bytes) -> Tuple[str, str]:
    """Tesseract(kor+eng)로 이미지에서 표 구조를 유지하며 텍스트를 추출합니다."""
    if pytesseract is None:
        raise RuntimeError("pytesseract 미설치")
    tess_bin = _find_tesseract_binary()
    if not tess_bin:
        raise RuntimeError("시스템에 Tesseract OCR 엔진이 설치되어 있지 않습니다.")
    pytesseract.pytesseract.tesseract_cmd = tess_bin

    img = Image.open(io.BytesIO(image_bytes))
    proc = _preprocess_image_for_ocr(img)
    langs = pytesseract.get_languages(config="")
    lang_arg = "kor+eng" if "kor" in langs else "eng"
    data = pytesseract.image_to_data(
        proc, lang=lang_arg, config="--psm 6", output_type=TesseractOutput.DICT
    )
    structured_text = _reconstruct_rows_from_tesseract_data(data)
    if not structured_text.strip():
        structured_text = pytesseract.image_to_string(proc, lang=lang_arg, config="--psm 6")
    return _normalize_arrows(structured_text), f"Tesseract OCR ({lang_arg})"


def extract_text_with_ocrspace(image_bytes: bytes, api_key: str = "helloworld") -> Tuple[str, str]:
    """로컬 Tesseract 미설치 환경용 무료 한국어 OCR API 폴백(isTable=true)."""
    img = Image.open(io.BytesIO(image_bytes)).convert("RGB")
    buf = io.BytesIO()
    quality = 88
    img.save(buf, format="JPEG", quality=quality)
    while buf.tell() > 920_000 and quality > 45:
        buf = io.BytesIO()
        quality -= 12
        img.save(buf, format="JPEG", quality=quality)
    buf.seek(0)

    for engine in ("1", "2"):
        resp = _post_with_ssl_fallback(
            "https://api.ocr.space/parse/image",
            files={"file": ("upload.jpg", buf.getvalue(), "image/jpeg")},
            data={
                "apikey": api_key,
                "language": "kor",
                "isOverlayRequired": "false",
                "isTable": "true",
                "scale": "true",
                "OCREngine": engine,
            },
            timeout=30,
        )
        if resp.status_code != 200:
            continue
        res_json = resp.json()
        parsed_res = res_json.get("ParsedResults") or []
        if parsed_res:
            txt = "\n".join(str(p.get("ParsedText") or "") for p in parsed_res).strip()
            if txt:
                return _normalize_arrows(txt), f"Cloud Korean OCR (Engine {engine})"
    raise RuntimeError("클라우드 OCR에서 텍스트를 인식하지 못했습니다.")


def extract_from_image(
    image_bytes: bytes,
    filename: str,
    default_media: str = "",
    default_date: str = "",
    default_action: str = "전보",
    gemini_api_key: str = "",
) -> Dict[str, Any]:
    """이미지 파일에서 인사 데이터를 자동 추출합니다."""
    ext = os.path.splitext(filename.lower())[1]
    mime = {
        ".png": "image/png",
        ".jpg": "image/jpeg",
        ".jpeg": "image/jpeg",
        ".webp": "image/webp",
        ".bmp": "image/bmp",
    }.get(ext, "image/png")

    errors: List[str] = []

    # Tier 1: Gemini Vision API (API 키가 제공된 경우 최고 정확도)
    if gemini_api_key:
        try:
            rows, raw_txt, eng = extract_with_gemini_vision(
                image_bytes, mime, gemini_api_key, default_media, default_date
            )
            return {
                "records": rows,
                "raw_text": raw_txt,
                "engine": eng,
                "warnings": [],
            }
        except Exception as e:
            errors.append(f"Gemini Vision 실패: {e}")

    # Tier 2 (기본 고정밀 오프라인): RapidOCR PP-OCRv5 한국어 모델
    raw_text = ""
    engine_used = ""
    try:
        raw_text, engine_used = extract_text_with_rapidocr(image_bytes)
    except Exception as e:
        errors.append(f"RapidOCR 미사용: {e}")

    # Tier 3: 로컬/클라우드 내장 Tesseract (kor+eng)
    if not raw_text.strip():
        try:
            raw_text, engine_used = extract_text_with_tesseract(image_bytes)
        except Exception as e:
            errors.append(f"Tesseract 미사용: {e}")

    # Tier 4: OCR.space 한국어 OCR 폴백
    if not raw_text.strip():
        try:
            raw_text, engine_used = extract_text_with_ocrspace(image_bytes)
        except Exception as e:
            errors.append(f"클라우드 OCR 실패: {e}")

    if not raw_text.strip():
        return {
            "records": [],
            "raw_text": "",
            "engine": "수동 입력 필요",
            "warnings": errors + [
                "이미지에서 텍스트를 자동 인식하지 못했습니다. 아래 텍스트 입력창에 직접 붙여넣거나 표에서 행을 추가해 주세요."
            ],
        }

    records = parse_personnel_text(
        raw_text,
        default_media=default_media,
        default_date=default_date,
        default_action=default_action,
    )
    return {
        "records": records,
        "raw_text": raw_text,
        "engine": engine_used,
        "warnings": errors if not records else [],
    }


def extract_from_pdf(
    pdf_bytes: bytes,
    filename: str,
    default_media: str = "",
    default_date: str = "",
    default_action: str = "전보",
    gemini_api_key: str = "",
) -> Dict[str, Any]:
    """PDF 파일(텍스트 PDF + 스캔 이미지 PDF 모두 지원)에서 인사 데이터를 추출합니다."""
    extracted_parts: List[str] = []
    page_images: List[bytes] = []
    engine_used = ""

    # 1) PyMuPDF(fitz)로 텍스트·표 추출 우선 시도
    if fitz is not None:
        try:
            doc = fitz.open(stream=pdf_bytes, filetype="pdf")
            for page in doc:
                page_txt = ""
                try:
                    tabs = page.find_tables()
                    if tabs and tabs.tables:
                        tab_lines = []
                        for tb in tabs.tables:
                            for row in tb.extract():
                                clean_cells = [
                                    re.sub(r"\s+", " ", str(c or "")).strip()
                                    for c in row
                                ]
                                if any(clean_cells):
                                    tab_lines.append(" | ".join(clean_cells))
                        page_txt = "\n".join(tab_lines)
                except Exception:
                    pass
                plain_txt = page.get_text("text") or ""
                if len(plain_txt.strip()) > len(page_txt.strip()) * 1.4:
                    combined = plain_txt if not page_txt else f"{plain_txt}\n{page_txt}"
                else:
                    combined = page_txt or plain_txt
                extracted_parts.append(combined.strip())
                # 스캔 PDF 대비 페이지 이미지 준비(텍스트가 매우 적은 경우만 렌더링)
                if len(combined.strip()) < 30:
                    pix = page.get_pixmap(dpi=200)
                    page_images.append(pix.tobytes("png"))
            doc.close()
            engine_used = "PyMuPDF PDF 텍스트·표 추출"
        except Exception:
            pass

    # 2) pypdf 폴백
    if not any(extracted_parts) and PdfReader is not None:
        try:
            reader = PdfReader(io.BytesIO(pdf_bytes))
            for page in reader.pages:
                t = (page.extract_text() or "").strip()
                if t:
                    extracted_parts.append(t)
            engine_used = "pypdf 텍스트 추출"
        except Exception:
            pass

    full_text = _normalize_arrows("\n\n".join(p for p in extracted_parts if p))

    # 3) 텍스트가 부족한 스캔 PDF -> 페이지 이미지 OCR 실행
    if len(full_text.strip()) < 25 and page_images:
        all_rows: List[Dict[str, str]] = []
        ocr_texts: List[str] = []
        warnings: List[str] = []
        used_eng = "PDF 스캔 OCR"
        for idx, img_bytes in enumerate(page_images[:10], 1):
            res = extract_from_image(
                img_bytes,
                f"{filename}_page{idx}.png",
                default_media=default_media,
                default_date=default_date,
                default_action=default_action,
                gemini_api_key=gemini_api_key,
            )
            all_rows.extend(res["records"])
            if res["raw_text"]:
                ocr_texts.append(res["raw_text"])
            warnings.extend(res.get("warnings", []))
            used_eng = f"스캔 PDF → {res['engine']}"
        return {
            "records": all_rows,
            "raw_text": "\n\n".join(ocr_texts),
            "engine": used_eng,
            "warnings": warnings,
        }

    # Gemini API 키가 있고 PDF 텍스트 구조가 복잡한 경우 PDF 원본 직접 전달 옵션
    if gemini_api_key and len(pdf_bytes) < 8_000_000 and not full_text.strip():
        try:
            rows, raw_txt, eng = extract_with_gemini_vision(
                pdf_bytes, "application/pdf", gemini_api_key, default_media, default_date
            )
            return {
                "records": rows,
                "raw_text": raw_txt,
                "engine": f"PDF → {eng}",
                "warnings": [],
            }
        except Exception:
            pass

    records = parse_personnel_text(
        full_text,
        default_media=default_media,
        default_date=default_date,
        default_action=default_action,
    )
    return {
        "records": records,
        "raw_text": full_text,
        "engine": engine_used or "PDF 파서",
        "warnings": [] if records else ["PDF에서 텍스트는 추출했으나 인사 항목을 자동 분류하지 못했습니다. 추출 텍스트를 확인·보정해 주세요."],
    }


def extract_from_tabular(
    file_bytes: bytes,
    filename: str,
    default_media: str = "",
    default_date: str = "",
    default_action: str = "전보",
) -> Dict[str, Any]:
    """CSV / Excel(.xlsx, .xls) 표 파일에서 인사 데이터를 자동 매핑 추출합니다."""
    ext = os.path.splitext(filename.lower())[1]
    if ext == ".csv":
        df = None
        for enc in ("utf-8-sig", "utf-8", "cp949", "euc-kr"):
            try:
                df = pd.read_csv(io.BytesIO(file_bytes), encoding=enc)
                break
            except Exception:
                continue
        if df is None:
            raise ValueError("CSV 인코딩을 해석할 수 없습니다. UTF-8 또는 CP949로 저장해 주세요.")
    else:
        df = pd.read_excel(io.BytesIO(file_bytes))

    df = df.fillna("")
    cols = [str(c).strip() for c in df.columns]
    col_map: Dict[str, str] = {}

    def _find_col(candidates: Tuple[str, ...]) -> Optional[str]:
        for c in cols:
            c_low = c.lower().replace(" ", "")
            for cand in candidates:
                if cand in c_low:
                    return c
        return None

    col_map["media"] = _find_col(("언론사", "매체", "media", "outlet")) or ""
    col_map["pub_date"] = _find_col(("발령일", "시행일", "일자", "날짜", "pub_date", "date")) or ""
    col_map["name"] = _find_col(("성명", "이름", "기자명", "대상자", "name")) or ""
    col_map["dept"] = _find_col(("발령후", "부서", "소속", "명", "命", "dept", "department")) or ""
    col_map["prev_dept"] = _find_col(("발령전", "현", "現", "이전부서", "전소속")) or ""
    col_map["rank"] = _find_col(("직급", "직위", "보직", "rank")) or ""
    col_map["action"] = _find_col(("발령구분", "구분", "유형", "action")) or ""
    col_map["note"] = _find_col(("비고", "메모", "내용", "원문", "note")) or ""

    records: List[Dict[str, str]] = []
    for _, row in df.iterrows():
        raw_name = str(row[col_map["name"]]).strip() if col_map["name"] else ""
        if not raw_name:
            continue

        # 대상자 컬럼에 "문선영 부장대우"처럼 이름+직급이 합쳐진 경우 분리
        name_parts = raw_name.split()
        nm = name_parts[0]
        embedded_rank = " ".join(name_parts[1:]) if len(name_parts) > 1 else ""
        if not _is_valid_korean_name(nm):
            continue

        med_raw = str(row[col_map["media"]]).strip() if col_map["media"] else default_media
        dt_raw = str(row[col_map["pub_date"]]).strip() if col_map["pub_date"] else default_date
        if dt_raw:
            dt_detected = detect_date_from_text(dt_raw)
            if dt_detected:
                dt_raw = dt_detected
        else:
            dt_raw = default_date

        raw_dept = str(row[col_map["dept"]]).strip() if col_map["dept"] else ""
        raw_rank = str(row[col_map["rank"]]).strip() if col_map["rank"] else ""
        dept_clean, rank_clean = split_dept_and_rank(raw_dept, raw_rank or embedded_rank)
        act_raw = str(row[col_map["action"]]).strip() if col_map["action"] else default_action
        prev_raw = str(row[col_map["prev_dept"]]).strip() if col_map["prev_dept"] else ""
        note_raw = str(row[col_map["note"]]).strip() if col_map["note"] else ""
        if prev_raw and prev_raw != "-":
            note_raw = f"{prev_raw} → {raw_dept or dept_clean}" + (f" ({note_raw})" if note_raw else "")

        records.append(
            {
                "pub_date": dt_raw,
                "media": normalize_media_name(med_raw),
                "name": nm,
                "dept": dept_clean,
                "rank_title": rank_clean or "기자",
                "action_type": act_raw or default_action,
                "note": _normalize_arrows(note_raw),
            }
        )

    preview_text = df.head(30).to_string(index=False)
    return {
        "records": records,
        "raw_text": preview_text,
        "engine": f"표 파일 직접 파싱 ({ext.upper().lstrip('.')})",
        "warnings": [] if records else ["표 컬럼(성명/부서/직급)을 자동 매칭하지 못했습니다. 컬럼명을 확인해 주세요."],
    }


# =====================================================================
# 2. 범용 한국 언론사 인사 텍스트 구조화 파서
# =====================================================================

def _detect_section_action_from_line(ln: str) -> Optional[str]:
    """'1. 인사명령(승진)', '2. 인사명령(부서이동)', '3. 신규입사' 등에서 발령구분을 탐지합니다."""
    s = re.sub(r"\s+", "", str(ln or ""))
    if not s or "|" in s or "\t" in s:
        return None
    if any(k in s for k in ("승진",)):
        return "승진"
    if any(k in s for k in ("부서이동", "전보", "인사이동")):
        return "전보"
    if any(k in s for k in ("신규입사", "신규채용", "수습채용", "입사")):
        return "신규"
    if any(k in s for k in ("보직", "보임")):
        return "보직"
    if any(k in s for k in ("퇴사", "면직")):
        return "퇴사"
    return None


def _parse_table_lines(
    lines: List[str],
    default_media: str,
    default_date: str,
    default_action: str,
) -> List[Dict[str, str]]:
    """
    파이프(|) 또는 탭(\t) 구분 표 형식 파싱.
    - 헤더 동적 매핑형 (뉴스웨이 3종 표 등):
      * 성명 | 소속 | 변경전 | 변경후 (승진)
      * 성명 | 변경전 | 변경후 | 직위 | 비고 (부서이동)
      * 성명 | 소속 | 직급 | 입사일 (신규입사)
    - 유형1 (이투데이형): 대상자 | 現 | 命 | 비고
    - 유형2 (한국일보형): 발령전 소속 | 직위 | 성명 | 발령후 소속 | 보직 | 비고
    """
    records: List[Dict[str, str]] = []
    mode = "auto"
    col_map: Dict[str, int] = {}
    cur_action = default_action or "전보"
    last_new_dept = ""

    for ln in lines:
        if "|" not in ln and "\t" not in ln:
            sec_act = _detect_section_action_from_line(ln)
            if sec_act:
                cur_action = sec_act
            continue

        if "|" in ln:
            cells = [c.strip() for c in ln.split("|")]
        else:
            cells = [c.strip() for c in ln.split("\t")]
        while cells and not cells[0]:
            cells.pop(0)
        while cells and not cells[-1]:
            cells.pop()
        if len(cells) < 2:
            continue

        # 1B) 세계일보/사내공지형: [-직급 | 성명 | 면/명 보직] (Pass 0에서 전담 처리)
        if any(c.startswith(("면 ", "명 ")) for c in cells):
            continue

        # 헤더 행 감지 및 동적 컬럼 인덱스 매핑
        norm_cells = [re.sub(r"\s+", "", c) for c in cells]
        header_hits = 0
        new_map: Dict[str, int] = {}
        for idx, nc in enumerate(norm_cells):
            if nc in ("성명", "경명", "정명", "이름", "기자명", "대상자"):
                new_map["name"] = idx
                header_hits += 1
            elif nc in ("소속", "부서", "현소속"):
                new_map["dept"] = idx
                header_hits += 1
            elif nc in ("변경전", "발령전", "발령전소속", "現", "현"):
                new_map["prev"] = idx
                header_hits += 1
            elif nc in ("변경후", "발령후", "발령후소속", "命", "명"):
                new_map["after"] = idx
                header_hits += 1
            elif nc in ("직위", "직급", "보직", "보직/팀장"):
                new_map["rank"] = idx
                header_hits += 1
            elif nc in ("입사일", "발령일", "시행일", "일자"):
                new_map["date"] = idx
                header_hits += 1
            elif nc in ("비고", "메모"):
                new_map["note"] = idx
                header_hits += 1

        if header_hits >= 2:
            col_map = new_map
            joined_nc = " ".join(norm_cells)
            if "대상자" in norm_cells or ("現" in norm_cells and "命" in norm_cells):
                mode = "etoday"
            elif "발령전소속" in norm_cells or "발령후소속" in norm_cells:
                mode = "hankook"
            else:
                mode = "mapped"
            continue

        # A) 동적 헤더 매핑 표 (뉴스웨이 승진/부서이동/신규입사 등 모든 표준 표)
        if mode == "mapped" and col_map:
            n_idx = col_map.get("name", 0)
            if n_idx >= len(cells):
                continue
            raw_nm = cells[n_idx].replace(" ", "")
            nm_split, rk_embedded = _split_name_and_rank_cell(cells[n_idx])
            nm = nm_split or raw_nm
            if not _is_valid_korean_name(nm):
                continue

            dept_val = cells[col_map["dept"]].strip() if "dept" in col_map and col_map["dept"] < len(cells) else ""
            prev_val = cells[col_map["prev"]].strip() if "prev" in col_map and col_map["prev"] < len(cells) else ""
            after_val = cells[col_map["after"]].strip() if "after" in col_map and col_map["after"] < len(cells) else ""
            rank_val = cells[col_map["rank"]].strip() if "rank" in col_map and col_map["rank"] < len(cells) else rk_embedded
            date_val = cells[col_map["date"]].strip() if "date" in col_map and col_map["date"] < len(cells) else ""
            note_val = cells[col_map["note"]].strip() if "note" in col_map and col_map["note"] < len(cells) else ""

            rec_date = default_date
            if date_val:
                dt_found = detect_date_from_text(date_val.replace(",", "."))
                if dt_found and not default_date:
                    rec_date = dt_found

            # 케이스 1: 소속 + 변경전 + 변경후 (승진 표: 변경후가 직급!)
            if dept_val and after_val and not rank_val:
                after_norm = _normalize_rank_token(after_val)
                prev_norm = _normalize_rank_token(prev_val)
                if after_norm in RANK_HIERARCHY or after_norm in COMBINED_ROLE_SUFFIXES or any(k in after_norm for k in ("부장", "차장", "국장", "팀장", "대우", "기자")):
                    final_dept = dept_val
                    final_rank = after_norm
                    note_txt = f"{prev_norm} → {after_norm}" if prev_norm else note_val
                else:
                    final_dept, final_rank = split_dept_and_rank(after_val, prev_norm)
                    note_txt = f"{prev_val} → {after_val}" if prev_val else note_val
            # 케이스 2: 변경전 + 변경후 + 직위 (부서이동 표: 변경후가 부서!)
            elif after_val:
                # '경영기획실 경영기획팀 부장(사진부장 겸직)' 같은 복합 보직 정리
                dp_split, rk_split = split_dept_and_rank(after_val, rank_val)
                final_dept = dp_split or after_val
                final_rank = _normalize_rank_token(rank_val) or rk_split or "기자"
                note_parts = []
                if prev_val and prev_val != "-":
                    note_parts.append(f"{prev_val} → {after_val}")
                if note_val and note_val != "-":
                    note_parts.append(note_val)
                note_txt = " · ".join(note_parts)
            # 케이스 3: 소속 + 직급 (+ 입사일) (신규입사 표)
            else:
                final_dept = dept_val or "편집국"
                final_rank = _normalize_rank_token(rank_val) or "기자"
                note_parts = []
                if date_val:
                    note_parts.append(f"입사일 {date_val.replace(',', '.')}")
                if note_val and note_val != "-":
                    note_parts.append(note_val)
                note_txt = " · ".join(note_parts)

            records.append(
                {
                    "pub_date": rec_date,
                    "media": default_media,
                    "name": nm,
                    "dept": final_dept,
                    "rank_title": final_rank,
                    "action_type": cur_action,
                    "note": _normalize_arrows(note_txt),
                }
            )
            continue

        # B) 이투데이형: [대상자(이름 직급 또는 이름직급), 現, 命, 비고]
        et_nm, et_rk = _split_name_and_rank_cell(cells[0])
        if (mode == "etoday" and et_nm) or (len(cells) >= 3 and et_nm):
            prev_role = cells[1] if len(cells) > 1 else ""
            new_role = cells[2] if len(cells) > 2 else ""
            note = cells[3] if len(cells) > 3 else ""
            dept, rank = split_dept_and_rank(new_role, et_rk)
            act = "전보·보직" if any(k in new_role for k in ("부장", "팀장", "국장", "실장", "데스크")) else cur_action
            note_parts = []
            if prev_role and prev_role != "-":
                note_parts.append(f"{prev_role} → {new_role}")
            if note and note != "-":
                note_parts.append(note)
            records.append(
                {
                    "pub_date": default_date,
                    "media": default_media,
                    "name": et_nm,
                    "dept": dept,
                    "rank_title": rank or "기자",
                    "action_type": act,
                    "note": _normalize_arrows(" · ".join(note_parts)),
                }
            )
            continue

        # 2) 한국일보형 / 일반 다열 표: 행 내부에서 성명 셀 탐색
        name_idx = -1
        for i, cell in enumerate(cells):
            if _is_valid_korean_name(cell):
                name_idx = i
                break
        if name_idx == -1:
            continue

        nm = cells[name_idx]
        prev_dept = cells[name_idx - 2] if name_idx >= 2 else ""
        rank_cell = _normalize_rank_token(cells[name_idx - 1]) if name_idx >= 1 else ""
        new_dept_raw = cells[name_idx + 1] if len(cells) > name_idx + 1 else ""
        role_cell = cells[name_idx + 2] if len(cells) > name_idx + 2 else ""
        note_cell = " ".join(cells[name_idx + 3 :]) if len(cells) > name_idx + 3 else ""

        if new_dept_raw and new_dept_raw != "-":
            # '뉴스룸국 정치사회부문 정치부' -> 마지막 부서명 정리하되 원문 보존
            last_new_dept = new_dept_raw
        else:
            new_dept_raw = last_new_dept

        # 부서명 접두사 정리
        clean_dept = re.sub(r"^(?:뉴스룸국|편집국|보도국)\s+(?:[가-힣]+부문\s+)?", "", new_dept_raw).strip() or new_dept_raw
        if role_cell and role_cell != "-":
            rank_final = _combine_ranks(role_cell, rank_cell)
        else:
            rank_final = rank_cell or "기자"

        note_parts = []
        if prev_dept and prev_dept != "-":
            note_parts.append(f"{prev_dept} → {clean_dept}")
        if note_cell and note_cell != "-":
            note_parts.append(note_cell)

        records.append(
            {
                "pub_date": default_date,
                "media": default_media,
                "name": nm,
                "dept": clean_dept,
                "rank_title": rank_final,
                "action_type": "전보·보직" if (role_cell and role_cell != "-") else default_action,
                "note": _normalize_arrows(" · ".join(note_parts)),
            }
        )

    return records


def parse_personnel_text(
    raw_text: str,
    default_media: str = "",
    default_date: str = "",
    default_action: str = "전보",
) -> List[Dict[str, str]]:
    """
    모든 한국 언론사 인사 텍스트 형식(표, 부서: 명단, 불릿 리스트, 기사 전문)을
    구조화 레코드 리스트로 변환합니다.
    """
    if not raw_text or not raw_text.strip():
        return []

    text = _clean_ocr_korean_spacing(raw_text)
    detected_date = detect_date_from_text(text)
    pub_date = default_date.strip() if default_date.strip() else (detected_date or datetime.date.today().strftime("%Y-%m-%d"))
    cur_media = normalize_media_name(default_media) if default_media.strip() else detect_media_from_text(text)
    cur_action = default_action or "전보"
    cur_dept = ""

    lines = [ln.strip() for ln in text.splitlines() if ln.strip()]
    results: List[Dict[str, str]] = []
    seen_keys = set()

    def _add(rec: Dict[str, str]) -> None:
        nm = rec.get("name", "").strip()
        if not _is_valid_korean_name(nm):
            return
        med = normalize_media_name(rec.get("media") or cur_media)
        dp = re.sub(r"\s+", " ", rec.get("dept") or "").strip()
        if dp and not re.search(r"[가-힣A-Za-z0-9]", dp):
            return
        rk = _normalize_rank_token(rec.get("rank_title") or "기자") or "기자"
        dt = rec.get("pub_date") or pub_date
        act = rec.get("action_type") or cur_action
        nt = _normalize_arrows(rec.get("note") or "")
        key = (dt, med, nm, dp, rk)
        if key in seen_keys:
            return
        seen_keys.add(key)
        results.append(
            {
                "pub_date": dt,
                "media": med,
                "name": nm,
                "dept": dp,
                "rank_title": rk,
                "action_type": act,
                "note": nt,
            }
        )

    # Pass 0: '면 ... / 명 ...' 공식 사내 인사 공지 형식 (세계일보형 2줄 병합 처리)
    has_myeon_myeong = sum(1 for ln in lines if re.search(r"(?:^|\|\s*)(?:면|명)\s+[가-힣A-Za-z]", ln)) >= 2
    if has_myeon_myeong:
        pending_person: Optional[Dict[str, str]] = None
        section_action = cur_action
        section_media = cur_media

        def _flush_pending(p: Optional[Dict[str, str]]) -> None:
            if not p:
                return
            nm = p["name"]
            orig_rk = p["orig_rank"]
            prev_r = p.get("prev_role", "")
            new_r = p.get("new_role", "")
            act = p.get("action", section_action)
            if "의원면직" in new_r or "퇴사" in act:
                dp, _ = split_dept_and_rank(prev_r)
                _add(
                    {
                        "pub_date": pub_date,
                        "media": p.get("media") or section_media,
                        "name": nm,
                        "dept": dp or prev_r or "본사",
                        "rank_title": orig_rk or "기자",
                        "action_type": "퇴사",
                        "note": f"{prev_r} · {new_r}".strip(" ·"),
                    }
                )
            elif new_r:
                # '미래성장본부장 겸 AX추진단장' 등에서 앞 보직 기준으로 부서·직급 분리
                primary_new = re.split(r"\s+겸\s+", new_r)[0].strip()
                dp, rk = split_dept_and_rank(primary_new, orig_rk)
                note_txt = f"{prev_r} → {new_r}" if prev_r else new_r
                _add(
                    {
                        "pub_date": pub_date,
                        "media": p.get("media") or section_media,
                        "name": nm,
                        "dept": dp or primary_new,
                        "rank_title": rk or orig_rk or "기자",
                        "action_type": "전보·보직" if any(k in new_r for k in ("장", "위원", "단장", "지사장")) else "전보",
                        "note": note_txt,
                    }
                )

        for ln in lines:
            if ln in ("퇴사", "◆ 퇴사", "◈ 퇴사"):
                _flush_pending(pending_person)
                pending_person = None
                section_action = "퇴사"
                continue
            if "전보 및 보직" in ln:
                section_action = "전보·보직"
                continue
            if ln.endswith(("제작단", "일보", "신문", "경제")) and "|" not in ln and len(ln) <= 16 and not ln.endswith("대표이사"):
                _flush_pending(pending_person)
                pending_person = None
                section_action = "전출·보직"
                continue
            # '명 ...' 단독 다음 줄 -> 직전 pending_person에 결합
            m_next_myeong = re.match(r"^명\s+(.+)$", ln)
            if m_next_myeong and pending_person is not None:
                pending_person["new_role"] = m_next_myeong.group(1).strip()
                _flush_pending(pending_person)
                pending_person = None
                continue
            # '-직급 | 성명 (| 면/명 ...)' 행
            if "|" in ln:
                cells = [c.strip() for c in ln.split("|") if c.strip()]
                if len(cells) >= 2:
                    c0_rk = _normalize_rank_token(re.sub(r"^[-\s]+", "", cells[0]).replace(" ", ""))
                    c1_nm = cells[1].replace(" ", "")
                    if _is_valid_korean_name(c1_nm) and (c0_rk in RANK_HIERARCHY or c0_rk in COMBINED_ROLE_SUFFIXES or "기자" in c0_rk or "장" in c0_rk or "무" in c0_rk):
                        _flush_pending(pending_person)
                        prev_r = ""
                        new_r = ""
                        for c in cells[2:]:
                            if c.startswith("면 "):
                                prev_r = c[2:].strip()
                            elif c.startswith("명 "):
                                new_r = c[2:].strip()
                        pending_person = {
                            "name": c1_nm,
                            "orig_rank": c0_rk,
                            "prev_role": prev_r,
                            "new_role": new_r,
                            "action": section_action,
                            "media": section_media,
                        }
                        if new_r:
                            _flush_pending(pending_person)
                            pending_person = None
                        continue
        _flush_pending(pending_person)
        if results:
            return results

    # Pass 1: 파이프(|) / 탭(\t) 표 행 파싱
    table_recs = _parse_table_lines(lines, cur_media, pub_date, cur_action)
    for r in table_recs:
        _add(r)

    # Pass 2: 줄 단위 멀티 포맷 파싱
    for ln in lines:
        # 이미 표 형식으로 파싱된 줄은 스킵
        if "|" in ln or "\t" in ln:
            continue

        # 일자 라인 감지 (default_date가 명시되지 않았을 때만 갱신)
        if not default_date.strip():
            d_ln = detect_date_from_text(ln)
            if d_ln and len(ln) <= 35:
                pub_date = d_ln
                continue

        # 매체 섹션 헤더 감지: ■ 비즈니스포스트 / ◈한국경제신문 / [인사] 한국일보 / [인사] 뉴스웨이
        m_med = re.match(r"^(?:■|◈|◆|●|\[인사[^\]]*\])\s*([가-힣A-Za-z0-9&·]+(?:\s+[가-힣A-Za-z0-9&·]+)?)\s*$", ln)
        if m_med:
            cand = m_med.group(1).strip()
            if not any(k in cand for k in ("편집국", "보도국", "광고국", "보직", "전보", "승진", "조직개편", "임원")):
                if not default_media.strip():
                    cur_media = normalize_media_name(cand)
                else:
                    # 다매체 공지(예: 한국경제신문 / 한경닷컴 / 한국경제TV, 비즈니스포스트 / 허프포스트코리아) 지원
                    norm_c = normalize_media_name(cand)
                    if norm_c and norm_c != cur_media and len(cand) >= 2:
                        cur_media = norm_c
                cur_dept = ""
                continue

        # 발령구분 섹션 헤더 감지: ◎전보, 2. 승진, 3. 신규 보임, [보직]
        ln_hdr = re.sub(r"^(?:[0-9]+\.\s*|[◎○□◇\[\]<>]+)", "", ln).rstrip("]>").strip()
        if ln_hdr in ACTION_HEADERS:
            cur_action = ACTION_HEADERS[ln_hdr]
            continue

        # 부서/본부 섹션 헤더 감지: ◇ 임원, ◇ 편집국, ◇ 광고국, [편집국], □ 디지털국
        m_dept_hdr = re.match(r"^(?:◇|□|○|◆|\[|<)\s*([가-힣A-Za-z0-9&·\s]{2,20}?)\s*(?:\]|>)?\s*$", ln)
        if m_dept_hdr:
            d_cand = m_dept_hdr.group(1).strip()
            if d_cand in ("임원", "경영진", "편집국", "보도국", "광고국", "뉴스룸국", "뉴스룸", "논설위원실") or d_cand.endswith(("국", "본부", "부문", "실", "부", "팀", "센터", "단")):
                cur_dept = d_cand
                continue

        # 스킵해야 할 안내/조직개편/번호 제목 라인
        if ln.startswith(("※", "(부 ", "공지사항")) or re.match(r"^\d+\.\s*[가-힣]", ln):
            continue

        # 포맷 2A: "부서명: 이름1 이름2 이름3 ..." (비즈니스포스트/허프포스트형)
        m_colon = re.match(r"^([가-힣A-Za-z0-9&·\s]{2,22})\s*[:：]\s*(.+)$", ln)
        if m_colon:
            dept_cand = m_colon.group(1).strip()
            rhs = m_colon.group(2).strip()
            if dept_cand not in ("시행일", "발령일", "비고", "참고", "출처", "대상"):
                tokens = [t.strip(",· ") for t in re.split(r"[\s,·]+", rhs) if t.strip(",· ")]
                if tokens and all(_is_valid_korean_name(t) for t in tokens):
                    for nm in tokens:
                        _add(
                            {
                                "pub_date": pub_date,
                                "media": cur_media,
                                "name": nm,
                                "dept": dept_cand,
                                "rank_title": "기자",
                                "action_type": cur_action,
                                "note": "",
                            }
                        )
                    continue

        # 포맷 2B: 불릿 접두사 제거 후 한 줄에 여러 ▷ 항목 분리 (예: ▷미래전략실장 오상헌▷논설위원 이태훈)
        sub_items = re.split(r"(?=[▷▶△▲])", ln) if any(ch in ln for ch in "▷▶△▲") else [ln]
        for sub in sub_items:
            item = re.sub(r"^[\s\*•·ㆍ▷▶△▲◇\-–—]+", "", sub).strip()
            if not item or len(item) < 4:
                continue

            # 포맷 2C: "조태진. 비즈니스포스트 논설주간" 또는 "이가영 미래산업부 차장" (이름이 맨 앞)
            m_name_first = re.match(r"^([가-힣]{2,4})[\.\s]+(.+)$", item)
            if m_name_first and _is_valid_korean_name(m_name_first.group(1)):
                nm = m_name_first.group(1)
                rest = m_name_first.group(2).strip()
                # 매체명이 바로 뒤에 붙은 경우 분리
                rest_parts = rest.split()
                item_media = cur_media
                if len(rest_parts) >= 2 and rest_parts[0].endswith(("일보", "신문", "경제", "포스트", "코리아", "뉴스", "데일리", "투데이", "블로터", "닷컴", "TV")):
                    item_media = normalize_media_name(rest_parts[0])
                    rest = " ".join(rest_parts[1:]).strip()
                dp, rk = split_dept_and_rank(rest)
                if dp or rk != "기자":
                    _add(
                        {
                            "pub_date": pub_date,
                            "media": item_media,
                            "name": nm,
                            "dept": dp or "편집국",
                            "rank_title": rk,
                            "action_type": cur_action,
                            "note": "",
                        }
                    )
                    continue

            # 포맷 2D: "편집국 정치부장 노경목" / "사회 이호기" / "부장대우 서승범 신지훈 임재덕 김선민 홍연택 이석희" (직급·부서 뒤 1명 또는 다수 성명)
            item_tokens = [t.strip(",· ") for t in re.split(r"[\s,·]+", item) if t.strip(",· ")]
            if len(item_tokens) >= 2:
                split_idx = len(item_tokens)
                while split_idx > 1 and _is_valid_korean_name(item_tokens[split_idx - 1]):
                    split_idx -= 1
                trailing_names = item_tokens[split_idx:]
                role_tokens = item_tokens[:split_idx]
                if trailing_names and role_tokens:
                    role_part = " ".join(role_tokens).strip()
                    if "그대로" in role_part:
                        continue
                    dp, rk = split_dept_and_rank(role_part)
                    final_dept = dp or cur_dept
                    if final_dept or rk != "기자":
                        for nm in trailing_names:
                            _add(
                                {
                                    "pub_date": pub_date,
                                    "media": cur_media,
                                    "name": nm,
                                    "dept": final_dept or "본사",
                                    "rank_title": rk,
                                    "action_type": cur_action,
                                    "note": "",
                                }
                            )
                        continue

    # Pass 3: 위 패스에서 잡히지 않은 일반 기사형 텍스트는 기존 PersonnelRegexParser로 보완
    if not results:
        try:
            parser = PersonnelRegexParser()
            fallback_rows = parser.parse_article(
                title=f"[인사] {cur_media}" if cur_media else "[인사]",
                body=text,
                pub_date=pub_date,
                default_media=cur_media,
            )
            for fr in fallback_rows:
                _add(
                    {
                        "pub_date": fr.get("pub_date") or pub_date,
                        "media": fr.get("media") or cur_media,
                        "name": fr.get("name", ""),
                        "dept": fr.get("dept", ""),
                        "rank_title": fr.get("rank_title", "기자"),
                        "action_type": fr.get("action_type", cur_action),
                        "note": "",
                    }
                )
        except Exception:
            pass

    return results


# =====================================================================
# 3. DB 멱등 적재 + 시드 재빌드 + 선택적 GitHub 동기화
# =====================================================================

def save_uploaded_records(
    db: MediaDatabase,
    records: List[Dict[str, Any]],
    article_title_override: str = "",
    dump_seed: bool = True,
) -> Dict[str, Any]:
    """
    검수 완료된 업로드 레코드를 personnel_records 및 reporters 테이블에 멱등 적재하고
    data/archive_seed.json.gz 시드 파일을 재빌드합니다.
    """
    inserted = 0
    skipped_dup = 0
    reused_ids = 0
    created_ids = 0
    touched_rids: List[str] = []

    # 동일 배치 내 사내 동명이인 감지 (예: 한국일보 김현우 2명)
    batch_name_media_counts: Dict[Tuple[str, str], int] = {}
    for rec in records:
        nm = str(rec.get("name") or "").strip()
        med = normalize_media_name(str(rec.get("media") or "").strip())
        if nm and med:
            batch_name_media_counts[(nm, med)] = batch_name_media_counts.get((nm, med), 0) + 1

    with db.get_connection() as conn:
        c = conn.cursor()

        for rec in records:
            nm = str(rec.get("name") or "").strip()
            med = normalize_media_name(str(rec.get("media") or "").strip())
            dt = str(rec.get("pub_date") or "").strip()
            dp = str(rec.get("dept") or "").strip() or "편집국"
            rk = _normalize_rank_token(str(rec.get("rank_title") or "기자").strip()) or "기자"
            act = str(rec.get("action_type") or "전보").strip() or "전보"
            note = _normalize_arrows(str(rec.get("note") or "").strip())

            if not nm or not med or not dt:
                continue

            # 동일 발령 중복 체크
            dup = c.execute(
                """
                SELECT id FROM personnel_records
                WHERE pub_date = ? AND media = ? AND name = ? AND dept = ? AND rank_title = ?
                LIMIT 1
                """,
                (dt, med, nm, dp, rk),
            ).fetchone()
            if dup:
                skipped_dup += 1
                continue

            # reporter_id 결정: 동일 매체의 정상 기존 인물만 안전 연계
            is_homonym_in_batch = batch_name_media_counts.get((nm, med), 0) > 1
            rep_id = ""
            if not is_homonym_in_batch:
                existing = c.execute(
                    """
                    SELECT reporter_id, current_dept
                    FROM reporters
                    WHERE name = ? AND current_media = ?
                    ORDER BY last_seen DESC
                    LIMIT 1
                    """,
                    (nm, med),
                ).fetchone()
                if existing and not is_excluded_department(existing[1] or ""):
                    rep_id = existing[0]
                    reused_ids += 1

            if not rep_id:
                dt_compact = re.sub(r"[^0-9]", "", dt)[:8] or datetime.date.today().strftime("%Y%m%d")
                if is_homonym_in_batch:
                    dept_tag = re.sub(r"\s+", "", dp)[:6]
                    rep_id = f"{nm}_{med[:3]}_{dept_tag}_{dt_compact}"
                else:
                    rep_id = f"{nm}_{med[:3]}_{dt_compact}"
                created_ids += 1

            domain = classify_domain(dp)
            rank_level = 1 if rk in ("견습기자", "수습기자") else parse_rank_level(rk)
            art_title = article_title_override.strip() or f"[인사] {med}"
            raw_text = f"{med} {dp} {nm} {rk} ({act})" + (f" [{note}]" if note else "")
            raw_text = _normalize_arrows(raw_text)

            c.execute(
                """
                INSERT INTO personnel_records
                (pub_date, media, dept, domain, rank_title, rank_level, name, action_type, email, raw_text, reporter_id, article_title, article_url)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, '', ?, ?, ?, '')
                """,
                (dt, med, dp, domain, rk, rank_level, nm, act, raw_text, rep_id, art_title),
            )
            inserted += 1
            touched_rids.append(rep_id)

        # reporters 마스터 동기화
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
                lnm, lmed, ldp, lrk, llast = latest
                c.execute(
                    """
                    INSERT OR REPLACE INTO reporters
                    (reporter_id, name, email, current_media, current_dept, current_rank, first_seen, last_seen, display_label)
                    VALUES (?, ?, '', ?, ?, ?, ?, ?, ?)
                    """,
                    (rid, lnm, lmed, ldp, lrk, first_dt, llast, f"{lnm} : {lmed} {ldp}"),
                )

        conn.commit()

    seed_cnt = 0
    if inserted > 0 and dump_seed:
        try:
            seed_cnt = db.dump_seed_data()
        except Exception:
            pass

    stats = db.get_stats()
    return {
        "inserted": inserted,
        "skipped_dup": skipped_dup,
        "reused_ids": reused_ids,
        "created_ids": created_ids,
        "seed_count": seed_cnt,
        "stats": stats,
    }


def sync_seed_to_github(
    seed_path: str,
    github_token: str,
    repo: str = "kxxndah-ee/shift",
    branch: str = "main",
    commit_message: str = "data: upload personnel records via Shift web app",
) -> Tuple[bool, str]:
    """
    Streamlit Cloud 재부팅 후에도 업로드 데이터가 영구 유지되도록
    data/archive_seed.json.gz를 GitHub 저장소에 직접 커밋합니다. (GITHUB_TOKEN 설정 시 동작)
    """
    if not github_token:
        return False, "GITHUB_TOKEN이 설정되지 않았습니다."
    if not os.path.exists(seed_path):
        return False, "시드 파일(data/archive_seed.json.gz)을 찾을 수 없습니다."

    api_url = f"https://api.github.com/repos/{repo}/contents/data/archive_seed.json.gz"
    headers = {
        "Authorization": f"Bearer {github_token}",
        "Accept": "application/vnd.github+json",
    }
    try:
        r_get = requests.get(api_url, headers=headers, params={"ref": branch}, timeout=20)
        sha = r_get.json().get("sha") if r_get.status_code == 200 else None
        with open(seed_path, "rb") as f:
            b64_content = base64.b64encode(f.read()).decode("ascii")
        payload: Dict[str, Any] = {
            "message": commit_message,
            "content": b64_content,
            "branch": branch,
        }
        if sha:
            payload["sha"] = sha
        r_put = requests.put(api_url, headers=headers, json=payload, timeout=45)
        if r_put.status_code in (200, 201):
            commit_sha = (r_put.json().get("commit") or {}).get("sha", "")[:7]
            return True, f"GitHub 영구 동기화 완료 ({commit_sha})"
        return False, f"GitHub API 오류 (HTTP {r_put.status_code}): {r_put.text[:160]}"
    except Exception as e:
        return False, f"GitHub 동기화 중 예외 발생: {e}"
