"""
app.py
======
Streamlit 기반 '언론사 인사 트래커 (Media Personnel Tracker)'
- 빅카인즈 대량 인사 발령 기사 데이터 연동
- 이메일 바이라인 및 알고리즘 휴리스틱 기반 동명이인 완전 분리
- 매체 간 이직(Job Change) 자동 탐지 및 인터랙티브 타임라인 시각화
- 비밀번호 기반 모바일/PC 세션 보안 인증
"""

import os
import re
import io
import html
import time
import json
import datetime
import threading
import base64
from typing import Dict, List, Any, Optional, Set, Tuple, Callable
from pathlib import Path
from PIL import Image
import pandas as pd
import streamlit as st
import streamlit.components.v1 as components

from data_pipeline import (
    MediaDatabase,
    PersonnelTrackerEngine,
    PersonnelRegexParser,
    OnlineNewsTracker,
    NaverNewsEmailFinder,
    load_and_process_bigkinds_file,
    normalize_media_name,
    generate_career_profile_metrics,
    generate_career_excel,
    is_personnel_article_title,
    is_media_organization,
    is_excluded_department,
    DOMAIN_TAXONOMY,
    RANK_HIERARCHY,
    KNOWN_MEDIA_NAMES,
    is_same_media_company,
    parse_composite_search_query,
    clean_search_name
)
from upload_parser import (
    extract_from_image,
    extract_from_pdf,
    extract_from_tabular,
    parse_personnel_text,
    save_uploaded_records,
    sync_seed_to_github,
)


# ==========================================
# 1. 페이지 설정 및 모던 카드 스타일 CSS
# ==========================================

FAVICON_PATH = Path(__file__).parent / "assets" / "favicon.png"
fav_icon = "S"
_b64_fav = ""

if FAVICON_PATH.exists():
    try:
        fav_icon = Image.open(FAVICON_PATH)
        with open(FAVICON_PATH, "rb") as _f:
            _b64_fav = base64.b64encode(_f.read()).decode("utf-8")
    except Exception:
        fav_icon = "S"

st.set_page_config(
    page_title="Shift",
    page_icon=fav_icon,
    layout="wide",
    initial_sidebar_state="expanded"
)

# 크롬 탭 고정 및 브라우저 파비콘 강제 동기화 (원형 S 아이콘)
if _b64_fav:
    components.html(f"""
    <script>
        try {{
            const head = window.parent.document.head;
            const existingLinks = head.querySelectorAll("link[rel*='icon']");
            existingLinks.forEach(el => el.remove());
            
            const newLink = window.parent.document.createElement('link');
            newLink.type = 'image/png';
            newLink.rel = 'icon';
            newLink.href = 'data:image/png;base64,{_b64_fav}';
            head.appendChild(newLink);
            
            const appleLink = window.parent.document.createElement('link');
            appleLink.rel = 'apple-touch-icon';
            appleLink.href = 'data:image/png;base64,{_b64_fav}';
            head.appendChild(appleLink);
        }} catch(e) {{
            // Ignore in iframes if any
        }}
    </script>
    """, height=0, width=0)

# dahi-screener 스타일의 모던 카드형 UI CSS 주입
st.markdown("""
<style>
    @import url('https://cdn.jsdelivr.net/gh/orioncactus/pretendard/dist/web/static/pretendard.css');
    
    html, body, [class*="css"] {
        font-family: 'Pretendard', -apple-system, BlinkMacSystemFont, system-ui, Roboto, sans-serif;
    }
    
    /* 메인 배경 및 레이아웃 */
    header[data-testid="stHeader"]::before {
        content: "Shift";
        position: absolute;
        left: 64px;
        top: 50%;
        transform: translateY(-50%);
        font-family: 'Pretendard', -apple-system, BlinkMacSystemFont, system-ui, Roboto, sans-serif;
        font-size: 1.35rem;
        font-weight: 800;
        color: #0F172A;
        letter-spacing: -0.02em;
        line-height: 1;
        pointer-events: none;
        z-index: 2;
    }
    .main .block-container {
        padding-top: 1.2rem;
        padding-bottom: 3rem;
        max-width: 1400px;
    }

    /* 카드 컨테이너 (슬림 세로폭 및 고가독성 타이포그래피) */
    .metric-card {
        background: #FFFFFF;
        border: 1px solid #E2E8F0;
        border-radius: 10px;
        padding: 12px 16px;
        box-shadow: 0 2px 8px rgba(15, 23, 42, 0.04);
        margin-bottom: 8px;
        min-height: 84px;
        display: flex;
        flex-direction: column;
        justify-content: center;
        box-sizing: border-box;
        transition: transform 0.15s ease, box-shadow 0.15s ease;
    }
    .metric-card:hover {
        transform: translateY(-1px);
        box-shadow: 0 6px 16px rgba(15, 23, 42, 0.08);
    }
    
    .metric-label {
        color: #475569;
        font-size: 0.8rem;
        font-weight: 700;
        letter-spacing: 0.01em;
        line-height: 1.25;
        margin-bottom: 4px;
    }
    .metric-value {
        color: #0F172A;
        font-size: 1.35rem;
        font-weight: 800;
        line-height: 1.25;
        letter-spacing: -0.02em;
    }
    .metric-sub {
        color: #047857;
        font-size: 0.78rem;
        font-weight: 600;
        line-height: 1.3;
        margin-top: 3px;
    }

    /* 프로필 요약 카드 */
    .profile-card {
        background: linear-gradient(135deg, #F8FAFC 0%, #FFFFFF 100%);
        border: 1px solid #CBD5E1;
        border-radius: 16px;
        padding: 24px 28px;
        margin-bottom: 24px;
        box-shadow: 0 6px 16px rgba(15, 23, 42, 0.05);
    }
    .profile-name {
        font-size: 1.6rem;
        font-weight: 800;
        color: #0F172A;
        display: flex;
        align-items: center;
        gap: 12px;
        margin-bottom: 8px;
    }
    .profile-meta {
        font-size: 0.95rem;
        color: #475569;
        line-height: 1.6;
    }

    /* 뱃지 스타일 */
    .badge {
        display: inline-block;
        padding: 4px 10px;
        border-radius: 9999px;
        font-size: 0.75rem;
        font-weight: 700;
        letter-spacing: 0.02em;
        vertical-align: middle;
    }
    .badge-promotion {
        background-color: #DEF7EC;
        color: #03543F;
    }
    .badge-transfer {
        background-color: #E1EFFE;
        color: #1E429F;
    }
    .badge-jobchange {
        background-color: #EDEBFE;
        color: #5521B5;
        border: 1px solid #A78BFA;
    }
    .badge-career {
        background-color: #0F172A;
        color: #F8FAFC;
        border: 1px solid #334155;
    }
    .badge-normal {
        background-color: #F1F5F9;
        color: #475569;
    }

    /* 30개년 소속 매체 로드맵 및 사다리 */
    .roadmap-container {
        display: flex;
        flex-wrap: wrap;
        align-items: center;
        gap: 10px;
        margin: 14px 0 20px 0;
        padding: 16px 20px;
        background: #F8FAFC;
        border: 1px solid #E2E8F0;
        border-radius: 12px;
    }
    .roadmap-node {
        background: #FFFFFF;
        border: 1px solid #CBD5E1;
        border-radius: 10px;
        padding: 10px 14px;
        box-shadow: 0 1px 4px rgba(0,0,0,0.03);
    }
    .roadmap-media {
        font-size: 0.95rem;
        font-weight: 800;
        color: #0F172A;
    }
    .roadmap-period {
        font-size: 0.78rem;
        color: #64748B;
        font-weight: 600;
        margin-top: 2px;
    }
    .roadmap-arrow {
        color: #94A3B8;
        font-size: 1.2rem;
        font-weight: 800;
    }

    /* 타임라인 컴포넌트 */
    .timeline-container {
        position: relative;
        padding-left: 32px;
        margin-top: 20px;
        border-left: 2px solid #E2E8F0;
    }
    .timeline-item {
        position: relative;
        margin-bottom: 28px;
    }
    .timeline-item:last-child {
        margin-bottom: 0;
    }
    .timeline-dot {
        position: absolute;
        left: -40px;
        top: 2px;
        width: 16px;
        height: 16px;
        border-radius: 50%;
        background-color: #3B82F6;
        border: 3px solid #FFFFFF;
        box-shadow: 0 0 0 2px #3B82F6;
    }
    .timeline-dot-jobchange {
        background-color: #8B5CF6;
        box-shadow: 0 0 0 2px #8B5CF6;
    }
    .timeline-date-above {
        font-size: 0.95rem;
        font-weight: 700;
        color: #0F172A;
        margin-bottom: 8px;
        line-height: 1.2;
    }
    .timeline-card {
        background: #FFFFFF;
        border: 1px solid #E2E8F0;
        border-radius: 12px;
        padding: 16px 20px;
        box-shadow: 0 2px 8px rgba(0,0,0,0.03);
    }
    .timeline-header {
        display: flex;
        justify-content: space-between;
        align-items: center;
        margin-bottom: 8px;
    }
    .timeline-date {
        font-size: 0.85rem;
        font-weight: 600;
        color: #64748B;
    }
    .timeline-title {
        font-size: 1.1rem;
        font-weight: 700;
        color: #1E293B;
    }
    .timeline-body {
        font-size: 0.9rem;
        color: #475569;
        line-height: 1.5;
        margin-top: 6px;
    }

    /* 이직 카드 스타일 */
    .jobchange-card {
        background: #FFFFFF;
        border-left: 4px solid #8B5CF6;
        border-top: 1px solid #E2E8F0;
        border-right: 1px solid #E2E8F0;
        border-bottom: 1px solid #E2E8F0;
        border-radius: 12px;
        padding: 18px 22px;
        margin-bottom: 14px;
        box-shadow: 0 2px 6px rgba(0,0,0,0.03);
    }

    /* 커스텀 중앙 정렬 데이터 테이블 (헤더 및 모든 셀 완벽 가운데 정렬 + 세로 구분선 끝까지 연속) */
    .centered-table-wrap {
        width: 100%;
        border: 1px solid #E2E8F0;
        border-radius: 10px;
        background: #FFFFFF;
        overflow-x: auto;
        overflow-y: auto;
        padding: 0 !important;
        margin-bottom: 14px;
        box-shadow: 0 1px 3px rgba(15, 23, 42, 0.03);
    }
    .centered-table-wrap table.centered-table {
        width: 100% !important;
        border-collapse: collapse !important;
        border-spacing: 0 !important;
        margin: 0 !important;
        border: none !important;
        font-size: 0.86rem;
        color: #1E293B;
    }
    .centered-table-wrap table.centered-table thead th {
        position: sticky;
        top: 0;
        z-index: 1;
        background-color: #F8FAFC !important;
        color: #475569 !important;
        font-weight: 700 !important;
        text-align: center !important;
        vertical-align: middle !important;
        padding: 10px 14px !important;
        border-top: none !important;
        border-left: none !important;
        border-right: 1px solid #E2E8F0 !important;
        border-bottom: 1px solid #E2E8F0 !important;
        white-space: nowrap;
    }
    .centered-table-wrap table.centered-table tbody td {
        text-align: center !important;
        vertical-align: middle !important;
        padding: 9px 14px !important;
        border-top: none !important;
        border-left: none !important;
        border-right: 1px solid #E2E8F0 !important;
        border-bottom: 1px solid #F1F5F9 !important;
        white-space: nowrap;
    }
    .centered-table-wrap table.centered-table thead th:last-child,
    .centered-table-wrap table.centered-table tbody td:last-child {
        border-right: none !important;
    }
    .centered-table-wrap table.centered-table tbody tr:last-child td {
        border-bottom: none !important;
    }
    .centered-table-wrap table.centered-table tbody tr:hover td {
        background-color: #F8FAFC;
    }
    .centered-table-wrap table.centered-table a {
        color: #2563EB;
        text-decoration: none;
        font-weight: 600;
    }
    .centered-table-wrap table.centered-table a:hover {
        text-decoration: underline;
    }

    /* 인사소식 데이터프레임 표 헤더 및 셀 가운데 정렬 */
    div[data-testid="stDataFrame"] div[role="grid"] div[role="columnheader"] {
        justify-content: center !important;
        text-align: center !important;
    }
    div[data-testid="stDataFrame"] div[role="grid"] div[role="columnheader"] > div {
        justify-content: center !important;
        text-align: center !important;
        width: 100% !important;
    }
    div[data-testid="stDataFrame"] div[role="grid"] div[role="gridcell"] {
        justify-content: center !important;
        text-align: center !important;
    }
    div[data-testid="stDataFrame"] table th,
    div[data-testid="stDataFrame"] table td {
        text-align: center !important;
    }

    /* ===================================================
       버튼 스타일: 모든 빨간색 기본 스타일을 차분한 그레이(Slate/Gray) 톤으로 재정의
       =================================================== */
    button,
    .stButton > button,
    button[kind="primary"],
    button[data-testid="baseButton-primary"],
    div.stButton > button:first-child[kind="primary"],
    .stFormSubmitButton > button {
        background-color: #475569 !important;
        color: #FFFFFF !important;
        border: 1px solid #334155 !important;
        border-radius: 8px !important;
        font-weight: 600 !important;
        transition: all 0.15s ease !important;
    }

    button:hover,
    .stButton > button:hover,
    button[kind="primary"]:hover,
    button[data-testid="baseButton-primary"]:hover,
    div.stButton > button:first-child[kind="primary"]:hover,
    .stFormSubmitButton > button:hover {
        background-color: #334155 !important;
        border-color: #1E293B !important;
        color: #FFFFFF !important;
        box-shadow: 0 2px 6px rgba(0, 0, 0, 0.15) !important;
    }

    button:active,
    button:focus,
    button[kind="primary"]:active,
    button[kind="primary"]:focus,
    .stButton > button:active,
    .stButton > button:focus {
        background-color: #1E293B !important;
        border-color: #0F172A !important;
        color: #FFFFFF !important;
        box-shadow: none !important;
    }

    /* 보조 버튼 스타일 (연회색 모노톤) */
    button[kind="secondary"],
    button[data-testid="baseButton-secondary"],
    .stButton > button[kind="secondary"] {
        background-color: #F1F5F9 !important;
        color: #334155 !important;
        border: 1px solid #CBD5E1 !important;
        border-radius: 8px !important;
        font-weight: 500 !important;
    }

    button[kind="secondary"]:hover,
    button[data-testid="baseButton-secondary"]:hover,
    .stButton > button[kind="secondary"]:hover {
        background-color: #E2E8F0 !important;
        color: #0F172A !important;
        border-color: #94A3B8 !important;
    }

    /* 검색 폼 내부 입력창 및 버튼 높이 완벽 정렬 */
    div[data-testid="stForm"] {
        border: none !important;
        padding: 0 !important;
    }
    div[data-testid="stForm"] div[data-testid="stHorizontalBlock"],
    div[data-testid="stHorizontalBlock"] {
        align-items: flex-end !important;
    }
    div[data-testid="stForm"] div[data-testid="stTextInput"],
    div[data-testid="stTextInput"],
    div[data-testid="stDateInput"] {
        margin-bottom: 0 !important;
    }
    div[data-testid="stTextInput"] > div[data-baseweb="input"],
    div[data-testid="stDateInput"] > div[data-baseweb="input"] {
        height: 42px !important;
        min-height: 42px !important;
        max-height: 42px !important;
        border-radius: 8px !important;
        box-sizing: border-box !important;
        align-items: center !important;
    }
    div[data-testid="stTextInput"] div[data-baseweb="base-input"],
    div[data-testid="stDateInput"] div[data-baseweb="base-input"] {
        height: 40px !important;
        min-height: 40px !important;
        box-sizing: border-box !important;
    }
    div[data-testid="stTextInput"] input,
    div[data-testid="stDateInput"] input {
        height: 40px !important;
        min-height: 40px !important;
        line-height: 40px !important;
        padding-top: 0 !important;
        padding-bottom: 0 !important;
        box-sizing: border-box !important;
    }
    div[data-testid="stSelectbox"] > div > div {
        min-height: 42px !important;
    }
    /* 2번 업로드 탭: 하단 와이드 드래그&드롭 파일 업로더 바 (좌측 [파일] · 중앙 파일목록 · 우측 [×]) */
    .st-key-upload_dropzone_bar {
        width: 100% !important;
        background-color: #FFFFFF !important;
        border: 1px solid #CBD5E1 !important;
        border-radius: 10px !important;
        padding: 10px 14px !important;
        min-height: 62px !important;
        box-sizing: border-box !important;
        transition: border-color 0.15s ease, background-color 0.15s ease !important;
    }
    .st-key-upload_dropzone_bar:hover {
        border-color: #94A3B8 !important;
    }
    .st-key-upload_dropzone_bar > div[data-testid="stHorizontalBlock"],
    .st-key-upload_dropzone_bar div[data-testid="stHorizontalBlock"] {
        align-items: center !important;
        gap: 8px !important;
    }
    .st-key-upload_dropzone_bar div[data-testid="stColumn"]:first-child {
        flex: 1 1 auto !important;
        width: auto !important;
        min-width: 0 !important;
    }
    .st-key-upload_dropzone_bar div[data-testid="stColumn"]:last-child {
        flex: 0 0 auto !important;
        width: auto !important;
        display: flex !important;
        justify-content: flex-end !important;
        align-items: center !important;
    }
    .st-key-upload_dropzone_bar .st-key-btn_up_clear_files button,
    .st-key-upload_dropzone_bar div.stButton > button {
        background-color: #FFFFFF !important;
        color: #1E293B !important;
        border: 1px solid #CBD5E1 !important;
        border-radius: 8px !important;
        width: 44px !important;
        min-width: 44px !important;
        max-width: 44px !important;
        height: 36px !important;
        min-height: 36px !important;
        max-height: 36px !important;
        padding: 0 !important;
        font-size: 1.15rem !important;
        font-weight: 500 !important;
        line-height: 1 !important;
        box-shadow: 0 1px 2px rgba(15, 23, 42, 0.04) !important;
    }
    .st-key-upload_dropzone_bar .st-key-btn_up_clear_files button:hover,
    .st-key-upload_dropzone_bar div.stButton > button:hover {
        background-color: #F1F5F9 !important;
        border-color: #94A3B8 !important;
    }
    div[data-testid="stFileUploader"] {
        width: 100% !important;
        margin: 0 !important;
        padding: 0 !important;
    }
    div[data-testid="stFileUploader"] > div {
        width: 100% !important;
        margin: 0 !important;
        padding: 0 !important;
    }
    div[data-testid="stFileUploader"] section[data-testid="stFileUploaderDropzone"] {
        width: 100% !important;
        background-color: transparent !important;
        border: none !important;
        border-radius: 0 !important;
        padding: 0 !important;
        margin: 0 !important;
        min-height: 40px !important;
        display: flex !important;
        flex-direction: row !important;
        flex-wrap: nowrap !important;
        justify-content: flex-start !important;
        align-items: center !important;
        gap: 16px !important;
        box-sizing: border-box !important;
        cursor: pointer !important;
    }
    div[data-testid="stFileUploader"] section[data-testid="stFileUploaderDropzone"]:hover {
        background-color: transparent !important;
    }
    div[data-testid="stFileUploaderDropzoneInstructions"],
    div[data-testid="stFileUploader"] small {
        display: none !important;
    }
    /* 파일 첨부 시(Streamlit 1.64 stFileChips): [파일 버튼(좌측)] + [깔끔한 텍스트 파일 목록(우측 세로 정렬)] */
    div[data-testid="stFileUploader"] section[data-testid="stFileUploaderDropzone"] > div:has([data-testid="stFileChips"]),
    div[data-testid="stFileUploader"] div[data-testid="stFileChips"] {
        display: contents !important;
    }
    div[data-testid="stFileUploader"] section[data-testid="stFileUploaderDropzone"] > button,
    div[data-testid="stFileUploader"] section[data-testid="stFileUploaderDropzone"] > span:has(button),
    div[data-testid="stFileUploader"] div[data-testid="stFileChips"] > button {
        order: 1 !important;
        margin: 0 !important;
        flex-shrink: 0 !important;
    }
    div[data-testid="stFileUploader"] section[data-testid="stFileUploaderDropzone"] > span:has(button) {
        padding: 0 !important;
        display: inline-flex !important;
        align-items: center !important;
    }
    div[data-testid="stFileUploader"] section[data-testid="stFileUploaderDropzone"] > button,
    div[data-testid="stFileUploader"] section[data-testid="stFileUploaderDropzone"] > span > button,
    div[data-testid="stFileUploader"] div[data-testid="stFileChips"] > button {
        background-color: #FFFFFF !important;
        color: #1E293B !important;
        border: 1px solid #CBD5E1 !important;
        border-radius: 8px !important;
        padding: 0 22px !important;
        width: auto !important;
        min-width: fit-content !important;
        height: 36px !important;
        min-height: 36px !important;
        max-height: 36px !important;
        box-sizing: border-box !important;
        margin: 0 !important;
        font-size: 0 !important;
        display: inline-flex !important;
        align-items: center !important;
        justify-content: center !important;
        box-shadow: 0 1px 2px rgba(15, 23, 42, 0.04) !important;
        cursor: pointer !important;
        flex-shrink: 0 !important;
    }
    div[data-testid="stFileUploader"] section[data-testid="stFileUploaderDropzone"] > button > *,
    div[data-testid="stFileUploader"] section[data-testid="stFileUploaderDropzone"] > span > button > *,
    div[data-testid="stFileUploader"] div[data-testid="stFileChips"] > button > * {
        display: none !important;
    }
    div[data-testid="stFileUploader"] section[data-testid="stFileUploaderDropzone"] > button:hover,
    div[data-testid="stFileUploader"] section[data-testid="stFileUploaderDropzone"] > span > button:hover,
    div[data-testid="stFileUploader"] div[data-testid="stFileChips"] > button:hover {
        background-color: #F1F5F9 !important;
        border-color: #94A3B8 !important;
    }
    div[data-testid="stFileUploader"] section[data-testid="stFileUploaderDropzone"] > button::after,
    div[data-testid="stFileUploader"] section[data-testid="stFileUploaderDropzone"] > span > button::after,
    div[data-testid="stFileUploader"] div[data-testid="stFileChips"] > button::after {
        content: "파일" !important;
        font-size: 0.9rem !important;
        font-weight: 700 !important;
        color: #1E293B !important;
        line-height: 1 !important;
        white-space: nowrap !important;
    }
    /* 파일 미첨부 시 안내 문구 표시, 파일 첨부 시 안내 문구 숨기고 파일 목록으로 대체 */
    div[data-testid="stFileUploader"] section[data-testid="stFileUploaderDropzone"]::after {
        order: 2 !important;
        content: "파일을 여기에 끌어다 놓거나 클릭해 선택하세요" !important;
        font-size: 0.92rem !important;
        font-weight: 500 !important;
        color: #64748B !important;
        line-height: 1.3 !important;
        pointer-events: none !important;
    }
    div[data-testid="stFileUploader"] section[data-testid="stFileUploaderDropzone"]:has([data-testid="stFileChips"])::after,
    div[data-testid="stFileUploader"] section[data-testid="stFileUploaderDropzone"]:has([data-testid="stFileUploaderFile"])::after {
        display: none !important;
    }
    /* 첨부된 파일 목록: '파일' 버튼 우측에 세로 텍스트 리스트로 깔끔하게 정렬 (검은 썸네일 아이콘 제거) */
    div[data-testid="stFileUploader"] div[data-testid="stFileChips"] > div {
        order: 2 !important;
        display: flex !important;
        flex-direction: column !important;
        align-items: flex-start !important;
        justify-content: center !important;
        gap: 4px !important;
        flex: 1 1 auto !important;
        min-width: 0 !important;
    }
    div[data-testid="stFileUploader"] div[data-testid="stFileChip"] {
        background-color: transparent !important;
        padding: 0 !important;
        min-width: 0 !important;
        gap: 6px !important;
        border-radius: 0 !important;
    }
    div[data-testid="stFileUploader"] div[data-testid="stFileChip"] > div:first-child {
        display: none !important;
    }
    div[data-testid="stFileUploader"] div[data-testid="stFileChip"] > div:nth-child(2) {
        display: flex !important;
        flex-direction: row !important;
        align-items: baseline !important;
        gap: 6px !important;
        min-width: 0 !important;
    }
    div[data-testid="stFileUploader"] div[data-testid="stFileChipName"] {
        font-size: 0.94rem !important;
        font-weight: 500 !important;
        color: #0F172A !important;
        line-height: 1.45 !important;
    }
    div[data-testid="stFileUploader"] div[data-testid="stFileChip"] > div:nth-child(2) > div:nth-child(2) {
        font-size: 0.86rem !important;
        color: #64748B !important;
        line-height: 1.45 !important;
    }
    /* 구버전 Streamlit 호환 (stFileUploaderFile) */
    div[data-testid="stFileUploader"] section[data-testid="stFileUploaderDropzone"] > div:has([data-testid="stFileUploaderFile"]),
    div[data-testid="stFileUploader"] section[data-testid="stFileUploaderDropzone"] > div[data-testid="stFileUploaderFile"],
    div[data-testid="stFileUploader"] section[data-testid="stFileUploaderDropzone"] > ul {
        order: 2 !important;
        margin: 0 !important;
        padding: 0 !important;
        display: flex !important;
        flex-direction: column !important;
        align-items: flex-start !important;
        gap: 4px !important;
    }
    /* 1번 검색 탭: 중앙 50% 폭 컨테이너 */
    .st-key-search_center_box {
        max-width: 720px !important;
        width: 100% !important;
        margin: 0 auto !important;
    }
    div[data-testid="stFormSubmitButton"],
    div.stButton {
        margin-bottom: 0 !important;
    }
    div[data-testid="stFormSubmitButton"] button,
    div.stButton > button {
        margin-bottom: 0 !important;
        height: 42px !important;
        min-height: 42px !important;
    }

    /* ===================================================
       검색 입력창 'Press Enter to submit form' 안내 문구 완전 제거
       =================================================== */
    div[data-testid="InputInstructions"],
    div[data-testid="stInputInstructions"],
    small[data-testid="stInputInstructions"],
    div[data-testid="stTextInput"] div[data-testid="InputInstructions"],
    div[data-testid="stTextInput"] small,
    div[data-testid="stTextInput"] div:has(> span),
    div[data-testid="stForm"] div[data-testid="InputInstructions"],
    div[data-testid="stForm"] small,
    .stTextInput small {
        display: none !important;
        visibility: hidden !important;
        height: 0px !important;
        max-height: 0px !important;
        margin: 0px !important;
        padding: 0px !important;
        opacity: 0 !important;
        line-height: 0 !important;
        font-size: 0 !important;
        pointer-events: none !important;
    }

    /* ===================================================
       주제별 섹션 구분선 및 통일된 제목 폰트 스타일
       =================================================== */
    .topic-section-divider {
        border: 0;
        border-top: 1px solid #E2E8F0;
        margin: 36px 0 20px 0;
    }

    .topic-section-header {
        display: flex;
        align-items: center;
        justify-content: space-between;
        margin-top: 4px;
        margin-bottom: 16px;
    }

    .topic-title-wrapper {
        display: flex;
        align-items: center;
        gap: 8px;
    }

    .topic-accent-bar {
        display: inline-block;
        width: 4px;
        height: 1.25rem;
        border-radius: 2px;
        flex-shrink: 0;
    }

    .topic-section-title {
        font-size: 1.35rem !important;
        font-weight: 800 !important;
        color: #0F172A !important;
        letter-spacing: -0.02em;
        line-height: 1.3;
    }

    .sub-card-box {
        background: #F8FAFC;
        border: 1px solid #E2E8F0;
        border-radius: 12px;
        padding: 16px 20px;
        margin-top: 6px;
        min-height: 90px;
    }

    .sub-card-title {
        font-size: 0.95rem;
        font-weight: 700;
        color: #334155;
        margin-bottom: 10px;
    }
</style>
""", unsafe_allow_html=True)


# ==========================================
# 2. 세션 기반 개인 전용 보안 인증 및 UI 렌더러
# ==========================================

def get_secret(key: str, default: str = "") -> str:
    """Streamlit Secrets 또는 환경 변수에서 값을 안전하게 조회하며 기본 API 키를 보장합니다."""
    try:
        if hasattr(st, "secrets") and key in st.secrets:
            val = st.secrets[key]
            if val:
                return str(val)
    except Exception:
        pass
    env_v = os.environ.get(key, "")
    if env_v:
        return env_v
    defaults = {
        "naver_client_id": "xsrq0bh1hc",
        "naver_client_secret": "i6gooD4bp87onYOZ9jCDlyioIIsNdGyGznO6XXgQ"
    }
    return defaults.get(key, default)


def render_html(html_content: str):
    """
    HTML 문자열의 모든 선행 공백과 들여쓰기를 제거하여 
    마크다운 4스페이스 들여쓰기 코드블록 변환 버그를 완벽 방지하고 순수 HTML로 안전하게 렌더링합니다.
    """
    clean_lines = [line.strip() for line in html_content.strip().splitlines() if line.strip()]
    st.markdown("\n".join(clean_lines), unsafe_allow_html=True)


def render_centered_table(
    df: pd.DataFrame,
    link_cols: Optional[Set[str]] = None,
    link_label: str = "기사 원문 열기",
    max_rows: int = 500,
):
    """
    헤더(th)와 본문(td) 모두 완벽하게 가운데 정렬되는 반응형 HTML 테이블을 렌더링합니다.
    Streamlit 기본 st.dataframe(canvas)의 헤더 좌측 정렬 제약을 근본적으로 해결합니다.
    """
    if df is None or df.empty:
        return
    link_cols = link_cols or set()
    total_cnt = len(df)
    view_df = df.head(max_rows)
    max_h_style = "max-height: 460px;" if len(view_df) > 10 else ""

    headers_html = "".join(f"<th>{html.escape(str(col))}</th>" for col in view_df.columns)
    rows_html_parts = []
    for _, row in view_df.iterrows():
        cells = []
        for col in view_df.columns:
            raw_val = row[col]
            val_str = "" if pd.isna(raw_val) else str(raw_val).strip()
            if col in link_cols:
                if val_str.startswith(("http://", "https://")):
                    safe_url = html.escape(val_str, quote=True)
                    cells.append(
                        f'<td><a href="{safe_url}" target="_blank" rel="noopener noreferrer">{html.escape(link_label)}</a></td>'
                    )
                else:
                    cells.append("<td></td>")
            else:
                val_disp = val_str.replace(" -> ", " → ").replace("->", "→")
                cells.append(f"<td>{html.escape(val_disp)}</td>")
        rows_html_parts.append(f"<tr>{''.join(cells)}</tr>")

    table_html = (
        f'<div class="centered-table-wrap" style="{max_h_style}">'
        f'<table class="centered-table">'
        f"<thead><tr>{headers_html}</tr></thead>"
        f"<tbody>{''.join(rows_html_parts)}</tbody>"
        f"</table></div>"
    )
    st.markdown(table_html, unsafe_allow_html=True)
    if total_cnt > max_rows:
        st.caption(f"표에는 최신 {max_rows:,}건까지 표시됩니다. (전체 {total_cnt:,}건)")


# ==========================================
# 3. 데이터베이스 및 서비스 초기화
# ==========================================

DB_FILE = "media_tracker.db"


def _get_seed_signature() -> str:
    seed_p = Path(__file__).parent / "data" / "archive_seed.json.gz"
    try:
        if seed_p.exists():
            st_info = seed_p.stat()
            return f"{st_info.st_size}_{int(st_info.st_mtime)}"
    except Exception:
        pass
    return "no_seed"


# Streamlit Community Cloud 자원 최적화: 시드 파일 변경 시 자동 무효화되는 싱글톤 DB 연결 캐싱
@st.cache_resource
def get_database(seed_sig: str) -> MediaDatabase:
    return MediaDatabase(DB_FILE, auto_seed=True)

_seed_sig = _get_seed_signature()
db = get_database(_seed_sig)

# Streamlit Community Cloud CPU 자원 최적화 캐싱 (시드 변경 시 자동 갱신, 10분 캐시 유지)
@st.cache_data(ttl=600)
def get_cached_stats(seed_sig: str):
    return db.get_stats()

stats = get_cached_stats(_seed_sig)


def display_search_progress(
    target_desc: str, 
    placeholder: Any, 
    total_found: int = 0,
    online_sync_fn: Optional[Callable[[], Any]] = None,
    count_calc_fn: Optional[Callable[[], int]] = None
) -> int:
    """
    검색 버튼 클릭 시 진행률(10% -> 35% -> 70% -> 90% -> 100%)을
    사용자가 요청한 간결한 형태('탐색 중 (35%)')로 표시합니다.
    """
    p_bar = placeholder.progress(10, text="탐색 중 (10%)")
    time.sleep(0.04)
    p_bar.progress(35, text="탐색 중 (35%)")
    
    if online_sync_fn:
        try:
            online_sync_fn()
        except Exception:
            pass

    if count_calc_fn:
        try:
            total_found = count_calc_fn()
        except Exception:
            pass

    p_bar.progress(70, text="탐색 중 (70%)")
    time.sleep(0.04)
    p_bar.progress(90, text="탐색 중 (90%)")
    time.sleep(0.04)
    
    result_text = f"탐색 완료 (100%) : '{target_desc}' 발령 기록 {total_found}건 확인" if target_desc else f"탐색 완료 (100%) : 총 {total_found}건 확인"
    p_bar.progress(100, text=result_text)
    time.sleep(0.12)
    placeholder.empty()
    return total_found


def render_search_completion_indicator(total_records: int, total_reporters: int = 0, query_desc: str = "", media_name: str = "", db = None):
    """
    검색 완료 후 상단에 탐색 완료 (100%) 상태를 상시 표시합니다.
    언론사가 지정된 경우 해당 언론사의 실제 아카이브 보유 기간을 동적으로 표시합니다.
    """
    rep_txt = f" · 언론인 <b>{total_reporters}</b>명" if total_reporters > 0 else ""
    desc_txt = f" · '{query_desc}'" if query_desc else ""

    arch_span_txt = "전체 아카이브 (2000년 ~ 2026년)"
    if media_name and db:
        try:
            info = db.get_media_archive_info(media_name)
            if info.get("is_specific_media"):
                act_yrs = info.get("active_years", 0)
                cnt_all = info.get("count", 0)
                if act_yrs > 0 and cnt_all > 0:
                    arch_span_txt = f"{info['media']} 아카이브 ({info['min_year']}년 ~ {info['max_year']}년 · 전체 {cnt_all:,}건 / {act_yrs}개 연도)"
                else:
                    arch_span_txt = f"{info['media']} 아카이브 ({info['min_year']}년 ~ {info['max_year']}년)"
        except Exception:
            pass

    render_html(f"""
    <div style="display:flex; align-items:center; justify-content:space-between; margin-top:8px; margin-bottom:14px; background:#F8FAFC; border:1px solid #E2E8F0; border-radius:8px; padding:10px 16px;">
        <div style="display:flex; align-items:center; gap:10px;">
            <span class="badge badge-normal" style="font-weight:700; background:#EEF2FF; color:#4F46E5; border:1px solid #C7D2FE; padding:3px 10px; border-radius:6px; font-size:0.85rem;">탐색 완료 (100%)</span>
            <span style="font-size:0.9rem; color:#1E293B; font-weight:600;">마스터 아카이브(68,000+건) 및 실시간 포털 탐색 완료{desc_txt}</span>
        </div>
        <div style="font-size:0.85rem; color:#64748B;">
            총 <b>{total_records}</b>건 발령 기록 확인{rep_txt} · {arch_span_txt}
        </div>
    </div>
    """)


# ==========================================
# 4. 사이드바 및 네비게이션
# ==========================================

with st.sidebar:
    st.markdown("""
    <div style="padding: 10px 0 16px 0;">
        <span style="font-size: 1.5rem; font-weight: 800; color: #1E293B;">Shift</span>
    </div>
    """, unsafe_allow_html=True)

    st.markdown("---")
    
    # DB 현황 요약 미니 위젯
    st.markdown("**데이터베이스 현황**")
    st.write(f"• 등록 언론인: **{stats['reporters']:,}명**")
    st.write(f"• 인사 발령 기록: **{stats['records']:,}건**")
    st.write(f"• 탐지된 이직: **{stats['changes']:,}건**")
    st.write(f"• 수집 언론사: **{stats['media_count']:,}개사**")

    st.markdown("---")
    st.markdown("**빠른 온라인 실행**")
    if st.button("최신 발령 실시간 수집", use_container_width=True, help="인터넷 뉴스에서 최신 인사 발령 기사 15건을 실시간 수집하여 등록합니다."):
        with st.spinner("온라인 뉴스에서 최신 인사 발령 기사 전문을 수집 및 분석 중..."):
            nid = get_secret("naver_client_id", "")
            nsec = get_secret("naver_client_secret", "")
            res = OnlineNewsTracker.fetch_latest_online_personnel(max_articles=15, client_id=nid, client_secret=nsec)
            st.session_state["upload_banner"] = res["message"]
            st.rerun()

    if st.button("아카이브 데이터 동기화", use_container_width=True, help="번들링된 2000~2026 전체 67,000+건 아카이브 데이터를 로컬 DB에 병합 및 복원합니다."):
        with st.spinner("아카이브 시드 데이터(67,000+건) 동기화 중..."):
            res_sync = db.ensure_seed_data(force=True)
            cnt = res_sync.get("inserted_records", 0)
            st.session_state["upload_banner"] = f"아카이브 데이터 동기화 완료: {cnt:,}건 추가 반영 (전체 {db.get_stats()['records']:,}건)"
            st.rerun()

    if st.button("전체 데이터 삭제", use_container_width=True, type="secondary"):
        db.clear_all_data()
        st.session_state["upload_banner"] = "데이터베이스의 모든 발령 및 기자 데이터가 삭제되었습니다."
        st.rerun()


# ==========================================
# 5. 메인 대시보드 탭 레이아웃
# ==========================================

tab_search, tab_upload, tab_monitoring = st.tabs([
    "1. 검색",
    "2. 업로드",
    "3. 인사 모니터링"
])



# =========================================================================
# TAB 1: 검색
# =========================================================================
with tab_search:
    # 3. 검색 모드 선택 (이름 검색 vs 매체·부서 검색 vs 매체·이름 검색)
    search_options = ["이름 검색", "매체·부서 검색", "매체·이름 검색"]
    current_mode = st.session_state.get("search_mode_selection", "이름 검색")
    if current_mode == "매체 및 부서별 검색":
        current_mode = "매체·부서 검색"
    elif current_mode == "매체 및 이름 검색":
        current_mode = "매체·이름 검색"
    st.session_state["search_mode_selection"] = current_mode
    default_mode_idx = search_options.index(current_mode) if current_mode in search_options else 0

    with st.container(key="search_center_box"):
        search_mode = st.radio(
            "검색 모드 선택",
            options=search_options,
            horizontal=True,
            label_visibility="collapsed",
            index=default_mode_idx,
            key="search_mode_radio"
        )
        st.session_state["search_mode_selection"] = search_mode

        # 모드별 독립 슬롯(비중첩 1단 컬럼)으로 전환 시 위젯 잔상 및 입력칸 누락 원천 방지
        slot_name = st.empty()
        slot_media_dept = st.empty()
        slot_media_name = st.empty()

        unified_submitted = False
        search_name_input = ""
        media_input = ""
        dept_input = ""
        rank_input = ""
        mn_media_input = ""
        mn_name_input = ""

        if search_mode == "이름 검색":
            slot_media_dept.empty()
            slot_media_name.empty()
            with slot_name.form(key="realtime_search_form", clear_on_submit=False):
                col_in, col_btn = st.columns([4.6, 1.0], vertical_alignment="center")
                with col_in:
                    search_name_input = st.text_input(
                        "기자명",
                        value=st.session_state.get("active_search_name", ""),
                        placeholder="기자명",
                        key="input_name_only",
                        label_visibility="collapsed"
                    )
                with col_btn:
                    unified_submitted = st.form_submit_button("검색", type="primary", use_container_width=True)

        elif search_mode == "매체·부서 검색":
            slot_name.empty()
            slot_media_name.empty()
            with slot_media_dept.form(key="media_dept_search_form", clear_on_submit=False):
                fcol1, fcol2, fcol3, fcol_btn = st.columns([2.2, 2.2, 2.2, 1.4], vertical_alignment="center")
                with fcol1:
                    media_input = st.text_input(
                        "매체명",
                        value=st.session_state.get("filter_media_val", ""),
                        placeholder="매체명",
                        key="f_media",
                        label_visibility="collapsed"
                    )
                with fcol2:
                    dept_input = st.text_input(
                        "부서명",
                        value=st.session_state.get("filter_dept_val", ""),
                        placeholder="부서명",
                        key="f_dept",
                        label_visibility="collapsed"
                    )
                with fcol3:
                    rank_input = st.text_input(
                        "직급명",
                        value=st.session_state.get("filter_rank_val", ""),
                        placeholder="직급명",
                        key="f_rank",
                        label_visibility="collapsed"
                    )
                with fcol_btn:
                    unified_submitted = st.form_submit_button("검색", type="primary", use_container_width=True)

        elif search_mode == "매체·이름 검색":
            slot_name.empty()
            slot_media_dept.empty()
            with slot_media_name.form(key="media_name_search_form", clear_on_submit=False):
                mn_col1, mn_col2, mn_btn = st.columns([3.0, 3.0, 1.3], vertical_alignment="center")
                with mn_col1:
                    mn_media_input = st.text_input(
                        "매체명",
                        value=st.session_state.get("filter_mn_media_val", ""),
                        placeholder="매체명",
                        key="mn_media",
                        label_visibility="collapsed"
                    )
                with mn_col2:
                    mn_name_input = st.text_input(
                        "기자명",
                        value=st.session_state.get("filter_mn_name_val", ""),
                        placeholder="기자명",
                        key="mn_name",
                        label_visibility="collapsed"
                    )
                with mn_btn:
                    unified_submitted = st.form_submit_button("검색", type="primary", use_container_width=True)

        if unified_submitted:
            if search_mode == "이름 검색":
                name_clean = search_name_input.strip()
                if name_clean:
                    st.session_state["active_search_name"] = name_clean
                    st.session_state["search_trigger_name"] = True
                else:
                    st.warning("검색할 기자 이름을 입력해주세요.")
            elif search_mode == "매체·부서 검색":
                m_clean = media_input.strip()
                d_clean = dept_input.strip()
                r_clean = rank_input.strip()

                # '뉴스1 건설부동산'을 매체명 칸에 한 번에 입력한 경우 자동 분리 (단, '시장경제신문' 등 매체 접미사는 분리하지 않음)
                _media_sfx_words = {"신문", "신문사", "일보", "일보사", "방송", "방송사", "미디어", "미디어그룹", "뉴스", "닷컴", "사"}
                if m_clean and not d_clean:
                    for km in sorted(KNOWN_MEDIA_NAMES, key=len, reverse=True):
                        if m_clean.startswith(km) and len(m_clean) > len(km):
                            remainder = m_clean[len(km):].strip()
                            if remainder and remainder not in _media_sfx_words:
                                m_clean = km
                                d_clean = remainder
                                break
                    if not d_clean and " " in m_clean:
                        parts = m_clean.split(None, 1)
                        if any(is_same_media_company(parts[0], km) for km in KNOWN_MEDIA_NAMES) or parts[0] in KNOWN_MEDIA_NAMES:
                            m_clean = parts[0]
                            d_clean = parts[1]

                if d_clean and not m_clean:
                    if any(is_same_media_company(d_clean, km) for km in KNOWN_MEDIA_NAMES) or d_clean in KNOWN_MEDIA_NAMES:
                        m_clean, d_clean = d_clean, ""
                elif d_clean and m_clean:
                    if any(is_same_media_company(d_clean, km) for km in KNOWN_MEDIA_NAMES) and not any(is_same_media_company(m_clean, km) for km in KNOWN_MEDIA_NAMES):
                        m_clean, d_clean = d_clean, m_clean

                # 부서명 또는 매체명에서 직급이 섞여 입력된 경우(예: '건설부동산 부장', '이데일리 대표이사') 자동 분리
                _rank_split_terms = ["대표이사", "논설위원", "전문기자", "본부장", "부국장", "부사장", "사장", "국장", "부장", "차장", "팀장", "위원", "대표", "이사", "상무", "전무", "기자"]
                if d_clean and not r_clean:
                    for rk in _rank_split_terms:
                        if rk in d_clean:
                            r_clean = rk
                            d_clean = d_clean.replace(rk, "").strip()
                            break
                if m_clean and not r_clean:
                    for rk in _rank_split_terms:
                        if rk in m_clean:
                            r_clean = rk
                            m_clean = m_clean.replace(rk, "").strip()
                            break

                st.session_state["filter_media_val"] = m_clean
                st.session_state["filter_dept_val"] = d_clean
                st.session_state["filter_rank_val"] = r_clean
                st.session_state["deep_search_media"] = True

                if m_clean or d_clean or r_clean:
                    st.session_state["search_trigger_media"] = True
                else:
                    st.warning("매체명, 부서명 또는 직급명을 입력해주세요.")
            elif search_mode == "매체·이름 검색":
                m_clean = mn_media_input.strip()
                n_clean = mn_name_input.strip()
                d_clean = ""
                r_clean = ""

                # 두 칸(매체명, 기자 이름)을 모두 입력한 경우 사용자가 지정한 기자 이름을 절대 덮어쓰지 않고 개별 정제만 수행
                if m_clean and n_clean:
                    # 역할 반전(이름 칸에 매체명, 매체명 칸에 기자 이름 입력) 교정
                    if is_media_organization(n_clean) and not is_media_organization(m_clean):
                        m_clean, n_clean = n_clean, m_clean
                    n_clean = clean_search_name(n_clean)
                else:
                    # 한 칸에만 복합 검색어를 입력한 경우에만 지능형 자동 분리 적용
                    combined_query = f"{m_clean} {n_clean}".strip()
                    parsed = parse_composite_search_query(combined_query)
                    if parsed.get("media") or parsed.get("name") or parsed.get("dept") or parsed.get("rank"):
                        m_clean = parsed.get("media", "") or m_clean
                        n_clean = parsed.get("name", "") or n_clean
                        d_clean = parsed.get("dept", "")
                        r_clean = parsed.get("rank", "")
                    if n_clean:
                        n_clean = clean_search_name(n_clean)
                    if m_clean and not n_clean:
                        if not is_media_organization(m_clean) and re.fullmatch(r"[가-힣]{2,4}", m_clean):
                            m_clean, n_clean = "", m_clean

                st.session_state["filter_mn_media_val"] = m_clean
                st.session_state["filter_mn_name_val"] = n_clean
                st.session_state["filter_mn_dept_val"] = d_clean
                st.session_state["filter_mn_rank_val"] = r_clean
                st.session_state["deep_search_mn"] = True

                if m_clean or n_clean:
                    st.session_state["search_trigger_mn"] = True
                else:
                    st.warning("매체명 또는 기자 이름을 입력해주세요.")

    # 검색 진행률(검색률) 및 실시간 온라인 포털 기본 동기화 (모드별 실행)
    if search_mode == "이름 검색" and st.session_state.get("search_trigger_name"):
        st.session_state["search_trigger_name"] = False
        target_name = st.session_state.get("active_search_name", "")
        prog_box = st.empty()

        def sync_name_online():
            nid = get_secret("naver_client_id", "")
            nsec = get_secret("naver_client_secret", "")
            parsed = parse_composite_search_query(target_name)
            sync_target = parsed["name"] if parsed.get("name") else target_name
            OnlineNewsTracker.track_reporter_online(
                reporter_name=sync_target,
                client_id=nid,
                client_secret=nsec,
                full_history=False
            )

        def calc_count_name():
            parsed = parse_composite_search_query(target_name)
            if parsed["media"] or parsed["dept"] or parsed["rank"]:
                p_m, p_d, p_r, p_n = parsed["media"], parsed["dept"], parsed["rank"], parsed["name"]
                return len(db.search_records(media=p_m, dept=p_d, rank=p_r, name=p_n))
            else:
                return len(db.search_records(name=target_name))

        display_search_progress(
            target_desc=target_name,
            placeholder=prog_box,
            online_sync_fn=sync_name_online,
            count_calc_fn=calc_count_name
        )

    elif search_mode == "매체·부서 검색" and st.session_state.get("search_trigger_media"):
        st.session_state["search_trigger_media"] = False
        m_val = st.session_state.get("filter_media_val", "")
        d_val = st.session_state.get("filter_dept_val", "")
        r_val = st.session_state.get("filter_rank_val", "")
        kw_display = " ".join(filter(None, [m_val, d_val, r_val]))

        prog_box = st.empty()

        def sync_media_dept_online():
            nid = get_secret("naver_client_id", "")
            nsec = get_secret("naver_client_secret", "")
            OnlineNewsTracker.track_media_dept_online(
                media=m_val,
                dept=d_val,
                rank=r_val,
                client_id=nid,
                client_secret=nsec,
                full_history=False
            )

        def calc_count_media_dept():
            return len(db.search_records(media=m_val, dept=d_val, rank=r_val))

        display_search_progress(
            target_desc=kw_display,
            placeholder=prog_box,
            online_sync_fn=sync_media_dept_online,
            count_calc_fn=calc_count_media_dept
        )

    elif search_mode == "매체·이름 검색" and st.session_state.get("search_trigger_mn"):
        st.session_state["search_trigger_mn"] = False
        m_val = st.session_state.get("filter_mn_media_val", "")
        n_val = st.session_state.get("filter_mn_name_val", "")
        kw_display = " ".join(filter(None, [m_val, n_val]))

        prog_box = st.empty()

        def sync_media_name_online():
            nid = get_secret("naver_client_id", "")
            nsec = get_secret("naver_client_secret", "")
            OnlineNewsTracker.track_media_name_online(
                media=m_val,
                name=n_val,
                client_id=nid,
                client_secret=nsec,
                full_history=False
            )

        def calc_count_media_name():
            return len(db.search_records(media=m_val, name=n_val))

        display_search_progress(
            target_desc=kw_display,
            placeholder=prog_box,
            online_sync_fn=sync_media_name_online,
            count_calc_fn=calc_count_media_name
        )

    selected_reporter_id = None

    alt_search_note = ""
    is_composite_search = False
    composite_title = ""
    dept_all_records = []
    fallback_alt_records = []
    fallback_alt_reporters = []
    fallback_alt_scope = ""

    if search_mode == "이름 검색":
        active_name = st.session_state.get("active_search_name", "")
        filtered_reporters = []
        if active_name:
            # 복합 검색어 감지 (예: '한국경제 건설부동산 부장', '헤럴드경제 김동호')
            parsed = parse_composite_search_query(active_name)
            if parsed["media"] or parsed["dept"] or parsed["rank"]:
                p_m, p_d, p_r, p_n = parsed["media"], parsed["dept"], parsed["rank"], parsed["name"]
                if p_n:
                    active_name = p_n
                    matched_records = [
                        r for r in db.search_records(media=p_m, dept=p_d, rank=p_r, name=p_n)
                        if is_media_organization(r.get("media", "")) and (not r.get("article_title") or is_personnel_article_title(r.get("article_title", "")))
                    ]
                    filtered_reporters = [
                        r for r in db.search_reporters(media=p_m, dept=p_d, rank=p_r, name=p_n)
                        if not is_media_organization(r["name"]) and not is_excluded_department(r.get("current_dept", ""))
                    ]
                else:
                    # 부서/직급/매체 복합 검색으로 자동 처리
                    is_composite_search = True
                    composite_title = " ".join(filter(None, [p_m, p_d, p_r]))
                    active_name = ""
                    matched_records = [
                        r for r in db.search_records(media=p_m, dept=p_d, rank=p_r)
                        if is_media_organization(r.get("media", "")) and (not r.get("article_title") or is_personnel_article_title(r.get("article_title", ""))) and not is_excluded_department(r.get("dept", ""))
                    ]
                    filtered_reporters = [
                        r for r in db.search_reporters(media=p_m, dept=p_d, rank=p_r)
                        if not is_media_organization(r["name"]) and not is_excluded_department(r.get("current_dept", ""))
                    ]
                    if p_d and (p_m or p_d):
                        dept_all_records = [
                            r for r in db.search_records(media=p_m, dept=p_d)
                            if is_media_organization(r.get("media", "")) and (not r.get("article_title") or is_personnel_article_title(r.get("article_title", ""))) and not is_excluded_department(r.get("dept", ""))
                        ]
                    if not matched_records and p_r and (p_m or p_d):
                        if p_d:
                            alt_records = dept_all_records or [
                                r for r in db.search_records(media=p_m, dept=p_d)
                                if is_media_organization(r.get("media", "")) and (not r.get("article_title") or is_personnel_article_title(r.get("article_title", ""))) and not is_excluded_department(r.get("dept", ""))
                            ]
                            if alt_records:
                                fallback_alt_records = alt_records
                                fallback_alt_reporters = [
                                    r for r in db.search_reporters(media=p_m, dept=p_d)
                                    if not is_media_organization(r["name"]) and not is_excluded_department(r.get("current_dept", ""))
                                ]
                                fallback_alt_scope = f"{p_m} {p_d} 부서".strip()
                        elif p_m:
                            alt_records = [
                                r for r in db.search_records(media=p_m)
                                if is_media_organization(r.get("media", "")) and (not r.get("article_title") or is_personnel_article_title(r.get("article_title", ""))) and not is_excluded_department(r.get("dept", ""))
                            ]
                            if alt_records:
                                fallback_alt_records = alt_records
                                fallback_alt_reporters = [
                                    r for r in db.search_reporters(media=p_m)
                                    if not is_media_organization(r["name"]) and not is_excluded_department(r.get("current_dept", ""))
                                ]
                                fallback_alt_scope = f"{p_m} 전체".strip()
            else:
                filtered_reporters = [
                    r for r in db.search_reporters(name=active_name)
                    if not is_media_organization(r["name"]) and not is_excluded_department(r.get("current_dept", ""))
                ]
                matched_records = [
                    r for r in db.search_records(name=active_name)
                    if is_media_organization(r.get("media", "")) and (not r.get("article_title") or is_personnel_article_title(r.get("article_title", "")))
                ]
        else:
            filtered_reporters = []
            matched_records = []
    elif search_mode == "매체·부서 검색":
        active_name = ""
        m_val = st.session_state.get("filter_media_val", "")
        d_val = st.session_state.get("filter_dept_val", "")
        r_val = st.session_state.get("filter_rank_val", "")
        if m_val or d_val or r_val:
            filtered_reporters = [
                r for r in db.search_reporters(media=m_val, dept=d_val, rank=r_val)
                if not is_media_organization(r["name"]) and not is_excluded_department(r.get("current_dept", ""))
            ]
            matched_records = [
                r for r in db.search_records(media=m_val, dept=d_val, rank=r_val)
                if is_media_organization(r.get("media", "")) and (not r.get("article_title") or is_personnel_article_title(r.get("article_title", ""))) and not is_excluded_department(r.get("dept", ""))
            ]
            if d_val and (m_val or d_val):
                dept_all_records = [
                    r for r in db.search_records(media=m_val, dept=d_val)
                    if is_media_organization(r.get("media", "")) and (not r.get("article_title") or is_personnel_article_title(r.get("article_title", ""))) and not is_excluded_department(r.get("dept", ""))
                ]
            # 직급 조건으로 0건일 때 임의로 타 직급 전체를 결과로 덮어쓰지 않고, 사용자 선택형 옵션 데이터만 별도 보관
            if not matched_records and r_val and (m_val or d_val):
                if d_val:
                    alt_records = dept_all_records or [
                        r for r in db.search_records(media=m_val, dept=d_val)
                        if is_media_organization(r.get("media", "")) and (not r.get("article_title") or is_personnel_article_title(r.get("article_title", ""))) and not is_excluded_department(r.get("dept", ""))
                    ]
                    if alt_records:
                        fallback_alt_records = alt_records
                        fallback_alt_reporters = [
                            r for r in db.search_reporters(media=m_val, dept=d_val)
                            if not is_media_organization(r["name"]) and not is_excluded_department(r.get("current_dept", ""))
                        ]
                        fallback_alt_scope = f"{m_val} {d_val} 부서".strip()
                elif m_val:
                    alt_records = [
                        r for r in db.search_records(media=m_val)
                        if is_media_organization(r.get("media", "")) and (not r.get("article_title") or is_personnel_article_title(r.get("article_title", ""))) and not is_excluded_department(r.get("dept", ""))
                    ]
                    if alt_records:
                        fallback_alt_records = alt_records
                        fallback_alt_reporters = [
                            r for r in db.search_reporters(media=m_val)
                            if not is_media_organization(r["name"]) and not is_excluded_department(r.get("current_dept", ""))
                        ]
                        fallback_alt_scope = f"{m_val} 전체".strip()
        else:
            filtered_reporters = []
            matched_records = []
    elif search_mode == "매체·이름 검색":
        m_val = st.session_state.get("filter_mn_media_val", "")
        n_val = st.session_state.get("filter_mn_name_val", "")
        d_val = st.session_state.get("filter_mn_dept_val", "")
        r_val = st.session_state.get("filter_mn_rank_val", "")
        if n_val:
            n_val = clean_search_name(n_val)
        active_name = n_val
        if m_val or n_val:
            filtered_reporters = [
                r for r in db.search_reporters(media=m_val, dept=d_val, rank=r_val, name=n_val)
                if not is_media_organization(r["name"]) and not is_excluded_department(r.get("current_dept", ""))
            ]
            matched_records = [
                r for r in db.search_records(media=m_val, dept=d_val, rank=r_val, name=n_val)
                if is_media_organization(r.get("media", "")) and (not r.get("article_title") or is_personnel_article_title(r.get("article_title", ""))) and not is_excluded_department(r.get("dept", ""))
            ]
            # 만약 d_val이나 r_val로 필터링하여 레코드가 0건이지만 매체와 이름으로 매칭되는 레코드가 있다면 완화하여 로드
            if not matched_records and n_val and (d_val or r_val):
                fallback_records = [
                    r for r in db.search_records(media=m_val, name=n_val)
                    if is_media_organization(r.get("media", "")) and (not r.get("article_title") or is_personnel_article_title(r.get("article_title", ""))) and not is_excluded_department(r.get("dept", ""))
                ]
                if fallback_records:
                    matched_records = fallback_records
                    if not filtered_reporters:
                        filtered_reporters = [
                            r for r in db.search_reporters(media=m_val, name=n_val)
                            if not is_media_organization(r["name"]) and not is_excluded_department(r.get("current_dept", ""))
                        ]
        else:
            filtered_reporters = []
            matched_records = []

    def format_dept_journey_str(timeline_list: List[Dict[str, Any]]) -> str:
        depts = []
        for item in sorted(timeline_list, key=lambda x: str(x.get("pub_date", ""))):
            d = item.get("dept", "").strip()
            if d and d not in ["본사", "미표기", "기자", "취재/보도"] and d not in depts:
                depts.append(d)
        return " ➔ ".join(depts) if len(depts) > 1 else (depts[0] if depts else "본사")

    def build_article_activity_records(
        name: str,
        act_rows: List[Dict[str, Any]],
        base_timeline: List[Dict[str, Any]],
        primary_domain: str = "일반",
    ) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]]]:
        """
        작성 기사 기반 매체 활동 이력(act_rows)을 공식 [인사] 타임라인(base_timeline)과 병합하여
        권녕찬 프로필과 동일한 형식의 연대기 레코드(기사 활동 확인 / 이직: A -> B) 및 이직 요약을 생성합니다.
        """
        combined = list(base_timeline)
        synthetic_jc: List[Dict[str, Any]] = []
        if not act_rows:
            return combined, synthetic_jc

        act_chrono = sorted(
            [ar for ar in act_rows if ar.get("media") and ar.get("first_date")],
            key=lambda x: str(x.get("first_date", "9999-99-99")),
        )
        if not act_chrono:
            return combined, synthetic_jc

        # 기존 타임라인의 매체별 최초 일자 집계
        earliest_by_media: Dict[str, str] = {}
        for t in combined:
            m_norm = normalize_media_name(t.get("media", ""))
            dt = str(t.get("pub_date", "") or "")[:10]
            if m_norm and dt:
                if m_norm not in earliest_by_media or dt < earliest_by_media[m_norm]:
                    earliest_by_media[m_norm] = dt

        def _days_diff(d1: str, d2: str) -> int:
            try:
                t1 = datetime.datetime.strptime(d1[:10], "%Y-%m-%d")
                t2 = datetime.datetime.strptime(d2[:10], "%Y-%m-%d")
                return (t2 - t1).days
            except Exception:
                return 0

        # 공식 DB와 기사 활동을 합친 전체 시간축에서 직전 매체를 정확히 판별 (예: 노컷뉴스 -> 이코노믹데일리 -> 블로터)
        all_dated_media: List[Tuple[str, str]] = []
        for t in combined:
            dt_t = str(t.get("pub_date", "") or "")[:10]
            med_t = normalize_media_name(t.get("media", ""))
            if dt_t and med_t:
                all_dated_media.append((dt_t, med_t))
        for ar_it in act_chrono:
            dt_a = str(ar_it.get("first_date", "") or "")[:10]
            med_a = normalize_media_name(ar_it.get("media", ""))
            if dt_a and med_a:
                all_dated_media.append((dt_a, med_a))
        all_dated_media.sort(key=lambda x: x[0])

        for idx, ar in enumerate(act_chrono):
            ar_media = ar["media"]
            ar_norm = normalize_media_name(ar_media)
            fd = str(ar.get("first_date", ""))[:10]
            ld = str(ar.get("last_date", "") or fd)[:10]
            cnt = int(ar.get("article_count", 0) or 0)
            prev_candidates = [m for dt_m, m in all_dated_media if dt_m < fd and m != ar_norm]
            prev_media = prev_candidates[-1] if prev_candidates else ""
            prev_ar = act_chrono[idx - 1] if idx > 0 else None
            is_transition = bool(prev_media and normalize_media_name(prev_media) != ar_norm)

            action_lbl = f"이직: {prev_media} → {ar_media}" if is_transition else "기사 활동 확인"
            raw_lbl = (
                f"작성 기사 기반 이직·활동 확인 ({ar_media}, {fd} ~ {ld}, {cnt}건)"
                if is_transition
                else f"작성 기사 기반 활동 확인 ({ar_media}, {fd} ~ {ld}, {cnt}건)"
            )

            need_insert = False
            if ar_norm not in earliest_by_media:
                need_insert = True
            else:
                # 같은 매체가 이미 DB에 있더라도 기사 활동 최초일이 DB 최초일보다 180일 이상 앞서면 입사/활동 시작 기록 보완
                if _days_diff(fd, earliest_by_media[ar_norm]) >= 180:
                    need_insert = True

            if need_insert:
                combined.append({
                    "pub_date": fd,
                    "media": ar_media,
                    "dept": "취재/보도",
                    "rank_title": "기자",
                    "rank_level": 2,
                    "name": name,
                    "action_type": action_lbl,
                    "domain": primary_domain or "일반",
                    "article_title": "",
                    "article_url": ar.get("sample_url", ""),
                    "raw_text": raw_lbl,
                })

            if is_transition and prev_ar:
                prev_ld = str(prev_ar.get("last_date", "") or prev_ar.get("first_date", ""))[:10]
                synthetic_jc.append({
                    "reporter_id": "",
                    "name": name,
                    "from_media": prev_media,
                    "from_dept": "취재/보도",
                    "from_rank": "기자",
                    "from_date": prev_ld,
                    "to_media": ar_media,
                    "to_dept": "취재/보도",
                    "to_rank": "기자",
                    "to_date": fd,
                    "days_gap": max(0, _days_diff(prev_ld, fd)),
                    "confidence_score": 0.90,
                    "detected_reason": f"작성 기사 기반 매체 이동 확인 ({prev_media} {prev_ar.get('article_count', 0)}건 → {ar_media} {cnt}건)",
                })

        combined_sorted = sorted(
            combined,
            key=lambda x: str(x.get("pub_date", "1970-01-01"))[:10],
            reverse=True,
        )
        return combined_sorted, synthetic_jc

    def enrich_reporter_with_article_activity(
        reporter_obj: Dict[str, Any],
        timeline: List[Dict[str, Any]],
        key_suffix: str = "",
    ) -> Dict[str, Any]:
        """
        공식 [인사] 이력이 부족한 기자에 대해 실제 작성 기사 기반 매체·기간 이력을 자동 조회하여
        상단 표·프로필 카드·로드맵·타임라인·엑셀 전체에 일관되게 반영할 데이터를 준비합니다.
        """
        base_metrics = generate_career_profile_metrics(timeline, reporter_obj) if timeline else {}
        current_media = reporter_obj.get("current_media", "")
        norm_cur_med = normalize_media_name(current_media) if current_media else ""
        off_first_yr = int(base_metrics.get("first_year", 2026) or 2026)
        off_last_yr = int(base_metrics.get("last_year", 2026) or 2026)
        has_persisted_activity = any("작성 기사 기반" in str(t.get("raw_text", "")) for t in timeline)
        is_sparse_history = (not has_persisted_activity) and (
            (len(timeline) <= 3) or ((off_last_yr - off_first_yr) < 4)
        )

        act_state_key = f"article_activity_{reporter_obj.get('reporter_id', '')}_{reporter_obj['name']}_{key_suffix}"
        if is_sparse_history and not st.session_state.get(act_state_key):
            with st.spinner(f"'{reporter_obj['name']} 기자' 작성 기사 기반 과거 매체 및 활동 기간을 확인 중..."):
                fetched_act = OnlineNewsTracker.fetch_reporter_article_activity(
                    reporter_obj["name"], media_hint=current_media
                )
                if fetched_act:
                    st.session_state[act_state_key] = fetched_act

        raw_act_rows = st.session_state.get(act_state_key, [])
        # 1~2건 단발성 타인 언급 노이즈를 먼저 걸러낸 뒤, 실질 활동 매체(3건 이상 또는 현재 소속 매체) 기준으로 동명이인 여부 판별
        meaningful_rows = [
            ar for ar in raw_act_rows
            if ar.get("article_count", 0) >= 3 or (norm_cur_med and normalize_media_name(ar.get("media", "")) == norm_cur_med)
        ]
        # 시계열 중첩 동명이인 차단: 현재 소속 매체 재직 기간(first~last) 내부에 완전히 겹치는 소수 기사(동명이인·타인 언급) 타 매체 제외
        if norm_cur_med:
            cur_match = next((ar for ar in meaningful_rows if normalize_media_name(ar.get("media", "")) == norm_cur_med), None)
            if cur_match and cur_match.get("first_date") and cur_match.get("last_date") and cur_match.get("article_count", 0) >= 5:
                c_fd = str(cur_match["first_date"])[:10]
                c_ld = str(cur_match["last_date"])[:10]
                c_cnt = int(cur_match.get("article_count", 0) or 0)
                non_overlapping = []
                for ar in meaningful_rows:
                    if normalize_media_name(ar.get("media", "")) == norm_cur_med:
                        non_overlapping.append(ar)
                        continue
                    a_fd = str(ar.get("first_date", ""))[:10]
                    a_ld = str(ar.get("last_date", "") or a_fd)[:10]
                    a_cnt = int(ar.get("article_count", 0) or 0)
                    # 현재 매체 활동 기간 안에 완전히 겹치면서 기사 수가 현저히 적으면 동명이인 노이즈로 제외
                    if a_fd and a_ld and a_fd >= c_fd and a_ld <= c_ld and a_cnt < max(10, int(c_cnt * 0.25)):
                        continue
                    non_overlapping.append(ar)
                meaningful_rows = non_overlapping

        is_homonym_noisy = len(meaningful_rows) >= 6
        if is_homonym_noisy and norm_cur_med:
            # 동명이인이 많은 이름이라도 현재 소속 언론사 기사 활동 기간은 안전하게 반영
            act_rows = [ar for ar in meaningful_rows if normalize_media_name(ar.get("media", "")) == norm_cur_med]
        else:
            act_rows = meaningful_rows

        has_current_media_match = (not norm_cur_med) or any(
            normalize_media_name(ar.get("media", "")) == norm_cur_med for ar in act_rows
        )
        can_auto_merge_activity = bool(act_rows) and has_current_media_match and (len(act_rows) <= 5)

        if can_auto_merge_activity:
            combined_timeline, synthetic_jc = build_article_activity_records(
                name=reporter_obj["name"],
                act_rows=act_rows,
                base_timeline=timeline,
                primary_domain=base_metrics.get("primary_domain", "일반"),
            )
        else:
            combined_timeline = list(timeline)
            synthetic_jc = []

        return {
            "combined_timeline": combined_timeline,
            "act_rows": act_rows,
            "raw_act_rows": raw_act_rows,
            "can_auto_merge_activity": can_auto_merge_activity,
            "is_homonym_noisy": is_homonym_noisy,
            "is_sparse_history": is_sparse_history,
            "act_state_key": act_state_key,
            "synthetic_jc": synthetic_jc,
        }

    def render_single_reporter_profile(
        reporter_obj: Dict[str, Any],
        timeline: List[Dict[str, Any]],
        db_inst: Any,
        key_suffix: str = "",
        pre_enriched: Optional[Dict[str, Any]] = None,
    ):
        if not reporter_obj or not timeline:
            st.info("해당 언론인의 발령 기록 상세 데이터가 없습니다.")
            return

        enriched = pre_enriched or enrich_reporter_with_article_activity(reporter_obj, timeline, key_suffix=key_suffix)
        combined_timeline = enriched["combined_timeline"]
        act_rows = enriched["act_rows"]
        can_auto_merge_activity = enriched["can_auto_merge_activity"]
        is_homonym_noisy = enriched["is_homonym_noisy"]
        is_sparse_history = enriched["is_sparse_history"]
        act_state_key = enriched["act_state_key"]
        synthetic_jc = enriched["synthetic_jc"]

        base_metrics = generate_career_profile_metrics(timeline, reporter_obj)
        metrics = generate_career_profile_metrics(combined_timeline, reporter_obj)
        all_jc = db_inst.get_job_changes(limit=5000)
        rep_jc = [jc for jc in all_jc if jc.get("reporter_id") == reporter_obj.get("reporter_id") or jc.get("name") == reporter_obj.get("name")]
        if not rep_jc and synthetic_jc:
            rep_jc = synthetic_jc

        current_media = reporter_obj.get("current_media", "")
        current_dept = reporter_obj.get("current_dept", "")
        current_rank = reporter_obj.get("current_rank", "")
        norm_cur_med = normalize_media_name(current_media) if current_media else ""
        dept_journey_txt = " ➔ ".join(metrics.get("all_departments", [])) if metrics.get("all_departments") else current_dept
        off_first_yr = int(base_metrics.get("first_year", 2026) or 2026)
        off_last_yr = int(base_metrics.get("last_year", 2026) or 2026)

        excel_bytes = generate_career_excel(reporter_obj, combined_timeline, rep_jc)
        df_timeline = pd.DataFrame(combined_timeline).drop(columns=["email"], errors="ignore")
        csv_bytes = df_timeline.to_csv(index=False, encoding="utf-8-sig").encode("utf-8-sig")

        # 1. 상단 프로필 헤더 및 다운로드 액션 바
        render_html('<div class="topic-section-divider"></div>')
        col_phead, col_pdl1, col_pdl2 = st.columns([3, 1.2, 1.2], vertical_alignment="center")
        with col_phead:
            render_html(f"""
            <div class="topic-section-header" style="margin-bottom: 0;">
                <div class="topic-title-wrapper">
                    <span class="topic-accent-bar" style="background-color: #4F46E5;"></span>
                    <span class="topic-section-title">{reporter_obj['name']} 프로필</span>
                </div>
            </div>
            """)
        with col_pdl1:
            st.download_button(
                "프로필 엑셀 다운로드",
                data=excel_bytes,
                file_name=f"{reporter_obj['name']}_커리어_프로필.xlsx",
                mime="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                use_container_width=True,
                key=f"dl_prof_top_{key_suffix}"
            )
        with col_pdl2:
            st.download_button(
                "발령 연대기 다운로드",
                data=csv_bytes,
                file_name=f"{reporter_obj['name']}_발령연대기.csv",
                mime="text/csv",
                use_container_width=True,
                key=f"dl_csv_top_{key_suffix}"
            )

        eff_first_date = str(metrics.get("first_date", "") or "")
        eff_last_date = str(metrics.get("last_date", "") or "")
        eff_first_yr = int(metrics.get("first_year", off_first_yr) or off_first_yr)
        eff_last_yr = int(metrics.get("last_year", off_last_yr) or off_last_yr)
        all_medias_set = {a["media"] for a in metrics.get("affiliation_journey", []) if a.get("media")}
        if current_media:
            all_medias_set.add(norm_cur_med)

        if can_auto_merge_activity:
            for ar in act_rows:
                if ar.get("media"):
                    all_medias_set.add(ar["media"])
                fd = str(ar.get("first_date", "") or "")
                ld = str(ar.get("last_date", "") or "")
                if fd and (not eff_first_date or fd < eff_first_date):
                    eff_first_date = fd
                if ld and (not eff_last_date or ld > eff_last_date):
                    eff_last_date = ld
                if len(fd) >= 4 and fd[:4].isdigit():
                    eff_first_yr = min(eff_first_yr, int(fd[:4]))
                if len(ld) >= 4 and ld[:4].isdigit():
                    eff_last_yr = max(eff_last_yr, int(ld[:4]))

        aff_list = metrics.get("affiliation_journey", [])
        eff_media_count = max(len(all_medias_set), len(aff_list))
        eff_job_change_count = max(metrics.get("job_change_count", 0), max(0, eff_media_count - 1))
        official_cnt = sum(1 for t in combined_timeline if "작성 기사 기반" not in str(t.get("raw_text", "")))
        if can_auto_merge_activity:
            period_sub_txt = (
                f"공식 발령 {official_cnt}건 · 기사 활동 {len(act_rows)}개 매체 확인"
                if official_cnt > 0
                else f"작성 기사 기반 {len(act_rows)}개 매체 활동 확인"
            )
        else:
            period_sub_txt = f"총 {metrics.get('total_records', len(combined_timeline))}건 발령·활동 기록"

        # 공식 DB + 작성 기사 활동이 모두 병합된 aff_list를 단일 기준(Single Source of Truth)으로 사용
        # (과거 분기에서 act_rows만 출력해 DB 공식 매체 예: 이코노믹데일리가 누락되던 버그 수정)
        act_by_media: Dict[str, Dict[str, Any]] = {}
        if can_auto_merge_activity:
            for ar in act_rows:
                nm_key = normalize_media_name(ar.get("media", ""))
                if nm_key:
                    act_by_media[nm_key] = ar

        enriched_aff_list: List[Dict[str, Any]] = []
        for aff in aff_list:
            aff_copy = dict(aff)
            m_key = normalize_media_name(aff_copy.get("media", ""))
            ar_match = act_by_media.get(m_key)
            if ar_match:
                if ar_match.get("first_date") and str(ar_match["first_date"])[:4].isdigit():
                    aff_copy["start_year"] = min(int(aff_copy["start_year"]), int(str(ar_match["first_date"])[:4]))
                if ar_match.get("last_date") and str(ar_match["last_date"])[:4].isdigit():
                    aff_copy["end_year"] = max(int(aff_copy["end_year"]), int(str(ar_match["last_date"])[:4]))
                aff_copy["article_count"] = int(ar_match.get("article_count", 0) or 0)
            if m_key == norm_cur_med and eff_last_yr > int(aff_copy.get("end_year", 0) or 0):
                aff_copy["end_year"] = eff_last_yr
            enriched_aff_list.append(aff_copy)

        if enriched_aff_list:
            media_journey_txt = " → ".join(
                f"{a['media']}({a['start_year']}~{a['end_year']})" if a.get("start_year") != a.get("end_year") else f"{a['media']}({a.get('start_year', '')})"
                for a in enriched_aff_list
            )
        else:
            media_journey_txt = current_media or "미상"

        # 2. 프로필 요약 카드 (활동 추적 기간을 이름 앞으로 배치, 이직 배지 및 역대 소속 언론사 경로 포함)
        render_html(f"""
        <div class="profile-card">
            <div class="profile-name">
                <span class="badge badge-career">{eff_first_yr}년 ~ {eff_last_yr}년</span>
                <span>{reporter_obj['name']}</span>
                <span class="badge badge-transfer">{current_media}</span>
                <span class="badge badge-normal">{current_dept}</span>
                <span class="badge badge-promotion">{current_rank}</span>
                {'<span class="badge badge-jobchange">이직 ' + str(eff_job_change_count) + '회</span>' if eff_job_change_count > 0 else ''}
            </div>
            <div class="profile-meta">
                • <b>활동 추적 기간:</b> {eff_first_date} ~ {eff_last_date} ({period_sub_txt}, 승진 {metrics.get('promotion_count', 0)}회, 이직 {eff_job_change_count}회)<br>
                • <b>역대 소속 언론사 (이직 이력):</b> <b style="color:#6D28D9;">{media_journey_txt}</b><br>
                • <b>역대 소속 부서 이력:</b> <b style="color:#1E293B;">{dept_journey_txt}</b><br>
                • <b>주요 출입처 전문분야:</b> <b style="color:#0F172A;">{metrics.get('primary_domain', '일반')}</b><br>
                • <b>고유 식별자:</b> <code>{reporter_obj.get('reporter_id', '')}</code>
            </div>
        </div>
        """)

        # 3. 4대 핵심 커리어 KPI 지표 카드
        kcol1, kcol2, kcol3, kcol4 = st.columns(4)
        with kcol1:
            render_html(f"""
            <div class="metric-card">
                <div class="metric-label">활동 추적 기간</div>
                <div class="metric-value" style="font-size:1.35rem;">{eff_first_yr} ~ {eff_last_yr}년</div>
                <div class="metric-sub">{period_sub_txt}</div>
            </div>
            """)
        with kcol2:
            render_html(f"""
            <div class="metric-card">
                <div class="metric-label">현재 소속 및 직급</div>
                <div class="metric-value" style="font-size:1.4rem;">{current_media}</div>
                <div class="metric-sub" style="color:#475569;">{current_dept} {current_rank}</div>
            </div>
            """)
        with kcol3:
            render_html(f"""
            <div class="metric-card">
                <div class="metric-label">주요 출입처 전문분야</div>
                <div class="metric-value" style="font-size:1.4rem;">{metrics.get('primary_domain', '일반')}</div>
                <div class="metric-sub">발령 및 활동 기사 기반</div>
            </div>
            """)
        with kcol4:
            render_html(f"""
            <div class="metric-card">
                <div class="metric-label">매체 간 이직 횟수</div>
                <div class="metric-value">{eff_job_change_count}회</div>
                <div class="metric-sub">총 {eff_media_count}개 언론사 활동</div>
            </div>
            """)

        # 4. 소속 매체 이동 로드맵 (이직)
        render_html('<div class="topic-section-divider"></div>')
        render_html("""
        <div class="topic-section-header">
            <div class="topic-title-wrapper">
                <span class="topic-accent-bar" style="background-color: #8B5CF6;"></span>
                <span class="topic-section-title">이직</span>
                <span class="badge badge-jobchange" style="font-size: 0.8rem; font-weight: 700; margin-left: 6px;">매체 이동 로드맵</span>
            </div>
        </div>
        """)
        if enriched_aff_list:
            roadmap_html = '<div class="roadmap-container">'
            for idx, aff in enumerate(enriched_aff_list):
                aff_yr_txt = f"{aff['start_year']}년 ~ {aff['end_year']}년" if aff.get("start_year") != aff.get("end_year") else f"{aff['start_year']}년"
                art_cnt = aff.get("article_count", 0)
                if aff.get("last_dept") == "취재/보도" and art_cnt:
                    sub_lbl = f"기사 활동 확인 ({art_cnt}건)"
                elif art_cnt:
                    sub_lbl = f"{aff['last_dept']} {aff['last_rank']} · 기사 {art_cnt}건"
                else:
                    sub_lbl = f"{aff['last_dept']} {aff['last_rank']}"
                roadmap_html += f"""
                <div class="roadmap-node">
                    <div class="roadmap-media">{aff['media']}</div>
                    <div class="roadmap-period">{aff_yr_txt} : {sub_lbl}</div>
                </div>
                """
                if idx < len(enriched_aff_list) - 1:
                    roadmap_html += '<div class="roadmap-arrow">→</div>'
            roadmap_html += '</div>'
            render_html(roadmap_html)
            if can_auto_merge_activity:
                st.caption("공식 [인사] 발령 이력과 실제 작성 기사 출고 이력을 시간순으로 통합한 매체 이동 경로입니다.")
        else:
            render_html("""
            <div class="sub-card-box" style="color: #64748B; font-size: 0.88rem; padding: 16px 20px;">
                확인된 매체 간 이직 이력이 없습니다. (단일 언론사 재직)
            </div>
            """)

        # 4-1. 소속 부서 순환 로드맵 (타부서 발령 및 순환 보직)
        dept_journey = metrics.get("department_journey", [])
        if len(dept_journey) > 1:
            render_html('<div class="topic-section-divider"></div>')
            render_html("""
            <div class="topic-section-header">
                <div class="topic-title-wrapper">
                    <span class="topic-accent-bar" style="background-color: #0284C7;"></span>
                    <span class="topic-section-title">부서 순환</span>
                    <span class="badge badge-transfer" style="font-size: 0.8rem; font-weight: 700; margin-left: 6px;">소속 부서 이동 로드맵</span>
                </div>
            </div>
            """)
            dj_html = '<div class="roadmap-container">'
            for idx, dj in enumerate(dept_journey):
                dj_html += f"""
                <div class="roadmap-node" style="border-left-color: #0284C7;">
                    <div class="roadmap-media" style="color: #0369A1;">{dj['dept']}</div>
                    <div class="roadmap-period">{dj['start_year']}년 ~ {dj['end_year']}년 : {dj['media']} {dj['last_rank']}</div>
                </div>
                """
                if idx < len(dept_journey) - 1:
                    dj_html += '<div class="roadmap-arrow" style="color: #0284C7;">➔</div>'
            dj_html += '</div>'
            render_html(dj_html)

        # 5. 직급 성장 (승진) & 출입처 도메인 분석
        render_html('<div class="topic-section-divider"></div>')
        render_html("""
        <div class="topic-section-header">
            <div class="topic-title-wrapper">
                <span class="topic-accent-bar" style="background-color: #10B981;"></span>
                <span class="topic-section-title">승진</span>
                <span class="badge badge-promotion" style="font-size: 0.8rem; font-weight: 700; margin-left: 6px;">직급 승진 사다리 및 전문 분야</span>
            </div>
        </div>
        """)
        l_col, d_col = st.columns([1.2, 1])
        with l_col:
            l_items = metrics.get("promotion_ladder", [])
            if l_items:
                ladder_html = '<div class="sub-card-box">'
                ladder_html += '<div class="sub-card-title">직급 성장 사다리</div>'
                ladder_html += '<div style="display:flex; flex-wrap:wrap; align-items:center; gap:8px;">'
                for idx, l in enumerate(l_items):
                    ladder_html += f"""
                    <div style="background:#FFFFFF; border:1px solid #CBD5E1; border-radius:8px; padding:6px 12px; font-size:0.85rem; box-shadow:0 1px 2px rgba(0,0,0,0.03);">
                        <b style="color:#0F172A;">{l['rank_title']}</b> <span style="color:#64748B; margin-left:4px;">{l['year']}년 {l['media']}</span>
                    </div>
                    """
                    if idx < len(l_items) - 1:
                        ladder_html += '<span style="color:#94A3B8; font-weight:700;">➔</span>'
                ladder_html += '</div></div>'
                render_html(ladder_html)
            else:
                render_html("""
                <div class="sub-card-box">
                    <div class="sub-card-title">직급 성장 사다리</div>
                    <div style="color:#64748B; font-size:0.88rem;">단일 직급 활동 기록이 확인되었습니다.</div>
                </div>
                """)

        with d_col:
            d_breakdown = metrics.get("domain_breakdown", [])
            if d_breakdown:
                d_html = '<div class="sub-card-box">'
                d_html += '<div class="sub-card-title">출입처 도메인 전문성</div>'
                d_html += '<div style="display:flex; flex-wrap:wrap; gap:6px;">'
                for db_item in d_breakdown[:4]:
                    d_html += f"""
                    <span class="badge badge-normal" style="padding:6px 10px; font-size:0.8rem; border:1px solid #CBD5E1;">
                        <b style="color:#0F172A;">{db_item['domain']}</b> <span style="color:#2563EB; font-weight:700;">{db_item['percentage']}%</span> <span style="color:#64748B;">({db_item['count']}건)</span>
                    </span>
                    """
                d_html += '</div></div>'
                render_html(d_html)
            else:
                render_html("""
                <div class="sub-card-box">
                    <div class="sub-card-title">출입처 도메인 전문성</div>
                    <div style="color:#64748B; font-size:0.88rem;">출입처 분석 데이터가 충분하지 않습니다.</div>
                </div>
                """)

        # 6. 연대기 타임라인
        render_html('<div class="topic-section-divider"></div>')
        render_html("""
        <div class="topic-section-header">
            <div class="topic-title-wrapper">
                <span class="topic-accent-bar" style="background-color: #0284C7;"></span>
                <span class="topic-section-title">타임라인</span>
                <span class="badge badge-normal" style="font-size: 0.8rem; font-weight: 700; margin-left: 6px;">발령 연대기</span>
            </div>
        </div>
        """)
        st.caption("기사 원문 링크를 클릭하면 해당 시점의 실제 뉴스 기사 웹페이지로 이동합니다.")

        # 타임라인은 상단에서 이미 병합된 combined_timeline을 최신순으로 정렬 표시
        timeline_desc = sorted(
            combined_timeline,
            key=lambda x: str(x.get("pub_date", "1970-01-01"))[:10],
            reverse=True
        )
        timeline_html = '<div class="timeline-container">'
        for item in timeline_desc:
            action = str(item.get("action_type", "발령") or "발령").replace(" -> ", " → ").replace("->", "→")
            is_job_change = "이직" in action
            dot_class = "timeline-dot timeline-dot-jobchange" if is_job_change else "timeline-dot"

            if is_job_change:
                badge_html = f'<span class="badge badge-jobchange">{action}</span>'
            elif "승진" in action:
                badge_html = f'<span class="badge badge-promotion">{action}</span>'
            elif "전보" in action or "보직" in action:
                badge_html = f'<span class="badge badge-transfer">{action}</span>'
            else:
                badge_html = f'<span class="badge badge-normal">{action}</span>'

            art_url = item.get("article_url", "")
            art_title = item.get("article_title", "")
            if art_url:
                link_html = f'<div style="margin-top:6px;"><a href="{art_url}" target="_blank" style="font-size:0.85rem; font-weight:600; color:#2563EB; text-decoration:underline;">기사 원문: {art_title or "온라인 기사 보기"}</a></div>'
            elif art_title:
                link_html = f'<div style="margin-top:6px; font-size:0.85rem; color:#475569;">기사 제목: <b>{art_title}</b></div>'
            else:
                link_html = ''

            raw_snippet = str(item.get('raw_text', '') or '').replace(" -> ", " → ").replace("->", "→")
            timeline_html += f"""
            <div class="timeline-item">
                <div class="{dot_class}"></div>
                <div class="timeline-date-above">{item['pub_date']}</div>
                <div class="timeline-card">
                    <div class="timeline-header">
                        <span class="timeline-title">{item['media']} · {item['dept']} {item['rank_title']}</span>
                    </div>
                    <div>
                        {badge_html}
                        <span style="font-size:0.85rem; color:#64748B; margin-left:8px;">출입처 도메인: {item.get('domain', '일반')}</span>
                    </div>
                    {link_html}
                    <div class="timeline-body">
                        <b>발령 원문:</b> <code>{raw_snippet}</code>
                    </div>
                </div>
            </div>
            """
        timeline_html += '</div>'
        render_html(timeline_html)

        # 6-1. 평기자·미공시 기간 보완: 작성 기사 기반 매체 활동 이력 조회
        render_html('<div class="topic-section-divider"></div>')
        render_html("""
        <div class="topic-section-header">
            <div class="topic-title-wrapper">
                <span class="topic-accent-bar" style="background-color: #0EA5E9;"></span>
                <span class="topic-section-title">작성 기사 기반 매체 활동 이력</span>
                <span class="badge badge-normal" style="font-size: 0.8rem; font-weight: 700; margin-left: 6px;">평기자·미공시 기간 보완</span>
            </div>
        </div>
        """)
        st.caption("공식 [인사] 기사로 외부 배포되지 않는 평기자 시절의 소속 언론사 및 활동 연도를 실제 작성 기사 기록으로 보완 조회합니다.")

        if (not is_sparse_history) or (not st.session_state.get(act_state_key)):
            if st.button(f"'{reporter_obj['name']}' 작성 기사 기반 과거 매체 활동 조회", key=f"btn_art_act_{key_suffix}"):
                with st.spinner(f"'{reporter_obj['name']} 기자' 작성 기사 기반 언론사 활동 기간을 조회 중..."):
                    fetched_manual = OnlineNewsTracker.fetch_reporter_article_activity(
                        reporter_obj["name"], media_hint=current_media
                    )
                    if fetched_manual:
                        st.session_state[act_state_key] = fetched_manual
                        st.rerun()
                    else:
                        st.info("온라인 뉴스 검색에서 추가로 확인된 작성 기사 활동 이력이 없습니다.")

        if act_state_key in st.session_state:
            act_rows_disp = act_rows
            if is_homonym_noisy:
                st.caption("동명이인 기사가 다수 검색되어 현재 소속 언론사 기사 위주로 안전 필터링하여 표시합니다.")
            if act_rows_disp:
                df_act = pd.DataFrame([{
                    "활동 언론사": r["media"],
                    "최초 확인 기사일": r["first_date"] or "-",
                    "최근 확인 기사일": r["last_date"] or "-",
                    "확인 기사 수": f"{r['article_count']}건",
                    "대표 기사": r["sample_url"],
                } for r in act_rows_disp])
                render_centered_table(df_act, link_cols={"대표 기사"})
            else:
                st.info("온라인 뉴스 검색에서 추가로 확인된 작성 기사 활동 이력이 없습니다.")

        # 7. 하단 다운로드 액션 바
        st.markdown("<br>", unsafe_allow_html=True)
        st.download_button(
            "프로필 엑셀 다운로드",
            data=excel_bytes,
            file_name=f"{reporter_obj['name']}_커리어_프로필.xlsx",
            mime="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
            use_container_width=True,
            key=f"btn_dl_bottom_{key_suffix}"
        )

    # 등록된 언론인 목록 / 인물 선택 및 인사 발령 명단 표시
    if active_name:
        clean_active = clean_search_name(active_name)
        if search_mode == "매체·이름 검색" and st.session_state.get("filter_mn_media_val", ""):
            matched_reporters = [r for r in filtered_reporters if clean_active in r["name"] or r["name"] in clean_active or active_name in r["name"]]
        else:
            matched_reporters = [r for r in filtered_reporters if clean_active in r["name"] or r["name"] in clean_active or active_name in r["name"]] if filtered_reporters else [r for r in db.search_reporters(name=clean_active) if (clean_active in r["name"] or r["name"] in clean_active) and not is_media_organization(r["name"]) and not is_excluded_department(r.get("current_dept", ""))]

        # 1차 폴백: filtered_reporters가 비어있지만 active_name이 있는 경우
        if not matched_reporters:
            name_reps = [r for r in db.search_reporters(name=clean_active) if (clean_active in r["name"] or r["name"] in clean_active) and not is_media_organization(r["name"]) and not is_excluded_department(r.get("current_dept", ""))]
            target_med = st.session_state.get("filter_mn_media_val", "")
            if target_med:
                m_matched = [r for r in name_reps if is_same_media_company(r.get("current_media", ""), target_med)]
                matched_reporters = m_matched if m_matched else name_reps
            else:
                matched_reporters = name_reps

        # 2차 폴백: reporters 테이블 매칭이 없지만 matched_records가 존재하는 경우 즉석 프로필 합성
        if not matched_reporters and matched_records:
            reps_by_key = {}
            for rec in matched_records:
                r_name = rec.get("name", "").strip()
                r_media = rec.get("media", "").strip()
                if not r_name or (clean_active and clean_active not in r_name and r_name not in clean_active):
                    continue
                k = (r_name, normalize_media_name(r_media))
                if k not in reps_by_key:
                    reps_by_key[k] = []
                reps_by_key[k].append(rec)
            for (r_name, r_norm_med), rec_list in reps_by_key.items():
                sorted_recs = sorted(rec_list, key=lambda x: str(x.get("pub_date", "")))
                latest = sorted_recs[-1]
                earliest = sorted_recs[0]
                rep_id = latest.get("reporter_id") or f"{r_name}_c1_{r_norm_med[:3]}"
                matched_reporters.append({
                    "reporter_id": rep_id,
                    "name": r_name,
                    "email": latest.get("email", ""),
                    "current_media": normalize_media_name(latest.get("media", "")),
                    "current_dept": latest.get("dept", ""),
                    "current_rank": latest.get("rank_title", ""),
                    "first_seen": earliest.get("pub_date", ""),
                    "last_seen": latest.get("pub_date", ""),
                    "display_label": f"{r_name} : {normalize_media_name(latest.get('media', ''))} {latest.get('dept', '')}",
                    "updated_at": latest.get("pub_date", "")
                })

        if matched_reporters:
            target_media = st.session_state.get("filter_mn_media_val", "")
            if not target_media:
                unique_medias = {r.get("current_media") for r in matched_reporters if r.get("current_media")}
                if len(unique_medias) == 1:
                    target_media = list(unique_medias)[0]
            render_search_completion_indicator(total_records=len(matched_records), total_reporters=len(matched_reporters), query_desc=active_name, media_name=target_media, db=db)
            matched_reporters.sort(key=lambda x: (x.get("name", "") == active_name, str(x.get("last_seen", ""))), reverse=True)
            
            if len(matched_reporters) > 1:
                # [복수 언론인 발견 시] 전체 명단 테이블 + 선택한 1인의 발령 내역 및 프로필 집중 보기
                render_html(f"""
                <div class="topic-section-divider"></div>
                <div class="topic-section-header">
                    <div class="topic-title-wrapper">
                        <span class="topic-accent-bar" style="background-color: #2563EB;"></span>
                        <span class="topic-section-title">검색된 언론인 전체 명단</span>
                        <span class="badge badge-transfer" style="font-size: 0.8rem; font-weight: 700; margin-left: 6px;">동명이인/소속별 총 {len(matched_reporters)}명</span>
                    </div>
                </div>
                """)
                st.caption(f"'{active_name}' 검색 조건에 부합하는 모든 언론인({len(matched_reporters)}명)입니다. 아래 선택 상자에서 특정 언론인을 선택하시면 해당 인물 1인에 대한 발령 내역과 상세 프로필만 집중하여 확인하실 수 있습니다.")

                # 각 언론인별 실제 발령 기록 사전 로드 (0건 표시 방지)
                reporter_timelines = {}
                for r in matched_reporters:
                    tl = db.get_reporter_timeline(r["reporter_id"], name=r.get("name", ""), media=r.get("current_media", ""))
                    if not tl and r.get("name"):
                        tl = [
                            rec for rec in matched_records 
                            if rec.get("name") == r["name"] and (not r.get("current_media") or is_same_media_company(rec.get("media", ""), r["current_media"]))
                        ]
                        if not tl:
                            tl = db.search_records(name=r["name"], media=r.get("current_media", ""))
                        tl = MediaDatabase.deduplicate_timeline_records(tl, sort_desc=True)
                    reporter_timelines[r["reporter_id"]] = tl

                df_all_matched = pd.DataFrame([{
                    "활동 추적 기간": f"{str(r.get('first_seen', ''))[:7]} ~ {str(r.get('last_seen', ''))[:7]}" if r.get('first_seen') else "",
                    "성명": r.get("name", ""),
                    "현재/최근 소속": normalize_media_name(r.get("current_media", "")),
                    "현재 부서": r.get("current_dept", ""),
                    "직급": r.get("current_rank", ""),
                    "역대 소속 부서 (타부서 이력)": format_dept_journey_str(reporter_timelines.get(r.get("reporter_id"), [])),
                    "발령 기록": f"{len(reporter_timelines.get(r.get('reporter_id'), []))}건",
                    "식별자": r.get("reporter_id", "")
                } for r in matched_reporters])
                render_centered_table(df_all_matched)

                # 단일 인물 선택 옵션 구성
                rep_choice_labels = []
                for r in matched_reporters:
                    med = normalize_media_name(r.get('current_media', ''))
                    dept = r.get('current_dept', '') or '부서 미표기'
                    rnk = r.get('current_rank', '') or ''
                    cnt = len(reporter_timelines.get(r['reporter_id'], []))
                    rep_choice_labels.append(f"{r['name']} ({med} · {dept} {rnk} · 발령 {cnt}건)".strip())

                all_choice_label = f"전체 동명이인 함께 보기 (통합 {len(matched_reporters)}명)"
                all_options = rep_choice_labels + [all_choice_label]

                render_html('<div class="topic-section-divider"></div>')
                if len(all_options) <= 4:
                    selected_choice = st.radio(
                        "조회할 언론인 선택 (선택한 인물의 발령 내역과 프로필만 표시됩니다)",
                        options=all_options,
                        index=0,
                        horizontal=True,
                        key="radio_matched_reporters_choice"
                    )
                else:
                    selected_choice = st.selectbox(
                        "조회할 언론인 선택 (선택한 인물의 발령 내역과 프로필만 표시됩니다)",
                        options=all_options,
                        index=0,
                        key="sb_matched_reporters_choice"
                    )

                if selected_choice == all_choice_label:
                    # 전체 통합 보기 모드
                    if matched_records:
                        unique_matched = MediaDatabase.deduplicate_timeline_records(matched_records, window_days=60, sort_desc=True)
                        unique_matched = [r for r in unique_matched if not is_excluded_department(r.get("dept", ""))]
                        if unique_matched:
                            render_html(f"""
                            <div class="topic-section-header">
                                <div class="topic-title-wrapper">
                                    <span class="topic-accent-bar" style="background-color: #0284C7;"></span>
                                    <span class="topic-section-title">{active_name} 관련 전체 기사 발령 내역 (통합)</span>
                                    <span class="badge badge-normal" style="font-size: 0.8rem; font-weight: 700; margin-left: 6px;">총 {len(unique_matched)}건</span>
                                </div>
                            </div>
                            """)
                            df_display = pd.DataFrame([{
                                "발령일자": r.get("pub_date", ""),
                                "언론사": normalize_media_name(r.get("media", "")),
                                "발령구분": r.get("action_type", "발령"),
                                "부서": r.get("dept", ""),
                                "직급": r.get("rank_title", ""),
                                "성명": r.get("name", ""),
                                "기사원문(링크주소)": r.get("article_url", "")
                            } for r in unique_matched[:5000]])
                            render_centered_table(df_display, link_cols={"기사원문(링크주소)"})

                    # 복수 언론인 전원의 개별 프로필 및 타임라인 탭 렌더링
                    render_html('<div class="topic-section-divider"></div>')
                    tab_titles = [
                        f"{r['name']} ({normalize_media_name(r.get('current_media', ''))} · {r.get('current_dept', '') or '부서 미표기'})"
                        for r in matched_reporters
                    ]
                    reporter_tabs = st.tabs(tab_titles)
                    for idx, r_tab in enumerate(reporter_tabs):
                        with r_tab:
                            rep_item = matched_reporters[idx]
                            timeline_item = reporter_timelines.get(rep_item["reporter_id"], [])
                            render_single_reporter_profile(rep_item, timeline_item, db, key_suffix=f"matched_all_{idx}")

                else:
                    # [단일 선택 모드] 선택된 한 사람에 대한 발령 내역과 프로필만 표기!
                    sel_idx = rep_choice_labels.index(selected_choice)
                    selected_rep = matched_reporters[sel_idx]
                    sel_timeline = reporter_timelines.get(selected_rep["reporter_id"], [])
                    sel_enriched = enrich_reporter_with_article_activity(
                        selected_rep, sel_timeline, key_suffix=f"sel_single_{sel_idx}"
                    )
                    sel_display_tl = sel_enriched["combined_timeline"]

                    med_clean = normalize_media_name(selected_rep.get("current_media", ""))
                    dept_clean = selected_rep.get("current_dept", "") or "부서 미표기"
                    rank_clean = selected_rep.get("current_rank", "") or ""
                    rep_header_label = f"{selected_rep['name']} ({med_clean} · {dept_clean} {rank_clean})".strip()

                    # 1. 선택된 인물 단독 발령·활동 내역 테이블 (기사 기반 확인 이력 포함)
                    render_html(f"""
                    <div class="topic-section-header">
                        <div class="topic-title-wrapper">
                            <span class="topic-accent-bar" style="background-color: #2563EB;"></span>
                            <span class="topic-section-title">{rep_header_label} 발령·활동 내역</span>
                            <span class="badge badge-transfer" style="font-size: 0.8rem; font-weight: 700; margin-left: 6px;">총 {len(sel_display_tl)}건</span>
                        </div>
                    </div>
                    """)

                    if not sel_display_tl:
                        st.info(f"'{rep_header_label}' 언론인의 상세 발령 내역이 등록되어 있지 않습니다.")
                    else:
                        df_single_matched = pd.DataFrame([{
                            "발령일자": r.get("pub_date", ""),
                            "언론사": normalize_media_name(r.get("media", "")),
                            "발령구분": r.get("action_type", "발령"),
                            "부서": r.get("dept", ""),
                            "직급": r.get("rank_title", ""),
                            "성명": r.get("name", ""),
                            "기사원문(링크주소)": r.get("article_url", "")
                        } for r in sel_display_tl])
                        render_centered_table(df_single_matched, link_cols={"기사원문(링크주소)"})

                    # 2. 선택된 인물 단독 프로필 렌더링
                    render_single_reporter_profile(
                        selected_rep, sel_timeline, db, key_suffix=f"sel_single_{sel_idx}", pre_enriched=sel_enriched
                    )

            else:
                # [단일 언론인 발견 시] '선택된 언론인' 대신 단일 인물임을 명확히 안내
                rep_single = matched_reporters[0]
                timeline_single = db.get_reporter_timeline(rep_single["reporter_id"], name=rep_single.get("name", ""), media=rep_single.get("current_media", ""))
                single_enriched = enrich_reporter_with_article_activity(
                    rep_single, timeline_single, key_suffix="single_0"
                )
                single_display_tl = single_enriched["combined_timeline"]

                render_html(f"""
                <div class="topic-section-divider"></div>
                <div class="topic-section-header">
                    <div class="topic-title-wrapper">
                        <span class="topic-accent-bar" style="background-color: #2563EB;"></span>
                        <span class="topic-section-title">검색된 언론인 프로필</span>
                        <span class="badge badge-normal" style="font-size: 0.8rem; font-weight: 700; margin-left: 6px;">단일 인물 · 1명</span>
                    </div>
                </div>
                """)
                st.caption(f"검색된 언론인: **{rep_single['display_label']}** (해당 검색 조건으로 등록된 유일한 언론인입니다)")

                # 상단 요약 표에도 기사 기반 확인 이력(과거 매체·기간)을 권녕찬과 동일하게 통합 표시
                top_rows = list(single_display_tl) if single_display_tl else []
                if not top_rows and matched_records:
                    unique_matched = MediaDatabase.deduplicate_timeline_records(matched_records, window_days=60, sort_desc=True)
                    top_rows = [r for r in unique_matched if not is_excluded_department(r.get("dept", ""))]
                else:
                    top_rows = [r for r in top_rows if not is_excluded_department(r.get("dept", ""))]

                if top_rows:
                    df_display = pd.DataFrame([{
                        "발령일자": r.get("pub_date", ""),
                        "언론사": normalize_media_name(r.get("media", "")),
                        "발령구분": r.get("action_type", "발령"),
                        "부서": r.get("dept", ""),
                        "직급": r.get("rank_title", ""),
                        "성명": r.get("name", ""),
                        "기사원문(링크주소)": r.get("article_url", "")
                    } for r in top_rows[:5000]])
                    render_centered_table(df_display, link_cols={"기사원문(링크주소)"})

                render_single_reporter_profile(
                    rep_single, timeline_single, db, key_suffix="single_0", pre_enriched=single_enriched
                )

        else:
            def _render_article_inferred_profile(target_name: str, media_hint: str = ""):
                zero_act_key = f"zero_article_activity_{target_name}_{media_hint}"
                if not st.session_state.get(zero_act_key):
                    with st.spinner(f"'{target_name} 기자' 작성 기사 기반으로 소속 매체 및 활동 기간을 자동 조회 중..."):
                        fetched_z = OnlineNewsTracker.fetch_reporter_article_activity(
                            target_name, media_hint=media_hint
                        )
                        if fetched_z:
                            st.session_state[zero_act_key] = fetched_z
                z_raw = st.session_state.get(zero_act_key, [])
                if not z_raw:
                    st.info(f"'{target_name} 기자'로 확인된 작성 기사 이력이 없습니다.")
                    return

                norm_hint = normalize_media_name(media_hint) if media_hint else ""
                z_meaningful = [
                    ar for ar in z_raw
                    if ar.get("article_count", 0) >= 3 or (norm_hint and normalize_media_name(ar.get("media", "")) == norm_hint)
                ]
                if not z_meaningful:
                    z_meaningful = [ar for ar in z_raw if ar.get("article_count", 0) >= 2] or z_raw[:3]
                is_z_noisy = len(z_meaningful) >= 6
                if norm_hint:
                    if is_z_noisy:
                        z_filtered = [ar for ar in z_meaningful if normalize_media_name(ar.get("media", "")) == norm_hint]
                    else:
                        z_filtered = z_meaningful
                else:
                    if is_z_noisy:
                        st.warning(
                            f"동명이인 기자가 다수 매체({len(z_meaningful)}개)에서 확인되어 매체별 활동 목록으로 표시합니다. "
                            "'매체·이름 검색'에서 소속 언론사를 함께 입력하시면 해당 기자의 단일 프로필을 정확히 확인하실 수 있습니다."
                        )
                        df_z = pd.DataFrame([{
                            "활동 추적 기간": f"{r['first_date']} ~ {r['last_date']}" if r.get("first_date") else "-",
                            "성명": target_name,
                            "활동 언론사": r["media"],
                            "확인 기사 수": f"{r['article_count']}건",
                            "대표 기사": r["sample_url"],
                        } for r in z_meaningful])
                        render_centered_table(df_z, link_cols={"대표 기사"})
                        return
                    z_filtered = z_meaningful

                if not z_filtered:
                    st.info(f"'{media_hint} {target_name} 기자'로 확인된 작성 기사 이력이 없습니다.")
                    return

                z_chrono = sorted(
                    [ar for ar in z_filtered if ar.get("first_date")],
                    key=lambda x: str(x.get("first_date", "9999-99-99")),
                )
                if not z_chrono:
                    z_chrono = z_filtered
                latest_ar = sorted(
                    z_chrono,
                    key=lambda x: str(x.get("last_date") or x.get("first_date") or ""),
                )[-1]
                cur_m = norm_hint if (norm_hint and any(normalize_media_name(a["media"]) == norm_hint for a in z_chrono)) else latest_ar["media"]
                syn_first = min((str(a.get("first_date", ""))[:10] for a in z_chrono if a.get("first_date")), default="")
                syn_last = max((str(a.get("last_date") or a.get("first_date") or "")[:10] for a in z_chrono if a.get("last_date") or a.get("first_date")), default="")

                syn_timeline, syn_jc = build_article_activity_records(
                    name=target_name,
                    act_rows=z_chrono,
                    base_timeline=[],
                    primary_domain="일반",
                )
                syn_rep = {
                    "reporter_id": f"{target_name}_art_{cur_m[:3]}",
                    "name": target_name,
                    "email": "",
                    "current_media": cur_m,
                    "current_dept": "취재/보도",
                    "current_rank": "기자",
                    "first_seen": syn_first,
                    "last_seen": syn_last,
                    "display_label": f"{target_name} : {cur_m} 취재/보도 (기사 활동 확인)",
                }

                render_html(f"""
                <div class="topic-section-divider"></div>
                <div class="topic-section-header">
                    <div class="topic-title-wrapper">
                        <span class="topic-accent-bar" style="background-color: #2563EB;"></span>
                        <span class="topic-section-title">검색된 언론인 프로필</span>
                        <span class="badge badge-normal" style="font-size: 0.8rem; font-weight: 700; margin-left: 6px;">작성 기사 기반 확인</span>
                    </div>
                </div>
                """)
                st.caption(f"검색된 언론인: **{syn_rep['display_label']}** (공식 [인사] 미공시 기간의 실제 작성 기사를 기반으로 기간과 매체 이력을 구성했습니다)")

                df_syn_top = pd.DataFrame([{
                    "발령일자": r.get("pub_date", ""),
                    "언론사": normalize_media_name(r.get("media", "")),
                    "발령구분": r.get("action_type", "기사 활동 확인"),
                    "부서": r.get("dept", "취재/보도"),
                    "직급": r.get("rank_title", "기자"),
                    "성명": r.get("name", target_name),
                    "기사원문(링크주소)": r.get("article_url", "")
                } for r in syn_timeline])
                render_centered_table(df_syn_top, link_cols={"기사원문(링크주소)"})

                syn_enriched = {
                    "combined_timeline": syn_timeline,
                    "act_rows": z_chrono,
                    "raw_act_rows": z_raw,
                    "can_auto_merge_activity": True,
                    "is_homonym_noisy": is_z_noisy,
                    "is_sparse_history": False,
                    "act_state_key": zero_act_key,
                    "synthetic_jc": syn_jc,
                }
                render_single_reporter_profile(
                    syn_rep, syn_timeline, db, key_suffix=f"art_only_{target_name}", pre_enriched=syn_enriched
                )

            if search_mode == "매체·이름 검색" and st.session_state.get("filter_mn_media_val", ""):
                m_filter = st.session_state.get("filter_mn_media_val", "")
                other_reps = [r for r in db.search_reporters(name=clean_active) if not is_media_organization(r["name"]) and not is_excluded_department(r.get("current_dept", ""))]
                if other_reps:
                    render_search_completion_indicator(total_records=len(matched_records), total_reporters=len(other_reps), query_desc=active_name, media_name=m_filter, db=db)
                    other_medias = list(dict.fromkeys([r.get("current_media", "") for r in other_reps if r.get("current_media")]))
                    st.info(f"'{m_filter}' 소속의 '{active_name}' 기자 발령 기록은 확인되지 않았으나, 타 매체({', '.join(other_medias)}) 소속 기록({len(other_reps)}명)이 확인되어 안내합니다.")

                    render_html(f"""
                    <div class="topic-section-divider"></div>
                    <div class="topic-section-header">
                        <div class="topic-title-wrapper">
                            <span class="topic-accent-bar" style="background-color: #F59E0B;"></span>
                            <span class="topic-section-title">타 매체 소속 '{active_name}' 언론인 명단</span>
                            <span class="badge badge-transfer" style="font-size: 0.8rem; font-weight: 700; margin-left: 6px;">총 {len(other_reps)}명</span>
                        </div>
                    </div>
                    """)
                    other_timelines = {
                        r["reporter_id"]: db.get_reporter_timeline(r["reporter_id"], name=r.get("name", ""), media=r.get("current_media", ""))
                        for r in other_reps
                    }
                    df_other = pd.DataFrame([{
                        "활동 추적 기간": f"{str(r.get('first_seen', ''))[:7]} ~ {str(r.get('last_seen', ''))[:7]}" if r.get('first_seen') else "",
                        "성명": r.get("name", ""),
                        "소속 언론사": normalize_media_name(r.get("current_media", "")),
                        "현재 부서": r.get("current_dept", ""),
                        "직급": r.get("current_rank", ""),
                        "역대 소속 부서 (타부서 이력)": format_dept_journey_str(other_timelines.get(r.get("reporter_id"), [])),
                        "발령 기록": f"{len(other_timelines.get(r.get('reporter_id'), []))}건"
                    } for r in other_reps])
                    render_centered_table(df_other)

                    if len(other_reps) == 1:
                        o_rep = other_reps[0]
                        o_tl = other_timelines.get(o_rep["reporter_id"], [])
                        render_single_reporter_profile(o_rep, o_tl, db, key_suffix="other_0")
                    else:
                        o_options = [
                            f"{r['name']} ({normalize_media_name(r.get('current_media', ''))} · {r.get('current_dept', '') or '부서 미표기'} {r.get('current_rank', '') or ''} · 발령 {len(other_timelines.get(r['reporter_id'], []))}건)".strip()
                            for r in other_reps
                        ]
                        o_selected = st.radio(
                            "조회할 언론인 선택 (선택한 인물의 발령 내역과 프로필만 표시됩니다)",
                            options=o_options,
                            horizontal=True,
                            key="radio_other_reps_choice"
                        )
                        o_idx = o_options.index(o_selected)
                        o_rep = other_reps[o_idx]
                        o_tl = other_timelines.get(o_rep["reporter_id"], [])
                        render_single_reporter_profile(o_rep, o_tl, db, key_suffix=f"other_{o_idx}")
                else:
                    render_search_completion_indicator(total_records=0, total_reporters=0, query_desc=f"{m_filter} {active_name}".strip(), media_name=m_filter, db=db)
                    st.info(f"공식 [인사] 기사 아카이브에서 '{m_filter}' 소속 '{active_name}' 기자의 발령 기록을 찾지 못해, 실제 작성 기사 기반으로 기간과 소속 매체를 자동 조회합니다.")
                    _render_article_inferred_profile(clean_active, media_hint=m_filter)
            else:
                render_search_completion_indicator(total_records=0, total_reporters=0, query_desc=active_name)
                st.info(f"공식 [인사] 기사 아카이브에서 '{active_name}' 기자의 발령 기록을 찾지 못해, 실제 작성 기사 기반으로 기간과 소속 매체를 자동 조회합니다.")
                _render_article_inferred_profile(clean_active, media_hint="")

    # 매체·부서 검색 또는 기자 이름 미입력 상태의 매체 검색 처리
    elif (search_mode == "매체·부서 검색" and (st.session_state.get("filter_media_val") or st.session_state.get("filter_dept_val") or st.session_state.get("filter_rank_val"))) or is_composite_search:
        m_val = st.session_state.get("filter_media_val", "") if not is_composite_search else parsed.get("media", "")
        d_val = st.session_state.get("filter_dept_val", "") if not is_composite_search else parsed.get("dept", "")
        r_val = st.session_state.get("filter_rank_val", "") if not is_composite_search else parsed.get("rank", "")

        show_alt_fallback = False
        if not matched_records:
            target_kw = composite_title or " ".join(filter(None, [m_val, d_val, r_val]))
            if fallback_alt_records:
                alt_unique_preview = MediaDatabase.deduplicate_timeline_records(fallback_alt_records, window_days=60, sort_desc=True)
                alt_unique_preview = [r for r in alt_unique_preview if not is_excluded_department(r.get("dept", ""))]
                render_search_completion_indicator(total_records=0, total_reporters=0, query_desc=target_kw, media_name=m_val, db=db)
                st.info(
                    f"'{target_kw}' 조건에 부합하는 '{r_val}' 직급 발령 기록이 확인되지 않았습니다. "
                    f"(참고: '{fallback_alt_scope}' 기준 타 직급 발령 총 {len(alt_unique_preview)}건 보유)"
                )
                show_alt_fallback = st.checkbox(
                    f"'{fallback_alt_scope}' 타 직급 발령 내역({len(alt_unique_preview)}건) 대신 보기",
                    value=False,
                    key=f"chk_show_alt_fallback_{m_val}_{d_val}_{r_val}"
                )
                if show_alt_fallback:
                    matched_records = fallback_alt_records
                    filtered_reporters = fallback_alt_reporters
                    alt_search_note = f"'{fallback_alt_scope}' 기준 타 직급 포함 전체 발령 내역({len(alt_unique_preview)}건)을 표시합니다."
            else:
                render_search_completion_indicator(total_records=0, total_reporters=0, query_desc=target_kw, media_name=m_val, db=db)
                st.info(f"조건에 부합하는 온라인 인사 발령 기록(아카이브 전체 기간)을 찾지 못했습니다: '{target_kw}'")

        if matched_records:
            unique_matched = MediaDatabase.deduplicate_timeline_records(matched_records, window_days=60, sort_desc=True)
            unique_matched = [r for r in unique_matched if not is_excluded_department(r.get("dept", ""))]

            dept_all_unique = []
            if dept_all_records:
                dept_all_unique = MediaDatabase.deduplicate_timeline_records(dept_all_records, window_days=60, sort_desc=True)
                dept_all_unique = [r for r in dept_all_unique if not is_excluded_department(r.get("dept", ""))]

            show_dept_all = False
            if r_val and dept_all_unique and len(dept_all_unique) > len(unique_matched):
                d_all_dates = [str(r.get("pub_date", ""))[:10] for r in dept_all_unique if r.get("pub_date")]
                d_all_min = min(d_all_dates)[:7] if d_all_dates else ""
                d_all_max = max(d_all_dates)[:7] if d_all_dates else ""
                dep_label = f"{m_val} {d_val}".strip()
                if r_val.strip() == "기자":
                    st.info(
                        f"'{dep_label}' 부서의 '기자(평기자)' 직급 발령({len(unique_matched)}건) 외에도, "
                        f"최근 보직 인사(부장·차장·부국장 등)를 포함한 동일 부서 역대 전체 발령 총 {len(dept_all_unique)}건({d_all_min} ~ {d_all_max})이 아카이브에 보유되어 있습니다. "
                        f"(참고: 언론사 공식 [인사] 기사는 주로 부장·차장 등 보직 인사 위주로 보도됩니다.)"
                    )
                else:
                    st.info(
                        f"'{dep_label}' 부서의 '{r_val}' 직급 발령({len(unique_matched)}건) 외에도, "
                        f"과거 부서장/데스크(팀장, 차장대우 등)를 포함한 동일 부서 역대 발령 총 {len(dept_all_unique)}건({d_all_min} ~ {d_all_max})이 아카이브에 보유되어 있습니다."
                    )
                show_dept_all = st.checkbox(
                    f"'{d_val}' 부서 역대 전체 직급(팀장·차장 등 {len(dept_all_unique)}건) 함께 보기",
                    value=False,
                    key="chk_show_dept_all_ranks"
                )
                if show_dept_all:
                    unique_matched = dept_all_unique

            target_kw = composite_title or " ".join(filter(None, [m_val, d_val, r_val]))
            if not show_alt_fallback:
                render_search_completion_indicator(total_records=len(unique_matched), total_reporters=len(filtered_reporters), query_desc=target_kw, media_name=m_val, db=db)

            if alt_search_note:
                scope_lbl = fallback_alt_scope or f"{m_val} {d_val}".strip()
                section_title = f"{scope_lbl} 발령 명단 (타 직급 포함)".strip()
                st.info(alt_search_note)
            else:
                title_parts = []
                if m_val: title_parts.append(m_val)
                if d_val: title_parts.append(d_val)
                if r_val.strip() == "기자":
                    title_parts.append("역대 기자 (직급 미언급 포함)")
                elif r_val:
                    title_parts.append(f"역대 {r_val}")
                elif not r_val and (m_val or d_val):
                    title_parts.append("역대")
                title_parts.append("발령 명단")
                section_title = " ".join(title_parts)
            badge_title = f"아카이브 전체 기간 · 총 {len(unique_matched)}건"

            render_html(f"""
            <div class="topic-section-divider"></div>
            <div class="topic-section-header">
                <div class="topic-title-wrapper">
                    <span class="topic-accent-bar" style="background-color: #2563EB;"></span>
                    <span class="topic-section-title">{section_title}</span>
                    <span class="badge badge-transfer" style="font-size: 0.8rem; font-weight: 700; margin-left: 6px;">{badge_title}</span>
                </div>
            </div>
            """)

            # 4대 핵심 부서 인력 통계 KPI 카드
            unique_names = set(r.get("name") for r in unique_matched if r.get("name"))
            dates = [str(r.get("pub_date", ""))[:10] for r in unique_matched if r.get("pub_date")]
            d_min = min(dates)[:7] if dates else ""
            d_max = max(dates)[:7] if dates else ""
            promo_cnt = sum(1 for r in unique_matched if "승진" in r.get("action_type", ""))
            trans_cnt = sum(1 for r in unique_matched if any(k in r.get("action_type", "") for k in ["전보", "이동", "보임", "발령"]))

            # 언론사별 실제 아카이브 보유 기간 메타데이터 조회
            media_info = db.get_media_archive_info(m_val) if m_val else None
            if media_info and media_info.get("is_specific_media"):
                m_arch_min = media_info.get("min_year", "")
                m_arch_max = media_info.get("max_year", "")
                m_arch_count = media_info.get("count", 0)
                m_active_yrs = media_info.get("active_years", 0)
                is_filtered_subset = bool(d_val or r_val or (len(unique_matched) < m_arch_count))
                arch_card_title = "매체 아카이브 기간"
                arch_card_value = f"{m_arch_min} ~ {m_arch_max}년"
                yr_info = f"보유 {m_arch_count:,}건 · {m_active_yrs}개 연도" if m_active_yrs else f"보유 {m_arch_count:,}건"
                if is_filtered_subset and d_min and d_max:
                    arch_card_sub = f"{yr_info} | 검색: {d_min}~{d_max}"
                else:
                    arch_card_sub = yr_info
            else:
                arch_card_title = "검색 발령 발생 기간"
                arch_card_value = f"{d_min} ~ {d_max}" if (d_min and d_max) else "전체 기간"
                arch_card_sub = "통합 아카이브 (2000~2026) 대상 검색"

            kcol1, kcol2, kcol3, kcol4 = st.columns(4)
            with kcol1:
                render_html(f"""
                <div class="metric-card">
                    <div class="metric-label">역대 소속 언론인</div>
                    <div class="metric-value">{len(unique_names)}명</div>
                    <div class="metric-sub">발령 기준 고유 인물 수</div>
                </div>
                """)
            with kcol2:
                render_html(f"""
                <div class="metric-card">
                    <div class="metric-label">아카이브 총 발령 건수</div>
                    <div class="metric-value">{len(unique_matched)}건</div>
                    <div class="metric-sub">중복 병합 및 정규화 완료</div>
                </div>
                """)
            with kcol3:
                render_html(f"""
                <div class="metric-card">
                    <div class="metric-label">{arch_card_title}</div>
                    <div class="metric-value" style="font-size:1.35rem;">{arch_card_value}</div>
                    <div class="metric-sub" title="{arch_card_sub}">{arch_card_sub}</div>
                </div>
                """)
            with kcol4:
                render_html(f"""
                <div class="metric-card">
                    <div class="metric-label">승진 / 보직 이동</div>
                    <div class="metric-value">{promo_cnt} / {trans_cnt}건</div>
                    <div class="metric-sub">인사 변동 내역</div>
                </div>
                """)

            with st.expander("[안내] 언론사별 아카이브 추적 기간 및 수집 기준 안내"):
                st.markdown("""
                **왜 매체마다 아카이브 시작 연도가 다른가요?**
                1. **언론사별 창간·개국 연도**: 매체의 실제 설립 연도 이전에는 인사 발령 데이터가 물리적으로 존재하지 않습니다.
                   - 예: **뉴스1** (2011년 8월 창간), **종합편성채널 4사(JTBC·TV조선·채널A·MBN)** (2011년 12월 개국), **데일리안** (2004년 창간 / 2005년 최초 발령), **조선비즈** (2010년 5월 출범 / 2014년 독립 인사 분리), **딜사이트** (2018년 창간 / 2023년 분리).
                2. **디지털 뉴스룸 및 포털의 공식 인사 기사 전산화 시점**: 국내 주요 일간지 및 방송사는 지면 기사의 인터넷 전산화 및 포털 인사 기사 공식 송고가 체계화된 **2000년대 초반(대부분 2004~2006년)**부터 공식 인사 보도자료를 연속 누락 없이 전수 수집 및 관리하고 있습니다.
                3. **검색 조건 발령 발생 기간과의 구분**: 특정 부서나 직급(예: '건설부동산 부장')으로 검색했을 때 표시되는 일자 범위는 '해당 보직의 발령이 발생한 시점'이며, 매체 자체의 아카이브는 정상적으로 창간/전산화 이래 20년 이상 전 기간 보유 중입니다.
                4. **부서 승격 및 직급 체계 변화 (예: 팀장 ➔ 부장)**:
                   - 언론사에 따라 특정 분야를 과거에는 '팀' 단위(팀장, 차장대우)로 운영하다가 이후 '부'(부장)로 편제 승격 및 분리 신설하는 경우가 많습니다.
                   - 예: **데일리안**의 경우 건설·부동산 분야를 과거 **'생활경제부 건설부동산팀(팀장·차장대우)'**으로 운영(2019년 권이상 차장대우, 2020년 원나래 팀장·최동석 차장대우)하다가 **2025년 2월 '건설부동산부(부장)'로 분리 승격**되어 이홍석 부장이 초대 부장으로 보임되었습니다.
                   - 따라서 '부장' 직급으로 검색 시 2025년 발령만 조회되는 것이 실제 공식 직제 역사와 정확히 일치하며, 과거 팀장/차장 시절의 이력을 함께 보시려면 '부서 역대 전체 직급 함께 보기' 옵션을 활용하실 수 있습니다.
                """)

            def _resolve_display_rank(rec, search_rank):
                r_tit = rec.get("rank_title", "")
                raw_t = rec.get("raw_text", "")
                # 기사에 부장, 차장 등 관리직 언급이 없으면 모두 기자로 표기
                managerial = ["부장", "차장", "국장", "부국장", "팀장", "실장", "본부장", "대표", "사장", "주필", "논설", "위원", "에디터", "데스크"]
                if not r_tit or r_tit in ["기자", "평기자", "미표기", "수습기자"]:
                    return "기자"
                if search_rank.strip() == "기자" and not any(m in raw_t for m in managerial):
                    return "기자"
                if not any(m in r_tit for m in managerial) and not any(m in raw_t for m in managerial):
                    return "기자"
                return r_tit

            df_display = pd.DataFrame([{
                "발령일자": r.get("pub_date", ""),
                "언론사": normalize_media_name(r.get("media", "")),
                "발령구분": r.get("action_type", "발령"),
                "부서": r.get("dept", ""),
                "직급": _resolve_display_rank(r, r_val),
                "성명": r.get("name", ""),
                "기사원문(링크주소)": r.get("article_url", "")
            } for r in unique_matched[:5000]])
            render_centered_table(df_display, link_cols={"기사원문(링크주소)"})

            # 해당 부서 등록 언론인 전체 명단 및 프로필 상세 조회
            if filtered_reporters:
                filtered_reporters.sort(key=lambda x: str(x.get("last_seen", "")), reverse=True)
                kw_tag = r_val or d_val or m_val
                
                render_html(f"""
                <div class="topic-section-divider"></div>
                <div class="topic-section-header">
                    <div class="topic-title-wrapper">
                        <span class="topic-accent-bar" style="background-color: #4F46E5;"></span>
                        <span class="topic-section-title">소속 언론인 전체 명단</span>
                        <span class="badge badge-normal" style="font-size: 0.8rem; font-weight: 700; margin-left: 6px;">총 {len(filtered_reporters)}명</span>
                    </div>
                </div>
                """)

                dept_timelines = {
                    r["reporter_id"]: db.get_reporter_timeline(r["reporter_id"])
                    for r in filtered_reporters
                }

                df_dept_reps = pd.DataFrame([{
                    "활동 추적 기간": f"{str(r.get('first_seen', ''))[:7]} ~ {str(r.get('last_seen', ''))[:7]}" if r.get('first_seen') else "",
                    "성명": r.get("name", ""),
                    "소속 언론사": normalize_media_name(r.get("current_media", "")),
                    "현재 부서": r.get("current_dept", ""),
                    "직급": r.get("current_rank", ""),
                    "역대 소속 부서 (타부서 이력)": format_dept_journey_str(dept_timelines.get(r.get("reporter_id"), [])),
                    "발령 기록": f"{len(dept_timelines.get(r.get('reporter_id'), []))}건"
                } for r in filtered_reporters])
                render_centered_table(df_dept_reps)

                if len(filtered_reporters) > 1:
                    # 이름 목록 구성 (이름만 나열, 동명이인이 있을 경우에만 최소 식별 정보 병기)
                    name_counts = {}
                    for r in filtered_reporters:
                        nm = r.get("name", "").strip()
                        name_counts[nm] = name_counts.get(nm, 0) + 1

                    rep_name_labels = []
                    rep_label_to_id = {}
                    for idx, r in enumerate(filtered_reporters):
                        nm = r.get("name", "").strip()
                        if name_counts.get(nm, 1) > 1:
                            lbl = f"{nm} ({r.get('current_dept', '') or r.get('current_rank', '') or f'인물 {idx+1}'})"
                        else:
                            lbl = nm
                        if lbl in rep_label_to_id:
                            lbl = f"{lbl} (#{idx+1})"
                        rep_name_labels.append(lbl)
                        rep_label_to_id[lbl] = r["reporter_id"]

                    render_html('<div class="topic-section-divider"></div>')

                    # 검색 모드 선택과 동일한 가로 라디오 버튼 디자인 적용
                    radio_key = f"radio_dept_rep_{m_val}_{d_val}_{r_val}"
                    if len(filtered_reporters) <= 25:
                        selected_name_label = st.radio(
                            "언론인 선택",
                            options=rep_name_labels,
                            horizontal=True,
                            label_visibility="collapsed",
                            index=0,
                            key=radio_key
                        )
                    else:
                        selected_name_label = st.selectbox(
                            "언론인 선택",
                            options=rep_name_labels,
                            index=0,
                            key=f"sb_dept_rep_{m_val}_{d_val}_{r_val}"
                        )

                    sel_rep_id = rep_label_to_id.get(selected_name_label, filtered_reporters[0]["reporter_id"])
                    sel_rep = next((r for r in filtered_reporters if r["reporter_id"] == sel_rep_id), None) or db.get_reporter(sel_rep_id)
                    render_single_reporter_profile(sel_rep, dept_timelines.get(sel_rep_id, []), db, key_suffix=f"dept_choice_{sel_rep_id}")
                elif len(filtered_reporters) == 1:
                    rep_only = filtered_reporters[0]
                    render_single_reporter_profile(rep_only, dept_timelines.get(rep_only["reporter_id"], []), db, key_suffix="dept_single")

    elif search_mode == "매체·이름 검색" and (st.session_state.get("filter_mn_media_val") or st.session_state.get("filter_mn_name_val")):
        if not matched_records:
            st.info("조건에 부합하는 온라인 인사 발령 기록(아카이브 전체 기간)을 찾지 못했습니다.")
        else:
            unique_matched = MediaDatabase.deduplicate_timeline_records(matched_records, window_days=60, sort_desc=True)
            unique_matched = [r for r in unique_matched if not is_excluded_department(r.get("dept", ""))]
            mn_m = st.session_state.get("filter_mn_media_val", "")
            mn_n = st.session_state.get("filter_mn_name_val", "")
            mn_label = " ".join(filter(None, [mn_m, mn_n]))
            section_title = f"{mn_label} 발령 내역" if mn_label else "인사 소식"
            badge_title = f"아카이브 전체 기간 · 총 {len(unique_matched)}건"

            render_search_completion_indicator(total_records=len(unique_matched), total_reporters=len(unique_matched), query_desc=mn_label, media_name=mn_m, db=db)

            render_html(f"""
            <div class="topic-section-divider"></div>
            <div class="topic-section-header">
                <div class="topic-title-wrapper">
                    <span class="topic-accent-bar" style="background-color: #2563EB;"></span>
                    <span class="topic-section-title">{section_title}</span>
                    <span class="badge badge-transfer" style="font-size: 0.8rem; font-weight: 700; margin-left: 6px;">{badge_title}</span>
                </div>
            </div>
            """)

            # 4대 핵심 부서 인력 통계 KPI 카드
            unique_names = set(r.get("name") for r in unique_matched if r.get("name"))
            dates = [str(r.get("pub_date", ""))[:10] for r in unique_matched if r.get("pub_date")]
            d_min = min(dates)[:7] if dates else ""
            d_max = max(dates)[:7] if dates else ""
            promo_cnt = sum(1 for r in unique_matched if "승진" in r.get("action_type", ""))
            trans_cnt = sum(1 for r in unique_matched if any(k in r.get("action_type", "") for k in ["전보", "이동", "보임", "발령"]))

            # 언론사별 실제 아카이브 보유 기간 메타데이터 조회
            media_info = db.get_media_archive_info(mn_m) if mn_m else None
            if media_info and media_info.get("is_specific_media"):
                m_arch_min = media_info.get("min_year", "")
                m_arch_max = media_info.get("max_year", "")
                m_arch_count = media_info.get("count", 0)
                m_active_yrs = media_info.get("active_years", 0)
                is_filtered_subset = bool(mn_n or (len(unique_matched) < m_arch_count))
                arch_card_title = "매체 아카이브 기간"
                arch_card_value = f"{m_arch_min} ~ {m_arch_max}년"
                yr_info = f"보유 {m_arch_count:,}건 · {m_active_yrs}개 연도" if m_active_yrs else f"보유 {m_arch_count:,}건"
                if is_filtered_subset and d_min and d_max:
                    arch_card_sub = f"{yr_info} | 검색: {d_min}~{d_max}"
                else:
                    arch_card_sub = yr_info
            else:
                arch_card_title = "검색 발령 발생 기간"
                arch_card_value = f"{d_min} ~ {d_max}" if (d_min and d_max) else "전체 기간"
                arch_card_sub = "통합 아카이브 (2000~2026) 대상 검색"

            kcol1, kcol2, kcol3, kcol4 = st.columns(4)
            with kcol1:
                render_html(f"""
                <div class="metric-card">
                    <div class="metric-label">역대 소속 언론인</div>
                    <div class="metric-value">{len(unique_names)}명</div>
                    <div class="metric-sub">발령 기준 고유 인물 수</div>
                </div>
                """)
            with kcol2:
                render_html(f"""
                <div class="metric-card">
                    <div class="metric-label">아카이브 총 발령 건수</div>
                    <div class="metric-value">{len(unique_matched)}건</div>
                    <div class="metric-sub">중복 병합 및 정규화 완료</div>
                </div>
                """)
            with kcol3:
                render_html(f"""
                <div class="metric-card">
                    <div class="metric-label">{arch_card_title}</div>
                    <div class="metric-value" style="font-size:1.35rem;">{arch_card_value}</div>
                    <div class="metric-sub" title="{arch_card_sub}">{arch_card_sub}</div>
                </div>
                """)
            with kcol4:
                render_html(f"""
                <div class="metric-card">
                    <div class="metric-label">승진 / 보직 이동</div>
                    <div class="metric-value">{promo_cnt} / {trans_cnt}건</div>
                    <div class="metric-sub">인사 변동 내역</div>
                </div>
                """)

            with st.expander("[안내] 언론사별 아카이브 추적 기간 및 수집 기준 안내"):
                st.markdown("""
                **왜 매체마다 아카이브 시작 연도가 다른가요?**
                1. **언론사별 창간·개국 연도**: 매체의 실제 설립 연도 이전에는 인사 발령 데이터가 물리적으로 존재하지 않습니다.
                   - 예: **뉴스1** (2011년 8월 창간), **종합편성채널 4사(JTBC·TV조선·채널A·MBN)** (2011년 12월 개국), **데일리안** (2004년 창간 / 2005년 최초 발령), **조선비즈** (2010년 5월 출범 / 2014년 독립 인사 분리), **딜사이트** (2018년 창간 / 2023년 분리).
                2. **디지털 뉴스룸 및 포털의 공식 인사 기사 전산화 시점**: 국내 주요 일간지 및 방송사는 지면 기사의 인터넷 전산화 및 포털 인사 기사 공식 송고가 체계화된 **2000년대 초반(대부분 2004~2006년)**부터 공식 인사 보도자료를 연속 누락 없이 전수 수집 및 관리하고 있습니다.
                3. **검색 조건 발령 발생 기간과의 구분**: 특정 부서나 직급(예: '건설부동산 부장')으로 검색했을 때 표시되는 일자 범위는 '해당 보직의 발령이 발생한 시점'이며, 매체 자체의 아카이브는 정상적으로 창간/전산화 이래 20년 이상 전 기간 보유 중입니다.
                4. **부서 승격 및 직급 체계 변화 (예: 팀장 ➔ 부장)**:
                   - 언론사에 따라 특정 분야를 과거에는 '팀' 단위(팀장, 차장대우)로 운영하다가 이후 '부'(부장)로 편제 승격 및 분리 신설하는 경우가 많습니다.
                   - 예: **데일리안**의 경우 건설·부동산 분야를 과거 **'생활경제부 건설부동산팀(팀장·차장대우)'**으로 운영(2019년 권이상 차장대우, 2020년 원나래 팀장·최동석 차장대우)하다가 **2025년 2월 '건설부동산부(부장)'로 분리 승격**되어 이홍석 부장이 초대 부장으로 보임되었습니다.
                   - 따라서 '부장' 직급으로 검색 시 2025년 발령만 조회되는 것이 실제 공식 직제 역사와 정확히 일치하며, 과거 팀장/차장 시절의 이력을 함께 보시려면 '부서 역대 전체 직급 함께 보기' 옵션을 활용하실 수 있습니다.
                """)

            df_display = pd.DataFrame([{
                "발령일자": r.get("pub_date", ""),
                "언론사": normalize_media_name(r.get("media", "")),
                "발령구분": r.get("action_type", "발령"),
                "부서": r.get("dept", ""),
                "직급": r.get("rank_title", ""),
                "성명": r.get("name", ""),
                "기사원문(링크주소)": r.get("article_url", "")
            } for r in unique_matched[:5000]])
            render_centered_table(df_display, link_cols={"기사원문(링크주소)"})


# =========================================================================
# TAB 2: 인사 모니터링
# =========================================================================
with tab_monitoring:
    # 상단 컨트롤 바 (일자 선택, 검색창, 실시간 수집 버튼 — 라벨 제거 및 42px 수평 정렬)
    m_col_date, m_col_search, m_col_btn = st.columns([1.2, 1.8, 1.2], vertical_alignment="center")
    with m_col_date:
        today_date = (datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(hours=9)).date()
        selected_date = st.date_input("모니터링 일자", value=today_date, max_value=today_date, label_visibility="collapsed")
    with m_col_search:
        filter_kw = st.text_input("인사 소식 내 검색", placeholder="언론사명, 기자명, 부서명 검색", label_visibility="collapsed")
    with m_col_btn:
        refresh_clicked = st.button("새로고침", use_container_width=True, type="primary")

    if refresh_clicked:
        with st.spinner(""):
            nid = get_secret("naver_client_id", "")
            nsec = get_secret("naver_client_secret", "")
            res = OnlineNewsTracker.fetch_daily_personnel_news(
                target_date=str(selected_date),
                max_articles=25,
                client_id=nid,
                client_secret=nsec
            )
            st.session_state["upload_banner"] = res.get("message", "공식 [인사]/<인사> 기사 실시간 수집 및 정리가 완료되었습니다.")
            st.cache_data.clear()
            st.rerun()

    # 데이터 로드: 선택된 일자 우선 조회, 없으면 최근 전체 조회
    @st.cache_data(ttl=300)
    def get_cached_daily_summary(dt_str: str):
        return db.get_daily_personnel_summary(dt_str)

    date_str = str(selected_date)
    summary_data = get_cached_daily_summary(date_str)
    is_showing_fallback = False

    if summary_data["total_records"] == 0:
        # 당일 데이터가 아직 수집되지 않은 경우 최근 발령 데이터로 대체 표시
        summary_data = get_cached_daily_summary("")
        is_showing_fallback = True

    # [인사] 또는 <인사> 기사 중 언론사 인사소식만 엄격 필터링
    all_raw_recs = [
        r for r in summary_data["raw_records"] 
        if is_media_organization(r.get("media", "")) and (not r.get("article_title") or is_personnel_article_title(r.get("article_title", "")))
    ]
    media_news_list = []
    for mn in summary_data["media_news"]:
        if not is_media_organization(mn.get("media", "")):
            continue
        valid_recs = [
            r for r in mn.get("records", []) 
            if is_media_organization(r.get("media", "")) and (not r.get("article_title") or is_personnel_article_title(r.get("article_title", "")))
        ]
        valid_recs = MediaDatabase.deduplicate_timeline_records(valid_recs, window_days=30, sort_desc=True)
        if valid_recs:
            by_act = {}
            for r in valid_recs:
                act = r.get("action_type", "발령")
                if act not in by_act:
                    by_act[act] = []
                by_act[act].append(r)
            mn_copy = dict(mn)
            mn_copy["records"] = valid_recs
            mn_copy["by_action"] = by_act
            media_news_list.append(mn_copy)

    # 키워드 필터링 적용 (언론사명, 기자명, 부서명)
    if filter_kw.strip():
        kw = filter_kw.strip().lower()
        filtered_media_news = []
        filtered_recs = []
        for mn in media_news_list:
            matched_records = [
                r for r in mn["records"]
                if kw in r.get("media", "").lower() or kw in r.get("name", "").lower() or kw in r.get("dept", "").lower() or kw in r.get("rank_title", "").lower()
            ]
            if matched_records or kw in mn.get("media", "").lower():
                recs_to_use = matched_records if matched_records else mn["records"]
                by_act = {}
                for r in recs_to_use:
                    act = r.get("action_type", "발령")
                    if act not in by_act:
                        by_act[act] = []
                    by_act[act].append(r)
                filtered_media_news.append({
                    "media": mn["media"],
                    "records": recs_to_use,
                    "by_action": by_act,
                    "latest_date": mn.get("latest_date", ""),
                    "article_title": mn.get("article_title", ""),
                    "article_url": mn.get("article_url", "")
                })
                filtered_recs.extend(recs_to_use)
        media_news_list = filtered_media_news
        all_raw_recs = filtered_recs

    # 상단 4대 핵심 모니터링 KPI 카드
    total_recs_count = len(all_raw_recs)
    total_media_count = len(media_news_list)
    promotions_count = sum(1 for r in all_raw_recs if "승진" in r.get("action_type", ""))
    transfers_count = sum(1 for r in all_raw_recs if any(k in r.get("action_type", "") for k in ["전보", "보임", "보직"]))
    
    # 최근 감지된 이직 건수 (탭 전환 및 라디오 변경 시 불필요한 DB 재조회 방지용 캐싱)
    @st.cache_data(ttl=300)
    def get_cached_recent_job_changes(seed_sig: str):
        return db.get_job_changes(limit=10)

    job_changes = get_cached_recent_job_changes(_seed_sig)
    job_changes_count = len(job_changes)

    date_display_text = date_str if not is_showing_fallback else f"최근 수집"

    mcol1, mcol2, mcol3, mcol4 = st.columns(4)
    with mcol1:
        render_html(f"""
        <div class="metric-card">
            <div class="metric-label">모니터링 기준 일자</div>
            <div class="metric-value">{date_display_text}</div>
            <div class="metric-sub">공식 인사 기사 모니터링</div>
        </div>
        """)
    with mcol2:
        render_html(f"""
        <div class="metric-card">
            <div class="metric-label">발령 언론사 수</div>
            <div class="metric-value">{total_media_count}개사</div>
            <div class="metric-sub">주요 신문·방송·통신</div>
        </div>
        """)
    with mcol3:
        render_html(f"""
        <div class="metric-card">
            <div class="metric-label">총 발령 인원</div>
            <div class="metric-value">{total_recs_count}명</div>
            <div class="metric-sub">승진 {promotions_count}건 · 전보/보임 {transfers_count}건</div>
        </div>
        """)
    with mcol4:
        render_html(f"""
        <div class="metric-card">
            <div class="metric-label">매체 간 이직 탐지</div>
            <div class="metric-value">{job_changes_count}건</div>
            <div class="metric-sub">최근 매체 이동 감지</div>
        </div>
        """)

    if not media_news_list:
        st.warning("표시할 [인사]/<인사> 공식 인사 소식이 없습니다. 상단 '새로고침' 버튼을 눌러 온라인 기사에서 발령 명단을 수집하세요.")
    else:
        render_html("""
        <div class="topic-section-header">
            <div class="topic-title-wrapper">
                <span class="topic-accent-bar" style="background-color: #2563EB;"></span>
                <span class="topic-section-title">언론사별 인사 소식 정리</span>
            </div>
        </div>
        """)

        for mn in media_news_list:
            m_name = normalize_media_name(mn["media"])
            m_recs = mn["records"]
            m_by_act = mn.get("by_action", {})
            m_date = mn.get("latest_date", "")
            art_title = mn.get("article_title", "")
            art_url = mn.get("article_url", "")

            # 기사 원문 링크
            art_link_html = ""
            if art_url:
                art_link_html = f'<div style="margin-top:6px;"><a href="{art_url}" target="_blank" style="font-size:0.85rem; font-weight:600; color:#2563EB; text-decoration:underline;">기사 원문: {art_title or (m_name + " 인사")}</a></div>'
            elif art_title:
                art_link_html = f'<div style="margin-top:6px; font-size:0.85rem; color:#475569;">기사 제목: <b>{art_title}</b></div>'

            # 발령 구분별 요약 렌더링
            actions_html = '<div style="margin-top:12px; display:flex; flex-direction:column; gap:8px;">'
            for act_name, act_list in m_by_act.items():
                if "승진" in act_name:
                    badge_style = "background:#DCFCE7; color:#15803D; border:1px solid #BBF7D0;"
                elif "전보" in act_name or "보직" in act_name or "보임" in act_name:
                    badge_style = "background:#DBEAFE; color:#1D4ED8; border:1px solid #BFDBFE;"
                else:
                    badge_style = "background:#F1F5F9; color:#334155; border:1px solid #E2E8F0;"

                people_text_list = []
                for r in act_list:
                    d = r.get("dept", "").strip()
                    rt = r.get("rank_title", "").strip()
                    n = r.get("name", "").strip()
                    dept_str = f"{d} " if d and d != "본사" else ""
                    people_text_list.append(f"<b>{n}</b> ({dept_str}{rt})")

                actions_html += f"""
                <div style="font-size:0.92rem; line-height:1.6; background:#F8FAFC; padding:8px 12px; border-radius:6px; border:1px solid #F1F5F9;">
                    <span style="display:inline-block; padding:2px 8px; border-radius:4px; font-size:0.8rem; font-weight:700; margin-right:8px; {badge_style}">{act_name}</span>
                    <span style="color:#1E293B;">{", ".join(people_text_list)}</span>
                </div>
                """
            actions_html += '</div>'

            render_html(f"""
            <div style="background:#FFFFFF; border:1px solid #E2E8F0; border-radius:10px; padding:18px 20px; margin-bottom:14px; box-shadow:0 1px 3px rgba(0,0,0,0.03);">
                <div style="display:flex; justify-content:space-between; align-items:center; flex-wrap:wrap; gap:8px;">
                    <div>
                        <span style="font-size:1.2rem; font-weight:800; color:#0F172A;">{m_name}</span>
                        <span style="margin-left:8px; font-size:0.82rem; font-weight:700; background:#E2E8F0; color:#334155; padding:3px 8px; border-radius:12px;">발령 {len(m_recs)}명</span>
                    </div>
                    <div style="font-size:0.85rem; color:#64748B; font-weight:600;">
                        발령 일자: {m_date}
                    </div>
                </div>
                {art_link_html}
                {actions_html}
            </div>
            """)

        # 전체 명단 표 & 다운로드
        render_html('<div class="topic-section-divider"></div>')
        render_html("""
        <div class="topic-section-header">
            <div class="topic-title-wrapper">
                <span class="topic-accent-bar" style="background-color: #2563EB;"></span>
                <span class="topic-section-title">인사 소식</span>
                <span class="badge badge-transfer" style="font-size: 0.8rem; font-weight: 700; margin-left: 6px;">전체 명단</span>
            </div>
        </div>
        """)
        
        unique_raw_recs = MediaDatabase.deduplicate_timeline_records(all_raw_recs, window_days=30, sort_desc=True)
        unique_raw_recs = [r for r in unique_raw_recs if not is_excluded_department(r.get("dept", ""))]
        table_rows = []
        for r in unique_raw_recs:
            table_rows.append({
                "발령일자": r.get("pub_date", ""),
                "언론사": normalize_media_name(r.get("media", "")),
                "발령구분": r.get("action_type", "발령"),
                "부서": r.get("dept", ""),
                "직급": r.get("rank_title", ""),
                "성명": r.get("name", ""),
                "기사원문(링크주소)": r.get("article_url", "")
            })
        
        if table_rows:
            df_table = pd.DataFrame(table_rows)
            render_centered_table(df_table, link_cols={"기사원문(링크주소)"})

            # 엑셀 다운로드
            dl_buf = io.BytesIO()
            with pd.ExcelWriter(dl_buf, engine="openpyxl") as writer:
                df_table.to_excel(writer, sheet_name="인사소식", index=False)
            
            st.download_button(
                "인사 소식 엑셀 다운로드",
                data=dl_buf.getvalue(),
                file_name=f"{date_str}_언론사인사소식.xlsx",
                mime="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                use_container_width=True,
                key="btn_dl_daily"
            )

        # 이직 모니터링 특이사항
        if job_changes:
            render_html('<div class="topic-section-divider"></div>')
            render_html("""
            <div class="topic-section-header">
                <div class="topic-title-wrapper">
                    <span class="topic-accent-bar" style="background-color: #8B5CF6;"></span>
                    <span class="topic-section-title">최근 매체 간 이직 모니터링</span>
                    <span class="badge badge-jobchange" style="font-size: 0.8rem; font-weight: 700; margin-left: 6px;">자동 감지</span>
                </div>
            </div>
            """)
            st.caption("인사 리스트를 기반으로 자동 감지된 매체 이동 내역입니다.")

            for jc in job_changes[:5]:
                render_html(f"""
                <div class="jobchange-card">
                    <div style="display: flex; justify-content: space-between; align-items: center; margin-bottom: 6px;">
                        <div style="font-size: 1.1rem; font-weight: 800; color: #0F172A;">
                            <span style="color: #475569;">이직</span> {jc['name']} 기자
                        </div>
                        <div style="font-size: 0.82rem; color: #64748B; font-weight: 600;">
                            발령일: {jc['to_date']} : 이전 발령 후 {jc['days_gap']}일 경과
                        </div>
                    </div>
                    <div style="font-size: 1rem; font-weight: 700; color: #1E293B; margin: 6px 0;">
                        <span style="color: #64748B;">{jc['from_media']} {jc['from_dept']}</span> {jc['from_rank']}
                        &nbsp;➔&nbsp;
                        <span style="color: #0F172A;">{jc['to_media']} {jc['to_dept']}</span> {jc['to_rank']}
                    </div>
                    <div style="font-size: 0.82rem; color: #475569; display: flex; gap: 8px; align-items: center; margin-top: 6px;">
                        <span class="badge badge-normal">신뢰도: {jc['confidence_score']}점</span>
                        <span>탐지 근거: <b>{jc['detected_reason']}</b></span>
                    </div>
                </div>
                """)


# =========================================================================
# TAB 3: 업로드 (이미지 · PDF · 텍스트 · 표 통합)
# =========================================================================
with tab_upload:
    # 직전 업로드 완료 배너 표시
    if st.session_state.get("tab3_save_summary"):
        st.success(st.session_state["tab3_save_summary"])
        if st.session_state.get("tab3_github_note"):
            st.info(st.session_state["tab3_github_note"])

    today_kst_up = (datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(hours=9)).date()
    up_ver = st.session_state.get("up_form_reset_ver", 0)
    up_file_ver = st.session_state.get("up_file_reset_ver", 0)

    def _reset_upload_tab():
        st.session_state["up_form_reset_ver"] = st.session_state.get("up_form_reset_ver", 0) + 1
        st.session_state["up_file_reset_ver"] = st.session_state.get("up_file_reset_ver", 0) + 1
        for _k in (
            "up_media_default",
            "up_preview_rows",
            "up_raw_text_buffer",
            "up_engines_used",
            "up_warnings",
            "tab3_save_summary",
            "tab3_github_note",
        ):
            st.session_state.pop(_k, None)

    def _clear_uploaded_files():
        st.session_state["up_file_reset_ver"] = st.session_state.get("up_file_reset_ver", 0) + 1

    # 입력 영역 전체를 가로 50% 폭으로 가운데 정렬 배치
    _, up_form_col, _ = st.columns([1, 2, 1])
    with up_form_col:
        # Row 1: 언론사명 · 발령일자 · 추출 · 초기화 (동일 42px 높이·수평 정렬)
        up_c1, up_c2, up_c3, up_c4 = st.columns([2.1, 1.55, 1.0, 0.8], vertical_alignment="center")
        with up_c1:
            up_media_default = st.text_input(
                "언론사명",
                value=st.session_state.get("up_media_default", ""),
                placeholder="언론사명",
                key=f"input_up_media_default_{up_ver}",
                label_visibility="collapsed",
            )
        with up_c2:
            up_date_default = st.date_input(
                "발령일자",
                value=today_kst_up,
                key=f"input_up_date_default_{up_ver}",
                label_visibility="collapsed",
            )
        with up_c3:
            btn_extract = st.button(
                "추출",
                type="primary",
                use_container_width=True,
                key="btn_up_extract",
            )
        with up_c4:
            st.button(
                "초기화",
                type="secondary",
                use_container_width=True,
                key="btn_up_reset_form",
                on_click=_reset_upload_tab,
            )

        up_action_default = "전보"
        use_doc_date = False

        # Row 2: 텍스트 입력 박스
        pasted_text = st.text_area(
            "DB업로드 원문 입력",
            height=230,
            placeholder="",
            key=f"up_pasted_text_{up_ver}",
            label_visibility="collapsed",
        )

        # Row 3: 하단 와이드 드래그&드롭 파일 업로더 바 (좌측 [파일] · 중앙 파일목록 · 우측 [×])
        with st.container(key="upload_dropzone_bar"):
            up_f_col, up_x_col = st.columns([11.0, 1.0], vertical_alignment="center")
            with up_f_col:
                uploaded_files = st.file_uploader(
                    "파일",
                    type=["png", "jpg", "jpeg", "webp", "bmp", "pdf", "txt", "csv", "xlsx", "xls"],
                    accept_multiple_files=True,
                    key=f"up_multi_files_{up_ver}_{up_file_ver}",
                    label_visibility="collapsed",
                )
            with up_x_col:
                if uploaded_files:
                    st.button(
                        "×",
                        key="btn_up_clear_files",
                        on_click=_clear_uploaded_files,
                        help="첨부 파일 비우기",
                    )

        # 첨부 이미지 미리보기 (이미지 파일 첨부 시에만 표시)
        if uploaded_files:
            img_files = [
                f for f in uploaded_files
                if os.path.splitext(f.name.lower())[1] in (".png", ".jpg", ".jpeg", ".webp", ".bmp")
            ]
            if img_files:
                with st.expander(f"첨부 이미지 미리보기 ({len(img_files)}장)", expanded=False):
                    for img_f in img_files:
                        st.image(img_f.getvalue(), caption=img_f.name, use_container_width=True)

        # 시크릿이 설정되어 있을 경우 백그라운드 자동 연동 (UI 노출 불필요)
        effective_gemini_key = (get_secret("GEMINI_API_KEY", "") or os.environ.get("GEMINI_API_KEY", "")).strip()
        effective_gh_token = (get_secret("GITHUB_TOKEN", "") or os.environ.get("GITHUB_TOKEN", "")).strip()
        sync_to_gh = bool(effective_gh_token)

    if btn_extract:
        st.session_state["tab3_save_summary"] = ""
        st.session_state["tab3_github_note"] = ""
        if not uploaded_files and not (pasted_text or "").strip():
            st.warning("파일(이미지·PDF·TXT·CSV·Excel)을 업로드하거나 텍스트를 입력해 주세요.")
        else:
            date_arg = "" if use_doc_date else up_date_default.strftime("%Y-%m-%d")
            media_arg = up_media_default.strip()
            all_extracted: List[Dict[str, Any]] = []
            raw_chunks: List[str] = []
            engines_used: List[str] = []
            all_warnings: List[str] = []

            with st.spinner("업로드 자료를 분석하고 인사 항목을 구조화하는 중..."):
                # 1) 파일 처리
                for f_obj in (uploaded_files or []):
                    fname = f_obj.name
                    ext = os.path.splitext(fname.lower())[1]
                    f_bytes = f_obj.getvalue()
                    try:
                        if ext in (".png", ".jpg", ".jpeg", ".webp", ".bmp"):
                            res = extract_from_image(
                                f_bytes,
                                fname,
                                default_media=media_arg,
                                default_date=date_arg,
                                default_action=up_action_default,
                                gemini_api_key=effective_gemini_key,
                            )
                        elif ext == ".pdf":
                            res = extract_from_pdf(
                                f_bytes,
                                fname,
                                default_media=media_arg,
                                default_date=date_arg,
                                default_action=up_action_default,
                                gemini_api_key=effective_gemini_key,
                            )
                        elif ext in (".csv", ".xlsx", ".xls"):
                            res = extract_from_tabular(
                                f_bytes,
                                fname,
                                default_media=media_arg,
                                default_date=date_arg or up_date_default.strftime("%Y-%m-%d"),
                                default_action=up_action_default,
                            )
                        else:
                            # .txt 등 텍스트 파일
                            txt_decoded = ""
                            for enc in ("utf-8-sig", "utf-8", "cp949", "euc-kr"):
                                try:
                                    txt_decoded = f_bytes.decode(enc)
                                    break
                                except Exception:
                                    continue
                            recs = parse_personnel_text(
                                txt_decoded,
                                default_media=media_arg,
                                default_date=date_arg,
                                default_action=up_action_default,
                            )
                            res = {
                                "records": recs,
                                "raw_text": txt_decoded,
                                "engine": "텍스트 파일 파서",
                                "warnings": [] if recs else [f"{fname}: 인사 항목을 자동 인식하지 못했습니다."],
                            }

                        all_extracted.extend(res.get("records", []))
                        if res.get("raw_text"):
                            raw_chunks.append(f"[{fname}]\n{res['raw_text']}")
                        if res.get("engine"):
                            engines_used.append(f"{fname}: {res['engine']}")
                        all_warnings.extend(res.get("warnings", []))
                    except Exception as e:
                        all_warnings.append(f"{fname} 처리 오류: {e}")

                # 2) 직접 붙여넣은 텍스트 처리
                if (pasted_text or "").strip():
                    recs_txt = parse_personnel_text(
                        pasted_text,
                        default_media=media_arg,
                        default_date=date_arg,
                        default_action=up_action_default,
                    )
                    all_extracted.extend(recs_txt)
                    raw_chunks.append(f"[직접 입력 텍스트]\n{pasted_text.strip()}")
                    engines_used.append("직접 입력 텍스트 파서")
                    if not recs_txt:
                        all_warnings.append("직접 입력한 텍스트에서 인사 항목을 자동 추출하지 못했습니다. 아래 표에서 직접 행을 추가하거나 형식을 보정해 주세요.")

            # 추출 결과를 세션 상태에 저장
            st.session_state["up_preview_rows"] = all_extracted
            st.session_state["up_raw_text_buffer"] = "\n\n".join(raw_chunks)
            st.session_state["up_engines_used"] = engines_used
            st.session_state["up_warnings"] = all_warnings
            st.session_state["up_editor_version"] = st.session_state.get("up_editor_version", 0) + 1

    # Step 3: 추출 결과 검수 및 DB 적재 UI
    has_preview = (
        "up_preview_rows" in st.session_state
        and (
            bool(st.session_state.get("up_preview_rows"))
            or bool(st.session_state.get("up_raw_text_buffer"))
            or bool(st.session_state.get("up_warnings"))
        )
    )
    if has_preview:
        render_html('<div class="topic-section-divider"></div>')
        render_html("""
        <div class="topic-section-header">
            <div class="topic-title-wrapper">
                <span class="topic-accent-bar" style="background-color: #10B981;"></span>
                <span class="topic-section-title">추출 결과 검수 및 DB 적재</span>
            </div>
        </div>
        """)

        engines_info = st.session_state.get("up_engines_used") or []
        if engines_info:
            st.caption("사용된 추출 엔진: " + " · ".join(engines_info))

        for w_msg in (st.session_state.get("up_warnings") or []):
            st.warning(w_msg)

        preview_rows = st.session_state.get("up_preview_rows") or []
        default_dt_str = up_date_default.strftime("%Y-%m-%d")
        default_med_str = up_media_default.strip()
        if preview_rows:
            df_edit_src = pd.DataFrame(
                [
                    {
                        "적재": bool(r.get("selected", True)),
                        "발령일자": r.get("pub_date", default_dt_str),
                        "언론사": r.get("media", default_med_str),
                        "성명": r.get("name", ""),
                        "부서": r.get("dept", ""),
                        "직급": r.get("rank_title", "기자"),
                        "발령구분": r.get("action_type", up_action_default),
                        "비고": r.get("note", ""),
                    }
                    for r in preview_rows
                ]
            )
        else:
            df_edit_src = pd.DataFrame(
                [
                    {
                        "적재": True,
                        "발령일자": default_dt_str,
                        "언론사": default_med_str,
                        "성명": "",
                        "부서": "",
                        "직급": "기자",
                        "발령구분": up_action_default,
                        "비고": "",
                    }
                ]
            )

        last_med_default = (
            str(df_edit_src["언론사"].iloc[-1]).strip()
            if len(df_edit_src) > 0 and str(df_edit_src["언론사"].iloc[-1]).strip()
            else default_med_str
        )
        last_dt_default = (
            str(df_edit_src["발령일자"].iloc[-1]).strip()
            if len(df_edit_src) > 0 and str(df_edit_src["발령일자"].iloc[-1]).strip()
            else default_dt_str
        )

        st.caption("표의 셀을 더블클릭해 직접 수정하거나, 표 하단(+) 또는 '행 추가' 버튼으로 인원을 추가할 수 있습니다.")
        edited_df = st.data_editor(
            df_edit_src,
            use_container_width=True,
            num_rows="dynamic",
            hide_index=True,
            column_config={
                "적재": st.column_config.CheckboxColumn("적재", default=True, width="small"),
                "발령일자": st.column_config.TextColumn("발령일자", default=last_dt_default, width="small"),
                "언론사": st.column_config.TextColumn("언론사", default=last_med_default, width="medium"),
                "성명": st.column_config.TextColumn("성명", default="", width="small"),
                "부서": st.column_config.TextColumn("부서", default="", width="medium"),
                "직급": st.column_config.TextColumn("직급", default="기자", width="medium"),
                "발령구분": st.column_config.TextColumn("발령구분", default=up_action_default, width="small"),
                "비고": st.column_config.TextColumn("비고", default="", width="large"),
            },
            key=f"up_data_editor_{st.session_state.get('up_editor_version', 0)}",
        )

        save_c0, save_c1, save_c2, save_c3 = st.columns([0.9, 2.0, 1.1, 0.9])
        with save_c0:
            if st.button("행 추가", type="secondary", use_container_width=True, key="btn_up_add_row"):
                preserved = []
                for _, erow in edited_df.iterrows():
                    preserved.append(
                        {
                            "selected": bool(erow.get("적재", True)),
                            "pub_date": str(erow.get("발령일자") or last_dt_default).strip(),
                            "media": str(erow.get("언론사") or last_med_default).strip(),
                            "name": str(erow.get("성명") or "").strip(),
                            "dept": str(erow.get("부서") or "").strip(),
                            "rank_title": str(erow.get("직급") or "기자").strip(),
                            "action_type": str(erow.get("발령구분") or up_action_default).strip(),
                            "note": str(erow.get("비고") or "").strip(),
                        }
                    )
                new_dt = preserved[-1]["pub_date"] if preserved and preserved[-1]["pub_date"] else default_dt_str
                new_med = preserved[-1]["media"] if preserved and preserved[-1]["media"] else default_med_str
                preserved.append(
                    {
                        "selected": True,
                        "pub_date": new_dt,
                        "media": new_med,
                        "name": "",
                        "dept": "",
                        "rank_title": "기자",
                        "action_type": up_action_default,
                        "note": "",
                    }
                )
                st.session_state["up_preview_rows"] = preserved
                st.session_state["up_editor_version"] = st.session_state.get("up_editor_version", 0) + 1
                st.rerun()
        with save_c1:
            btn_commit_db = st.button(
                "선택 항목 데이터베이스에 적재",
                type="primary",
                use_container_width=True,
                key="btn_up_commit_db",
            )
        with save_c2:
            # 검수 표 엑셀 다운로드
            xl_out = io.BytesIO()
            with pd.ExcelWriter(xl_out, engine="openpyxl") as writer:
                edited_df.drop(columns=["적재"], errors="ignore").to_excel(
                    writer, sheet_name="업로드인사", index=False
                )
            st.download_button(
                "검수 표 엑셀 다운로드",
                data=xl_out.getvalue(),
                file_name=f"{up_date_default.strftime('%Y-%m-%d')}_업로드인사.xlsx",
                mime="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                use_container_width=True,
                key="btn_up_dl_excel",
            )
        with save_c3:
            if st.button("미리보기 초기화", use_container_width=True, key="btn_up_clear"):
                st.session_state.pop("up_preview_rows", None)
                st.session_state.pop("up_raw_text_buffer", None)
                st.session_state.pop("up_engines_used", None)
                st.session_state.pop("up_warnings", None)
                st.session_state.pop("tab3_save_summary", None)
                st.session_state.pop("tab3_github_note", None)
                st.rerun()

        if btn_commit_db:
            valid_rows: List[Dict[str, str]] = []
            missing_media = 0
            for _, row in edited_df.iterrows():
                if not bool(row.get("적재", True)):
                    continue
                nm = str(row.get("성명") or "").strip()
                med = str(row.get("언론사") or "").strip() or up_media_default.strip()
                dt = str(row.get("발령일자") or "").strip() or up_date_default.strftime("%Y-%m-%d")
                if not nm:
                    continue
                if not med:
                    missing_media += 1
                    continue
                valid_rows.append(
                    {
                        "pub_date": dt,
                        "media": med,
                        "name": nm,
                        "dept": str(row.get("부서") or "").strip(),
                        "rank_title": str(row.get("직급") or "기자").strip() or "기자",
                        "action_type": str(row.get("발령구분") or up_action_default).strip() or up_action_default,
                        "note": str(row.get("비고") or "").strip(),
                    }
                )

            if missing_media > 0:
                st.error(f"언론사명이 비어 있는 행이 {missing_media}건 있습니다. 상단 '언론사명' 또는 표의 '언론사' 칸을 입력해 주세요.")
            elif not valid_rows:
                st.warning("적재할 유효한 항목(성명·언론사 포함)이 없습니다.")
            else:
                with st.spinner(f"{len(valid_rows)}건의 인사 데이터를 DB에 적재하고 시드를 동기화하는 중..."):
                    res_save = save_uploaded_records(db, valid_rows)
                    get_cached_stats.clear()

                    gh_note = ""
                    if sync_to_gh and effective_gh_token and res_save["inserted"] > 0:
                        seed_file_path = str(Path(__file__).parent / "data" / "archive_seed.json.gz")
                        ok_gh, msg_gh = sync_seed_to_github(
                            seed_file_path,
                            effective_gh_token,
                            commit_message=f"data: upload {res_save['inserted']} personnel records via Shift app",
                        )
                        gh_note = msg_gh if ok_gh else f"로컬 적재는 완료되었으나 GitHub 동기화 실패: {msg_gh}"

                    st.session_state["tab3_save_summary"] = (
                        f"DB 적재 완료 · 신규 반영 {res_save['inserted']}건 "
                        f"(기존 인물 연계 {res_save['reused_ids']}명 · 신규 인물 {res_save['created_ids']}명 · 중복 건너뜀 {res_save['skipped_dup']}건) "
                        f"→ 누적 {res_save['stats']['reporters']:,}명 / {res_save['stats']['records']:,}건"
                    )
                    st.session_state["tab3_github_note"] = gh_note
                    st.session_state.pop("up_preview_rows", None)
                    st.session_state.pop("up_raw_text_buffer", None)
                    st.session_state.pop("up_engines_used", None)
                    st.session_state.pop("up_warnings", None)
                    st.rerun()


