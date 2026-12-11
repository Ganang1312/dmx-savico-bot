import os
import hmac
import hashlib
import json
import collections
import math
import threading
import time
import urllib.parse
import requests
from datetime import datetime, date
import pytz
from dateutil.relativedelta import relativedelta
import re

from flask import Flask, request, abort, jsonify, Response
from linebot import (
    LineBotApi, WebhookHandler
)
from linebot.exceptions import InvalidSignatureError
from linebot.models import (
    MessageEvent, TextMessage, TextSendMessage, FlexSendMessage, PostbackEvent
)

# --- IMPORT ---
from config import (
    CLIENT, SHEET_NAME, WORKSHEET_NAME_USERS, WORKSHEET_NAME,
    WORKSHEET_TRACKER_NAME, WORKSHEET_SCHEDULES_NAME,
    get_spreadsheet, MAIN_CHECKLIST_GROUP_ID, is_kho_checklist_group,
    get_cached_values, get_cached_records, set_cached_values,
    run_bg_sheet_task, get_liff_url,
    WORKSHEET_BOT_STATE_NAME, get_bot_health_stats, sync_table_to_sheet_bg
, build_postback_data)
from schedule_handler import send_daily_schedule
from flex_handler import (
    TASKS,
    initialize_daily_tasks, generate_checklist_flex, get_tasks_status_from_sheet,
    update_shift_task_status, get_adhoc_tasks_for_group_today,
    add_adhoc_tasks, generate_adhoc_flex, update_adhoc_task_status,
    add_all_adhoc_tasks, generate_all_adhoc_flex, register_group_member,
    add_multi_adhoc_tasks, generate_multi_adhoc_flex,
    find_latest_task_token, cancel_task_group, find_task_token_by_stt, delete_single_adhoc_task_row,
    get_active_group_checklist_shift, generate_combined_work_flex, generate_today_adhoc_flex,
    send_initial_checklist, get_checklist_message,
    is_work_command, parse_work_command, plan_assignments, resolve_mentions
)
from meal_handler import (
    generate_meal_flex, update_meal_status, get_task_roster,
    sync_meal_sheet, get_vietnamese_day_of_week
)
from vesinh_handler import (
    generate_vesinh_flex, update_vesinh_status,
    get_current_vesinh_session, sync_vesinh_sheet
)
from dmx_flex_messages import (
    trigger_adhoc_scrape, check_scrape_status,
    build_luyke_flex, build_nhanvien_flex,
    build_help_commands_flex, build_realtime_messages,
    build_realtime_staff_detail_messages,
    build_custom_groups_messages,
    get_realtime_snapshot_for_ops, build_dayso_flex,
    build_personal_kpi_flex, build_chotca_flex,
    LINE_MAX_MESSAGES
)
from coupon_handler import (
    build_category_menu_flex, build_product_list_flex,
    claim_coupon_for_user, import_coupons_from_text,
    build_claimed_coupon_flex, clear_all_coupons,
    resolve_product_name_by_key, return_coupon_to_warehouse,
    build_coupon_search_flex, build_coupon_audit_flex,
    get_coupons_flat_for_web
)
from ops_upgrade_handler import (
    build_interactive_menu_flex, get_pending_summary,
    build_pending_reminder_flex, add_handover_note,
    get_open_handovers, resolve_handover, build_handover_flex,
    add_store_issue, get_open_issues, resolve_store_issue,
    build_issues_flex, add_store_note, get_store_notes,
    build_store_notes_flex, build_bot_health_flex
)
from liff_webapp import render_liff_html

# --- CẤU HÌNH ---
CHANNEL_ACCESS_TOKEN = os.environ.get('CHANNEL_ACCESS_TOKEN')
CHANNEL_SECRET = os.environ.get('CHANNEL_SECRET')
ADMIN_USER_ID = os.environ.get('ADMIN_USER_ID')
CRON_SECRET_KEY = os.environ.get('CRON_SECRET_KEY')

if not all([CHANNEL_ACCESS_TOKEN, CHANNEL_SECRET, ADMIN_USER_ID]):
    print("Cảnh báo: Thiếu biến môi trường quan trọng.")

def is_admin_only(user_id):
    """Kiểm tra đúng duy nhất tài khoản Chủ/Admin chính (ADMIN_USER_ID)."""
    if not ADMIN_USER_ID:
        return True
    return str(user_id or '').strip() == str(ADMIN_USER_ID).strip()

def is_manager_user(user_id):
    """Kiểm tra quyền Quản lý/Admin cho các lệnh nhạy cảm (như xóa toàn bộ kho coupon)."""
    if not ADMIN_USER_ID:
        return True
    uid = str(user_id or '').strip()
    if uid == str(ADMIN_USER_ID).strip():
        return True
    extra = [x.strip() for x in (os.environ.get('MANAGER_USER_IDS') or '').split(',') if x.strip()]
    return uid in extra

def get_admin_webapp_token():
    """Tạo mã khóa bảo mật riêng cho Mini Web-App từ CHANNEL_SECRET và ADMIN_USER_ID."""
    secret = (os.environ.get('WEBAPP_SECRET') or CHANNEL_SECRET or 'dmx-savico-secret').encode('utf-8')
    msg = f"dmx-admin-webapp:{ADMIN_USER_ID or 'owner'}".encode('utf-8')
    return hmac.new(secret, msg, hashlib.sha256).hexdigest()[:24]

def verify_admin_webapp_request():
    """Xác thực quyền truy cập Mini Web-App & mọi API /api/liff/*."""
    expected = get_admin_webapp_token()
    provided = (
        request.headers.get('X-Admin-Key')
        or request.args.get('k')
        or ''
    ).strip()
    if not provided and request.method == 'POST':
        try:
            body = request.get_json(silent=True) or {}
            provided = str(body.get('k') or '').strip()
        except Exception:
            provided = ''
    return bool(provided) and hmac.compare_digest(provided, expected)

def resolve_admin_liff_url(group_id=None):
    """Tạo đường dẫn Mini Web-App đã gắn sẵn mã khóa riêng của Admin."""
    base = resolve_effective_liff_url(group_id)
    if not base:
        return ''
    sep = '&' if '?' in base else '?'
    return f"{base}{sep}k={get_admin_webapp_token()}"

_RT_SNAP_CACHE = {'ts': 0.0, 'data': {}}

def get_cached_rt_snapshot(ttl=45):
    now_t = time.time()
    if _RT_SNAP_CACHE['data'] and (now_t - _RT_SNAP_CACHE['ts']) < ttl:
        return _RT_SNAP_CACHE['data']
    try:
        snap = get_realtime_snapshot_for_ops()
        slim = {
            'rt_total': snap.get('rt_total', 0.0),
            'target_today': snap.get('target_today', 0.0),
            'ht_today': snap.get('ht_today', 0.0),
            'top_staff': snap.get('top_staff', []),
            'zero_staff_count': len(snap.get('zero_staff', [])),
            'near_target_td': snap.get('near_target_td', []),
        }
        _RT_SNAP_CACHE['data'] = slim
        _RT_SNAP_CACHE['ts'] = now_t
        return slim
    except Exception as e:
        print(f"[rt_snapshot warning] {e}")
        return _RT_SNAP_CACHE['data'] or {}

allowed_ids_cache = set()
app = Flask(__name__)

line_bot_api = LineBotApi(CHANNEL_ACCESS_TOKEN)
handler = WebhookHandler(CHANNEL_SECRET)


# ============================================================================
# BỘ ĐỆM TÊN HIỂN THỊ NGƯỜI DÙNG (TRÁNH GỌI LINE PROFILE API LẶP LẠI MỖI LẦN BẤM)
# ============================================================================
_USER_PROFILE_CACHE = {}  # {(group_id_or_empty, user_id): (display_name, ts)}

def get_cached_user_display_name(group_id, user_id, fallback="Nhân viên"):
    if not user_id:
        return fallback
    now = time.time()
    user_key = str(user_id)
    # 1. Kiểm tra cache tức thì theo user_id (0ms)
    cached_user = _USER_PROFILE_CACHE.get(user_key)
    if cached_user and (now - cached_user[1]) < 86400:
        return cached_user[0]

    gid = str(group_id or '').strip()
    group_key = (gid, user_key)
    cached = _USER_PROFILE_CACHE.get(group_key)
    if cached and (now - cached[1]) < 86400:
        return cached[0]

    try:
        if gid and (gid.startswith('C') or gid.startswith('R')):
            profile = line_bot_api.get_group_member_profile(gid, user_id)
        else:
            profile = line_bot_api.get_profile(user_id)
        if profile and profile.display_name:
            _USER_PROFILE_CACHE[group_key] = (profile.display_name, now)
            _USER_PROFILE_CACHE[user_key] = (profile.display_name, now)
            return profile.display_name
    except Exception:
        pass
    return fallback


# ============================================================================
# NHÓM 1 (MỤC 1, 2, 4): CƠ CHẾ AUTO-TRIGGER ĐẦU CA BẰNG REPLY_TOKEN (TỐN 0 PUSH)
# ============================================================================
_SHIFT_BROADCAST_LOCK = threading.RLock()
_SHIFT_BROADCAST_STATE = {
    'date': '',
    'sang': set(),   # Tập hợp các group_id đã phát thông báo Ca Sáng hôm nay
    'chieu': set(),  # Tập hợp các group_id đã phát thông báo Ca Chiều hôm nay
}


_BOT_STATE_HEADERS = ['key', 'date', 'value', 'updated_at']
_BOT_STATE_LOADED_DATE = ''

def _load_broadcast_state_from_sheet(today_str):
    global _BOT_STATE_LOADED_DATE
    if _BOT_STATE_LOADED_DATE == today_str:
        return
    try:
        rows = get_cached_values(WORKSHEET_BOT_STATE_NAME, ttl=120, create_headers=_BOT_STATE_HEADERS)
        for r in rows[1:]:
            if len(r) < 3:
                continue
            k, d, v = str(r[0]).strip(), str(r[1]).strip(), str(r[2]).strip()
            if d == today_str and k.startswith('shift_sent:'):
                parts = k.split(':', 2)
                if len(parts) == 3 and parts[1] in ('sang', 'chieu') and v == '1':
                    _SHIFT_BROADCAST_STATE[parts[1]].add(parts[2])
        _BOT_STATE_LOADED_DATE = today_str
    except Exception as e:
        print(f"[bot_state load warning] {e}")

def _persist_broadcast_state(today_str):
    try:
        tz_vn = pytz.timezone('Asia/Ho_Chi_Minh')
        now_s = datetime.now(tz_vn).strftime('%Y-%m-%d %H:%M:%S')
        rows = [list(_BOT_STATE_HEADERS)]
        for st in ('sang', 'chieu'):
            for gid in sorted(_SHIFT_BROADCAST_STATE[st]):
                rows.append([f'shift_sent:{st}:{gid}', today_str, '1', now_s])
        set_cached_values(WORKSHEET_BOT_STATE_NAME, rows, dirty_hold_seconds=30.0)
        sync_table_to_sheet_bg(WORKSHEET_BOT_STATE_NAME, create_headers=_BOT_STATE_HEADERS, clear_tail=True)
    except Exception as e:
        print(f"[bot_state persist warning] {e}")

def _sync_broadcast_date():
    tz_vietnam = pytz.timezone('Asia/Ho_Chi_Minh')
    today_str = datetime.now(tz_vietnam).strftime('%Y-%m-%d')
    with _SHIFT_BROADCAST_LOCK:
        if _SHIFT_BROADCAST_STATE['date'] != today_str:
            _SHIFT_BROADCAST_STATE['date'] = today_str
            _SHIFT_BROADCAST_STATE['sang'] = set()
            _SHIFT_BROADCAST_STATE['chieu'] = set()
        _load_broadcast_state_from_sheet(today_str)
    return today_str


def mark_shift_broadcast_sent(group_id, shift_type):
    if not group_id or shift_type not in ('sang', 'chieu'):
        return
    today_str = _sync_broadcast_date()
    gid = str(group_id).strip()
    with _SHIFT_BROADCAST_LOCK:
        if gid not in _SHIFT_BROADCAST_STATE[shift_type]:
            _SHIFT_BROADCAST_STATE[shift_type].add(gid)
            _persist_broadcast_state(today_str)


def is_shift_broadcast_sent(group_id, shift_type):
    if not group_id or shift_type not in ('sang', 'chieu'):
        return False
    _sync_broadcast_date()
    with _SHIFT_BROADCAST_LOCK:
        return str(group_id).strip() in _SHIFT_BROADCAST_STATE[shift_type]


def build_shift_broadcast_messages(group_id, shift_type):
    """
    Tạo danh sách tin nhắn mở ca cho nhóm:
      - Ca Sáng ('sang'):
          + Nếu là nhóm PG riêng: [Lịch PG]
          + Nếu là nhóm NV / nhóm chính: [Lịch PG (nếu gộp), Lịch NV, Checklist Ca Sáng]
      - Ca Chiều ('chieu') (Mục 4):
          + KHÔNG gửi lặp lại Lịch NV & Lịch PG (vì đã gửi từ sáng).
          + Chỉ gửi [Checklist Ca Chiều].
    """
    gid = str(group_id or '').strip()
    if not gid:
        return []

    pg_group_id = (os.environ.get('PG_GROUP_ID') or '').strip()
    employee_group_id = (os.environ.get('EMPLOYEE_GROUP_ID') or MAIN_CHECKLIST_GROUP_ID or '').strip()

    msgs = []
    if shift_type == 'sang':
        if pg_group_id and gid == pg_group_id and pg_group_id != employee_group_id:
            msg_pg = send_daily_schedule('pg', return_msg_only=True)
            if msg_pg:
                msgs.append(msg_pg)
        else:
            if not pg_group_id or pg_group_id == employee_group_id or gid == str(MAIN_CHECKLIST_GROUP_ID).strip():
                msg_pg = send_daily_schedule('pg', return_msg_only=True)
                if msg_pg:
                    msgs.append(msg_pg)
            msg_nv = send_daily_schedule('employee', return_msg_only=True)
            if msg_nv:
                msgs.append(msg_nv)
            msg_check = get_checklist_message('sang', gid)
            if msg_check:
                msgs.append(msg_check)
    elif shift_type == 'chieu':
        # Mục 4: Buổi chiều chỉ gửi Checklist Kho Ca Chiều, cắt bỏ gửi lặp Lịch NV & PG
        if pg_group_id and gid == pg_group_id and pg_group_id != employee_group_id:
            return []
        msg_check = get_checklist_message('chieu', gid)
        if msg_check:
            msgs.append(msg_check)

    return msgs


def get_pending_auto_shift_messages(group_id):
    """
    Kiểm tra xem nhóm `group_id` hiện tại có gói thông báo đầu ca nào chưa phát không.
    Khung giờ tự động:
      - Ca Sáng: 07:00 -> 13:59
      - Ca Chiều: 14:00 -> 21:59
    """
    gid = str(group_id or '').strip()
    if not gid:
        return [], None

    pg_group_id = (os.environ.get('PG_GROUP_ID') or '').strip()
    employee_group_id = (os.environ.get('EMPLOYEE_GROUP_ID') or '').strip()
    main_gid = str(MAIN_CHECKLIST_GROUP_ID or '').strip()

    target_groups = {g for g in (pg_group_id, employee_group_id, main_gid) if g}
    if target_groups and gid not in target_groups:
        return [], None

    tz_vietnam = pytz.timezone('Asia/Ho_Chi_Minh')
    hour = datetime.now(tz_vietnam).hour

    if 7 <= hour < 14:
        shift_type = 'sang'
    elif 14 <= hour < 22:
        shift_type = 'chieu'
    else:
        return [], None

    if is_shift_broadcast_sent(gid, shift_type):
        return [], None

    msgs = build_shift_broadcast_messages(gid, shift_type)
    return msgs, shift_type


def reply_with_auto_shift(reply_token, primary_messages, group_id=None):
    """
    Gửi reply_message an toàn cho LINE.
    Không tự ý đính kèm Lịch làm việc PG / Nhân viên khi người dùng đang giao việc hoặc thao tác.
    """
    if primary_messages is None:
        msg_list = []
    elif isinstance(primary_messages, list):
        msg_list = list(primary_messages)
    else:
        msg_list = [primary_messages]

    if not msg_list:
        return
    try:
        line_bot_api.reply_message(reply_token, msg_list[:LINE_MAX_MESSAGES])
    except Exception as e:
        print(f"Lỗi gửi reply_message: {e}")
        try:
            line_bot_api.reply_message(
                reply_token,
                TextSendMessage(text="⚠️ Không thể hiển thị thẻ chi tiết lúc này (dữ liệu quá dài hoặc lỗi kết nối LINE). Vui lòng thử lại hoặc gõ `app` để xem trên Web App.")
            )
        except Exception as e2:
            print(f"Lỗi gửi tin nhắn dự phòng: {e2}")


def build_scrape_pending_flex(scrape_type_val, req_time_str=""):
    """
    Mục 3: Thẻ Flex thông báo đang đồng bộ dữ liệu BI kèm nút Postback [🔄 Xem báo cáo vừa cào]
    giúp lấy kết quả hoàn toàn bằng reply_token miễn phí, KHÔNG tốn push_message.
    """
    label_type = "LŨY KẾ THÁNG" if scrape_type_val == "luyke" else "REALTIME NGÀY"
    return {
        "type": "bubble",
        "size": "mega",
        "header": {
            "type": "box",
            "layout": "vertical",
            "backgroundColor": "#0284C7",
            "paddingAll": "md",
            "contents": [
                {
                    "type": "text",
                    "text": f"⏳ ĐANG ĐỒNG BỘ BÁO CÁO {label_type}",
                    "weight": "bold",
                    "size": "sm",
                    "color": "#FFFFFF"
                }
            ]
        },
        "body": {
            "type": "box",
            "layout": "vertical",
            "paddingAll": "md",
            "spacing": "sm",
            "contents": [
                {
                    "type": "text",
                    "text": "Hệ thống đang cào dữ liệu mới nhất từ Portal BI.",
                    "size": "xs",
                    "weight": "bold",
                    "color": "#0F172A",
                    "wrap": True
                },
                {
                    "type": "text",
                    "text": "👉 Vui lòng đợi khoảng 10–15 giây rồi bấm nút bên dưới để hiển thị báo cáo (cơ chế mới tiết kiệm 100% tin nhắn Push cho nhóm).",
                    "size": "xxs",
                    "color": "#475569",
                    "wrap": True
                }
            ]
        },
        "footer": {
            "type": "box",
            "layout": "vertical",
            "paddingAll": "sm",
            "contents": [
                {
                    "type": "button",
                    "action": {
                        "type": "postback",
                        "label": f"🔄 Xem báo cáo {label_type}",
                        "data": build_postback_data({"action": "view_scraped_report", "type": scrape_type_val, "req": req_time_str[:16]})
                    },
                    "style": "primary",
                    "color": "#16A34A",
                    "height": "sm"
                }
            ]
        }
    }


def resolve_effective_liff_url(group_id=None):
    base_url = get_liff_url()
    if not base_url:
        try:
            host = request.url_root.rstrip('/')
            if host.startswith('http://') and 'localhost' not in host and '127.0.0.1' not in host:
                host = 'https://' + host[len('http://'):]
            base_url = host + '/liff'
        except Exception:
            base_url = ''
    if base_url and group_id:
        sep = '&' if '?' in base_url else '?'
        return f"{base_url}{sep}group_id={group_id}"
    return base_url


# --- UTILS ---
def load_allowed_ids():
    global allowed_ids_cache
    try:
        records = get_cached_records(WORKSHEET_NAME_USERS, ttl=120, force_refresh=True)
        new_allowed_ids = set()
        today = datetime.now(pytz.timezone('Asia/Ho_Chi_Minh')).date()
        for record in records:
            user_id = record.get('id')
            exp_date_str = record.get('expiration_date')
            if not user_id or not exp_date_str: continue
            try:
                exp_date = datetime.strptime(exp_date_str, '%Y-%m-%d').date()
                if exp_date >= today: new_allowed_ids.add(str(user_id))
            except ValueError: continue
        allowed_ids_cache = new_allowed_ids
    except Exception as e:
        print(f"Lỗi tải danh sách ID (giữ nguyên danh sách cache cũ): {e}")

def keep_alive():
    ping_url = os.environ.get("RENDER_EXTERNAL_URL")
    if not ping_url: return
    while True:
        try: requests.get(ping_url.rstrip('/') + "/ping", timeout=10)
        except: pass
        time.sleep(300)

def update_expiration_in_sheet(target_id, expiration_date_str):
    sheet = get_spreadsheet().worksheet(WORKSHEET_NAME_USERS)
    all_ids = sheet.col_values(1)
    try:
        row_to_update = all_ids.index(target_id) + 1
        sheet.update_cell(row_to_update, 2, expiration_date_str)
        return "Cập nhật"
    except ValueError:
        sheet.append_row([target_id, expiration_date_str])
        return "Thêm mới"

def parse_duration(duration_str):
    if duration_str == '0': return relativedelta(years=999), "vĩnh viễn"
    match = re.match(r"^(\d+)([dm])$", duration_str.lower())
    if not match: return None, None
    value = int(match.group(1))
    unit = match.group(2)
    if unit == 'd': return relativedelta(days=value), f"{value} ngày"
    if unit == 'm': return relativedelta(months=value), f"{value} tháng"
    return None, None

# --- REPORT UTILS ---
def parse_float_from_string(s):
    if s is None: return 0.0
    if not isinstance(s, str): s = str(s)
    clean_s = s.strip()
    if not clean_s or clean_s == '-': return 0.0
    try: return float(clean_s.replace(',', '.'))
    except ValueError: return 0.0

def handle_percentage_string(percent_str):
    if not percent_str: return 0.0, "0%"
    clean_str = str(percent_str).strip().replace(',', '.')
    if '%' in clean_str:
        try:
            value = float(clean_str.replace('%', '')) / 100
            return value, f"{round(value * 100)}%"
        except: return 0.0, "0%"
    else:
        try:
            value = float(clean_str)
            return value, f"{round(value * 100)}%"
        except: return 0.0, "0%"

def calculate_ranking(all_data, current_row):
    try:
        current_channel = (current_row[1] or "").strip()
        channel_stores = []
        for row in all_data[1:]:
            if len(row) > 4 and (row[1] or "").strip() == current_channel:
                try:
                    revenue = parse_float_from_string(row[4])
                    channel_stores.append({'revenue': revenue, 'full_row': row})
                except (ValueError, TypeError): continue
        channel_stores.sort(key=lambda x: x['revenue'], reverse=True)
        rank = -1
        for i, store in enumerate(channel_stores):
            if store['full_row'] == current_row:
                rank = i + 1; break
        if rank != -1: return f"{rank}/{len(channel_stores)}"
        return "-/-"
    except: return "-/-"

def parse_competition_data(header_row, data_row):
    start_column_index = 6
    category_indices = collections.defaultdict(list)
    for i, header in enumerate(header_row[start_column_index:], start=start_column_index):
        if header: category_indices[header].append(i)
    results = []
    for category_name, indices in category_indices.items():
        if len(indices) == 3:
            try:
                percent_ht_val = data_row[indices[0]]
                realtime_val_str = data_row[indices[1]] if data_row[indices[1]] and data_row[indices[1]].strip() != '-' else "0"
                target_val_str = data_row[indices[2]] if data_row[indices[2]] and data_row[indices[2]].strip() != '-' else "0"
                percent_float, percent_ht_formatted = handle_percentage_string(percent_ht_val)
                results.append({"name": category_name, "realtime": parse_float_from_string(realtime_val_str), "target": target_val_str, "percent_ht": percent_ht_formatted, "percent_val": percent_float})
            except: continue
    results.sort(key=lambda x: x['percent_val'], reverse=True)
    return results

def format_currency(value_str, remove_decimal=False):
    if not value_str or str(value_str).strip() == '-': return "-"
    try:
        value = parse_float_from_string(value_str)
        if remove_decimal:
            if value >= 1000: return f"{math.floor(value / 1000)} Tỷ"
            return f"{math.floor(value)} Tr"
        else:
            if value >= 1000: return f"{round(value / 1000, 2)} Tỷ"
            return f"{round(value, 2)} Tr"
    except: return "-"

def create_flex_message(store_data, competition_results, ranking):
    cum = store_data[0] or "-"
    kenh = (store_data[1] or "").strip()
    sieu_thi_full = store_data[2] or "Không có tên"
    ten_sieu_thi_parts = sieu_thi_full.split(' - ')
    short_name_part = ten_sieu_thi_parts[-1] if len(ten_sieu_thi_parts) > 1 else sieu_thi_full
    ten_sieu_thi_rut_gon = f"{kenh} {short_name_part}"
    realtime_tong = format_currency(store_data[4], remove_decimal=True)
    target_tong = format_currency(store_data[3], remove_decimal=True)
    percent_float, percent_ht_tong = handle_percentage_string(store_data[5])
    tz_vietnam = pytz.timezone('Asia/Ho_Chi_Minh')
    now = datetime.now(tz_vietnam)
    thoi_gian = f"{now.hour}h Ngày {now.day}/{now.month}"
    sold_items = [item for item in competition_results if item['realtime'] > 0]
    unsold_items = [item for item in competition_results if item['realtime'] == 0]
    nh_thi_dua_dat = sum(1 for item in sold_items if item.get("percent_val", 0) >= 1)
    channel_styles = {"ĐML": {"bg": "#1E88E5", "text": "#FFFFFF"}, "ĐMM": {"bg": "#43A047", "text": "#FFFFFF"},"TGD": {"bg": "#FDD835", "text": "#000000"}, "AAR": {"bg": "#212121", "text": "#FFFFFF"}}
    style = channel_styles.get(kenh, {"bg": "#006c83", "text": "#FFFFFF"})
    TEXT_COLOR = "#000000"
    SEPARATOR_COLOR = "#EEEEEE"
    sold_components = []
    for item in sold_items:
        percent_val = item.get("percent_val", 0)
        color = "#00B33C" if percent_val >= 1 else ("#FFC400" if percent_val > 0.7 else "#FF3B30")
        target_display = str(parse_float_from_string(item["target"]))
        component = {"type": "box", "layout": "horizontal", "margin": "md", "paddingTop": "sm", "paddingBottom": "sm", "contents": [{"type": "text", "text": item["name"], "wrap": True, "size": "xs", "color": TEXT_COLOR, "flex": 4, "gravity": "center"},{"type": "separator", "color": SEPARATOR_COLOR},{"type": "text", "text": str(round(item["realtime"], 2)), "size": "xs", "color": TEXT_COLOR, "align": "center", "flex": 2, "gravity": "center"},{"type": "separator", "color": SEPARATOR_COLOR},{"type": "text", "text": target_display, "size": "xs", "color": TEXT_COLOR, "align": "center", "flex": 2, "gravity": "center"},{"type": "separator", "color": SEPARATOR_COLOR},{"type": "box", "layout": "vertical", "flex": 2, "contents": [{"type": "text", "text": item["percent_ht"], "size": "xs", "color": color, "align": "end", "weight": "bold", "gravity": "center"}]}]}
        sold_components.append(component)
        sold_components.append({"type": "separator", "margin": "md", "color": SEPARATOR_COLOR})
    unsold_components = []
    if unsold_items:
        unsold_components.extend([{"type": "separator", "margin": "xl", "color": SEPARATOR_COLOR}, {"type": "text", "text": "NGÀNH HÀNG CHƯA CÓ SỐ:", "color": "#888888", "size": "xs", "align": "center", "margin": "lg", "weight": "bold"}])
        num_columns = 3
        columns = [[] for _ in range(num_columns)]
        for i, item in enumerate(unsold_items):
            columns[i % num_columns].append({"type": "text", "text": f"• {item['name']}", "color": TEXT_COLOR, "size": "xxs", "margin": "sm", "wrap": True})
        column_boxes = [{"type": "box", "layout": "vertical", "flex": 1, "contents": col} for col in columns]
        unsold_components.append({"type": "box", "layout": "horizontal", "margin": "md", "spacing": "md", "contents": column_boxes})
    percent_color = "#00B33C" if percent_float >= 1 else ("#FFC400" if percent_float > 0.7 else "#FF3B30")
    flex_json = {"type": "flex", "altText": f"Báo cáo cho {ten_sieu_thi_rut_gon}", "contents": { "type": "bubble", "size": "mega", "header": { "type": "box", "layout": "vertical", "paddingAll": "20px", "backgroundColor": style["bg"], "contents": [ {"type": "text", "text": "Báo cáo Realtime", "color": style["text"], "size": "md", "align": "center", "weight": "bold"}, {"type": "text", "text": f"🏪 {ten_sieu_thi_rut_gon.upper()}", "color": style["text"], "weight": "bold", "size": "lg", "align": "center", "margin": "md", "wrap": True}, {"type": "box", "layout": "vertical", "margin": "lg", "spacing": "sm", "contents": [ {"type": "text", "text": f"⭐ Cụm: {cum}", "size": "xs", "color": style["text"]}, {"type": "text", "text": f"🕒 Thời gian: {thoi_gian}", "size": "xs", "color": style["text"]}, {"type": "text", "text": f"🏆 NH thi đua đạt: {nh_thi_dua_dat}", "size": "xs", "color": style["text"]} ]} ] }, "body": { "type": "box", "layout": "vertical", "paddingAll": "20px", "backgroundColor": "#FFFFFF", "contents": [ {"type": "box", "layout": "horizontal", "contents": [ {"type": "box", "layout": "vertical", "flex": 1, "spacing": "sm", "contents": [ {"type": "text", "text": "💰 DOANH THU", "color": "#007BFF", "size": "sm", "align": "center", "weight":"bold"}, {"type": "text", "text": realtime_tong, "color": "#007BFF", "size": "xl", "weight": "bold", "align": "center"} ]}, {"type": "box", "layout": "vertical", "flex": 1, "spacing": "sm", "contents": [ {"type": "text", "text": "🎯 TARGET", "color": "#DC3545", "size": "sm", "align": "center", "weight":"bold"}, {"type": "text", "text": target_tong, "color": "#DC3545", "size": "xl", "weight": "bold", "align": "center"} ]} ]}, {"type": "text", "text": "% HOÀN THÀNH", "color": TEXT_COLOR, "size": "sm", "align": "center", "margin": "xl"}, {"type": "text", "text": percent_ht_tong, "color": percent_color, "size": "xxl", "weight": "bold", "align": "center"}, {"type": "box", "layout": "vertical", "backgroundColor": "#DDDDDD", "height": "8px", "cornerRadius": "md", "margin": "md", "contents": [ {"type": "box", "layout": "vertical", "backgroundColor": percent_color, "height": "8px", "cornerRadius": "md", "width": f"{min(100, round(percent_float * 100))}%"} ]}, {"type": "box", "layout": "horizontal", "margin": "xl", "contents": [{"type": "text", "text": "XH D.Thu Kênh", "size": "xs", "color": TEXT_COLOR, "align": "center", "flex": 1}]}, {"type": "box", "layout": "horizontal", "contents": [{"type": "text", "text": ranking, "weight": "bold", "size": "md", "color": TEXT_COLOR, "align": "center", "flex": 1}]}, {"type": "separator", "margin": "xl", "color": SEPARATOR_COLOR}, {"type": "box", "layout": "horizontal", "margin": "md", "contents": [{"type": "text", "text": "Ngành Hàng", "color": "#555555", "size": "xs", "flex": 4, "weight": "bold", "align": "center"}, {"type": "text", "text": "Realtime", "color": "#555555", "size": "xs", "flex": 2, "align": "center", "weight": "bold"}, {"type": "text", "text": "Target", "color": "#555555", "size": "xs", "flex": 2, "align": "center", "weight": "bold"}, {"type": "text", "text": "%HT", "color": "#555555", "size": "xs", "flex": 2, "align": "end", "weight": "bold"}]}, {"type": "separator", "margin": "md", "color": SEPARATOR_COLOR}, *sold_components, *unsold_components ] } }}
    return flex_json

def create_summary_text_message(store_data, competition_results):
    try:
        target_val = parse_float_from_string(store_data[3])
        realtime_val = parse_float_from_string(store_data[4])
        percent_float, _ = handle_percentage_string(store_data[5])
        remaining_val = target_val - realtime_val
        finished_items_count = sum(1 for item in competition_results if item['percent_val'] >= 1)
        tz_vietnam = pytz.timezone('Asia/Ho_Chi_Minh')
        now = datetime.now(tz_vietnam)
        time_str = now.strftime("%H:%M:%S")
        summary = f"📊 BÁO CÁO NHANH REAL-TIME - {time_str} 📊\n"
        summary += "-------------------\n"
        summary += f"- 🎯 Target Ngày: {math.floor(target_val)}\n"
        summary += f"- 📈 Realtime: {math.floor(realtime_val)} ({round(percent_float*100)}%)\n"
        summary += f"- 📉 Còn lại: {math.floor(remaining_val)}\n"
        summary += f"- 🏆 NH thi đua đạt: {finished_items_count}/{len(competition_results)}\n"
        summary += "-------------------\n"
        summary += "🏁 THI ĐUA NH:\n\n"
        sold_items = [item for item in competition_results if item.get('realtime', 0) > 0]
        if sold_items:
            for item in sold_items:
                try:
                    realtime = item.get('realtime', 0)
                    target = parse_float_from_string(item.get('target', '0'))
                    remaining = target - realtime
                    percent_ht = item.get('percent_ht', '0%')
                    realtime_disp = math.floor(realtime) if realtime == math.floor(realtime) else round(realtime, 2)
                    target_disp = math.floor(target) if target == math.floor(target) else round(target, 2)
                    remaining_disp = math.floor(remaining) if remaining == math.floor(remaining) else round(remaining, 2)
                    summary += f"• {item['name']}: {realtime_disp}/{target_disp} ({percent_ht}) còn lại: {remaining_disp}\n"
                except (ValueError, TypeError):
                    summary += f"• {item['name']}: {item.get('realtime', 0)} ({item.get('percent_ht', '0%')})\n"
        else:
            summary += "Chưa có ngành hàng thi đua nào phát sinh doanh số."
        return TextSendMessage(text=summary)
    except Exception as e:
        print(f"Lỗi khi tạo tin nhắn tóm tắt: {e}")
        return None

def create_leaderboard_flex_message(all_data, cluster_name=None, channel_filter=None):
    dmx_channels = ['ĐML', 'ĐMM', 'ĐMS']; tgdd_channels = ['TGD', 'AAR']
    dmx_stores, tgdd_stores = [], []
    data_to_process = all_data[1:]
    if cluster_name:
        data_to_process = [row for row in data_to_process if len(row) > 0 and row[0] and row[0].strip().upper() == cluster_name.strip().upper()]
    for row in data_to_process:
        try:
            kenh = (row[1] or "").strip()
            if not kenh: continue
            store_info = {'kenh': kenh, 'sieu_thi': row[2], 'doanh_thu': parse_float_from_string(row[4])}
            if kenh in dmx_channels: dmx_stores.append(store_info)
            elif kenh in tgdd_channels: tgdd_stores.append(store_info)
        except (IndexError, ValueError, TypeError): continue
    dmx_stores.sort(key=lambda x: x['doanh_thu'], reverse=True)
    tgdd_stores.sort(key=lambda x: x['doanh_thu'], reverse=True)
    if not cluster_name: dmx_stores, tgdd_stores = dmx_stores[:20], tgdd_stores[:20]
    
    def build_leaderboard_bubble(title, stores, header_bg_color, header_text_color):
        header = {"type": "box", "layout": "vertical", "backgroundColor": header_bg_color, "paddingAll": "lg", "contents": [{"type": "text", "text": title, "weight": "bold", "size": "lg", "color": header_text_color, "align": "center", "wrap": True}]}
        body_bg_color, text_color_body, separator_color = "#FFFFFF", "#000000", "#EEEEEE"
        table_header = {"type": "box", "layout": "horizontal", "margin": "md", "paddingAll": "sm", "backgroundColor": header_bg_color, "cornerRadius": "md", "contents": [{"type": "text", "text": "STT", "weight": "bold", "size": "xs", "color": header_text_color, "flex": 1, "align": "center", "gravity":"center"},{"type": "separator", "color": separator_color},{"type": "text", "text": "KÊNH", "weight": "bold", "size": "xs", "color": header_text_color, "flex": 2, "align": "center", "gravity":"center"},{"type": "separator", "color": separator_color},{"type": "text", "text": "SIÊU THỊ", "weight": "bold", "size": "xs", "color": header_text_color, "flex": 6, "align": "center", "gravity":"center"},{"type": "separator", "color": separator_color},{"type": "text", "text": "RT", "weight": "bold", "size": "xs", "color": header_text_color, "flex": 2, "align": "center", "gravity":"center"}]}
        rows = [table_header, {"type": "separator", "margin": "sm", "color": separator_color}]
        for i, store in enumerate(stores):
            name_parts = store['sieu_thi'].split(' - ', 1)
            short_name = name_parts[1] if len(name_parts) > 1 else store['sieu_thi']
            row_component = {
                "type": "box", 
                "layout": "horizontal", 
                "margin": "md", 
                "paddingTop":"sm", 
                "paddingBottom":"sm", 
                "contents": [
                    {"type": "text", "text": str(i+1), "size": "xs", "color": text_color_body, "flex": 1, "gravity": "center", "align": "center"},
                    {"type": "separator", "color": separator_color},
                    {"type": "text", "text": store['kenh'], "size": "xs", "color": text_color_body, "flex": 2, "gravity": "center", "align": "center"},
                    {"type": "separator", "color": separator_color},
                    {"type": "text", "text": short_name, "size": "xxs", "color": text_color_body, "flex": 6, "wrap": True, "gravity": "center", "align": "center"},
                    {"type": "separator", "color": separator_color},
                    {"type": "text", "text": str(round(store['doanh_thu'])), "size": "xs", "color": text_color_body, "flex": 2, "align": "center", "gravity": "center"}
                ]
            }
            rows.append(row_component)
            if i < len(stores) -1: rows.append({"type": "separator", "margin": "sm", "color": separator_color})
        return {"type": "bubble", "size": "mega", "header": header, "body": { "type": "box", "layout": "vertical", "contents": rows, "paddingAll":"lg", "backgroundColor": body_bg_color }}
        
    if cluster_name: dmx_title, tgdd_title = f"🏆 BXH CỤM {cluster_name.upper()} - ĐMX 🏆", f"🏆 BXH CỤM {cluster_name.upper()} - TGDD 🏆"
    else: dmx_title, tgdd_title = "🏆 REALTIME TOP 20 ĐMX 🏆", "🏆 REALTIME TOP 20 TGDD 🏆"
    
    messages_to_return = []
    show_dmx = False
    show_tgdd = False

    if channel_filter is None:
        show_dmx = True
        show_tgdd = True
    elif channel_filter == 'dmx':
        show_dmx = True
    elif channel_filter == 'tgdd':
        show_tgdd = True
    elif channel_filter in dmx_channels:
        show_dmx = True
    elif channel_filter in tgdd_channels:
        show_tgdd = True

    if show_dmx and dmx_stores:
        messages_to_return.append({ "type": "flex", "altText": dmx_title, "contents": build_leaderboard_bubble(dmx_title, dmx_stores, "#1E88E5", "#FFFFFF") })
    if show_tgdd and tgdd_stores:
        messages_to_return.append({ "type": "flex", "altText": tgdd_title, "contents": build_leaderboard_bubble(tgdd_title, tgdd_stores, "#FDD835", "#000000") })
        
    return messages_to_return

# --- KHỞI ĐỘNG CÁC TÁC VỤ NỀN ---
load_allowed_ids()
if 'RENDER' in os.environ:
    keep_alive_thread = threading.Thread(target=keep_alive, daemon=True)
    keep_alive_thread.start()

# --- ĐIỂM TIẾP NHẬN (ROUTES) ---

@app.route("/callback", methods=['POST'])
def callback():
    signature = request.headers['X-Line-Signature']
    body = request.get_data(as_text=True)
    try:
        handler.handle(body, signature)
    except InvalidSignatureError:
        abort(400)
    return 'OK'

@app.route("/ping")
def ping():
    return "OK", 200

@app.route("/health")
def health_check():
    return jsonify({
        'status': 'ok',
        'sheets_sync': get_bot_health_stats()
    }), 200


# ============================================================================
# NHÓM 4 (MỤC 15): ROUTES MINI WEB-APP / LINE LIFF TÍCH HỢP TRỰC TIẾP TRÊN FLASK
# ============================================================================

def _resolve_liff_group_id(req_gid=None):
    gid = str(req_gid or '').strip()
    if gid and gid not in ('null', 'undefined', 'None'):
        return gid
    return (
        os.environ.get('EMPLOYEE_GROUP_ID')
        or os.environ.get('MAIN_CHECKLIST_GROUP_ID')
        or MAIN_CHECKLIST_GROUP_ID
    )


@app.before_request
def _protect_admin_webapp_routes():
    path = request.path or ''
    if path == '/liff' or path.startswith('/api/liff/'):
        if not verify_admin_webapp_request():
            if path.startswith('/api/liff/'):
                return jsonify({'ok': False, 'error': '🔒 Khu vực riêng của Quản lý.'}), 403
            locked_html = """<!DOCTYPE html><html lang="vi"><head><meta charset="UTF-8"><meta name="viewport" content="width=device-width,initial-scale=1.0"><title>Khu vực riêng</title></head><body style="font-family:sans-serif;background:#f1f5f9;display:flex;align-items:center;justify-content:center;min-height:100vh;margin:0;padding:20px;"><div style="background:#fff;border-radius:14px;padding:24px;max-width:360px;text-align:center;box-shadow:0 4px 16px rgba(0,0,0,0.08);"><div style="font-size:40px;">🔒</div><h2 style="margin:10px 0 8px;color:#0f172a;font-size:18px;">Khu vực riêng của Quản lý</h2><p style="color:#64748b;font-size:13px;line-height:1.5;margin:0;">Mini Web-App này đã được khóa riêng. Nếu bạn là Quản lý, vui lòng nhắn <b>app</b> vào khung chat riêng (1-1) với bot để lấy đường dẫn truy cập.</p></div></body></html>"""
            return Response(locked_html, status=403, mimetype='text/html')


@app.route('/api/liff/state', methods=['GET'])
def api_liff_state():
    """Trả về toàn bộ trạng thái công việc, nhân sự, vệ sinh, ăn uống từ RAM Cache."""
    try:
        tz = pytz.timezone('Asia/Ho_Chi_Minh')
        now = datetime.now(tz)
        group_id = _resolve_liff_group_id(request.args.get('group_id'))
        req_shift = request.args.get('shift')
        if req_shift in ('sang', 'chieu', 'vs'):
            shift = req_shift
            initialize_daily_tasks(group_id, shift)
        else:
            active_shift = get_active_group_checklist_shift(group_id)
            shift = active_shift or ('sang' if now.hour < 15 else 'chieu')
            if active_shift:
                initialize_daily_tasks(group_id, shift)
        statuses = get_tasks_status_from_sheet(group_id, shift)
        shift_tasks = []
        for t in TASKS.get(shift, []):
            st_obj = statuses.get(t['id'], {})
            st_val = st_obj if isinstance(st_obj, str) else st_obj.get('status', 'incomplete')
            usr_val = '' if isinstance(st_obj, str) else st_obj.get('user_name', '')
            shift_tasks.append({
                'id': t['id'],
                'icon': t.get('icon', '📦'),
                'name': t['name'],
                'time': t['time'],
                'status': st_val,
                'user_name': usr_val
            })

        adhoc_tasks = get_adhoc_tasks_for_group_today(group_id)
        roster = get_task_roster()

        meal_session = 'ansang' if now.hour < 15 else 'anchieu'
        meal_list = sync_meal_sheet(group_id, meal_session)

        vesinh_session = get_current_vesinh_session()
        vesinh_list = sync_vesinh_sheet(group_id, vesinh_session)

        schedules = get_cached_records(WORKSHEET_SCHEDULES_NAME, ttl=300)
        today_day = get_vietnamese_day_of_week()
        today_sched = next((r for r in schedules if r.get('day_of_week') == today_day), {})

        return jsonify({
            'ok': True,
            'group_id': group_id,
            'now_str': now.strftime('%H:%M • %d/%m/%Y'),
            'day_of_week': today_day,
            'current_shift': shift,
            'shift_tasks': shift_tasks,
            'adhoc_tasks': adhoc_tasks,
            'roster': roster,
            'meal_session': meal_session,
            'meal_list': meal_list,
            'vesinh_session': vesinh_session,
            'vesinh_list': vesinh_list,
            'today_schedule': {
                'employee': today_sched.get('employee_schedule', ''),
                'pg': today_sched.get('pg_schedule', '')
            },
            'coupons': get_coupons_flat_for_web(),
            'handovers': get_open_handovers(group_id),
            'issues': get_open_issues(group_id),
            'notes': get_store_notes(),
            'rt_snapshot': get_cached_rt_snapshot(ttl=45)
        })
    except Exception as e:
        return jsonify({'ok': False, 'error': str(e)}), 500


@app.route('/api/liff/toggle-shift-task', methods=['POST'])
def api_toggle_shift_task():
    try:
        body = request.get_json(force=True) or {}
        group_id = _resolve_liff_group_id(body.get('group_id'))
        task_id = str(body.get('task_id') or '').strip()
        shift = str(body.get('shift') or 'sang').strip()
        target_status = str(body.get('target_status') or 'complete').strip()
        user_name = str(body.get('user_name') or 'Nhân viên').strip()
        if not task_id:
            return jsonify({'ok': False, 'error': 'Thiếu task_id'}), 400
        update_shift_task_status(group_id, task_id, shift, target_status, user_name)
        return jsonify({'ok': True})
    except Exception as e:
        return jsonify({'ok': False, 'error': str(e)}), 500


@app.route('/api/liff/toggle-adhoc-task', methods=['POST'])
def api_toggle_adhoc_task():
    try:
        body = request.get_json(force=True) or {}
        group_id = _resolve_liff_group_id(body.get('group_id'))
        task_id = str(body.get('task_id') or '').strip()
        target_status = str(body.get('target_status') or 'complete').strip()
        user_name = str(body.get('user_name') or 'Nhân viên').strip()
        if not task_id:
            return jsonify({'ok': False, 'error': 'Thiếu task_id'}), 400
        ok, _, _ = update_adhoc_task_status(group_id, task_id, target_status, user_name)
        return jsonify({'ok': ok})
    except Exception as e:
        return jsonify({'ok': False, 'error': str(e)}), 500


@app.route('/api/liff/assign-task', methods=['POST'])
def api_assign_task():
    try:
        body = request.get_json(force=True) or {}
        group_id = _resolve_liff_group_id(body.get('group_id'))
        task_title = str(body.get('task_title') or '').strip()
        assignees = body.get('assignees') or []
        if not task_title:
            return jsonify({'ok': False, 'error': 'Vui lòng nhập nội dung công việc.'}), 400
        if not assignees or not isinstance(assignees, list):
            return jsonify({'ok': False, 'error': 'Vui lòng chọn ít nhất 1 nhân sự nhận việc.'}), 400

        clean_names = [str(n).strip() for n in assignees if str(n).strip()]
        lines = [l.lstrip('-*•+ ').strip() for l in task_title.split('\n') if l.strip()]
        if len(lines) == 1:
            token = add_all_adhoc_tasks(group_id, clean_names, lines[0])
        else:
            pairs = []
            for ln in lines:
                for nm in clean_names:
                    pairs.append((ln, nm))
            token = add_multi_adhoc_tasks(group_id, "", pairs)
        return jsonify({'ok': bool(token), 'token': token, 'count': len(clean_names) * len(lines)})
    except Exception as e:
        return jsonify({'ok': False, 'error': str(e)}), 500


@app.route('/api/liff/cancel-latest-task', methods=['POST'])
def api_cancel_latest_task():
    try:
        body = request.get_json(force=True) or {}
        group_id = _resolve_liff_group_id(body.get('group_id'))
        token, label, _ = find_latest_task_token(group_id)
        if not token:
            return jsonify({'ok': False, 'error': 'Hôm nay chưa có việc nào được giao để hủy.'})
        removed, names = cancel_task_group(group_id, token)
        return jsonify({'ok': removed > 0, 'removed': removed, 'token': token, 'names': names})
    except Exception as e:
        return jsonify({'ok': False, 'error': str(e)}), 500


@app.route('/api/liff/delete-adhoc-task', methods=['POST'])
def api_delete_adhoc_task():
    try:
        body = request.get_json(force=True) or {}
        group_id = _resolve_liff_group_id(body.get('group_id'))
        token = str(body.get('token') or '').strip()
        task_id = str(body.get('task_id') or '').strip()
        if task_id:
            removed, del_name, del_assignee = delete_single_adhoc_task_row(group_id, task_id)
            return jsonify({'ok': removed > 0, 'removed': removed, 'task_name': del_name, 'assignee': del_assignee})
        if token:
            removed, names = cancel_task_group(group_id, token)
            return jsonify({'ok': removed > 0, 'removed': removed, 'token': token, 'names': names})
        return jsonify({'ok': False, 'error': 'Thiếu mã công việc cần xoá.'}), 400
    except Exception as e:
        return jsonify({'ok': False, 'error': str(e)}), 500


@app.route('/api/liff/toggle-meal', methods=['POST'])
def api_toggle_meal():
    try:
        body = request.get_json(force=True) or {}
        group_id = _resolve_liff_group_id(body.get('group_id'))
        session_type = str(body.get('session') or 'ansang').strip()
        staff_name = str(body.get('name') or '').strip()
        clicker_name = str(body.get('user_name') or staff_name).strip()
        target_status = str(body.get('target_status') or 'done').strip()
        ok, _ = update_meal_status(group_id, session_type, staff_name, clicker_name, target_status)
        return jsonify({'ok': ok is True or ok == 'already'})
    except Exception as e:
        return jsonify({'ok': False, 'error': str(e)}), 500


@app.route('/api/liff/toggle-vesinh', methods=['POST'])
def api_toggle_vesinh():
    try:
        body = request.get_json(force=True) or {}
        group_id = _resolve_liff_group_id(body.get('group_id'))
        session_type = str(body.get('session') or 'vesinh_sang').strip()
        staff_name = str(body.get('name') or '').strip()
        clicker_name = str(body.get('user_name') or staff_name).strip()
        target_status = str(body.get('target_status') or 'done').strip()
        ok, _ = update_vesinh_status(group_id, session_type, staff_name, clicker_name, target_status)
        return jsonify({'ok': ok is True or ok == 'already'})
    except Exception as e:
        return jsonify({'ok': False, 'error': str(e)}), 500


@app.route('/api/liff/claim-coupon', methods=['POST'])
def api_liff_claim_coupon():
    try:
        body = request.get_json(force=True) or {}
        pk = str(body.get('pk') or '').strip()
        user_name = str(body.get('user_name') or 'Nhân viên').strip()
        prod_name = resolve_product_name_by_key(pk) or ''
        ok, res, rem, cat = claim_coupon_for_user(prod_name, user_name, product_key=pk)
        if ok:
            return jsonify({'ok': True, 'code': res, 'remaining': rem, 'product_name': prod_name or 'Sản phẩm', 'category': cat})
        return jsonify({'ok': False, 'error': res})
    except Exception as e:
        return jsonify({'ok': False, 'error': str(e)}), 500


@app.route('/api/liff/return-coupon', methods=['POST'])
def api_liff_return_coupon():
    try:
        body = request.get_json(force=True) or {}
        code = str(body.get('code') or '').strip()
        user_name = str(body.get('user_name') or 'Nhân viên').strip()
        ok, msg = return_coupon_to_warehouse(code, user_name, max_minutes=15)
        return jsonify({'ok': ok, 'message': msg})
    except Exception as e:
        return jsonify({'ok': False, 'message': str(e)}), 500


@app.route('/api/liff/add-handover', methods=['POST'])
def api_liff_add_handover():
    try:
        body = request.get_json(force=True) or {}
        group_id = _resolve_liff_group_id(body.get('group_id'))
        content = str(body.get('content') or '').strip()
        user_name = str(body.get('user_name') or 'Nhân viên').strip()
        if not content:
            return jsonify({'ok': False, 'error': 'Thiếu nội dung bàn giao.'}), 400
        item_id = add_handover_note(group_id, user_name, content)
        return jsonify({'ok': True, 'id': item_id})
    except Exception as e:
        return jsonify({'ok': False, 'error': str(e)}), 500


@app.route('/api/liff/resolve-handover', methods=['POST'])
def api_liff_resolve_handover():
    try:
        body = request.get_json(force=True) or {}
        ok, _ = resolve_handover(body.get('id'), body.get('user_name') or 'Nhân viên')
        return jsonify({'ok': bool(ok)})
    except Exception as e:
        return jsonify({'ok': False, 'error': str(e)}), 500


@app.route('/api/liff/add-issue', methods=['POST'])
def api_liff_add_issue():
    try:
        body = request.get_json(force=True) or {}
        group_id = _resolve_liff_group_id(body.get('group_id'))
        content = str(body.get('content') or '').strip()
        user_name = str(body.get('user_name') or 'Nhân viên').strip()
        if not content:
            return jsonify({'ok': False, 'error': 'Thiếu nội dung lỗi.'}), 400
        item_id = add_store_issue(group_id, user_name, content)
        return jsonify({'ok': True, 'id': item_id})
    except Exception as e:
        return jsonify({'ok': False, 'error': str(e)}), 500


@app.route('/api/liff/resolve-issue', methods=['POST'])
def api_liff_resolve_issue():
    try:
        body = request.get_json(force=True) or {}
        ok, _ = resolve_store_issue(body.get('id'), body.get('user_name') or 'Nhân viên')
        return jsonify({'ok': bool(ok)})
    except Exception as e:
        return jsonify({'ok': False, 'error': str(e)}), 500


@app.route('/api/liff/add-note', methods=['POST'])
def api_liff_add_note():
    try:
        body = request.get_json(force=True) or {}
        title = str(body.get('title') or '').strip()
        content = str(body.get('content') or '').strip()
        user_name = str(body.get('user_name') or 'Quản lý').strip()
        if not title or not content:
            return jsonify({'ok': False, 'error': 'Thiếu tiêu đề hoặc nội dung.'}), 400
        add_store_note('CTKM', title, content, user_name)
        return jsonify({'ok': True})
    except Exception as e:
        return jsonify({'ok': False, 'error': str(e)}), 500


@app.route('/liff', methods=['GET'])
def serve_liff_app():
    """Giao diện Mini Web-App 5-Tab chuẩn Mobile cho ĐMX Savico."""
    liff_id = (os.environ.get('LIFF_ID') or '').strip()
    default_gid = _resolve_liff_group_id(request.args.get('group_id'))
    return Response(render_liff_html(liff_id=liff_id, default_gid=default_gid, access_key=get_admin_webapp_token()), mimetype='text/html')


# --- XỬ LÝ SỰ KIỆN POSTBACK ---

@handler.add(PostbackEvent)
def handle_postback(event):
    data_str = event.postback.data
    data = dict(urllib.parse.parse_qsl(data_str))
    action = data.get('action')
    user_id = event.source.user_id
    event_group_id = getattr(event.source, 'group_id', None) or getattr(event.source, 'room_id', None)

    # 1. Gia hạn User
    if action == 'renew':
        target_id = data.get('id')
        duration_str = data.get('duration')
        
        delta, duration_text = parse_duration(duration_str)
        if not delta:
            line_bot_api.reply_message(event.reply_token, TextSendMessage(text="Thời hạn gia hạn không hợp lệ."))
            return

        try:
            start_date = datetime.now(pytz.timezone('Asia/Ho_Chi_Minh'))
            new_expiration_date = start_date + delta
            new_expiration_date_str = new_expiration_date.strftime('%Y-%m-%d')
            
            update_expiration_in_sheet(target_id, new_expiration_date_str)
            load_allowed_ids()

            reply_text = f"✅ Đã gia hạn thành công!\n- ID: {target_id}\n- Thêm: {duration_text}\n- Hạn mới: {new_expiration_date.strftime('%d-%m-%Y')}"
            line_bot_api.reply_message(event.reply_token, TextSendMessage(text=reply_text))

        except Exception as e:
            print(f"Lỗi khi gia hạn: {e}")
            line_bot_api.reply_message(event.reply_token, TextSendMessage(text="Có lỗi xảy ra khi gia hạn."))
        return

    # 1.5. Nút phát Lịch & Checklist đầu ca miễn phí qua reply_token
    if action == 'broadcast_shift':
        shift_type = data.get('shift')
        if not shift_type:
            tz_vietnam = pytz.timezone('Asia/Ho_Chi_Minh')
            shift_type = 'sang' if datetime.now(tz_vietnam).hour < 14 else 'chieu'
        target_gid = event_group_id or data.get('group_id') or os.environ.get('EMPLOYEE_GROUP_ID') or MAIN_CHECKLIST_GROUP_ID
        msgs = build_shift_broadcast_messages(target_gid, shift_type)
        if msgs:
            mark_shift_broadcast_sent(target_gid, shift_type)
            line_bot_api.reply_message(event.reply_token, msgs[:LINE_MAX_MESSAGES])
        else:
            line_bot_api.reply_message(event.reply_token, TextSendMessage(text="⚠️ Không có dữ liệu lịch hoặc checklist cho ca này."))
        return

    # 1.8. Mục 3: Xem kết quả cào dữ liệu BI qua Postback (Miễn phí 100% không tốn Push)
    if action == 'view_scraped_report':
        scrape_type_val = data.get('type', 'realtime')
        req_prefix = data.get('req', '')
        try:
            st_info = check_scrape_status()
            sig_status = st_info.get("status")
            if sig_status == "running":
                pending_flex = build_scrape_pending_flex(scrape_type_val, req_prefix)
                line_bot_api.reply_message(
                    event.reply_token,
                    FlexSendMessage(alt_text="⏳ Đang cào dữ liệu BI...", contents=pending_flex)
                )
                return

            if scrape_type_val == "luyke":
                flex_msg = build_luyke_flex()
                if isinstance(flex_msg, list):
                    carousel_content = {"type": "carousel", "contents": flex_msg}
                    line_bot_api.reply_message(
                        event.reply_token,
                        FlexSendMessage(alt_text="📊 BÁO CÁO LŨY KẾ (Cuộn Ngang P.1 & P.2)", contents=carousel_content)
                    )
                else:
                    line_bot_api.reply_message(
                        event.reply_token,
                        FlexSendMessage(alt_text="Báo Cáo Lũy Kế Savico", contents=flex_msg)
                    )
            else:
                rt_messages, _ = build_realtime_messages(max_messages=LINE_MAX_MESSAGES)
                if rt_messages:
                    reply_msgs = [FlexSendMessage(alt_text=m["alt_text"], contents=m["contents"]) for m in rt_messages]
                    line_bot_api.reply_message(event.reply_token, reply_msgs[:LINE_MAX_MESSAGES])
                else:
                    line_bot_api.reply_message(
                        event.reply_token,
                        TextSendMessage(text="⚠️ Báo cáo realtime quá lớn để gói gọn trong 5 tin nhắn. Vui lòng xem dashboard HTML.")
                    )
        except Exception as e:
            print(f"Lỗi xem báo cáo vừa cào: {e}")
            line_bot_api.reply_message(event.reply_token, TextSendMessage(text=f"⚠️ Lỗi hiển thị báo cáo: {e}"))
        return

    # 2. Hoàn thành Task công việc (Checklist Công việc — Tốc độ tức thì qua RAM Cache)
    if action == 'complete_task':
        task_id = str(data.get('task_id') or '').strip()
        shift_type = data.get('shift', 'sang')
        target_status = data.get('target_status', 'complete')
        
        if target_status == 'incomplete':
            return

        group_id = str(
            event_group_id
            or data.get('group_id')
            or os.environ.get('EMPLOYEE_GROUP_ID')
            or MAIN_CHECKLIST_GROUP_ID
        ).strip()

        try:
            user_name = get_cached_user_display_name(event_group_id, user_id, fallback="Nhân viên")
            all_records, resolved_gid = update_shift_task_status(
                group_id, task_id, shift_type, target_status, user_name
            )
            if all_records == "already":
                return

            if resolved_gid:
                group_id = resolved_gid

            if shift_type == 'vs':
                updated_flex_content = generate_combined_work_flex(
                    group_id, 'vs', all_records_prefetched=all_records
                )
                alt_text = "📸 Cập nhật checklist hình ảnh"
            elif is_kho_checklist_group(group_id):
                updated_flex_content = generate_combined_work_flex(
                    group_id, shift_type, all_records_prefetched=all_records
                )
                alt_text = f"📋 Cập nhật checklist ca {shift_type}"
            else:
                updated_flex_content = generate_checklist_flex(group_id, shift_type, all_records_prefetched=all_records)
                alt_text = f"📋 Cập nhật checklist ca {shift_type}"

            mark_shift_broadcast_sent(group_id, shift_type)
            line_bot_api.reply_message(
                event.reply_token,
                FlexSendMessage(alt_text=alt_text, contents=updated_flex_content)
            )

        except Exception as e:
            print(f"Lỗi nghiêm trọng khi xử lý postback hoàn thành công việc: {e}")
            try:
                line_bot_api.reply_message(
                    event.reply_token,
                    TextSendMessage(text=f"⚠️ Lỗi cập nhật công việc: {e}")
                )
            except:
                pass
        return

    # 2.5. Hoàn thành công việc phát sinh (Adhoc task — Tốc độ tức thì qua RAM Cache)
    if action == 'complete_adhoc_task':
        task_id = data.get('task_id')
        assignee = data.get('assignee')
        target_status = data.get('target_status', 'complete')
        shift_type = data.get('shift')
        group_id = event_group_id or os.environ.get('EMPLOYEE_GROUP_ID') or MAIN_CHECKLIST_GROUP_ID

        if target_status == 'incomplete':
            return

        try:
            user_name = get_cached_user_display_name(event_group_id, user_id, fallback=assignee or "Nhân viên")
            success, resolved_assignee, task_group_hash = update_adhoc_task_status(group_id, task_id, target_status, user_name)
            
            if success == "already":
                return
            if success:
                explicit_shift = data.get('shift') or None
                mode = 'all' if (task_id and str(task_id).startswith('all_')) else 'multi'
                updated_flex_content = generate_combined_work_flex(
                    group_id, shift_type=explicit_shift, adhoc_hash=task_group_hash, adhoc_mode=mode
                )
                alt_text = (
                    "📋 Checklist & Cập nhật công việc giao thêm"
                    if isinstance(updated_flex_content, dict) and updated_flex_content.get('type') == 'carousel'
                    else "📋 Cập nhật công việc giao thêm"
                )

                if updated_flex_content:
                    reply_with_auto_shift(
                        event.reply_token,
                        FlexSendMessage(alt_text=alt_text, contents=updated_flex_content),
                        group_id=event_group_id
                    )
                else:
                    reply_with_auto_shift(
                        event.reply_token,
                        TextSendMessage(text=f"✅ Đã đánh dấu hoàn tất công việc cho {resolved_assignee or user_name}."),
                        group_id=event_group_id
                    )
            else:
                reply_with_auto_shift(
                    event.reply_token,
                    TextSendMessage(text="ℹ️ Công việc này không còn trong danh sách hôm nay (có thể đã bị hủy hoặc đã qua ngày mới)."),
                    group_id=event_group_id
                )
        except Exception as e:
            print(f"Lỗi nghiêm trọng khi xử lý postback hoàn thành công việc phát sinh: {e}")
            try:
                line_bot_api.reply_message(
                    event.reply_token,
                    TextSendMessage(text=f"⚠️ Lỗi cập nhật công việc: {e}")
                )
            except Exception:
                pass
        return

    # 2.7. Xem danh mục phiếu giảm giá (GVGS)
    if action == 'view_coupon_menu':
        flex = build_category_menu_flex()
        reply_with_auto_shift(event.reply_token, FlexSendMessage(
            alt_text="🎟️ Danh mục phiếu giảm giá (GVGS)", contents=flex
        ), group_id=event_group_id)
        return

    # 2.8. Xem danh sách model thuộc ngành hàng
    if action == 'view_coupon_cat':
        cat = data.get('cat')
        flex = build_product_list_flex(cat)
        reply_with_auto_shift(event.reply_token, FlexSendMessage(
            alt_text=f"🎟️ Phiếu giảm giá {cat}", contents=flex
        ), group_id=event_group_id)
        return

    # 2.9. Cấp mã coupon cho nhân viên (Claim coupon)
    if action == 'claim_coupon':
        prod_key = data.get('pk')
        prod_name = data.get('prod')
        if prod_key and not prod_name:
            prod_name = resolve_product_name_by_key(prod_key) or ''
        cat_from_data = data.get('cat')
        user_name = get_cached_user_display_name(event_group_id, user_id, fallback="Nhân viên")

        success, res, remaining, category = claim_coupon_for_user(prod_name, user_name, product_key=prod_key)
        display_prod = prod_name or (resolve_product_name_by_key(prod_key) if prod_key else '') or 'Sản phẩm'
        if success:
            cat_name = cat_from_data or category or "Tất cả"
            claimed_flex = build_claimed_coupon_flex(display_prod, res, remaining, user_name)
            code_text_msg = TextSendMessage(text=str(res))
            updated_list_flex = build_product_list_flex(cat_name)

            messages_to_send = [
                FlexSendMessage(alt_text=f"🎟️ Nhận mã thành công cho {display_prod}: {res}", contents=claimed_flex),
                code_text_msg,
                FlexSendMessage(alt_text=f"🎟️ Phiếu giảm giá {cat_name} (Đã cập nhật)", contents=updated_list_flex)
            ]
            reply_with_auto_shift(event.reply_token, messages_to_send, group_id=event_group_id)
        else:
            reply_with_auto_shift(event.reply_token, TextSendMessage(text=f"⚠️ {res}"), group_id=event_group_id)
        return

    # 2.10. Trả lại mã coupon về kho trong 15 phút
    if action == 'return_coupon':
        code = data.get('code')
        user_name = get_cached_user_display_name(event_group_id, user_id, fallback="Nhân viên")
        ok, msg = return_coupon_to_warehouse(code, user_name, max_minutes=15)
        reply_with_auto_shift(event.reply_token, TextSendMessage(text=msg), group_id=event_group_id)
        return

    # 2.11. Xử lý Bàn giao ca & Báo lỗi quầy kệ
    if action == 'resolve_handover':
        item_id = data.get('id')
        user_name = get_cached_user_display_name(event_group_id, user_id, fallback="Nhân viên")
        gid = event_group_id or os.environ.get('EMPLOYEE_GROUP_ID') or MAIN_CHECKLIST_GROUP_ID
        ok, _ = resolve_handover(item_id, user_name)
        if ok == 'already':
            return
        flex = build_handover_flex(gid)
        reply_with_auto_shift(event.reply_token, FlexSendMessage(alt_text="📝 Sổ bàn giao ca (Đã cập nhật)", contents=flex), group_id=event_group_id)
        return

    if action == 'resolve_issue':
        item_id = data.get('id')
        user_name = get_cached_user_display_name(event_group_id, user_id, fallback="Nhân viên")
        gid = event_group_id or os.environ.get('EMPLOYEE_GROUP_ID') or MAIN_CHECKLIST_GROUP_ID
        ok, _ = resolve_store_issue(item_id, user_name)
        if ok == 'already':
            return
        flex = build_issues_flex(gid)
        reply_with_auto_shift(event.reply_token, FlexSendMessage(alt_text="🛠️ Sổ báo lỗi quầy kệ (Đã cập nhật)", contents=flex), group_id=event_group_id)
        return

    # 2.12. Nút bấm điều khiển nhanh từ Menu 1 chạm (`m`) & chân thẻ báo cáo
    if action == 'quick_cmd':
        cmd = str(data.get('cmd') or '').strip().upper()
        gid = event_group_id or os.environ.get('EMPLOYEE_GROUP_ID') or MAIN_CHECKLIST_GROUP_ID
        try:
            if cmd == 'RT1':
                rt_msgs, _ = build_realtime_messages(max_messages=LINE_MAX_MESSAGES)
                if rt_msgs:
                    reply_with_auto_shift(event.reply_token, [FlexSendMessage(alt_text=m["alt_text"], contents=m["contents"]) for m in rt_msgs][:LINE_MAX_MESSAGES], group_id=event_group_id)
                else:
                    reply_with_auto_shift(event.reply_token, TextSendMessage(text="⚠️ Chưa có dữ liệu realtime hôm nay."), group_id=event_group_id)
            elif cmd == 'LK1':
                flex_msg = build_luyke_flex()
                if isinstance(flex_msg, list):
                    reply_with_auto_shift(event.reply_token, FlexSendMessage(alt_text="📊 BÁO CÁO LŨY KẾ", contents={"type": "carousel", "contents": flex_msg}), group_id=event_group_id)
                else:
                    reply_with_auto_shift(event.reply_token, FlexSendMessage(alt_text="📊 BÁO CÁO LŨY KẾ", contents=flex_msg), group_id=event_group_id)
            elif cmd == 'RTNV':
                nv_msgs, _ = build_realtime_staff_detail_messages(max_messages=LINE_MAX_MESSAGES)
                if nv_msgs:
                    reply_with_auto_shift(event.reply_token, [FlexSendMessage(alt_text=m["alt_text"], contents=m["contents"]) for m in nv_msgs][:LINE_MAX_MESSAGES], group_id=event_group_id)
                else:
                    reply_with_auto_shift(event.reply_token, TextSendMessage(text="⚠️ Hôm nay chưa có nhân viên nào phát sinh doanh thu."), group_id=event_group_id)
            elif cmd == 'DAYSO':
                reply_with_auto_shift(event.reply_token, FlexSendMessage(alt_text="🎯 Trọng tâm đẩy số ngay", contents=build_dayso_flex()), group_id=event_group_id)
            elif cmd == 'CHOTCA':
                p_sum = get_pending_summary(gid)
                reply_with_auto_shift(event.reply_token, FlexSendMessage(alt_text="🏁 Tổng kết chốt ca", contents=build_chotca_flex(p_sum)), group_id=event_group_id)
            elif cmd == 'NHACVIEC':
                liff_u = resolve_admin_liff_url(gid) if (is_admin_only(user_id) and not event_group_id) else None
                reply_with_auto_shift(event.reply_token, FlexSendMessage(alt_text="🔔 Tổng hợp việc còn tồn", contents=build_pending_reminder_flex(gid, liff_url=liff_u)), group_id=event_group_id)
            elif cmd == 'BANGIAO':
                reply_with_auto_shift(event.reply_token, FlexSendMessage(alt_text="📝 Sổ bàn giao ca", contents=build_handover_flex(gid)), group_id=event_group_id)
            elif cmd == 'BAOLOI':
                reply_with_auto_shift(event.reply_token, FlexSendMessage(alt_text="🛠️ Sổ báo lỗi quầy kệ", contents=build_issues_flex(gid)), group_id=event_group_id)
            elif cmd == 'KHO':
                tz_vn = pytz.timezone('Asia/Ho_Chi_Minh')
                sh = 'sang' if datetime.now(tz_vn).hour < 15 else 'chieu'
                initialize_daily_tasks(gid, sh)
                fc = generate_combined_work_flex(gid, sh)
                if fc:
                    reply_with_auto_shift(event.reply_token, FlexSendMessage(alt_text=f"📋 Checklist ca {sh}", contents=fc), group_id=event_group_id)
            elif cmd == 'VESINH':
                vs_sess = get_current_vesinh_session()
                fc = generate_vesinh_flex(gid, vs_sess)
                if fc:
                    reply_with_auto_shift(event.reply_token, FlexSendMessage(alt_text="🧹 Phân công vệ sinh", contents=fc), group_id=event_group_id)
            elif cmd == 'AN':
                tz_vn = pytz.timezone('Asia/Ho_Chi_Minh')
                ms = 'ansang' if datetime.now(tz_vn).hour < 15 else 'anchieu'
                fc = generate_meal_flex(gid, ms)
                if fc:
                    reply_with_auto_shift(event.reply_token, FlexSendMessage(alt_text="🍱 Điểm danh ăn ca", contents=fc), group_id=event_group_id)
            elif cmd == 'NV':
                msg = send_daily_schedule('employee', return_msg_only=True)
                if msg:
                    reply_with_auto_shift(event.reply_token, msg, group_id=event_group_id)
            elif cmd == 'KPI':
                u_name = get_cached_user_display_name(event_group_id, user_id, fallback="Nhân viên")
                reply_with_auto_shift(event.reply_token, FlexSendMessage(alt_text="👤 KPI cá nhân hôm nay", contents=build_personal_kpi_flex(u_name)), group_id=event_group_id)
            elif cmd == 'CTKM':
                reply_with_auto_shift(event.reply_token, FlexSendMessage(alt_text="📢 Tra cứu nhanh CTKM", contents=build_store_notes_flex()), group_id=event_group_id)
        except Exception as e:
            print(f"Lỗi quick_cmd {cmd}: {e}")
            reply_with_auto_shift(event.reply_token, TextSendMessage(text=f"⚠️ Không thể thực hiện thao tác {cmd}: {e}"), group_id=event_group_id)
        return

    # 3. Check-in Ăn Sáng/Chiều
    if action == 'meal_checkin':
        session_type = data.get('session')
        staff_name = data.get('name')
        target_status = data.get('target_status', 'done')
        group_id = event_group_id or data.get('group_id') or os.environ.get('EMPLOYEE_GROUP_ID') or MAIN_CHECKLIST_GROUP_ID or 'default'

        clicker_name = get_cached_user_display_name(group_id, user_id, fallback="Nhân viên")
        status_code, time_str = update_meal_status(group_id, session_type, staff_name, clicker_name, target_status)
        
        if status_code is True:
            updated_flex = generate_meal_flex(group_id, session_type)
            if updated_flex:
                line_bot_api.reply_message(
                    event.reply_token,
                    FlexSendMessage(alt_text=f"Checklist ăn {session_type} updated", contents=updated_flex)
                )
        elif status_code == "already":
            return
        else:
            line_bot_api.reply_message(event.reply_token, TextSendMessage(text="❌ Lỗi: Không tìm thấy tên hoặc lỗi cập nhật."))
        return

    # 3.5. Check-in Vệ Sinh
    if action == 'complete_vesinh':
        session_type = data.get('session')
        staff_name = data.get('name')
        target_status = data.get('target_status', 'done')
        group_id = event_group_id or data.get('group_id') or os.environ.get('EMPLOYEE_GROUP_ID') or MAIN_CHECKLIST_GROUP_ID or 'default'

        clicker_name = get_cached_user_display_name(group_id, user_id, fallback="Nhân viên")
        status_code, time_str = update_vesinh_status(group_id, session_type, staff_name, clicker_name, target_status)
        
        if status_code is True:
            updated_flex = generate_vesinh_flex(group_id, session_type)
            if updated_flex:
                line_bot_api.reply_message(
                    event.reply_token,
                    FlexSendMessage(alt_text=f"Bảng phân công vệ sinh {session_type} updated", contents=updated_flex)
                )
        elif status_code == "already":
            return
        else:
            line_bot_api.reply_message(event.reply_token, TextSendMessage(text="❌ Lỗi: Không tìm thấy tên hoặc lỗi cập nhật."))
        return


def get_group_members(group_id):
    """
    Lấy danh sách người nhận việc chung @all từ 3 cột E/F/G của sheet `schedules` (có RAM Cache).
    """
    member_names = []
    try:
        _roster = get_task_roster()
        roster = []
        for _grp in ('PG', 'NV', 'QL+TC'):
            for _nm in _roster.get(_grp, []):
                if _nm not in roster:
                    roster.append(_nm)
        if roster:
            return roster
    except Exception as e_roster:
        print(f"Lỗi đọc roster từ sheet schedules: {e_roster}")

    try:
        records = get_cached_records('group_members', ttl=300)
        seen_names = set()
        for r in records:
            if str(r.get('group_id')) == str(group_id):
                name = r.get('display_name')
                if name:
                    seen_names.add(str(name).strip())
        if seen_names:
            member_names = sorted(list(seen_names))
    except Exception as e_cache:
        print(f"Lỗi lấy danh sách thành viên từ cache sheet: {e_cache}")

    if not member_names:
        try:
            from meal_handler import get_working_staff
            staff_morning = get_working_staff('ansang')
            staff_afternoon = get_working_staff('anchieu')
            all_staff = set()
            for s_type in ['NV', 'PG']:
                for name in staff_morning.get(s_type, []):
                    all_staff.add(name)
                for name in staff_afternoon.get(s_type, []):
                    all_staff.add(name)
            member_names = sorted(list(all_staff))
        except Exception as e_fallback:
            print(f"Lỗi fallback lấy nhân viên: {e_fallback}")
            
    return member_names


# --- XỬ LÝ TIN NHẮN ---

def _extract_mentionees(message):
    mention = getattr(message, 'mention', None)
    if not mention:
        return []
    out = []
    for m in getattr(mention, 'mentionees', None) or []:
        idx = getattr(m, 'index', None)
        ln = getattr(m, 'length', None)
        if idx is None or ln is None:
            continue
        out.append({'index': int(idx), 'length': int(ln),
                    'type': getattr(m, 'type', 'user') or 'user'})
    return out


@handler.add(MessageEvent, message=TextMessage)
def handle_message(event):
    user_message = event.message.text.strip()
    user_msg_upper = user_message.upper()
    user_id = event.source.user_id
    event_group_id = getattr(event.source, 'group_id', None) or getattr(event.source, 'room_id', None)
    source_id = event_group_id or user_id

    # Tự động lưu thành viên nhóm chạy ngầm (không chặn luồng xử lý lệnh)
    if getattr(event.source, 'type', '') == 'group' and event_group_id:
        try:
            disp_name = get_cached_user_display_name(event_group_id, user_id, fallback="")
            if disp_name:
                register_group_member(event_group_id, user_id, disp_name)
        except Exception as e_reg:
            print(f"Không thể lấy profile để lưu thành viên: {e_reg}")

    # 0. Giao công việc phát sinh (Adhoc task)
    lines = [line.strip() for line in user_message.split('\n') if line.strip()]
    _la_lenh_viec = is_work_command(lines)

    if _la_lenh_viec:
        group_id = event_group_id
        if not group_id:
            line_bot_api.reply_message(event.reply_token, TextSendMessage(
                text="⚠️ Chức năng giao việc chỉ sử dụng được trong nhóm chat."))
            return

        try:
            roster = get_task_roster()

            _mentionees = _extract_mentionees(event.message)
            if _mentionees:
                _fixed = resolve_mentions(event.message.text, _mentionees, roster)
                lines = [l.strip() for l in _fixed.split('\n') if l.strip()]

            parsed = parse_work_command(lines, roster)

            if parsed['errors']:
                msg = "⚠️ Chưa giao được việc, anh kiểm tra giúp em:\n"
                msg += "\n".join("• " + e for e in parsed['errors'][:6])
                msg += ("\n\nCú pháp: `việc @all:` rồi xuống dòng `- nội dung việc`.\n"
                        "Đích dùng được: @all @nv @pg @st, hoặc @156494, hoặc @Thảo.")
                reply_with_auto_shift(event.reply_token, TextSendMessage(text=msg), group_id=group_id)
                return

            plan = plan_assignments(parsed)
            if plan['mode'] == 'all':
                last_hash = add_all_adhoc_tasks(group_id, plan['names'],
                                                plan['task'])
            else:
                last_hash = add_multi_adhoc_tasks(group_id, plan['job'],
                                                  plan['pairs'])

            if not last_hash:
                line_bot_api.reply_message(event.reply_token, TextSendMessage(
                    text="❌ Có lỗi xảy ra khi lưu công việc."))
                return

            flex_content = generate_combined_work_flex(
                group_id, shift_type=None, adhoc_hash=last_hash, adhoc_mode=plan['mode']
            )
            alt_text = (
                "📋 Checklist & Công việc giao thêm"
                if isinstance(flex_content, dict) and flex_content.get('type') == 'carousel'
                else "📋 Bảng công việc giao thêm"
            )

            if flex_content:
                reply_with_auto_shift(
                    event.reply_token,
                    FlexSendMessage(alt_text=alt_text, contents=flex_content),
                    group_id=group_id
                )
            else:
                line_bot_api.reply_message(event.reply_token, TextSendMessage(
                    text="❌ Có lỗi xảy ra khi tạo danh sách công việc."))
        except Exception as e:
            print(f"Lỗi khi xử lý lệnh giao việc: {e}")
            line_bot_api.reply_message(event.reply_token, TextSendMessage(
                text="❌ Gặp lỗi khi xử lý giao việc."))
        return

    # 0b. Hủy / Xoá việc đã giao (CHỈ DÀNH RIÊNG CHO ADMIN_USER_ID)
    import unicodedata as _ud
    _norm_del_msg = _ud.normalize('NFC', user_message)
    _parts = _norm_del_msg.split()
    if (len(_parts) >= 2
            and _parts[0].upper() in ('HỦY', 'HUỶ', 'HUY', 'XÓA', 'XOÁ', 'XOA')
            and _parts[1].upper() in ('VIỆC', 'VIEC', 'TASK')):
        if not is_admin_only(user_id):
            reply_with_auto_shift(
                event.reply_token,
                TextSendMessage(text="🔒 Chỉ Quản lý mới có quyền xoá công việc."),
                group_id=event_group_id
            )
            return
        group_id = event_group_id or os.environ.get('EMPLOYEE_GROUP_ID') or MAIN_CHECKLIST_GROUP_ID
        if not group_id:
            line_bot_api.reply_message(event.reply_token, TextSendMessage(
                text="⚠️ Chưa xác định được nhóm công việc cần xoá."))
            return
        try:
            arg_raw = " ".join(_parts[2:]).strip() if len(_parts) >= 3 else ""
            arg_up = arg_raw.upper()
            token = None
            if not arg_raw or arg_up in ('CUỐI', 'CUOI', 'LAST', 'VỪA GIAO', 'VUA GIAO', 'MỚI NHẤT', 'MOI NHAT', 'GẦN NHẤT', 'GAN NHAT'):
                token, _, _ = find_latest_task_token(group_id)
            elif arg_raw.isdigit() and 1 <= int(arg_raw) <= 99:
                token, _ = find_task_token_by_stt(group_id, int(arg_raw))
                if not token:
                    reply_with_auto_shift(event.reply_token, TextSendMessage(
                        text=f"⚠️ Không tìm thấy công việc số {arg_raw} trong bảng hôm nay."), group_id=group_id)
                    return
            else:
                token = _parts[2].strip()

            if not token:
                reply_with_auto_shift(event.reply_token, TextSendMessage(
                    text="ℹ️ Hôm nay chưa có công việc giao thêm nào để xoá."), group_id=group_id)
                return

            removed, ten_viec = cancel_task_group(group_id, token)
            if removed:
                # Hiển thị gọn tên việc chính (nếu phân nhánh lấy phần trước dấu '|')
                clean_titles = []
                for tv in ten_viec:
                    lead = tv.split(' | ', 1)[0].strip() if ' | ' in tv else tv.strip()
                    if lead and lead not in clean_titles:
                        clean_titles.append(lead)
                ds = ", ".join(clean_titles[:3]) or ", ".join(ten_viec[:3])
                updated_flex = generate_today_adhoc_flex(group_id)
                confirm_txt = f"🗑️ Đã xoá việc: {ds}\n• Mã: {token} ({removed} lượt giao)"
                if updated_flex:
                    reply_with_auto_shift(
                        event.reply_token,
                        [
                            TextSendMessage(text=confirm_txt),
                            FlexSendMessage(alt_text="📋 Bảng công việc giao thêm", contents=updated_flex)
                        ],
                        group_id=group_id
                    )
                else:
                    reply_with_auto_shift(
                        event.reply_token,
                        TextSendMessage(text=confirm_txt + "\n✨ Hiện không còn việc giao thêm nào trong hôm nay."),
                        group_id=group_id
                    )
            else:
                reply_with_auto_shift(event.reply_token, TextSendMessage(
                    text=f"⚠️ Không tìm thấy việc nào khớp “{arg_raw or token}” để xoá.\n💡 Cách dùng: `xoa viec cuoi`, `xoa viec 1`, hoặc `xoa viec <Mã 6 ký tự>`."), group_id=group_id)
        except Exception as e:
            print(f"Lỗi khi xoá việc: {e}")
            line_bot_api.reply_message(event.reply_token, TextSendMessage(
                text="❌ Gặp lỗi khi xoá việc."))
        return

    # 0c. Lệnh nạp mã giảm giá
    if (user_msg_upper.startswith('ADD COUPON') or 
        user_msg_upper.startswith('THEM COUPON') or 
        user_msg_upper.startswith('THÊM COUPON') or
        user_msg_upper.startswith('NẠP COUPON') or
        user_msg_upper.startswith('NAP COUPON')):
        content_after = re.sub(r'^(?:ADD|THEM|THÊM|NẠP|NAP)\s+COUPON\s*:?', '', user_message, flags=re.IGNORECASE).strip()
        if content_after:
            count, prods, dup_count = import_coupons_from_text(content_after)
            if count == -1:
                err_detail = prods[0] if prods else "Không rõ nguyên nhân"
                reply = f"❌ Lỗi khi lưu mã giảm giá lên Google Sheets (chưa được lưu):\n{err_detail}\n\nVui lòng thử lại sau vài giây hoặc kiểm tra kết nối Google Sheets."
            elif count > 0:
                p_sample = ", ".join(prods[:4])
                if len(prods) > 4:
                    p_sample += f" và {len(prods) - 4} model khác"
                reply = f"✅ Đã lưu thành công {count} mã giảm giá lên Google Sheets!\n📦 Áp dụng cho: {p_sample}."
                if dup_count > 0:
                    reply += f"\nℹ️ Đã tự động bỏ qua {dup_count} mã bị trùng lặp."
                reply += "\n\n👉 Nhân viên có thể gõ `gvgs` để nhận mã."
            elif dup_count > 0:
                reply = f"ℹ️ Tất cả {dup_count} mã trong nội dung gửi đã tồn tại trên hệ thống từ trước (không nạp trùng lặp)."
            else:
                reply = "⚠️ Không tìm thấy mã hợp lệ từ nội dung đã gửi. Vui lòng kiểm tra lại định dạng (mỗi dòng gồm Ngày : Sản phẩm : Mã)."
        else:
            reply = "⚠️ Vui lòng gửi theo cú pháp:\n`ADD COUPON:` rồi xuống dòng dán danh sách mã."
        reply_with_auto_shift(event.reply_token, TextSendMessage(text=reply), group_id=event_group_id)
        return

    # Lệnh xóa toàn bộ mã giảm giá (Khóa quyền Quản lý để tránh xóa nhầm)
    if user_msg_upper in ['XOA GVGS', 'XÓA GVGS', 'CLEAR GVGS', 'RESET GVGS', 'XOA COUPON', 'XÓA COUPON']:
        if not is_manager_user(user_id):
            reply_with_auto_shift(event.reply_token, TextSendMessage(text="🔒 Chỉ tài khoản Quản lý mới có quyền xóa toàn bộ kho mã giảm giá (GVGS)."), group_id=event_group_id)
            return
        success, msg = clear_all_coupons()
        reply_with_auto_shift(event.reply_token, TextSendMessage(text=msg), group_id=event_group_id)
        return

    # Kiểm soát kho Coupon cho quản lý (`CHECK GVGS` / `LICH SU GVGS`)
    if user_msg_upper in ['CHECK GVGS', 'LICH SU GVGS', 'LỊCH SỬ GVGS', 'AI LAY MA', 'AI LẤY MÃ', 'TON KHO GVGS']:
        flex = build_coupon_audit_flex()
        reply_with_auto_shift(event.reply_token, FlexSendMessage(alt_text="📊 Kiểm soát kho Coupon (GVGS)", contents=flex), group_id=event_group_id)
        return

    # Tìm mã GVGS nhanh 1 bước (`gvgs lg`, `gvgs tivi 55`, `mã samsung`)
    if (user_msg_upper.startswith(('GVGS ', 'COUPON ', 'MÃ ', 'MA '))
            and len(user_message.split(None, 1)) == 2
            and not user_msg_upper.startswith(('MÃ GIẢM GIÁ', 'MA GIAM GIA'))):
        kw = user_message.split(None, 1)[1].strip()
        if kw:
            flex = build_coupon_search_flex(kw)
            reply_with_auto_shift(event.reply_token, FlexSendMessage(alt_text=f"🔍 Tìm mã GVGS: {kw}", contents=flex), group_id=event_group_id)
            return

    # 0d. Lệnh xem và nhận phiếu giảm giá (GVGS)
    if user_msg_upper in ['GVGS', 'COUPON', 'MA GIAM GIA', 'MÃ GIẢM GIÁ', 'GIAM GIA', 'GIẢM GIÁ']:
        flex = build_category_menu_flex()
        reply_with_auto_shift(event.reply_token, FlexSendMessage(
            alt_text="🎟️ Danh mục phiếu giảm giá (GVGS)", contents=flex
        ), group_id=event_group_id)
        return

    # 0d2. Bảng Điều Khiển Nút Bấm 1 Chạm (`m`, `menu`, `menu bot`)
    if user_msg_upper in ['M', 'MENU', 'MENU BOT', '#MENU']:
        liff_u = resolve_admin_liff_url(os.environ.get('EMPLOYEE_GROUP_ID') or MAIN_CHECKLIST_GROUP_ID) if (is_admin_only(user_id) and not event_group_id) else None
        flex = build_interactive_menu_flex(liff_url=liff_u)
        reply_with_auto_shift(event.reply_token, FlexSendMessage(alt_text="⚡ Bảng Điều Khiển ĐMX Savico", contents=flex), group_id=event_group_id)
        return

    # 0d3. Đẩy số, Chốt ca, KPI cá nhân, Nhắc việc tồn, Bàn giao ca, Báo lỗi quầy, CTKM, Check Bot
    if user_msg_upper in ['ĐẨY SỐ', 'DAY SO', 'DAYSO', 'THIDUA', 'THI ĐUA GẤP']:
        reply_with_auto_shift(event.reply_token, FlexSendMessage(alt_text="🎯 Trọng tâm đẩy số ngay", contents=build_dayso_flex()), group_id=event_group_id)
        return

    if user_msg_upper in ['CHỐT CA', 'CHOT CA', 'CHOTCA', 'CHỐT NGÀY', 'CHOT NGAY', 'TỔNG KẾT CA', 'TONG KET CA']:
        gid = event_group_id or os.environ.get('EMPLOYEE_GROUP_ID') or MAIN_CHECKLIST_GROUP_ID
        p_sum = get_pending_summary(gid)
        reply_with_auto_shift(event.reply_token, FlexSendMessage(alt_text="🏁 Tổng kết chốt ca", contents=build_chotca_flex(p_sum)), group_id=event_group_id)
        return

    if user_msg_upper in ['KPI', 'SỐ CỦA TÔI', 'SO CUA TOI', 'TOI', 'TÔI'] or user_msg_upper.startswith('KPI '):
        q_name = user_message[4:].strip() if user_msg_upper.startswith('KPI ') else get_cached_user_display_name(event_group_id, user_id, fallback="Nhân viên")
        reply_with_auto_shift(event.reply_token, FlexSendMessage(alt_text=f"👤 KPI cá nhân: {q_name}", contents=build_personal_kpi_flex(q_name)), group_id=event_group_id)
        return

    if user_msg_upper in ['NHẮC VIỆC', 'NHAC VIEC', 'NHACVIEC', 'ĐÔN ĐỐC', 'DON DOC', 'AI CHƯA XONG', 'AI CHUA XONG', 'CÒN AI', 'CON AI']:
        gid = event_group_id or os.environ.get('EMPLOYEE_GROUP_ID') or MAIN_CHECKLIST_GROUP_ID
        liff_u = resolve_admin_liff_url(gid) if (is_admin_only(user_id) and not event_group_id) else None
        reply_with_auto_shift(event.reply_token, FlexSendMessage(alt_text="🔔 Tổng hợp việc còn tồn", contents=build_pending_reminder_flex(gid, liff_url=liff_u)), group_id=event_group_id)
        return

    if user_msg_upper in ['BG', 'BÀN GIAO', 'BAN GIAO', 'BANGIAO'] or user_msg_upper.startswith(('BG ', 'BÀN GIAO ', 'BAN GIAO ')):
        gid = event_group_id or os.environ.get('EMPLOYEE_GROUP_ID') or MAIN_CHECKLIST_GROUP_ID
        content_bg = re.sub(r'^(?:BG|BÀN\s+GIAO|BAN\s+GIAO)\s*:?', '', user_message, flags=re.IGNORECASE).strip()
        if content_bg:
            u_name = get_cached_user_display_name(event_group_id, user_id, fallback="Nhân viên")
            add_handover_note(gid, u_name, content_bg)
        reply_with_auto_shift(event.reply_token, FlexSendMessage(alt_text="📝 Sổ bàn giao ca", contents=build_handover_flex(gid)), group_id=event_group_id)
        return

    if user_msg_upper in ['BÁO LỖI', 'BAO LOI', 'BAOLOI', 'LỖI QUẦY', 'LOI QUAY'] or user_msg_upper.startswith(('BÁO LỖI ', 'BAO LOI ')):
        gid = event_group_id or os.environ.get('EMPLOYEE_GROUP_ID') or MAIN_CHECKLIST_GROUP_ID
        content_err = re.sub(r'^(?:BÁO\s+LỖI|BAO\s+LOI)\s*:?', '', user_message, flags=re.IGNORECASE).strip()
        if content_err:
            u_name = get_cached_user_display_name(event_group_id, user_id, fallback="Nhân viên")
            add_store_issue(gid, u_name, content_err)
        reply_with_auto_shift(event.reply_token, FlexSendMessage(alt_text="🛠️ Sổ báo lỗi quầy kệ", contents=build_issues_flex(gid)), group_id=event_group_id)
        return

    if user_msg_upper.startswith(('THEM CTKM ', 'THÊM CTKM ')):
        raw_note = re.sub(r'^(?:THEM|THÊM)\s+CTKM\s*:?', '', user_message, flags=re.IGNORECASE).strip()
        if '|' in raw_note:
            t_part, c_part = raw_note.split('|', 1)
            u_name = get_cached_user_display_name(event_group_id, user_id, fallback="Quản lý")
            add_store_note('CTKM', t_part.strip(), c_part.strip(), u_name)
            reply_with_auto_shift(event.reply_token, FlexSendMessage(alt_text="📢 Đã lưu CTKM", contents=build_store_notes_flex()), group_id=event_group_id)
        else:
            reply_with_auto_shift(event.reply_token, TextSendMessage(text="⚠️ Cú pháp: `THEM CTKM Tiêu đề | Nội dung chi tiết`"), group_id=event_group_id)
        return

    if user_msg_upper in ['CTKM', 'KHUYẾN MÃI', 'KHUYEN MAI', 'TRẢ GÓP', 'TRA GOP', 'BẢO HÀNH', 'BAO HANH']:
        kw_note = None if user_msg_upper in ('CTKM', 'KHUYẾN MÃI', 'KHUYEN MAI') else user_message
        reply_with_auto_shift(event.reply_token, FlexSendMessage(alt_text="📢 Tra cứu nhanh CTKM", contents=build_store_notes_flex(kw_note)), group_id=event_group_id)
        return

    if user_msg_upper in ['CHECK BOT', 'TEST BOT', 'TRẠNG THÁI BOT', 'TRANG THAI BOT']:
        st_info = {}
        try:
            st_info = check_scrape_status()
        except Exception:
            pass
        reply_with_auto_shift(event.reply_token, FlexSendMessage(alt_text="🩺 Tình trạng hệ thống Bot", contents=build_bot_health_flex(st_info)), group_id=event_group_id)
        return

    # 0e. Lệnh mở nhanh Giao diện Web App (CHỈ DÀNH RIÊNG CHO ADMIN_USER_ID)
    if user_msg_upper in ['APP', 'WEB', 'LIFF', 'QUANLY', 'QUẢN LÝ', 'GIAOVIEC', 'GIAO VIỆC']:
        if not is_admin_only(user_id):
            reply_with_auto_shift(event.reply_token, TextSendMessage(text="🔒 Mini Web-App chỉ dành riêng cho Quản lý."), group_id=event_group_id)
            return
        if event_group_id:
            reply_with_auto_shift(
                event.reply_token,
                TextSendMessage(text="🔒 Để bảo mật link riêng (tránh người khác trong nhóm bấm chung), bạn nhắn `app` vào khung chat riêng (1-1) với bot nhé — mở lên vẫn điều khiển thẳng nhóm siêu thị."),
                group_id=event_group_id
            )
            return
        target_url = resolve_admin_liff_url(os.environ.get('EMPLOYEE_GROUP_ID') or MAIN_CHECKLIST_GROUP_ID)
        if not target_url:
            line_bot_api.reply_message(
                event.reply_token,
                TextSendMessage(text="⚠️ Chưa cấu hình RENDER_EXTERNAL_URL hoặc LIFF_URL trên hệ thống.")
            )
            return
        app_bubble = {
            "type": "bubble",
            "size": "mega",
            "header": {
                "type": "box",
                "layout": "vertical",
                "backgroundColor": "#0284C7",
                "paddingAll": "md",
                "contents": [
                    {"type": "text", "text": "🌐 MINI WEB-APP ĐMX SAVICO", "weight": "bold", "size": "md", "color": "#FFFFFF"},
                    {"type": "text", "text": "Giao việc trực quan • Checklist Kho • Vệ sinh & Ăn ca", "size": "xxs", "color": "#E0F2FE", "margin": "xs"}
                ]
            },
            "body": {
                "type": "box",
                "layout": "vertical",
                "paddingAll": "md",
                "spacing": "sm",
                "contents": [
                    {
                        "type": "text",
                        "text": "• Xem & đánh dấu hoàn tất công việc cực nhanh.\n• Tick chọn nhân viên bằng Checkbox để giao việc mà không cần nhớ cú pháp gõ tay.\n• Theo dõi phân công Vệ sinh, Điểm danh ăn và Lịch làm việc.",
                        "size": "xs",
                        "color": "#334155",
                        "wrap": True
                    }
                ]
            },
            "footer": {
                "type": "box",
                "layout": "vertical",
                "paddingAll": "sm",
                "contents": [
                    {
                        "type": "button",
                        "action": {
                            "type": "uri",
                            "label": "🚀 Mở Web App Ngay",
                            "uri": target_url
                        },
                        "style": "primary",
                        "color": "#0284C7",
                        "height": "sm"
                    }
                ]
            }
        }
        reply_with_auto_shift(
            event.reply_token,
            FlexSendMessage(alt_text="🌐 Mở Mini Web-App ĐMX Savico", contents=app_bubble),
            group_id=event_group_id
        )
        return

    # 0f. Lệnh Mở Ca thủ công 1 chạm (Phát trọn bộ Lịch + Checklist bằng reply_token miễn phí)
    if user_msg_upper in ['MỞ CA', 'MO CA', 'MOCA', 'MỞ CA SÁNG', 'MO CA SANG', 'MỞ CA CHIỀU', 'MO CA CHIEU']:
        target_gid = event_group_id or os.environ.get('EMPLOYEE_GROUP_ID') or MAIN_CHECKLIST_GROUP_ID
        if 'SÁNG' in user_msg_upper or 'SANG' in user_msg_upper:
            shift_type = 'sang'
        elif 'CHIỀU' in user_msg_upper or 'CHIEU' in user_msg_upper:
            shift_type = 'chieu'
        else:
            tz_vietnam = pytz.timezone('Asia/Ho_Chi_Minh')
            shift_type = 'sang' if datetime.now(tz_vietnam).hour < 14 else 'chieu'

        msgs = build_shift_broadcast_messages(target_gid, shift_type)
        if msgs:
            mark_shift_broadcast_sent(target_gid, shift_type)
            line_bot_api.reply_message(event.reply_token, msgs[:LINE_MAX_MESSAGES])
        else:
            line_bot_api.reply_message(event.reply_token, TextSendMessage(text="⚠️ Không tìm thấy lịch hoặc checklist cho ca này."))
        return

    # 1. Admin ADD
    if user_msg_upper.startswith('ADD '):
        if user_id != ADMIN_USER_ID:
            line_bot_api.reply_message(event.reply_token, TextSendMessage(text="Bạn không có quyền thực hiện lệnh này."))
            return

        parts = user_message.split()
        if len(parts) != 3:
            reply = "Sai cú pháp. Sử dụng: add [ID] [thời hạn]\nVí dụ:\n- `add U... 3d` (3 ngày)\n- `add C... 1m` (1 tháng)\n- `add U... 0` (vĩnh viễn)"
            line_bot_api.reply_message(event.reply_token, TextSendMessage(text=reply))
            return
            
        target_id = parts[1]
        duration_str = parts[2]
        
        delta, duration_text = parse_duration(duration_str)
        if not delta:
            line_bot_api.reply_message(event.reply_token, TextSendMessage(text="Thời hạn không hợp lệ."))
            return

        try:
            if duration_str == '0':
                expiration_date_str = '9999-12-31'
                reply_duration = "vĩnh viễn"
            else:
                start_date = datetime.now(pytz.timezone('Asia/Ho_Chi_Minh'))
                expiration_date = start_date + delta
                expiration_date_str = expiration_date.strftime('%Y-%m-%d')
                reply_duration = f"{duration_text} (hết hạn ngày {expiration_date.strftime('%d-%m-%Y')})"
        
            action_text = update_expiration_in_sheet(target_id, expiration_date_str)
            load_allowed_ids()
            
            reply_text = f"✅ {action_text} thành công!\n- ID: {target_id}\n- Thời hạn: {reply_duration}"
            line_bot_api.reply_message(event.reply_token, TextSendMessage(text=reply_text))
            
        except Exception as e:
            print(f"Lỗi khi cập nhật Google Sheet: {e}")
            line_bot_api.reply_message(event.reply_token, TextSendMessage(text="Có lỗi xảy ra khi cập nhật ID."))
        return

    # 2. Check quyền
    is_controlled_environment = bool(allowed_ids_cache) and ADMIN_USER_ID
    if is_controlled_environment and source_id not in allowed_ids_cache:
        public_commands = ['ID', 'MENU BOT']
        if user_msg_upper not in public_commands and user_id != ADMIN_USER_ID:
            print(f"Bỏ qua tin nhắn từ ID không được phép: {source_id}")
            return

    # 3. ID
    if user_msg_upper == 'ID':
        reply_text = f'👤 User ID:\n{user_id}'
        if event_group_id:
            reply_text = f'👥 Group ID:\n{source_id}\n\n' + reply_text
        reply_with_auto_shift(event.reply_token, TextSendMessage(text=reply_text), group_id=event_group_id)
        return

    # 4. MENU
    if user_msg_upper == 'MENU BOT':
        menu_text = (
            "🤖 **MENU HƯỚNG DẪN BOT** 🤖\n"
            "----------------------------------\n"
            "**🌐 WEB APP QUẢN LÝ & GIAO VIỆC:**\n"
            "• `app` hoặc `liff` - Mở giao diện Web App trực quan.\n"
            "• `mở ca` - Phát Lịch & Checklist đầu ca (Miễn phí).\n"
            "\n"
            "**🍱 ĐIỂM DANH ĂN & VỆ SINH:**\n"
            "• `ăn` / `ansang` / `anchieu` - Điểm danh ăn.\n"
            "• `vesinh` - Phân công khu vực vệ sinh.\n"
            "\n"
            "**✅ CHECKLIST CÔNG VIỆC:**\n"
            "• `sang` / `chieu` - Checklist kho Sáng/Chiều.\n"
            "• `vs` - Checklist hình ảnh trước 10h.\n"
            "\n"
            "**📅 LỊCH LÀM VIỆC:**\n"
            "• `nv` / `pg` - Lịch hôm nay.\n"
            "• `nv2`..`nv8` - Lịch NV theo thứ.\n"
            "\n"
            "**📊 BÁO CÁO DOANH THU:**\n"
            "• `RT1` / `LK1` / `NV0` - Báo cáo Savico.\n"
            "• `ST [Mã ST]` / `bxh` - Báo cáo cụm.\n"
            "\n"
            "**🎟️ PHIẾU GIẢM GIÁ:**\n"
            "• `gvgs` - Danh mục phiếu giảm giá."
        )
        reply_with_auto_shift(event.reply_token, TextSendMessage(text=menu_text), group_id=event_group_id)
        return

    # 4.5. Checklist hình ảnh (VS)
    if user_msg_upper in ['VS', 'HÌNH ẢNH', 'HINH ANH', 'CHECKLIST VS']:
        group_id = event_group_id or os.environ.get('EMPLOYEE_GROUP_ID') or MAIN_CHECKLIST_GROUP_ID
        try:
            initialize_daily_tasks(group_id, 'vs')
            flex_content = generate_combined_work_flex(group_id, 'vs')
            if flex_content:
                message = FlexSendMessage(alt_text="📸 Checklist hình ảnh trước 10h sáng", contents=flex_content)
                reply_with_auto_shift(event.reply_token, message, group_id=group_id)
            else:
                line_bot_api.reply_message(event.reply_token, TextSendMessage(text="Không thể tạo checklist hình ảnh."))
        except Exception as e:
            print(f"Lỗi khi xử lý lệnh checklist VS: {e}")
            line_bot_api.reply_message(event.reply_token, TextSendMessage(text=f"⚠️ Gặp lỗi khi tạo checklist hình ảnh: {e}"))
        return

    # === 5. XỬ LÝ LỆNH ĂN UỐNG ===
    cmd_normalized = user_message.lower().replace(" ", "")
    meal_cmds = ['ansang', 'anchieu', 'an', 'ăn']
    
    if cmd_normalized in meal_cmds:
        group_id = event_group_id
        if not group_id:
            line_bot_api.reply_message(event.reply_token, TextSendMessage(text="⚠️ Lệnh này chỉ hoạt động trong nhóm chat."))
            return

        session_type = None
        if cmd_normalized == 'ansang': session_type = 'ansang'
        elif cmd_normalized == 'anchieu': session_type = 'anchieu'
        elif cmd_normalized in ['an', 'ăn']:
            tz_vietnam = pytz.timezone('Asia/Ho_Chi_Minh')
            current_hour = datetime.now(tz_vietnam).hour
            session_type = 'ansang' if current_hour < 15 else 'anchieu'

        if session_type:
            try:
                flex_content = generate_meal_flex(group_id, session_type)
                if flex_content:
                    alt = "Check list ăn trưa" if session_type == 'ansang' else "Check list ăn tối"
                    reply_with_auto_shift(event.reply_token, FlexSendMessage(alt_text=alt, contents=flex_content), group_id=group_id)
                else:
                    reply_with_auto_shift(event.reply_token, TextSendMessage(text="⚠️ Không tìm thấy dữ liệu lịch hoặc toàn bộ nhân sự đều OFF."), group_id=group_id)
            except Exception as e:
                print(f"Lỗi tạo meal flex: {e}")
        return

    # === 5.5 XỬ LÝ LỆNH VỆ SINH (VESINH) ===
    if cmd_normalized.startswith('vesinh') or cmd_normalized.startswith('vệsinh') or cmd_normalized in ['ve sinh', 'vệ sinh']:
        group_id = event_group_id
        if not group_id:
            line_bot_api.reply_message(event.reply_token, TextSendMessage(text="⚠️ Lệnh này chỉ hoạt động trong nhóm chat."))
            return

        session_type = None
        if 'sang' in cmd_normalized or 'sáng' in cmd_normalized:
            session_type = 'vesinh_sang'
        elif 'chieu' in cmd_normalized or 'chiều' in cmd_normalized:
            session_type = 'vesinh_chieu'
        else:
            session_type = get_current_vesinh_session()

        if session_type:
            try:
                flex_content = generate_vesinh_flex(group_id, session_type)
                if flex_content:
                    alt = "Bảng phân công vệ sinh Ca Sáng" if session_type == 'vesinh_sang' else "Bảng phân công vệ sinh Ca Chiều"
                    reply_with_auto_shift(event.reply_token, FlexSendMessage(alt_text=alt, contents=flex_content), group_id=group_id)
                else:
                    reply_with_auto_shift(event.reply_token, TextSendMessage(text="⚠️ Không tìm thấy dữ liệu lịch vệ sinh hoặc toàn bộ nhân sự đều OFF."), group_id=group_id)
            except Exception as e:
                print(f"Lỗi tạo vesinh flex: {e}")
        return

    # 6. Checklist công việc (Sang/Chieu/Kho)
    is_sang = user_msg_upper in ['SANG', 'SÁNG', 'CA SANG', 'CA SÁNG', 'CHECKLIST SANG', 'CHECKLIST SÁNG', 'KHO SANG', 'KHO SÁNG']
    is_chieu = user_msg_upper in ['CHIEU', 'CHIỀU', 'CA CHIEU', 'CA CHIỀU', 'CHECKLIST CHIEU', 'CHECKLIST CHIỀU', 'KHO CHIEU', 'KHO CHIỀU']
    is_kho = user_msg_upper in ['KHO', 'CHECKLIST KHO', 'CHECKLIST']

    if is_sang or is_chieu or is_kho:
        if is_sang:
            shift_type = 'sang'
        elif is_chieu:
            shift_type = 'chieu'
        else:
            tz_vietnam = pytz.timezone('Asia/Ho_Chi_Minh')
            shift_type = 'sang' if datetime.now(tz_vietnam).hour < 15 else 'chieu'

        group_id = event_group_id or os.environ.get('EMPLOYEE_GROUP_ID') or MAIN_CHECKLIST_GROUP_ID
        try:
            initialize_daily_tasks(group_id, shift_type)
            flex_content = generate_combined_work_flex(group_id, shift_type)
            alt_text = f"📋 Checklist ca {shift_type} & Việc giao thêm"
            
            mark_shift_broadcast_sent(group_id, shift_type)
            if flex_content:
                message = FlexSendMessage(alt_text=alt_text, contents=flex_content)
                line_bot_api.reply_message(event.reply_token, message)
            else:
                line_bot_api.reply_message(event.reply_token, TextSendMessage(text=f"Không thể tạo checklist cho ca {shift_type}."))

        except Exception as e:
            print(f"Lỗi khi xử lý lệnh checklist '{shift_type}': {e}")
            line_bot_api.reply_message(event.reply_token, TextSendMessage(text=f"⚠️ Gặp lỗi khi tạo checklist ca {shift_type}: {e}"))
        return

    # === DMX SAVICO CODES: LK1, NV1, RT1 & CAO ===
    if user_msg_upper in ['LK1', 'LK', 'LK 1']:
        try:
            flex_msg = build_luyke_flex()
        except Exception as e:
            print(f"Lỗi khởi tạo báo cáo lũy kế: {e}")
            line_bot_api.reply_message(event.reply_token, TextSendMessage(text=f"Lỗi tạo báo cáo lũy kế: {str(e)}"))
            return
            
        try:
            if isinstance(flex_msg, list):
                carousel_content = {"type": "carousel", "contents": flex_msg}
                reply_with_auto_shift(event.reply_token, FlexSendMessage(alt_text="📊 BÁO CÁO LŨY KẾ (Cuộn Ngang P.1 & P.2)", contents=carousel_content), group_id=event_group_id)
            else:
                reply_with_auto_shift(event.reply_token, FlexSendMessage(alt_text="Báo Cáo Lũy Kế Savico", contents=flex_msg), group_id=event_group_id)
        except Exception as e:
            # Mục 5: Tuyệt đối KHÔNG gọi push_message báo lỗi làm tốn quota nhóm
            print(f"Lỗi gửi Flex LK1 (không push dự phòng): {e}")
        return

    if user_msg_upper in ['#LENH', '#LỆNH', 'HELP', '#HELP', 'MENU', '#CUPHAP', 'CÚ PHÁP', 'CUPHAP']:
        try:
            help_bubble = build_help_commands_flex()
            reply_with_auto_shift(
                event.reply_token,
                FlexSendMessage(alt_text="📖 Danh Sách Câu Lệnh Hỗ Trợ", contents=help_bubble),
                group_id=event_group_id
            )
        except Exception as e:
            print(f"Lỗi gửi bảng lệnh trợ giúp: {e}")
            try:
                line_bot_api.reply_message(event.reply_token, TextSendMessage(text=f"Lỗi gửi trợ giúp: {str(e)}"))
            except Exception as pe:
                print(f"Lỗi gửi reply dự phòng: {pe}")
        return

    cmd_clean = user_message.lower().replace(" ", "")
    has_nv_search_query = (
        user_msg_upper.startswith('NV ') and len(user_message[3:].strip()) > 0
    ) or (
        user_msg_upper.startswith(('NV:', 'NV0 ', 'NV1 ')) and len(user_message[4:].strip()) > 0
    )
    is_nv_kpi_cmd = (
        user_msg_upper in ['NV0', 'NV1', 'NV2'] or 
        cmd_clean in ['nv0', 'nv1', 'nv2'] or 
        user_msg_upper.startswith(('NV0 ', 'NV1 ', 'NV2 ', 'NV:')) or
        has_nv_search_query
    ) and not re.match(r"^(NV|PG)([2-8])$", user_msg_upper)

    if is_nv_kpi_cmd:
        try:
            flex_bubbles = build_nhanvien_flex()
        except Exception as e:
            print(f"Lỗi khởi tạo báo cáo nhân viên: {e}")
            try:
                line_bot_api.reply_message(event.reply_token, TextSendMessage(text=f"Lỗi tạo báo cáo nhân viên: {str(e)}"))
            except Exception as pe:
                print(f"Lỗi gửi reply dự phòng: {pe}")
            return
            
        try:
            if not isinstance(flex_bubbles, list):
                flex_bubbles = [flex_bubbles]

            overview_bubble = flex_bubbles[0]
            staff_bubbles = flex_bubbles[1:]

            if cmd_clean == 'nv0':
                overview_msg = FlexSendMessage(alt_text="🏆 Bảng Xếp Hạng Doanh Thu NV", contents=overview_bubble)
                top_staff = staff_bubbles[:6]
                reply_msgs = [overview_msg]
                if top_staff:
                    for i in range(0, len(top_staff), 2):
                        chunk = top_staff[i:i+2]
                        reply_msgs.append(FlexSendMessage(
                            alt_text=f"🎴 Thẻ KPI Nhân Viên (#{i+1}-#{i+len(chunk)})",
                            contents={"type": "carousel", "contents": chunk}
                        ))
                reply_with_auto_shift(event.reply_token, reply_msgs[:5], group_id=event_group_id)
                return

            elif cmd_clean == 'nv1':
                rem_staff = staff_bubbles[6:]
                if not rem_staff:
                    reply_with_auto_shift(
                        event.reply_token,
                        TextSendMessage(text="✅ Tất cả nhân viên đã được hiển thị trọn vẹn trong bảng xếp hạng NV0."),
                        group_id=event_group_id
                    )
                else:
                    carousel_msgs = []
                    for i in range(0, len(rem_staff), 2):
                        chunk = rem_staff[i:i+2]
                        if chunk:
                            carousel_msgs.append(FlexSendMessage(
                                alt_text=f"🎴 Thẻ KPI Nhân Viên (#{i+7}-#{i+6+len(chunk)})",
                                contents={"type": "carousel", "contents": chunk}
                            ))
                    reply_with_auto_shift(event.reply_token, carousel_msgs[:5], group_id=event_group_id)
                return

            query_param = ""
            if user_msg_upper.startswith('NV '):
                query_param = user_message[3:].strip()
            elif user_msg_upper.startswith(('NV:', 'NV1 ', 'NV0 ', 'NV2 ')):
                query_param = user_message[4:].strip()

            if query_param:
                raw_queries = [q.strip() for q in query_param.split(',') if q.strip()]
                matched_bubbles = []

                for q in raw_queries:
                    qu = q.upper()
                    m_b = None
                    for s_b in staff_bubbles:
                        if qu in json.dumps(s_b).upper():
                            m_b = s_b
                            break

                    if not m_b and qu.isdigit():
                        rank_idx = int(qu)
                        if 1 <= rank_idx <= len(staff_bubbles):
                            m_b = staff_bubbles[rank_idx - 1]

                    if m_b and m_b not in matched_bubbles:
                        matched_bubbles.append(m_b)

                if matched_bubbles:
                    if len(matched_bubbles) == 1:
                        reply_with_auto_shift(
                            event.reply_token,
                            FlexSendMessage(alt_text=f"🎴 Thẻ KPI Nhân Viên: {query_param}", contents=matched_bubbles[0]),
                            group_id=event_group_id
                        )
                    else:
                        matched_carousels = []
                        for i in range(0, len(matched_bubbles), 2):
                            chunk = matched_bubbles[i:i+2]
                            matched_carousels.append(FlexSendMessage(
                                alt_text=f"🎴 Thẻ KPI Nhân Viên ({i+1}-{i+len(chunk)})",
                                contents={"type": "carousel", "contents": chunk}
                            ))
                        reply_with_auto_shift(event.reply_token, matched_carousels[:5], group_id=event_group_id)
                else:
                    reply_with_auto_shift(
                        event.reply_token,
                        TextSendMessage(text=f"🔍 Không tìm thấy nhân viên với mã/tên: '{query_param}'. Vui lòng thử lại với Mã User (VD: nv 61169)."),
                        group_id=event_group_id
                    )

        except Exception as e:
            # Mục 5: Tuyệt đối KHÔNG gọi push_message báo lỗi làm tốn quota nhóm
            print(f"Lỗi gửi Flex NV (không push dự phòng): {e}")
        return

    if user_msg_upper in ['RT1', 'RT2', 'NHOM', 'NHOM2'] or user_msg_upper.startswith(('RT2 ', 'NHOM ')):
        try:
            rt_messages, rt_info = build_realtime_messages(max_messages=LINE_MAX_MESSAGES)
        except Exception as e:
            print(f"Lỗi khởi tạo báo cáo realtime: {e}")
            try:
                line_bot_api.reply_message(event.reply_token, TextSendMessage(text=f"Lỗi tạo báo cáo realtime: {str(e)}"))
            except Exception as pe:
                print(f"Lỗi gửi reply dự phòng: {pe}")
            return

        try:
            if not rt_messages:
                line_bot_api.reply_message(event.reply_token, TextSendMessage(
                    text="⚠️ Báo cáo realtime hôm nay quá lớn để gói gọn trong 5 tin nhắn.\n"
                         "Vui lòng xem chi tiết trên dashboard HTML."
                ))
                return

            reply_msgs = [FlexSendMessage(alt_text=m["alt_text"], contents=m["contents"])
                          for m in rt_messages]
            reply_with_auto_shift(event.reply_token, reply_msgs[:LINE_MAX_MESSAGES], group_id=event_group_id)
        except Exception as e:
            print(f"Lỗi gửi Flex RT1 (không push dự phòng): {e}")
        return

    if user_msg_upper in ['RTNV', 'RT NV', 'CTNV', 'CHITIETNV', 'RT1NV', 'RT1_DETAIL']:
        try:
            nv_messages, nv_info = build_realtime_staff_detail_messages(max_messages=LINE_MAX_MESSAGES)
        except Exception as e:
            print(f"Lỗi khởi tạo chi tiết nhân viên realtime: {e}")
            try:
                line_bot_api.reply_message(event.reply_token, TextSendMessage(text=f"Lỗi tạo chi tiết nhân viên: {str(e)}"))
            except Exception as pe:
                print(f"Lỗi gửi reply dự phòng: {pe}")
            return

        try:
            if not nv_messages:
                line_bot_api.reply_message(event.reply_token, TextSendMessage(
                    text="⚠️ Hôm nay chưa có nhân viên nào phát sinh doanh thu ngành hàng."
                ))
                return

            reply_msgs = [FlexSendMessage(alt_text=m["alt_text"], contents=m["contents"])
                          for m in nv_messages]
            reply_with_auto_shift(event.reply_token, reply_msgs[:LINE_MAX_MESSAGES], group_id=event_group_id)
        except Exception as e:
            print(f"Lỗi gửi Flex RTNV: {e}")
        return

    # Mục 3: Lệnh cào dữ liệu RT / CAO — KHÔNG DÙNG push_message (Tiết kiệm 100% Push Quota)
    if user_msg_upper in ['RT', 'CAO'] or user_msg_upper.startswith(('RT ', 'CAO ')):
        scrape_type = "realtime"
        if "LK" in user_msg_upper or "LUY" in user_msg_upper:
            scrape_type = "luyke"
            
        try:
            trigger_success, req_time = trigger_adhoc_scrape(scrape_type)
            if not trigger_success:
                line_bot_api.reply_message(
                    event.reply_token,
                    TextSendMessage(text="⚠️ Không thể gửi tín hiệu cào dữ liệu lên Supabase. Vui lòng thử lại.")
                )
                return

            completed = False
            saw_running = False
            req_prefix = req_time[:16] if req_time else ""

            for _ in range(7):
                time.sleep(3)
                st_info = check_scrape_status()
                sig_status = st_info.get("status")
                sig_req = st_info.get("requested_at", "")

                if sig_status == "running":
                    saw_running = True
                elif sig_status == "completed":
                    if saw_running or not sig_req or sig_req >= req_prefix:
                        completed = True
                        break

            if completed:
                if scrape_type == "luyke":
                    flex_msg = build_luyke_flex()
                    if isinstance(flex_msg, list):
                        carousel_content = {"type": "carousel", "contents": flex_msg}
                        reply_with_auto_shift(
                            event.reply_token,
                            FlexSendMessage(alt_text="📊 BÁO CÁO LŨY KẾ (Cuộn Ngang P.1 & P.2)", contents=carousel_content),
                            group_id=event_group_id
                        )
                    else:
                        reply_with_auto_shift(
                            event.reply_token,
                            FlexSendMessage(alt_text="Báo Cáo Lũy Kế Savico", contents=flex_msg),
                            group_id=event_group_id
                        )
                else:
                    rt_messages, _ = build_realtime_messages(max_messages=LINE_MAX_MESSAGES)
                    if rt_messages:
                        reply_msgs = [FlexSendMessage(alt_text=m["alt_text"], contents=m["contents"]) for m in rt_messages]
                        reply_with_auto_shift(event.reply_token, reply_msgs[:LINE_MAX_MESSAGES], group_id=event_group_id)
                    else:
                        line_bot_api.reply_message(
                            event.reply_token,
                            TextSendMessage(text="⚠️ Báo cáo realtime quá lớn để gói gọn trong 5 tin nhắn. Vui lòng xem dashboard HTML.")
                        )
            else:
                pending_flex = build_scrape_pending_flex(scrape_type, req_time)
                reply_with_auto_shift(
                    event.reply_token,
                    FlexSendMessage(alt_text="⏳ Đang đồng bộ báo cáo BI...", contents=pending_flex),
                    group_id=event_group_id
                )
        except Exception as e:
            print(f"Lỗi xử lý tín hiệu {user_msg_upper}: {e}")
        return

    # 7. Lịch làm việc (NV/PG)
    schedule_match = re.match(r"^(NV|PG)([2-8])$", user_msg_upper)
    if schedule_match:
        schedule_type_cmd = schedule_match.group(1)
        day_number = int(schedule_match.group(2))
        schedule_type = 'employee' if schedule_type_cmd == 'NV' else 'pg'
        days_map = {2: "Thứ Hai", 3: "Thứ Ba", 4: "Thứ Tư", 5: "Thứ Năm", 6: "Thứ Sáu", 7: "Thứ Bảy", 8: "Chủ Nhật"}
        day_str = days_map.get(day_number)
        try:
            msg = send_daily_schedule(schedule_type, day_of_week_str=day_str, return_msg_only=True)
            if msg:
                reply_with_auto_shift(event.reply_token, msg, group_id=event_group_id)
        except Exception as e:
            print(f"Error schedule: {e}")
        return

    if user_msg_upper in ['NV', 'PG']:
        schedule_type = 'employee' if user_msg_upper == 'NV' else 'pg'
        try:
            msg = send_daily_schedule(schedule_type, return_msg_only=True)
            if msg:
                reply_with_auto_shift(event.reply_token, msg, group_id=event_group_id)
        except Exception as e:
            print(f"Error schedule: {e}")
        return
        
    # 8. Báo cáo (ST, BXH)
    try:
        all_data = get_cached_values(WORKSHEET_NAME, ttl=60)
        reply_messages = []
        if all_data and len(all_data) > 1:
            cluster_names = {row[0].strip().upper() for row in all_data[1:] if len(row) > 0 and row[0]}
            header_row = all_data[0]
            
            if user_msg_upper.startswith('ST '):
                supermarket_code = user_message[3:].strip().upper()
                found_row = next((row for row in all_data[1:] if row and len(row) > 2 and row[2] and row[2].strip().split(' ')[0] == supermarket_code), None)
                if found_row:
                    ranking = calculate_ranking(all_data, found_row)
                    competition_results = parse_competition_data(header_row, found_row)
                    reply_messages.append(FlexSendMessage(alt_text=f'Báo cáo ST {supermarket_code}', contents=create_flex_message(found_row, competition_results, ranking)['contents']))
                    cluster_name = (found_row[0] or "").strip().upper()
                    store_channel = (found_row[1] or "").strip()
                    if cluster_name in cluster_names:
                        for flex_data in create_leaderboard_flex_message(all_data, cluster_name=cluster_name, channel_filter=store_channel):
                            reply_messages.append(FlexSendMessage(alt_text=flex_data['altText'], contents=flex_data['contents']))
                else:
                    reply_messages.append(TextSendMessage(text=f'Không tìm thấy dữ liệu cho mã siêu thị: {supermarket_code}'))

            elif user_msg_upper == 'BXH':
                for flex_data in create_leaderboard_flex_message(all_data):
                    reply_messages.append(FlexSendMessage(alt_text=flex_data['altText'], contents=flex_data['contents']))
            
            elif user_msg_upper == 'BXH1':
                for flex_data in create_leaderboard_flex_message(all_data, channel_filter='dmx'):
                    reply_messages.append(FlexSendMessage(alt_text=flex_data['altText'], contents=flex_data['contents']))

            elif user_msg_upper == 'BXH2':
                for flex_data in create_leaderboard_flex_message(all_data, channel_filter='tgdd'):
                    reply_messages.append(FlexSendMessage(alt_text=flex_data['altText'], contents=flex_data['contents']))
            
            else:
                parts = user_message.split()
                if len(parts) == 2 and parts[0].upper() in cluster_names:
                    cluster_name_cmd = parts[0].upper()
                    channel_choice = parts[1]
                    channel_filter = None
                    if channel_choice == '1':
                        channel_filter = 'dmx'
                    elif channel_choice == '2':
                        channel_filter = 'tgdd'
                    
                    if channel_filter:
                        bxh_messages = create_leaderboard_flex_message(all_data, cluster_name=cluster_name_cmd, channel_filter=channel_filter)
                        if not bxh_messages:
                            reply_messages.append(TextSendMessage(text=f"Không có dữ liệu cho kênh bạn chọn trong cụm {cluster_name_cmd}."))
                        else:
                            for flex_data in bxh_messages:
                                reply_messages.append(FlexSendMessage(alt_text=flex_data['altText'], contents=flex_data['contents']))

                elif user_msg_upper in cluster_names:
                    for flex_data in create_leaderboard_flex_message(all_data, cluster_name=user_msg_upper):
                        reply_messages.append(FlexSendMessage(alt_text=flex_data['altText'], contents=flex_data['contents']))
                
                else:
                    found_row = next((row for row in all_data[1:] if row and len(row) > 2 and row[2] and row[2].strip().split(' ')[0] == user_msg_upper), None)
                    if found_row:
                        ranking = calculate_ranking(all_data, found_row)
                        competition_results = parse_competition_data(header_row, found_row)
                        reply_messages.append(FlexSendMessage(alt_text='Báo cáo Realtime', contents=create_flex_message(found_row, competition_results, ranking)['contents']))
                        summary_message = create_summary_text_message(found_row, competition_results)
                        if summary_message:
                            reply_messages.append(summary_message)
        
        if reply_messages:
            reply_with_auto_shift(event.reply_token, reply_messages, group_id=event_group_id)
            return

    except Exception as e:
        print(f"!!! GẶP LỖI NGHIÊM TRỌNG KHI XỬ LÝ BÁO CÁO: {repr(e)}")

    # 9. Auto-Trigger mở ca miễn phí (0 tốn Push) khi có tin nhắn thường đầu tiên trong nhóm
    if event_group_id:
        try:
            pending_msgs, pending_shift = get_pending_auto_shift_messages(event_group_id)
            if pending_msgs and pending_shift:
                line_bot_api.reply_message(event.reply_token, pending_msgs[:LINE_MAX_MESSAGES])
                mark_shift_broadcast_sent(event_group_id, pending_shift)
                print(f"[AUTO-SHIFT] Đã tự động phát bản tin mở ca '{pending_shift}' cho nhóm {event_group_id} qua reply_token miễn phí.")
                return
        except Exception as e_auto:
            print(f"Lỗi Auto-Trigger mở ca cho nhóm {event_group_id}: {e_auto}")


# ============================================================================
# ENDPOINTS CRON JOB (ĐÃ NÂNG CẤP TIẾT KIỆM QUOTA PUSH TỐI ĐA — MỤC 1, 2, 4)
# ============================================================================

@app.route("/trigger-morning-tasks", methods=['POST'])
def trigger_morning_tasks():
    incoming_secret = request.headers.get('X-Cron-Secret')
    if not CRON_SECRET_KEY or incoming_secret != CRON_SECRET_KEY:
        abort(403)
    
    print("Cron Job: Bắt đầu tác vụ buổi sáng (Chế độ Tiết Kiệm Quota Push)...")
    try:
        pg_group_id = (os.environ.get('PG_GROUP_ID') or '').strip()
        employee_group_id = (os.environ.get('EMPLOYEE_GROUP_ID') or MAIN_CHECKLIST_GROUP_ID or '').strip()
        force_group_push = (os.environ.get('FORCE_GROUP_PUSH') or '0').strip() == '1'

        # 1. Khởi tạo sẵn dữ liệu công việc ca sáng trong RAM & Sheet
        if employee_group_id:
            initialize_daily_tasks(employee_group_id, 'sang')

        # 2. Kiểm tra xem nhóm đã được Auto-Trigger phát miễn phí qua reply_token chưa
        if employee_group_id and is_shift_broadcast_sent(employee_group_id, 'sang'):
            print("Ca sáng đã được phát miễn phí vào nhóm qua Auto-Trigger reply_token. Bỏ qua Push.")
            return "OK (Already sent via free reply_token)", 200

        # 3. Chuẩn bị danh sách tin nhắn buổi sáng
        messages_to_send = build_shift_broadcast_messages(employee_group_id, 'sang')

        if force_group_push:
            if pg_group_id and pg_group_id != employee_group_id and not is_shift_broadcast_sent(pg_group_id, 'sang'):
                msg_pg = send_daily_schedule('pg', return_msg_only=True)
                if msg_pg:
                    line_bot_api.push_message(pg_group_id, msg_pg)
                    mark_shift_broadcast_sent(pg_group_id, 'sang')
            if messages_to_send and employee_group_id:
                line_bot_api.push_message(employee_group_id, messages_to_send[:5])
                mark_shift_broadcast_sent(employee_group_id, 'sang')
            return "OK (Group Push)", 200

        # 4. Mục 2: Chế độ Tiết Kiệm (Mặc định) — Chỉ Push 1-1 cho ADMIN_USER_ID (tốn đúng 1 tin thay vì 25-40 tin!)
        if ADMIN_USER_ID and messages_to_send:
            notice = TextSendMessage(
                text="☀️ [BÁO CÁO MỞ CA SÁNG]\n"
                     "Dữ liệu Lịch & Checklist Ca Sáng đã sẵn sàng.\n"
                     "💡 Nhóm chat sẽ TỰ ĐỘNG hiện bảng này (miễn phí 0 tốn Push) ngay khi có tin nhắn đầu tiên trong nhóm, hoặc anh gõ `mở ca` trong nhóm."
            )
            admin_payload = ([notice] + messages_to_send)[:LINE_MAX_MESSAGES]
            line_bot_api.push_message(ADMIN_USER_ID, admin_payload)
            print("Đã gửi 1 tin Push 1-1 cho ADMIN_USER_ID (tiết kiệm 96% quota Push nhóm).")

        return "OK", 200
    except Exception as e:
        print(f"Lỗi khi chạy tác vụ buổi sáng: {e}")
        return "Error", 500


@app.route("/trigger-afternoon-tasks", methods=['POST'])
def trigger_afternoon_tasks():
    incoming_secret = request.headers.get('X-Cron-Secret')
    if not CRON_SECRET_KEY or incoming_secret != CRON_SECRET_KEY:
        abort(403)
    
    print("Cron Job: Bắt đầu tác vụ buổi chiều (Chế độ Tiết Kiệm Quota Push - Không gửi lặp Lịch)...")
    try:
        employee_group_id = (os.environ.get('EMPLOYEE_GROUP_ID') or MAIN_CHECKLIST_GROUP_ID or '').strip()
        force_group_push = (os.environ.get('FORCE_GROUP_PUSH') or '0').strip() == '1'

        # 1. Khởi tạo sẵn dữ liệu công việc ca chiều trong RAM & Sheet
        if employee_group_id:
            initialize_daily_tasks(employee_group_id, 'chieu')

        # 2. Kiểm tra xem nhóm đã được Auto-Trigger phát miễn phí qua reply_token chưa
        if employee_group_id and is_shift_broadcast_sent(employee_group_id, 'chieu'):
            print("Ca chiều đã được phát miễn phí vào nhóm qua Auto-Trigger reply_token. Bỏ qua Push.")
            return "OK (Already sent via free reply_token)", 200

        # 3. Mục 4: Chỉ lấy Checklist Ca Chiều (cắt bỏ việc gửi lặp Lịch NV & PG buổi chiều)
        messages_to_send = build_shift_broadcast_messages(employee_group_id, 'chieu')

        if force_group_push:
            if messages_to_send and employee_group_id:
                line_bot_api.push_message(employee_group_id, messages_to_send[:5])
                mark_shift_broadcast_sent(employee_group_id, 'chieu')
            return "OK (Group Push)", 200

        # 4. Mục 2: Chỉ Push 1-1 cho ADMIN_USER_ID (tốn đúng 1 tin thay vì 25-40 tin)
        if ADMIN_USER_ID and messages_to_send:
            notice = TextSendMessage(
                text="🌙 [BÁO CÁO MỞ CA CHIỀU]\n"
                     "Checklist Kho Ca Chiều đã sẵn sàng.\n"
                     "💡 Nhóm chat sẽ TỰ ĐỘNG hiện Checklist Chiều (miễn phí 0 tốn Push) ngay khi có tin nhắn tiếp theo trong nhóm, hoặc anh gõ `mở ca` trong nhóm."
            )
            admin_payload = ([notice] + messages_to_send)[:LINE_MAX_MESSAGES]
            line_bot_api.push_message(ADMIN_USER_ID, admin_payload)
            print("Đã gửi 1 tin Push 1-1 ca chiều cho ADMIN_USER_ID (tiết kiệm 96% quota Push nhóm).")

        return "OK", 200
    except Exception as e:
        print(f"Lỗi khi chạy tác vụ buổi chiều: {e}")
        return "Error", 500




# ============================================================================
# CẦU NỐI AN TOÀN GIỮA SAVICOBOT (TELEGRAM) VÀ BOT LINE (RENDER)
# ============================================================================
@app.route("/api/bot-bridge/on-shift-staff", methods=["GET"])
def api_bridge_on_shift_staff():
    """Trả về danh sách nhân viên đang trực Ca Sáng / Ca Chiều hôm nay (loại người nghỉ)."""
    incoming_secret = request.headers.get("X-Cron-Secret") or request.args.get("secret")
    if not CRON_SECRET_KEY or incoming_secret != CRON_SECRET_KEY:
        abort(403)
    try:
        from schedule_handler import parse_schedule_text, _PREFIX_RE
        from config import WORKSHEET_SCHEDULES_NAME, get_cached_records, get_vietnamese_day_of_week, clean_staff_name

        tz = pytz.timezone("Asia/Ho_Chi_Minh")
        now = datetime.now(tz)
        today_vn = get_vietnamese_day_of_week()
        records = get_cached_records(WORKSHEET_SCHEDULES_NAME)

        raw_text = ""
        for row in records:
            r_type = str(row.get("type") or row.get("loai") or "").strip().lower()
            r_day = str(row.get("day") or row.get("thu") or row.get("ngay") or "").strip().lower()
            if r_type in ("employee", "nv", "nhanvien", "nhân viên") and today_vn.lower() in r_day:
                raw_text = str(row.get("schedule") or row.get("content") or row.get("noi_dung") or "")
                break

        ca_sang, ca_chieu, nghi = [], [], []
        if raw_text:
            for part in parse_schedule_text(raw_text):
                sh = part.get("shift", "")
                clean = _PREFIX_RE.sub("", part.get("staff", ""))
                names = [
                    clean_staff_name(re.sub(r"\([^)]*\)", "", s).strip())
                    for s in re.split(r"[,\n]+", clean)
                    if s.strip() and not s.strip().isdigit()
                ]
                names = [n for n in names if n]
                if sh == "Ca Sáng":
                    ca_sang.extend(names)
                elif sh == "Ca Chiều":
                    ca_chieu.extend(names)
                elif sh == "Nghỉ":
                    nghi.extend(names)

        cur_hour = now.hour
        active_now = list(dict.fromkeys(ca_sang if cur_hour < 14 else (ca_chieu if cur_hour >= 15 else (ca_sang + ca_chieu))))
        all_on_shift = list(dict.fromkeys(ca_sang + ca_chieu))
        return jsonify({
            "ok": True,
            "date": now.strftime("%Y-%m-%d"),
            "day_of_week": today_vn,
            "current_shift": "Ca Sáng" if cur_hour < 14 else ("Giao ca" if cur_hour < 15 else "Ca Chiều"),
            "ca_sang": ca_sang,
            "ca_chieu": ca_chieu,
            "active_now": active_now,
            "all_on_shift": all_on_shift,
            "off_duty": nghi
        }), 200
    except Exception as e:
        return jsonify({"ok": False, "error": str(e)}), 500




if __name__ == "__main__":
    port = int(os.environ.get("PORT", 5000))
    app.run(host='0.0.0.0', port=port)