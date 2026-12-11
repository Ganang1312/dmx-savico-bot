from datetime import datetime
import pytz
import uuid
import re
import json
import unicodedata
import gspread

# Import từ file cấu hình trung tâm
from config import (
    CLIENT, SHEET_NAME, WORKSHEET_TRACKER_NAME, WORKSHEET_ADHOC_TASKS,
    get_spreadsheet, MAIN_CHECKLIST_GROUP_ID, is_kho_checklist_group, get_liff_url,
    get_cached_values, get_cached_records, set_cached_values,
    run_bg_sheet_task, get_worksheet_cached_obj, values_to_records,
    is_date_today, sync_table_to_sheet_bg, build_postback_data
)


def _flex_json_bytes(obj):
    return len(json.dumps(obj, ensure_ascii=False).encode('utf-8'))

TRACKER_HEADERS = ['group_id', 'date', 'task_id', 'name', 'time', 'status', 'user_name']
ADHOC_HEADERS = ['group_id', 'date', 'assignee', 'task_id', 'task_name', 'status', 'completed_by', 'completed_at', 'created_at']
GROUP_MEMBERS_HEADERS = ['group_id', 'user_id', 'display_name', 'last_seen']

# --- Danh sách công việc ---
TASKS = {
    'sang': [
        {'id': 'sang_1', 'icon': '📦', 'name': 'Check lệnh chuyển kho online', 'time': '09:15'},
        {'id': 'sang_2', 'icon': '🚚', 'name': 'Check đơn GHTK chuyển kho', 'time': '09:30'},
        {'id': 'sang_3', 'icon': '🏷️', 'name': 'Chạy tủ, thay giá (thứ 2 & 5)', 'time': '10:00'},
        {'id': 'sang_4', 'icon': '🧹', 'name': 'Rà soát tốc kệ', 'time': '10:30'},
        {'id': 'sang_5', 'icon': '📑', 'name': 'Check Phiếu CK/NK quá 7 ngày', 'time': '11:30'},
        {'id': 'sang_6', 'icon': '🔧', 'name': 'Đổ tồn hàng T.Thái (lỗi)', 'time': '14:00'},
        {'id': 'sang_7', 'icon': '📊', 'name': 'Xử lý BCNB sáng', 'time': '15:00'},
    ],
    'chieu': [
        {'id': 'chieu_1', 'icon': '📦', 'name': 'Check lệnh online', 'time': '15:15'},
        {'id': 'chieu_2', 'icon': '🚚', 'name': 'Check đơn GHTK', 'time': '15:30'},
        {'id': 'chieu_3', 'icon': '📦🧹', 'name': 'Sắp xếp hàng hóa kho', 'time': '16:00'},
        {'id': 'chieu_4', 'icon': '🖼️', 'name': 'Rà soát tốc kệ (gia dụng/tivi)', 'time': '16:30'},
        {'id': 'chieu_5', 'icon': '📊', 'name': 'Xử lý BCNB chiều', 'time': '17:30'},
        {'id': 'chieu_6', 'icon': '🔧', 'name': 'Đổ tồn hàng T.Thái (lỗi)', 'time': '19:00'},
        {'id': 'chieu_7', 'icon': '📦🚚', 'name': 'Check GHTK / Grab', 'time': '21:00'},
        {'id': 'chieu_8', 'icon': '📸', 'name': 'Up hình máy cũ / trưng bày', 'time': '21:30'},
    ],
    'vs': [
        {'id': 'vs_1', 'icon': '📸', 'name': '1. 396 NVC', 'time': '10:00'},
        {'id': 'vs_2', 'icon': '📸', 'name': '2. Cụm 5468', 'time': '10:00'},
        {'id': 'vs_3', 'icon': '📸', 'name': '3. Ngọc Lâm', 'time': '10:00'},
        {'id': 'vs_4', 'icon': '📸', 'name': '4. Ngọc Trì', 'time': '10:00'},
        {'id': 'vs_5', 'icon': '📸', 'name': '5. Ngô Gia Tự', 'time': '10:00'},
        {'id': 'vs_6', 'icon': '📸', 'name': '6. Savico', 'time': '10:00'},
        {'id': 'vs_7', 'icon': '📸', 'name': '7. Ngọc Thụy', 'time': '10:00'},
    ]
}


# ============================================================================
# HELPER UI: THANH TIẾN ĐỘ (PROGRESS BAR) & FORMAT HIỂN THỊ
# ============================================================================

def _build_progress_summary_box(completed_count, total_count, label_left="📊 Tiến độ hoàn thành"):
    """Tạo hộp hiển thị thanh tiến độ (Progress Bar) trực quan trên đầu thẻ Flex."""
    pct = round((completed_count / total_count) * 100) if total_count > 0 else 0
    if pct >= 100:
        bar_color = "#16A34A"
        bg_color = "#F0FDF4"
        border_color = "#BBF7D0"
        badge_text = f"🎉 Hoàn tất {completed_count}/{total_count} (100%)"
    elif pct >= 50:
        bar_color = "#0284C7"
        bg_color = "#F8FAFC"
        border_color = "#BAE6FD"
        badge_text = f"⚡ Đã xong {completed_count}/{total_count} ({pct}%)"
    else:
        bar_color = "#EA580C"
        bg_color = "#FFF7ED"
        border_color = "#FED7AA"
        badge_text = f"⏳ Đã xong {completed_count}/{total_count} ({pct}%)"

    bar_width = f"{max(4, min(100, pct))}%" if completed_count > 0 else "2%"

    return {
        "type": "box",
        "layout": "vertical",
        "backgroundColor": bg_color,
        "borderColor": border_color,
        "borderWidth": "1px",
        "cornerRadius": "md",
        "paddingAll": "sm",
        "margin": "xs",
        "contents": [
            {
                "type": "box",
                "layout": "horizontal",
                "alignItems": "center",
                "contents": [
                    {
                        "type": "text",
                        "text": label_left,
                        "size": "xxs",
                        "color": "#475569",
                        "weight": "bold",
                        "flex": 1
                    },
                    {
                        "type": "text",
                        "text": badge_text,
                        "size": "xs",
                        "color": bar_color,
                        "weight": "bold",
                        "align": "end",
                        "flex": 0
                    }
                ]
            },
            {
                "type": "box",
                "layout": "vertical",
                "backgroundColor": "#E2E8F0",
                "height": "7px",
                "cornerRadius": "md",
                "margin": "xs",
                "contents": [
                    {
                        "type": "box",
                        "layout": "vertical",
                        "backgroundColor": bar_color,
                        "height": "7px",
                        "cornerRadius": "md",
                        "width": bar_width,
                        "contents": [{"type": "filler"}]
                    }
                ]
            }
        ]
    }


def _format_completed_badge(user_name_str):
    """Chuẩn hóa chuỗi 'Nguyễn Văn A lúc 09:15' thành '✅ Nguyễn Văn A • 09:15'."""
    if not user_name_str:
        return "✅ Đã hoàn tất"
    s = str(user_name_str).strip()
    if " lúc " in s:
        parts = s.split(" lúc ", 1)
        return f"✅ {parts[0].strip()} • {parts[1].strip()}"
    return f"✅ {s}"


def _short_assignee_display(name, max_len=16):
    """Rút gọn tên hiển thị cho ô Grid 2 cột để không bị tràn chữ."""
    s = str(name or "").strip()
    if not s:
        return "NV"
    if len(s) <= max_len:
        return s
    # Nếu có dạng 'Nguyễn Văn Thảo-156494*' -> giữ 'Thảo-156494'
    if "-" in s:
        left, right = s.split("-", 1)
        words = left.strip().split()
        short_left = words[-1] if words else left.strip()
        cand = f"{short_left}-{right.strip()}"
        if len(cand) <= max_len:
            return cand
    return s[:max_len - 1] + "…"


def _is_date_today(date_str, today_str=None):
    """So khớp ngày an toàn, chấp nhận mọi định dạng YYYY-MM-DD, DD/MM/YYYY từ Google Sheets."""
    return is_date_today(date_str, today_str)


# ============================================================================
# PHẦN 1: CHECKLIST KHO CA SÁNG / CA CHIỀU / HÌNH ẢNH (CÓ RAM/IPC CACHE & CARD UI)
# ============================================================================

def initialize_daily_tasks(group_id, shift_type, force=False):
    """
    Khởi tạo danh sách công việc cho ca cụ thể trong RAM/IPC Cache & đồng bộ ngầm lên Sheet.
    Cơ chế cộng dồn an toàn: Giữ nguyên 100% các mục đã có trong ngày hôm nay (đặc biệt các mục đã complete),
    chỉ bổ sung các task_id còn thiếu của ca và dọn dẹp dòng của ngày cũ.
    """
    print(f"Bắt đầu khởi tạo công việc ca {shift_type} cho group {group_id} (force={force})...")
    try:
        all_values = get_cached_values(WORKSHEET_TRACKER_NAME, ttl=60, create_headers=TRACKER_HEADERS)
        headers = list(TRACKER_HEADERS)
        tz_vietnam = pytz.timezone('Asia/Ho_Chi_Minh')
        today_str = datetime.now(tz_vietnam).strftime('%Y-%m-%d')
        
        today_rows = []
        existing_shift_tids = set()
        need_clean_old = False
        target_gid = str(group_id or 'default').strip()
        
        if all_values:
            headers = all_values[0] if all_values[0] else list(TRACKER_HEADERS)
            for row in all_values[1:]:
                if not any(str(c).strip() for c in row):
                    continue
                if len(row) < 3:
                    need_clean_old = True
                    continue
                r_gid = str(row[0]).strip()
                r_date = str(row[1]).strip()
                r_task_id = str(row[2]).strip()
                
                if _is_date_today(r_date, today_str):
                    row_copy = list(row)
                    row_copy[1] = today_str
                    if r_gid == target_gid:
                        if force and r_task_id.startswith(shift_type):
                            need_clean_old = True
                            continue
                        if r_task_id.startswith(shift_type):
                            existing_shift_tids.add(r_task_id)
                    today_rows.append(row_copy)
                else:
                    need_clean_old = True
        
        tasks_to_add = []
        for task in TASKS.get(shift_type, []):
            if task['id'] not in existing_shift_tids:
                new_row = [target_gid, today_str, task['id'], task['name'], task['time'], 'incomplete', '']
                tasks_to_add.append(new_row)

        if not need_clean_old and not tasks_to_add:
            return True

        new_all_values = [list(headers)] + today_rows + tasks_to_add
        set_cached_values(WORKSHEET_TRACKER_NAME, new_all_values)
        sync_table_to_sheet_bg(WORKSHEET_TRACKER_NAME, create_headers=TRACKER_HEADERS, clear_tail=need_clean_old)
        return True
    except Exception as e:
        print(f"Lỗi khi khởi tạo công việc: {e}")
        return False


def update_shift_task_status(group_id, task_id, shift_type, target_status, user_name):
    """
    Cập nhật trạng thái công việc Checklist Kho tức thì trong RAM/IPC Cache và đẩy ghi Google Sheets chạy ngầm.
    Trả về danh sách records mới nhất trong RAM để vẽ Flex ngay lập tức.
    """
    if target_status == 'incomplete':
        # Bấm 1 lần xong là xong, khóa vĩnh viễn trạng thái hoàn tất
        return "already", group_id
    tz_vietnam = pytz.timezone('Asia/Ho_Chi_Minh')
    today_str = datetime.now(tz_vietnam).strftime('%Y-%m-%d')
    time_str = datetime.now(tz_vietnam).strftime('%H:%M')
    new_user = f"{user_name} lúc {time_str}" if target_status == 'complete' else ''

    # Đảm bảo ca hôm nay đã có đủ danh sách công việc trong bảng trước khi cập nhật
    initialize_daily_tasks(group_id, shift_type)

    all_values = get_cached_values(WORKSHEET_TRACKER_NAME, ttl=60, create_headers=TRACKER_HEADERS)
    if not all_values:
        all_values = [list(TRACKER_HEADERS)]

    target_gid = str(group_id or '').strip()
    clean_tid = str(task_id or '').strip()

    matched_row_nums = []
    # Tìm dòng khớp chính xác group_id, date, task_id (cô lập hoàn toàn giữa các nhóm)
    for idx in range(1, len(all_values)):
        row = all_values[idx]
        if len(row) < 3:
            continue
        r_gid = str(row[0]).strip()
        r_date = str(row[1]).strip()
        r_tid = str(row[2]).strip()
        if _is_date_today(r_date, today_str) and r_tid == clean_tid and (not target_gid or r_gid == target_gid):
            matched_row_nums.append(idx + 1)  # 1-based sheet row

    if matched_row_nums:
        # Nếu task đã hoàn tất trước đó rồi, không gửi lại tin nhắn mới
        all_already_done = True
        for r_num in matched_row_nums:
            mem_row = all_values[r_num - 1]
            curr_st = str(mem_row[5]).strip() if len(mem_row) > 5 else ''
            if curr_st != 'complete':
                all_already_done = False
                break
        if all_already_done:
            return "already", target_gid

        for r_num in matched_row_nums:
            mem_row = all_values[r_num - 1]
            while len(mem_row) < 7:
                mem_row.append('')
            mem_row[1] = today_str
            mem_row[5] = target_status
            mem_row[6] = new_user
        set_cached_values(WORKSHEET_TRACKER_NAME, all_values)
        sync_table_to_sheet_bg(WORKSHEET_TRACKER_NAME, create_headers=TRACKER_HEADERS)
    else:
        task_name_val = clean_tid
        task_time_val = ''
        for t in TASKS.get(shift_type, []):
            if t['id'] == clean_tid:
                task_name_val = t['name']
                task_time_val = t['time']
                break
        new_row = [target_gid, today_str, clean_tid, task_name_val, task_time_val, target_status, new_user]
        all_values.append(new_row)
        set_cached_values(WORKSHEET_TRACKER_NAME, all_values)
        sync_table_to_sheet_bg(WORKSHEET_TRACKER_NAME, create_headers=TRACKER_HEADERS)

    return values_to_records(all_values), target_gid


def get_tasks_status_from_sheet(group_id, shift_type, all_records=None):
    try:
        if all_records is None:
            all_records = get_cached_records(WORKSHEET_TRACKER_NAME, ttl=60, create_headers=TRACKER_HEADERS)
        elif all_records and len(all_records) > 0 and isinstance(all_records[0], list):
            # Phòng thủ nếu truyền nhầm 2D values (list of lists) thay vì records (list of dicts)
            all_records = values_to_records(all_records)
        
        tz_vietnam = pytz.timezone('Asia/Ho_Chi_Minh')
        today_str = datetime.now(tz_vietnam).strftime('%Y-%m-%d')
        
        task_statuses = {}
        target_gid = str(group_id or '').strip()
        
        for record in all_records:
            r_gid = str(record.get('group_id', '')).strip()
            r_date = str(record.get('date', '')).strip()
            if (not target_gid or r_gid == target_gid) and _is_date_today(r_date, today_str):
                task_id = str(record.get('task_id', '')).strip()
                if task_id and task_id.startswith(shift_type):
                    task_statuses[task_id] = {
                        'status': str(record.get('status', 'incomplete')).strip(),
                        'user_name': str(record.get('user_name', '')).strip()
                    }

        return task_statuses
    except Exception as e:
        print(f"Lỗi khi lấy trạng thái công việc: {e}")
        return {}


def generate_checklist_flex(group_id, shift_type, all_records_prefetched=None):
    """
    Tạo Flex Message cho Checklist Kho Ca Sáng / Ca Chiều / Hình Ảnh (VS).
    Giao diện mới (Nhóm 2 - Mục 6, 7, 8):
      - Thanh tiến độ (Progress Bar) trực quan trên đầu Body
      - Từng công việc đóng khung Card bo góc (#F8FAFC khi chờ, #F0FDF4 khi hoàn tất)
      - Hiển thị rõ tên người hoàn thành & thời gian hoàn thành (✅ Tên NV • HH:MM)
    """
    task_statuses = get_tasks_status_from_sheet(group_id, shift_type, all_records=all_records_prefetched)
    shift_tasks = TASKS.get(shift_type, [])

    if not task_statuses:
        task_statuses = {task['id']: {'status': 'incomplete', 'user_name': ''} for task in shift_tasks}

    if shift_type == 'sang':
        title = "CHECKLIST KHO & VẬN HÀNH SÁNG"
        subtitle = "Ca Sáng • Hoàn thành đúng khung giờ quy định"
        title_icon = "☀️"
        header_bg = "#0284C7"
    elif shift_type == 'chieu':
        title = "CHECKLIST KHO & VẬN HÀNH CHIỀU"
        subtitle = "Ca Chiều • Hoàn thành đúng khung giờ quy định"
        title_icon = "🌙"
        header_bg = "#1E3A8A"
    else:
        title = "CHECKLIST HÌNH ẢNH TRƯỚC 10H"
        subtitle = "Các cụm tạo Album báo cáo đúng hạn"
        title_icon = "📸"
        header_bg = "#0D9488"

    completed_count = 0
    for task in shift_tasks:
        st_info = task_statuses.get(task['id'], {})
        st_val = st_info if isinstance(st_info, str) else st_info.get('status', 'incomplete')
        if st_val == 'complete':
            completed_count += 1

    total_count = len(shift_tasks)
    task_components = []

    # 1. Thanh tiến độ tổng quan (Mục 6)
    if total_count > 0:
        task_components.append(
            _build_progress_summary_box(completed_count, total_count, "📊 Tiến độ công việc ca")
        )

    # 2. Hộp hướng dẫn cho VS
    if shift_type == 'vs':
        desc_box = {
            "type": "box",
            "layout": "vertical",
            "backgroundColor": "#FFFBEB",
            "borderColor": "#FDE68A",
            "borderWidth": "1px",
            "paddingAll": "sm",
            "margin": "sm",
            "cornerRadius": "md",
            "contents": [
                {
                    "type": "text",
                    "text": "📌 Các cụm tạo Album đúng deadline nhé ACE:",
                    "weight": "bold",
                    "size": "xs",
                    "color": "#B45309",
                    "wrap": True
                },
                {
                    "type": "text",
                    "text": "• Bên ngoài ST (thấy biển, sân xe, toàn cảnh)\n• Bên trong ST (thấy các góc ST, Line)\n• Kho ST (quầy kệ gọn sạch)",
                    "size": "xxs",
                    "color": "#475569",
                    "wrap": True,
                    "margin": "xs"
                }
            ]
        }
        task_components.append(desc_box)

    # 3. Danh sách từng công việc dạng Card bo góc (Mục 7 & Mục 8)
    for task in shift_tasks:
        status_info = task_statuses.get(task['id'], {})
        if isinstance(status_info, str):
            status = status_info
            completed_by = ''
        else:
            status = status_info.get('status', 'incomplete')
            completed_by = status_info.get('user_name', '')

        is_complete = (status == 'complete')

        card_bg = "#F0FDF4" if is_complete else "#F8FAFC"
        card_border = "#BBF7D0" if is_complete else "#E2E8F0"
        text_decoration = "line-through" if is_complete else "none"
        main_text_color = "#64748B" if is_complete else "#0F172A"
        deadline_color = "#94A3B8" if is_complete else "#DC2626"

        info_contents = [
            {
                "type": "text",
                "text": task['name'],
                "wrap": True,
                "weight": "bold",
                "size": "sm",
                "color": main_text_color,
                "decoration": text_decoration
            },
            {
                "type": "box",
                "layout": "horizontal",
                "spacing": "xs",
                "alignItems": "center",
                "margin": "xs",
                "contents": [
                    {
                        "type": "text",
                        "text": f"⏰ Hạn: {task['time']}",
                        "color": deadline_color,
                        "weight": "bold",
                        "size": "xxs",
                        "flex": 0
                    }
                ]
            }
        ]

        if is_complete:
            info_contents.append({
                "type": "text",
                "text": _format_completed_badge(completed_by),
                "color": "#15803D",
                "weight": "bold",
                "size": "xxs",
                "margin": "xs",
                "wrap": True
            })

        # Action component bên phải: Nếu đã xong thì hiện badge tĩnh không thể bấm lại
        if is_complete:
            action_component = {
                "type": "box",
                "layout": "vertical",
                "backgroundColor": "#DCFCE7",
                "borderColor": "#86EFAC",
                "borderWidth": "1px",
                "cornerRadius": "md",
                "paddingStart": "10px",
                "paddingEnd": "10px",
                "paddingTop": "6px",
                "paddingBottom": "6px",
                "justifyContent": "center",
                "alignItems": "center",
                "contents": [
                    {
                        "type": "text",
                        "text": "✓ Xong",
                        "color": "#15803D",
                        "weight": "bold",
                        "size": "xs"
                    }
                ],
                "flex": 0
            }
        else:
            action_component = {
                "type": "button",
                "action": {
                    "type": "postback",
                    "label": "Hoàn tất",
                    "data": build_postback_data({"action": "complete_task", "task_id": task["id"], "shift": shift_type, "target_status": "complete", "group_id": group_id})
                },
                "style": "primary",
                "color": "#0284C7",
                "height": "sm",
                "flex": 0
            }

        task_card = {
            "type": "box",
            "layout": "horizontal",
            "spacing": "md",
            "paddingAll": "sm",
            "margin": "sm",
            "backgroundColor": card_bg,
            "borderColor": card_border,
            "borderWidth": "1px",
            "cornerRadius": "md",
            "alignItems": "center",
            "contents": [
                {
                    "type": "text",
                    "text": "✅" if is_complete else task.get('icon', '📦'),
                    "size": "xl",
                    "flex": 0
                },
                {
                    "type": "box",
                    "layout": "vertical",
                    "flex": 1,
                    "contents": info_contents
                },
                action_component
            ]
        }
        task_components.append(task_card)

    flex_content = {
        "type": "bubble",
        "size": "mega",
        "header": {
            "type": "box",
            "layout": "vertical",
            "backgroundColor": header_bg,
            "paddingTop": "14px",
            "paddingBottom": "14px",
            "paddingStart": "16px",
            "paddingEnd": "16px",
            "contents": [
                {
                    "type": "box",
                    "layout": "horizontal",
                    "alignItems": "center",
                    "spacing": "sm",
                    "contents": [
                        {
                            "type": "text",
                            "text": title_icon,
                            "size": "xl",
                            "flex": 0
                        },
                        {
                            "type": "text",
                            "text": title,
                            "weight": "bold",
                            "size": "md",
                            "color": "#FFFFFF",
                            "wrap": True,
                            "flex": 1
                        }
                    ]
                },
                {
                    "type": "text",
                    "text": subtitle,
                    "size": "xxs",
                    "color": "#E0F2FE",
                    "margin": "xs"
                }
            ]
        },
        "body": {
            "type": "box",
            "layout": "vertical",
            "spacing": "xs",
            "paddingAll": "md",
            "backgroundColor": "#FFFFFF",
            "contents": task_components
        }
    }
    return flex_content


# ==========================================
# PHẦN 2: CÔNG VIỆC PHÁT SINH (ADHOC TASKS)
# ==========================================

_last_clean_date = None

def get_or_create_adhoc_worksheet():
    """Lấy worksheet adhoc_tasks có cache đối tượng."""
    return get_worksheet_cached_obj(WORKSHEET_ADHOC_TASKS, create_headers=ADHOC_HEADERS, rows="1000", cols="20")


def _get_adhoc_col_indices(headers):
    norm = [str(h).strip().lower().replace(' ', '_').replace('-', '_') for h in headers]
    
    def find_idx(candidates, default_val):
        for cand in candidates:
            if cand in norm:
                return norm.index(cand)
        return default_val

    return {
        'group_id': find_idx(['group_id', 'groupid', 'gid', 'group', 'nhom', 'mã_nhóm', 'nhóm'], 0),
        'date': find_idx(['date', 'ngay', 'ngày', 'ngay_giao'], 1),
        'assignee': find_idx(['assignee', 'nhan_vien', 'nguoi_nhan', 'ten_nv', 'nhân_viên', 'người_nhận'], 2),
        'task_id': find_idx(['task_id', 'taskid', 'id', 'ma_viec'], 3),
        'task_name': find_idx(['task_name', 'taskname', 'name', 'ten_viec', 'cong_viec', 'tên_việc', 'công_việc'], 4),
        'status': find_idx(['status', 'trang_thai', 'trạng_thái'], 5),
        'completed_by': find_idx(['completed_by', 'nguoi_hoan_thanh', 'xong_boi', 'người_hoàn_thành'], 6),
        'completed_at': find_idx(['completed_at', 'thoi_gian_xong', 'xong_luc', 'thời_gian_xong'], 7),
        'created_at': find_idx(['created_at', 'thoi_gian_giao', 'giao_luc', 'tao_luc', 'thời_gian_giao'], 8)
    }


def _build_adhoc_row(headers, group_id, date_str, assignee, task_id, task_name, status, comp_by, comp_at, created_at):
    cols = _get_adhoc_col_indices(headers)
    max_idx = max(max(cols.values()), len(headers) - 1, 8)
    row = [''] * (max_idx + 1)
    row[cols['group_id']] = str(group_id).strip()
    row[cols['date']] = str(date_str).strip()
    row[cols['assignee']] = str(assignee).strip()
    row[cols['task_id']] = str(task_id).strip()
    row[cols['task_name']] = str(task_name).strip()
    row[cols['status']] = str(status).strip()
    row[cols['completed_by']] = str(comp_by).strip()
    row[cols['completed_at']] = str(comp_at).strip()
    row[cols['created_at']] = str(created_at).strip()
    return row


def _ensure_clean_adhoc_ram():
    """Đảm bảo dữ liệu adhoc_tasks trong RAM/IPC đã lọc bỏ ngày cũ và trả về all_values hiện tại."""
    global _last_clean_date
    tz_vietnam = pytz.timezone('Asia/Ho_Chi_Minh')
    today_str = datetime.now(tz_vietnam).strftime('%Y-%m-%d')

    all_values = get_cached_values(WORKSHEET_ADHOC_TASKS, ttl=60, create_headers=ADHOC_HEADERS)
    if not all_values:
        all_values = [list(ADHOC_HEADERS)]

    if _last_clean_date == today_str or len(all_values) <= 1:
        _last_clean_date = today_str
        return all_values

    headers = all_values[0]
    cols = _get_adhoc_col_indices(headers)
    i_date = cols['date']

    rows_to_keep = []
    has_old_rows = False
    for row in all_values[1:]:
        if not any(str(c).strip() for c in row):
            continue
        if len(row) > i_date and _is_date_today(row[i_date], today_str):
            row_copy = list(row)
            row_copy[i_date] = today_str
            rows_to_keep.append(row_copy)
        else:
            has_old_rows = True

    _last_clean_date = today_str
    if has_old_rows:
        cleaned_values = [list(headers)] + rows_to_keep
        set_cached_values(WORKSHEET_ADHOC_TASKS, cleaned_values)
        sync_table_to_sheet_bg(WORKSHEET_ADHOC_TASKS, create_headers=ADHOC_HEADERS, clear_tail=True)
        return cleaned_values

    return all_values


def clean_old_adhoc_tasks(sheet=None):
    _ensure_clean_adhoc_ram()


def add_adhoc_tasks(group_id, assignee, tasks_list):
    """Thêm danh sách công việc phát sinh cho 1 nhân viên vào RAM/IPC Cache & ghi Sheet chạy ngầm."""
    if not group_id or not tasks_list:
        return False

    tz_vietnam = pytz.timezone('Asia/Ho_Chi_Minh')
    today_str = datetime.now(tz_vietnam).strftime('%Y-%m-%d')
    time_now_str = datetime.now(tz_vietnam).strftime('%H:%M')

    try:
        all_values = _ensure_clean_adhoc_ram()
        headers = all_values[0] if all_values else list(ADHOC_HEADERS)

        rows_to_add = []
        for task_name in tasks_list:
            task_id = f"adhoc_{uuid.uuid4().hex[:8]}"
            new_row = _build_adhoc_row(
                headers=headers,
                group_id=group_id,
                date_str=today_str,
                assignee=assignee,
                task_id=task_id,
                task_name=task_name,
                status='incomplete',
                comp_by='',
                comp_at='',
                created_at=time_now_str
            )
            rows_to_add.append(new_row)
            all_values.append(new_row)

        if rows_to_add:
            set_cached_values(WORKSHEET_ADHOC_TASKS, all_values)
            sync_table_to_sheet_bg(WORKSHEET_ADHOC_TASKS, create_headers=ADHOC_HEADERS)
            return True
        return False
    except Exception as e:
        print(f"Lỗi khi thêm adhoc tasks: {e}")
        return False


def get_adhoc_tasks_for_group_today(group_id):
    """Lấy toàn bộ công việc phát sinh trong ngày của nhóm từ RAM Cache."""
    if not group_id:
        return []

    try:
        all_values = get_cached_values(WORKSHEET_ADHOC_TASKS, ttl=60, create_headers=ADHOC_HEADERS)
        if len(all_values) <= 1:
            return []

        cols = _get_adhoc_col_indices(all_values[0])
        i_gid = cols['group_id']
        i_date = cols['date']
        i_assignee = cols['assignee']
        i_tid = cols['task_id']
        i_name = cols['task_name']
        i_status = cols['status']
        i_comp_by = cols['completed_by']
        i_comp_at = cols['completed_at']
        i_created_at = cols['created_at']

        tz_vietnam = pytz.timezone('Asia/Ho_Chi_Minh')
        today_str = datetime.now(tz_vietnam).strftime('%Y-%m-%d')
        target_gid = str(group_id).strip()

        filtered_tasks = []
        for row in all_values[1:]:
            if len(row) <= max(i_gid, i_date):
                continue
            row_gid = str(row[i_gid]).strip()
            row_date = str(row[i_date]).strip()

            if (not target_gid or row_gid == target_gid) and _is_date_today(row_date, today_str):
                filtered_tasks.append({
                    'group_id': row_gid,
                    'date': row_date,
                    'assignee': str(row[i_assignee]).strip() if len(row) > i_assignee else '',
                    'task_id': str(row[i_tid]).strip() if len(row) > i_tid else '',
                    'task_name': str(row[i_name]).strip() if len(row) > i_name else '',
                    'status': str(row[i_status]).strip() if len(row) > i_status else 'incomplete',
                    'completed_by': str(row[i_comp_by]).strip() if len(row) > i_comp_by else '',
                    'completed_at': str(row[i_comp_at]).strip() if len(row) > i_comp_at else '',
                    'created_at': str(row[i_created_at]).strip() if len(row) > i_created_at else ''
                })

        return filtered_tasks
    except Exception as e:
        print(f"Lỗi khi lấy adhoc tasks của nhóm hôm nay: {e}")
        return []


def get_adhoc_tasks_today(group_id, assignee):
    all_group_tasks = get_adhoc_tasks_for_group_today(group_id)
    target_assignee = str(assignee).strip().lower()
    return [t for t in all_group_tasks if str(t.get('assignee', '')).strip().lower() == target_assignee]


def task_group_token(task_id):
    tid = str(task_id)
    parts = tid.split('_')
    if len(parts) >= 3 and parts[0] in ('all', 'multi'):
        return parts[1]
    return tid


def _adhoc_layout(sheet=None):
    all_values = get_cached_values(WORKSHEET_ADHOC_TASKS, ttl=60, create_headers=ADHOC_HEADERS)
    if len(all_values) <= 1:
        return (None, None)
    cols = _get_adhoc_col_indices(all_values[0])
    idx = (cols['group_id'], cols['date'], cols['task_id'], cols['task_name'])
    return (all_values, idx)


def find_latest_task_token(group_id):
    if not group_id:
        return (None, None, 0)
    try:
        all_values, idx = _adhoc_layout()
        if not all_values:
            return (None, None, 0)
        i_gid, i_date, i_tid, i_name = idx
        today_str = datetime.now(pytz.timezone('Asia/Ho_Chi_Minh')).strftime('%Y-%m-%d')
        target_gid = str(group_id).strip()

        rows = [r for r in all_values[1:]
                if len(r) > max(i_gid, i_date, i_tid)
                and str(r[i_gid]).strip() == target_gid and _is_date_today(r[i_date], today_str)]
        if not rows:
            return (None, None, 0)

        last = rows[-1]
        token = task_group_token(str(last[i_tid]))
        label = last[i_name] if len(last) > i_name else ''
        count = sum(1 for r in rows if task_group_token(str(r[i_tid])) == token)
        return (token, label, count)
    except Exception as e:
        print(f"Lỗi tìm nhóm việc mới nhất: {e}")
        return (None, None, 0)


def cancel_task_group(group_id, token):
    """Xoá toàn bộ dòng việc thuộc một nhóm trong HÔM NAY (cập nhật RAM/IPC tức thì + ghi Sheet ngầm)."""
    if not group_id or not token:
        return (0, [])
    try:
        all_values, idx = _adhoc_layout()
        if not all_values:
            return (0, [])
        i_gid, i_date, i_tid, i_name = idx
        today_str = datetime.now(pytz.timezone('Asia/Ho_Chi_Minh')).strftime('%Y-%m-%d')
        target_gid = str(group_id).strip()

        keep, names, removed = [], [], 0
        for r in all_values[1:]:
            if len(r) <= max(i_gid, i_date, i_tid):
                keep.append(list(r))
                continue
            r_gid = str(r[i_gid]).strip()
            r_date = str(r[i_date]).strip()
            tid = str(r[i_tid]).strip()
            tok_low = str(token).strip().lower()
            tid_low = tid.lower()
            hit = ((not target_gid or r_gid == target_gid) and _is_date_today(r_date, today_str)
                   and (tid_low == tok_low or tid_low.startswith(tok_low + "_")
                        or task_group_token(tid).lower() == tok_low))
            if hit:
                removed += 1
                if len(r) > i_name and r[i_name] not in names:
                    names.append(r[i_name])
            else:
                keep.append(list(r))

        if removed == 0:
            return (0, [])

        headers = list(all_values[0])
        set_cached_values(WORKSHEET_ADHOC_TASKS, [headers] + keep)
        sync_table_to_sheet_bg(WORKSHEET_ADHOC_TASKS, create_headers=ADHOC_HEADERS, clear_tail=True)
        return (removed, names)
    except Exception as e:
        print(f"Lỗi hủy nhóm việc: {e}")
        return (0, [])


def find_task_token_by_stt(group_id, stt_num):
    """Tìm mã nhóm việc (token) theo số thứ tự 1-based đang hiển thị trên bảng công việc hôm nay."""
    if not group_id or not stt_num or int(stt_num) < 1:
        return (None, None)
    try:
        tasks_data = get_adhoc_tasks_for_group_today(group_id)
        if not tasks_data:
            return (None, None)
        ordered = []
        seen = set()
        for rec in tasks_data:
            tid = str(rec.get('task_id', ''))
            tname = str(rec.get('task_name', 'Công việc phát sinh')).strip()
            tok = task_group_token(tid)
            parent = tname.split(' | ', 1)[0].strip() if ' | ' in tname else tname
            if parent in ("Việc phát sinh", ""):
                parent = tname.split(' | ', 1)[-1].strip() if ' | ' in tname else tname
            gkey = (tok, parent)
            if gkey not in seen:
                seen.add(gkey)
                ordered.append((tok, parent))
        idx = int(stt_num) - 1
        if 0 <= idx < len(ordered):
            return ordered[idx]
        return (None, None)
    except Exception as e:
        print(f"Lỗi tìm mã việc theo STT {stt_num}: {e}")
        return (None, None)


def delete_single_adhoc_task_row(group_id, task_id):
    """Xoá lẻ 1 dòng việc (1 người nhận hoặc 1 nhánh con) trong HÔM NAY và đồng bộ Google Sheets."""
    if not group_id or not task_id:
        return (0, '', '')
    try:
        all_values, idx = _adhoc_layout()
        if not all_values:
            return (0, '', '')
        cols = _get_adhoc_col_indices(all_values[0])
        i_gid, i_date, i_tid, i_name = idx
        i_assignee = cols.get('assignee', 2)
        today_str = datetime.now(pytz.timezone('Asia/Ho_Chi_Minh')).strftime('%Y-%m-%d')
        target_gid = str(group_id).strip()
        target_tid = str(task_id).strip()

        keep, removed, del_name, del_assignee = [], 0, '', ''
        for r in all_values[1:]:
            if len(r) <= max(i_gid, i_date, i_tid):
                keep.append(list(r))
                continue
            r_gid = str(r[i_gid]).strip()
            r_date = str(r[i_date]).strip()
            tid = str(r[i_tid]).strip()
            if (not target_gid or r_gid == target_gid) and _is_date_today(r_date, today_str) and tid == target_tid:
                removed += 1
                del_name = str(r[i_name]) if len(r) > i_name else ''
                del_assignee = str(r[i_assignee]) if len(r) > i_assignee else ''
            else:
                keep.append(list(r))

        if removed == 0:
            return (0, '', '')

        headers = list(all_values[0])
        set_cached_values(WORKSHEET_ADHOC_TASKS, [headers] + keep)
        sync_table_to_sheet_bg(WORKSHEET_ADHOC_TASKS, create_headers=ADHOC_HEADERS, clear_tail=True)
        return (removed, del_name, del_assignee)
    except Exception as e:
        print(f"Lỗi xoá dòng việc lẻ {task_id}: {e}")
        return (0, '', '')


def update_adhoc_task_status(group_id, task_id, target_status, completed_by):
    """
    Cập nhật trạng thái của adhoc task tức thì trong RAM/IPC Cache và đẩy ghi Google Sheets chạy ngầm.
    """
    if not task_id:
        return False, None, None
    if target_status == 'incomplete':
        # Bấm 1 lần xong là xong, khóa vĩnh viễn trạng thái hoàn tất
        return "already", None, None
    
    try:
        all_values = get_cached_values(WORKSHEET_ADHOC_TASKS, ttl=60, create_headers=ADHOC_HEADERS)
        if len(all_values) <= 1:
            return False, None, None

        cols = _get_adhoc_col_indices(all_values[0])
        i_gid = cols['group_id']
        i_tid = cols['task_id']
        i_assignee = cols['assignee']
        i_status = cols['status']
        i_comp_by = cols['completed_by']
        i_comp_at = cols['completed_at']

        time_str = datetime.now(pytz.timezone('Asia/Ho_Chi_Minh')).strftime('%H:%M')
        target_gid = str(group_id).strip() if group_id else ''

        row_indices = []
        assignee = None
        task_group_hash = None
        clean_tid = str(task_id).strip()

        for i, row in enumerate(all_values[1:], start=2):
            if len(row) <= max(i_gid, i_tid):
                continue
            r_gid = str(row[i_gid]).strip()
            r_tid = str(row[i_tid]).strip()

            if (not target_gid or r_gid == target_gid) and r_tid == clean_tid:
                row_indices.append(i)
                assignee = str(row[i_assignee]).strip() if len(row) > i_assignee else ''
                if clean_tid.startswith('all_') or clean_tid.startswith('multi_'):
                    parts = clean_tid.split('_')
                    if len(parts) >= 3:
                        task_group_hash = parts[1]

        if row_indices:
            # Nếu công việc này đã hoàn tất trước đó rồi, không gửi lại tin nhắn mới
            all_already_complete = True
            for r_idx in row_indices:
                mem_row = all_values[r_idx - 1]
                current_st = str(mem_row[i_status]).strip() if len(mem_row) > i_status else ''
                if current_st != 'complete':
                    all_already_complete = False
                    break
            if all_already_complete:
                return "already", assignee, task_group_hash
            comp_by = completed_by if target_status == 'complete' else ''
            comp_at = time_str if target_status == 'complete' else ''

            max_col_needed = max(i_status, i_comp_by, i_comp_at)
            for r_idx in row_indices:
                mem_row = all_values[r_idx - 1]
                while len(mem_row) <= max_col_needed:
                    mem_row.append('')
                mem_row[i_status] = target_status
                mem_row[i_comp_by] = comp_by
                mem_row[i_comp_at] = comp_at

            set_cached_values(WORKSHEET_ADHOC_TASKS, all_values)
            sync_table_to_sheet_bg(WORKSHEET_ADHOC_TASKS, create_headers=ADHOC_HEADERS)
            return True, assignee, task_group_hash

        return False, None, None
    except Exception as e:
        print(f"Lỗi khi cập nhật trạng thái adhoc task: {e}")
        return False, None, None


def generate_adhoc_flex(group_id, assignee, tasks_data=None):
    """
    Tạo Flex Message cho danh sách công việc phát sinh cá nhân (Card UI + Progress Bar + Giờ hoàn thành).
    """
    if tasks_data is None:
        tasks_data = get_adhoc_tasks_today(group_id, assignee)
        
    if not tasks_data:
        return None
        
    tz_vietnam = pytz.timezone('Asia/Ho_Chi_Minh')
    today_str = datetime.now(tz_vietnam).strftime('%d/%m/%Y')
    
    completed_count = sum(1 for t in tasks_data if t.get('status') == 'complete')
    total_count = len(tasks_data)

    task_components = [
        _build_progress_summary_box(completed_count, total_count, "📊 Tiến độ cá nhân")
    ]
    
    for task in tasks_data:
        task_id = task.get('task_id')
        task_name = task.get('task_name')
        status = task.get('status', 'incomplete')
        completed_by = task.get('completed_by', '')
        completed_at = task.get('completed_at', '')
        created_at = task.get('created_at', '')
        
        is_complete = (status == 'complete')
        card_bg = "#F0FDF4" if is_complete else "#F8FAFC"
        card_border = "#BBF7D0" if is_complete else "#E2E8F0"
        text_decoration = "line-through" if is_complete else "none"
        main_text_color = "#64748B" if is_complete else "#0F172A"

        task_info_contents = [
            {
                "type": "text",
                "text": task_name,
                "wrap": True,
                "weight": "bold",
                "size": "sm",
                "color": main_text_color,
                "decoration": text_decoration
            }
        ]
        
        if created_at:
            task_info_contents.append({
                "type": "text",
                "text": f"🕒 Giao lúc: {created_at}",
                "color": "#94A3B8" if is_complete else "#D97706",
                "size": "xxs",
                "weight": "bold",
                "margin": "xs"
            })

        if is_complete:
            by_disp = completed_by or assignee
            time_disp = f" • {completed_at}" if completed_at else ""
            task_info_contents.append({
                "type": "text",
                "text": f"✅ {by_disp}{time_disp}",
                "color": "#15803D",
                "size": "xxs",
                "weight": "bold",
                "margin": "xs",
                "wrap": True
            })
        
        if is_complete:
            btn_component = {
                "type": "box",
                "layout": "vertical",
                "backgroundColor": "#DCFCE7",
                "borderColor": "#86EFAC",
                "borderWidth": "1px",
                "cornerRadius": "md",
                "paddingStart": "10px",
                "paddingEnd": "10px",
                "paddingTop": "6px",
                "paddingBottom": "6px",
                "justifyContent": "center",
                "alignItems": "center",
                "contents": [
                    {
                        "type": "text",
                        "text": "✓ Xong",
                        "color": "#15803D",
                        "weight": "bold",
                        "size": "xs"
                    }
                ],
                "flex": 0
            }
        else:
            btn_component = {
                "type": "button",
                "action": {
                    "type": "postback",
                    "label": "Hoàn tất",
                    "data": build_postback_data({"action": "complete_adhoc_task", "task_id": task_id, "assignee": str(assignee)[:25], "target_status": "complete"})
                },
                "style": "primary",
                "color": "#00B33C",
                "height": "sm",
                "flex": 0
            }

        task_component = {
            "type": "box",
            "layout": "horizontal",
            "spacing": "md",
            "paddingAll": "sm",
            "margin": "sm",
            "backgroundColor": card_bg,
            "borderColor": card_border,
            "borderWidth": "1px",
            "cornerRadius": "md",
            "alignItems": "center",
            "contents": [
                {
                    "type": "text",
                    "text": "✅" if is_complete else "📝",
                    "size": "lg",
                    "flex": 0
                },
                {
                    "type": "box",
                    "layout": "vertical",
                    "flex": 1,
                    "spacing": "xs",
                    "contents": task_info_contents
                },
                btn_component
            ]
        }
        task_components.append(task_component)
        
    flex_content = {
        "type": "bubble",
        "size": "mega",
        "header": {
            "type": "box",
            "layout": "vertical",
            "backgroundColor": "#5E35B1",
            "paddingTop": "14px",
            "paddingBottom": "14px",
            "paddingStart": "16px",
            "paddingEnd": "16px",
            "contents": [
                {
                    "type": "text",
                    "text": "📋 CÔNG VIỆC PHÁT SINH",
                    "weight": "bold",
                    "size": "md",
                    "color": "#FFFFFF"
                },
                {
                    "type": "text",
                    "text": f"👤 Nhân viên: {assignee}  |  📅 {today_str}",
                    "size": "xs",
                    "color": "#D1C4E9",
                    "margin": "xs",
                    "wrap": True
                }
            ]
        },
        "body": {
            "type": "box",
            "layout": "vertical",
            "spacing": "xs",
            "paddingAll": "md",
            "backgroundColor": "#FFFFFF",
            "contents": task_components
        }
    }
    return flex_content


def add_all_adhoc_tasks(group_id, members, task_name):
    """Giao việc chung @all cho toàn bộ thành viên trong nhóm (cập nhật RAM tức thì + ghi Sheet ngầm)."""
    if not group_id or not members:
        return None

    tz_vietnam = pytz.timezone('Asia/Ho_Chi_Minh')
    today_str = datetime.now(tz_vietnam).strftime('%Y-%m-%d')
    time_now_str = datetime.now(tz_vietnam).strftime('%H:%M')
    task_group_hash = uuid.uuid4().hex[:6]

    try:
        all_values = _ensure_clean_adhoc_ram()
        headers = all_values[0] if all_values else list(ADHOC_HEADERS)

        rows_to_add = []
        for index, member in enumerate(members):
            task_id = f"all_{task_group_hash}_{index}"
            new_row = _build_adhoc_row(
                headers=headers,
                group_id=group_id,
                date_str=today_str,
                assignee=member,
                task_id=task_id,
                task_name=task_name,
                status='incomplete',
                comp_by='',
                comp_at='',
                created_at=time_now_str
            )
            rows_to_add.append(new_row)
            all_values.append(new_row)

        if rows_to_add:
            set_cached_values(WORKSHEET_ADHOC_TASKS, all_values)
            sync_table_to_sheet_bg(WORKSHEET_ADHOC_TASKS, create_headers=ADHOC_HEADERS)
            return task_group_hash
        return None
    except Exception as e:
        print(f"Lỗi khi thêm adhoc tasks @all: {e}")
        return None


AVATAR_PALETTES = [
    {"bg": "#EFF6FF", "border": "#BFDBFE", "text": "#1D4ED8"},  # Blue pastel
    {"bg": "#F0FDF4", "border": "#BBF7D0", "text": "#15803D"},  # Emerald pastel
    {"bg": "#FEF3C7", "border": "#FDE68A", "text": "#B45309"},  # Amber pastel
    {"bg": "#FDF2F8", "border": "#FBCFE8", "text": "#BE185D"},  # Rose pastel
    {"bg": "#F5F3FF", "border": "#DDD6FE", "text": "#6D28D9"},  # Purple pastel
    {"bg": "#ECFEFF", "border": "#A5F3FC", "text": "#0E7490"},  # Cyan pastel
]


def _get_avatar_style(name):
    clean = str(name or "").strip()
    idx = sum(ord(c) for c in clean) % len(AVATAR_PALETTES)
    return AVATAR_PALETTES[idx]


def _parse_assignee_components(assignee_str):
    raw = str(assignee_str or "").strip()
    if not raw:
        return "NV", "", "N"
    parts = re.split(r"[-–_\s]+", raw)
    first_name = parts[0].strip() if parts else raw
    sub_code = " • ".join(p.strip() for p in parts[1:] if p.strip())
    initial = first_name[0].upper() if first_name else "N"
    return first_name, sub_code, initial


def _render_assignees_ui(assignees_list, indent_px="0px"):
    """
    Render danh sách người nhận việc cao cấp chuẩn Mobile App UI:
      - Loại bỏ icon bóng người đen xấu (bust in silhouette).
      - Thay bằng Avatar Initial Badge tròn nền pastel sang trọng.
      - Tách rõ Tên nhân viên (đậm nét) và Mã nhân viên (màu xám thanh lịch bên dưới).
      - Nút [Hoàn tất] màu xanh ngọc Emerald (#10B981) thanh thoát.
      - Nhóm đông (>= 4 người): Tự động chia Grid 2 cột chạm để Hoàn tất.
    """
    pending_list = [a for a in assignees_list if a.get('status') != 'complete']
    completed_list = [a for a in assignees_list if a.get('status') == 'complete']
    ui_boxes = []

    # 1. Hiển thị danh sách người CHƯA XONG
    if pending_list:
        if len(pending_list) <= 3:
            for a in pending_list:
                t_id = a.get('task_id')
                assignee = a.get('assignee', '')
                first_name, sub_code, initial = _parse_assignee_components(assignee)
                palette = _get_avatar_style(first_name)

                row_box = {
                    "type": "box",
                    "layout": "horizontal",
                    "spacing": "md",
                    "alignItems": "center",
                    "backgroundColor": "#FFFFFF",
                    "borderColor": "#E2E8F0",
                    "borderWidth": "1px",
                    "cornerRadius": "md",
                    "paddingAll": "xs",
                    "paddingStart": "8px",
                    "paddingEnd": "8px",
                    "margin": "xs",
                    "contents": [
                        # Avatar tròn Initial Badge sang trọng
                        {
                            "type": "box",
                            "layout": "vertical",
                            "width": "28px",
                            "height": "28px",
                            "cornerRadius": "14px",
                            "backgroundColor": palette["bg"],
                            "borderColor": palette["border"],
                            "borderWidth": "1px",
                            "justifyContent": "center",
                            "alignItems": "center",
                            "flex": 0,
                            "contents": [
                                {
                                    "type": "text",
                                    "text": initial,
                                    "size": "xs",
                                    "weight": "bold",
                                    "color": palette["text"],
                                    "align": "center"
                                }
                            ]
                        },
                        # Tên nhân viên & Mã
                        {
                            "type": "box",
                            "layout": "vertical",
                            "flex": 1,
                            "spacing": "none",
                            "contents": [
                                {
                                    "type": "text",
                                    "text": first_name,
                                    "color": "#0F172A",
                                    "size": "sm",
                                    "weight": "bold"
                                },
                                *(
                                    [{
                                        "type": "text",
                                        "text": f"Mã: {sub_code}" if str(sub_code).isdigit() else str(sub_code),
                                        "color": "#64748B",
                                        "size": "xxs"
                                    }] if sub_code else []
                                )
                            ]
                        },
                        # Nút bấm Hoàn tất
                        {
                            "type": "button",
                            "action": {
                                "type": "postback",
                                "label": "✓ Hoàn tất",
                                "data": build_postback_data({"action": "complete_adhoc_task", "task_id": t_id, "assignee": str(assignee)[:25], "target_status": "complete"})
                            },
                            "style": "primary",
                            "color": "#10B981",
                            "height": "sm",
                            "flex": 0
                        }
                    ]
                }
                ui_boxes.append(row_box)
        else:
            # Chia Grid 2 cột cho danh sách đông người (@all, @nv, @pg)
            ui_boxes.append({
                "type": "text",
                "text": f"⏳ Chờ thực hiện ({len(pending_list)} người) — Chạm tên để Hoàn tất:",
                "size": "xxs",
                "color": "#B45309",
                "weight": "bold",
                "wrap": True,
                "margin": "xs"
            })
            use_compact_cells = len(pending_list) > 18
            for i in range(0, len(pending_list), 2):
                pair = pending_list[i:i + 2]
                row_cells = []
                for a in pair:
                    t_id = a.get('task_id')
                    assignee = a.get('assignee', '')
                    first_name, sub_code, initial = _parse_assignee_components(assignee)
                    pb_data = build_postback_data({
                        "action": "complete_adhoc_task",
                        "task_id": t_id,
                        "assignee": str(assignee)[:25],
                        "target_status": "complete"
                    })
                    if use_compact_cells:
                        # Chế độ gọn cho nhóm đông (@All 20-60+ người): bỏ avatar tròn để giảm >50% dung lượng JSON, tránh chạm trần 50KB của LINE
                        name_col = [
                            {"type": "text", "text": first_name, "size": "xs", "weight": "bold", "color": "#0F172A"}
                        ]
                        if sub_code:
                            name_col.append({"type": "text", "text": sub_code, "size": "xxs", "color": "#64748B"})
                        cell = {
                            "type": "box",
                            "layout": "horizontal",
                            "flex": 1,
                            "backgroundColor": "#FFFFFF",
                            "borderColor": "#CBD5E1",
                            "borderWidth": "1px",
                            "cornerRadius": "md",
                            "paddingAll": "xs",
                            "alignItems": "center",
                            "spacing": "xs",
                            "action": {"type": "postback", "label": "Hoàn tất", "data": pb_data},
                            "contents": [
                                {"type": "box", "layout": "vertical", "flex": 1, "contents": name_col},
                                {"type": "text", "text": "✓", "size": "sm", "weight": "bold", "color": "#10B981", "flex": 0}
                            ]
                        }
                    else:
                        palette = _get_avatar_style(first_name)
                        cell = {
                            "type": "box",
                            "layout": "horizontal",
                            "flex": 1,
                            "backgroundColor": "#FFFFFF",
                            "borderColor": "#CBD5E1",
                            "borderWidth": "1px",
                            "cornerRadius": "md",
                            "paddingAll": "xs",
                            "paddingStart": "6px",
                            "paddingEnd": "6px",
                            "alignItems": "center",
                            "spacing": "xs",
                            "action": {
                                "type": "postback",
                                "label": "Hoàn tất",
                                "data": pb_data
                            },
                            "contents": [
                                {
                                    "type": "box",
                                    "layout": "vertical",
                                    "width": "22px",
                                    "height": "22px",
                                    "cornerRadius": "11px",
                                    "backgroundColor": palette["bg"],
                                    "borderColor": palette["border"],
                                    "borderWidth": "1px",
                                    "justifyContent": "center",
                                    "alignItems": "center",
                                    "flex": 0,
                                    "contents": [
                                        {
                                            "type": "text",
                                            "text": initial,
                                            "size": "xxs",
                                            "weight": "bold",
                                            "color": palette["text"],
                                            "align": "center"
                                        }
                                    ]
                                },
                                {
                                    "type": "box",
                                    "layout": "vertical",
                                    "flex": 1,
                                    "spacing": "none",
                                    "contents": [
                                        {
                                            "type": "text",
                                            "text": first_name,
                                            "size": "xs",
                                            "weight": "bold",
                                            "color": "#0F172A",
                                            "wrap": False
                                        },
                                        *(
                                            [{
                                                "type": "text",
                                                "text": sub_code,
                                                "size": "xxs",
                                                "color": "#64748B",
                                                "wrap": False
                                            }] if sub_code else []
                                        )
                                    ]
                                },
                                {
                                    "type": "box",
                                    "layout": "vertical",
                                    "backgroundColor": "#10B981",
                                    "cornerRadius": "xs",
                                    "paddingAll": "2px",
                                    "paddingStart": "4px",
                                    "paddingEnd": "4px",
                                    "flex": 0,
                                    "contents": [
                                        {
                                            "type": "text",
                                            "text": "Xong",
                                            "size": "xxs",
                                            "color": "#FFFFFF",
                                            "weight": "bold"
                                        }
                                    ]
                                }
                            ]
                        }
                    row_cells.append(cell)
                if len(row_cells) == 1:
                    row_cells.append({"type": "filler", "flex": 1})
                ui_boxes.append({
                    "type": "box",
                    "layout": "horizontal",
                    "spacing": "xs",
                    "margin": "xs",
                    "contents": row_cells
                })

    # 2. Hiển thị gọn gàng những người ĐÃ HOÀN TẤT kèm giờ hoàn thành
    if completed_list:
        comp_rows = [
            {
                "type": "text",
                "text": f"✅ Đã xong ({len(completed_list)}/{len(assignees_list)}):",
                "size": "xxs",
                "weight": "bold",
                "color": "#166534"
            }
        ]
        for i in range(0, len(completed_list), 2):
            pair = completed_list[i:i + 2]
            row_chips = []
            for a in pair:
                t_id = a.get('task_id')
                assignee = a.get('assignee', '')
                comp_at = a.get('completed_at', '')
                first_name, sub_code, initial = _parse_assignee_components(assignee)
                time_suffix = f" • {comp_at}" if comp_at else ""
                disp_chip = f"✓ {first_name}{time_suffix}"
                chip = {
                    "type": "box",
                    "layout": "horizontal",
                    "flex": 1,
                    "backgroundColor": "#DCFCE7",
                    "borderColor": "#86EFAC",
                    "borderWidth": "1px",
                    "cornerRadius": "sm",
                    "paddingAll": "xs",
                    "alignItems": "center",
                    "contents": [
                        {
                            "type": "text",
                            "text": disp_chip,
                            "size": "xxs",
                            "color": "#15803D",
                            "weight": "bold",
                            "wrap": True,
                            "flex": 1,
                            "align": "center"
                        }
                    ]
                }
                row_chips.append(chip)
            if len(row_chips) == 1:
                row_chips.append({"type": "filler", "flex": 1})
            comp_rows.append({
                "type": "box",
                "layout": "horizontal",
                "spacing": "xs",
                "margin": "xs",
                "contents": row_chips
            })

        ui_boxes.append({
            "type": "box",
            "layout": "vertical",
            "backgroundColor": "#F0FDF4",
            "borderColor": "#BBF7D0",
            "borderWidth": "1px",
            "cornerRadius": "md",
            "paddingAll": "xs",
            "margin": "xs",
            "contents": comp_rows
        })

    if indent_px and indent_px != "0px":
        return [{
            "type": "box",
            "layout": "vertical",
            "paddingStart": indent_px,
            "contents": ui_boxes
        }]
    return ui_boxes


CATEGORY_THEMES = [
    {
        "keywords": ["dien thoai", "phone", "iphone", "samsung", "oppo", "xiaomi"],
        "icon": "📱",
        "bg": "#EFF6FF",       # Blue pastel
        "border": "#93C5FD",   # Blue border
        "accent": "#2563EB",   # Vibrant Blue
        "text": "#1D4ED8"
    },
    {
        "keywords": ["pkti", "it", "vi tinh", "laptop", "loa", "phu kien", "am thanh"],
        "icon": "💻",
        "bg": "#FAF5FF",       # Purple pastel
        "border": "#D8B4FE",   # Purple border
        "accent": "#9333EA",   # Vibrant Purple
        "text": "#6B21A8"
    },
    {
        "keywords": ["may giat", "giat", "say", "may say"],
        "icon": "🌀",
        "bg": "#F0FDF4",       # Mint pastel
        "border": "#86EFAC",   # Green border
        "accent": "#16A34A",   # Vibrant Green
        "text": "#15803D"
    },
    {
        "keywords": ["tu lanh", "dien lanh", "may lanh", "dieu hoa"],
        "icon": "❄️",
        "bg": "#ECFEFF",       # Cyan pastel
        "border": "#A5F3FC",   # Cyan border
        "accent": "#0891B2",   # Vibrant Cyan
        "text": "#0E7490"
    },
    {
        "keywords": ["dien gia dung", "gia dung", "bep", "noi", "ld"],
        "icon": "⚡",
        "bg": "#FFF7ED",       # Orange pastel
        "border": "#FDBA74",   # Orange border
        "accent": "#EA580C",   # Vibrant Orange
        "text": "#C2410C"
    },
    {
        "keywords": ["tivi", "tv", "dien tu", "man hinh"],
        "icon": "📺",
        "bg": "#FEF3C7",       # Amber pastel
        "border": "#FCD34D",   # Amber border
        "accent": "#D97706",   # Vibrant Amber
        "text": "#92400E"
    },
    {
        "keywords": ["wearable", "dong ho", "watch"],
        "icon": "⌚",
        "bg": "#FDF2F8",       # Rose pastel
        "border": "#FBCFE8",   # Rose border
        "accent": "#DB2777",   # Vibrant Rose
        "text": "#9D174D"
    },
]

FALLBACK_PALETTES = [
    {"icon": "🏷️", "bg": "#EFF6FF", "border": "#BFDBFE", "accent": "#3B82F6", "text": "#1D4ED8"},
    {"icon": "🏷️", "bg": "#FFF7ED", "border": "#FED7AA", "accent": "#F97316", "text": "#C2410C"},
    {"icon": "🏷️", "bg": "#F0FDF4", "border": "#BBF7D0", "accent": "#22C55E", "text": "#15803D"},
    {"icon": "🏷️", "bg": "#FAF5FF", "border": "#E9D5FF", "accent": "#A855F7", "text": "#6B21A8"},
    {"icon": "🏷️", "bg": "#ECFEFF", "border": "#A5F3FC", "accent": "#06B6D4", "text": "#0E7490"},
    {"icon": "🏷️", "bg": "#FEF2F2", "border": "#FECACA", "accent": "#EF4444", "text": "#B91C1C"},
]


def _get_category_theme(sub_name, index=0):
    raw = str(sub_name or "").strip()
    norm = normalize_person_key(raw).lower()
    for theme in CATEGORY_THEMES:
        for kw in theme["keywords"]:
            if kw in norm:
                return theme
    return FALLBACK_PALETTES[index % len(FALLBACK_PALETTES)]


def generate_today_adhoc_flex(group_id):
    """
    Tạo Flex Bubble hiển thị TỔNG HỢP toàn bộ công việc giao thêm trong ngày hôm nay của nhóm.
    Thiết kế mới (Nhóm 2 - Mục 6, 7, 8, 9 & Nhóm 4 - Mục 15):
      - Thanh tiến độ (Progress Bar) tổng hợp toàn bộ đầu việc trong ngày
      - Đóng khung từng đầu việc thành Task Card bo góc nổi khối (#F8FAFC / #F0FDF4)
      - Chia Grid 2 cột cho danh sách người nhận việc đông & gom gọn người đã hoàn thành kèm giờ xong
      - Nút mở nhanh Web App (LINE LIFF) ở phần Footer nếu có cấu hình
    """
    tasks_data = get_adhoc_tasks_for_group_today(group_id)
    if not tasks_data:
        return None

    try:
        tz_vietnam = pytz.timezone('Asia/Ho_Chi_Minh')
        today_display_str = datetime.now(tz_vietnam).strftime('%d/%m/%Y')

        ordered_tasks = []
        seen_groups = {}

        for record in tasks_data:
            task_id = str(record.get('task_id', ''))
            task_name_val = str(record.get('task_name', 'Công việc phát sinh')).strip()
            token = task_group_token(task_id)
            created_at = str(record.get('created_at', '')).strip()

            parent_job = None
            sub_task = task_name_val

            if ' | ' in task_name_val:
                p_parts = task_name_val.split(' | ', 1)
                p_lead = p_parts[0].strip()
                p_sub = p_parts[1].strip()
                if p_lead and p_lead not in ("Việc phát sinh", ""):
                    parent_job = p_lead
                    sub_task = p_sub
                else:
                    sub_task = p_sub

            assignee_data = {
                'task_id': task_id,
                'assignee': record.get('assignee', ''),
                'status': record.get('status', 'incomplete'),
                'completed_by': record.get('completed_by', ''),
                'completed_at': record.get('completed_at', '')
            }

            if parent_job:
                group_key = (token, parent_job)
                if group_key not in seen_groups:
                    seen_groups[group_key] = len(ordered_tasks)
                    ordered_tasks.append({
                        'is_branched': True,
                        'title': parent_job,
                        'created_at': created_at,
                        'token': token,
                        'branches': {}
                    })
                idx = seen_groups[group_key]
                if not ordered_tasks[idx]['created_at'] and created_at:
                    ordered_tasks[idx]['created_at'] = created_at

                if sub_task not in ordered_tasks[idx]['branches']:
                    ordered_tasks[idx]['branches'][sub_task] = []
                ordered_tasks[idx]['branches'][sub_task].append(assignee_data)
            else:
                group_key = (token, sub_task)
                if group_key not in seen_groups:
                    seen_groups[group_key] = len(ordered_tasks)
                    ordered_tasks.append({
                        'is_branched': False,
                        'title': sub_task,
                        'created_at': created_at,
                        'token': token,
                        'assignees': []
                    })
                idx = seen_groups[group_key]
                if not ordered_tasks[idx]['created_at'] and created_at:
                    ordered_tasks[idx]['created_at'] = created_at
                ordered_tasks[idx]['assignees'].append(assignee_data)

        if not ordered_tasks:
            return None

        # Tính tổng tiến độ toàn bộ lượt giao việc trong ngày (Mục 6)
        total_assign_rows = len(tasks_data)
        done_assign_rows = sum(1 for r in tasks_data if r.get('status') == 'complete')

        task_components = [
            _build_progress_summary_box(
                done_assign_rows,
                total_assign_rows,
                f"📊 Tiến độ ({len(ordered_tasks)} đầu việc)"
            )
        ]

        for stt, item in enumerate(ordered_tasks, start=1):
            created_at_str = item.get('created_at')

            if item.get('is_branched'):
                all_assignees = [a for b_list in item['branches'].values() for a in b_list]
                done_cnt = sum(1 for a in all_assignees if a.get('status') == 'complete')
                tot_cnt = len(all_assignees)
                all_complete = (tot_cnt > 0 and done_cnt == tot_cnt)

                card_bg = "#F0FDF4" if all_complete else "#F8FAFC"
                card_border = "#86EFAC" if all_complete else "#CBD5E1"
                main_text_color = "#64748B" if all_complete else "#0F172A"
                main_decoration = "line-through" if all_complete else "none"
                badge_bg = "#16A34A" if all_complete else "#0284C7"

                main_header_box = {
                    "type": "box",
                    "layout": "horizontal",
                    "spacing": "sm",
                    "alignItems": "center",
                    "contents": [
                        {
                            "type": "text",
                            "text": "✅" if all_complete else "📌",
                            "size": "md",
                            "flex": 0
                        },
                        {
                            "type": "text",
                            "text": f"{stt}. {item['title']}",
                            "wrap": True,
                            "weight": "bold",
                            "size": "sm",
                            "color": main_text_color,
                            "decoration": main_decoration,
                            "flex": 1
                        },
                        {
                            "type": "box",
                            "layout": "vertical",
                            "backgroundColor": badge_bg,
                            "cornerRadius": "xs",
                            "paddingAll": "2px",
                            "paddingStart": "6px",
                            "paddingEnd": "6px",
                            "flex": 0,
                            "contents": [
                                {
                                    "type": "text",
                                    "text": f"{done_cnt}/{tot_cnt}",
                                    "size": "xxs",
                                    "color": "#FFFFFF",
                                    "weight": "bold"
                                }
                            ]
                        }
                    ]
                }

                card_contents = [main_header_box]
                if created_at_str:
                    card_contents.append({
                        "type": "text",
                        "text": f"🕒 Giao lúc: {created_at_str}  •  Mã: {item.get('token', '')}",
                        "size": "xxs",
                        "color": "#64748B",
                        "margin": "xs"
                    })

                card_contents.append({"type": "separator", "color": "#E2E8F0", "margin": "xs"})

                for sub_idx, (sub_name, b_assignees) in enumerate(item['branches'].items()):
                    sub_complete = all(a.get('status') == 'complete' for a in b_assignees)
                    sub_text_dec = "line-through" if sub_complete else "none"
                    theme = _get_category_theme(sub_name, sub_idx)
                    cnt_assignees = len(b_assignees)
                    people_tag = f"{cnt_assignees} người" if cnt_assignees > 1 else "1 người"

                    card_contents.append({
                        "type": "box",
                        "layout": "horizontal",
                        "spacing": "sm",
                        "alignItems": "center",
                        "margin": "md",
                        "backgroundColor": theme["bg"],
                        "borderColor": theme["border"],
                        "borderWidth": "1px",
                        "cornerRadius": "md",
                        "paddingStart": "8px",
                        "paddingEnd": "8px",
                        "paddingTop": "5px",
                        "paddingBottom": "5px",
                        "contents": [
                            # Vạch chỉ thị màu thương hiệu ngành hàng (Accent bar)
                            {
                                "type": "box",
                                "layout": "vertical",
                                "width": "4px",
                                "height": "16px",
                                "backgroundColor": theme["accent"],
                                "cornerRadius": "xs",
                                "flex": 0
                            },
                            # Icon ngành hàng sinh động
                            {
                                "type": "text",
                                "text": theme["icon"],
                                "size": "sm",
                                "flex": 0
                            },
                            # Tên đầu mục công việc nổi bật
                            {
                                "type": "text",
                                "text": sub_name.strip(),
                                "weight": "bold",
                                "size": "xs",
                                "color": theme["text"] if not sub_complete else "#64748B",
                                "decoration": sub_text_dec,
                                "flex": 1,
                                "wrap": True
                            },
                            # Badge số người phụ trách
                            {
                                "type": "box",
                                "layout": "vertical",
                                "backgroundColor": "#FFFFFF",
                                "borderColor": theme["border"],
                                "borderWidth": "1px",
                                "cornerRadius": "sm",
                                "paddingStart": "5px",
                                "paddingEnd": "5px",
                                "paddingTop": "1px",
                                "paddingBottom": "1px",
                                "flex": 0,
                                "contents": [
                                    {
                                        "type": "text",
                                        "text": people_tag,
                                        "size": "xxs",
                                        "color": theme["text"],
                                        "weight": "bold"
                                    }
                                ]
                            }
                        ]
                    })
                    card_contents.extend(_render_assignees_ui(b_assignees))

            else:
                all_assignees = item['assignees']
                done_cnt = sum(1 for a in all_assignees if a.get('status') == 'complete')
                tot_cnt = len(all_assignees)
                all_complete = (tot_cnt > 0 and done_cnt == tot_cnt)

                card_bg = "#F0FDF4" if all_complete else "#F8FAFC"
                card_border = "#86EFAC" if all_complete else "#CBD5E1"
                main_text_color = "#64748B" if all_complete else "#0F172A"
                main_decoration = "line-through" if all_complete else "none"
                badge_bg = "#16A34A" if all_complete else "#0284C7"

                subtask_header_box = {
                    "type": "box",
                    "layout": "horizontal",
                    "spacing": "sm",
                    "alignItems": "center",
                    "contents": [
                        {
                            "type": "text",
                            "text": "✅" if all_complete else "📌",
                            "size": "md",
                            "flex": 0
                        },
                        {
                            "type": "text",
                            "text": f"{stt}. {item['title']}",
                            "wrap": True,
                            "weight": "bold",
                            "size": "sm",
                            "color": main_text_color,
                            "decoration": main_decoration,
                            "flex": 1
                        },
                        {
                            "type": "box",
                            "layout": "vertical",
                            "backgroundColor": badge_bg,
                            "cornerRadius": "xs",
                            "paddingAll": "2px",
                            "paddingStart": "6px",
                            "paddingEnd": "6px",
                            "flex": 0,
                            "contents": [
                                {
                                    "type": "text",
                                    "text": f"{done_cnt}/{tot_cnt}",
                                    "size": "xxs",
                                    "color": "#FFFFFF",
                                    "weight": "bold"
                                }
                            ]
                        }
                    ]
                }

                card_contents = [subtask_header_box]
                if created_at_str:
                    card_contents.append({
                        "type": "text",
                        "text": f"🕒 Giao lúc: {created_at_str}  •  Mã: {item.get('token', '')}",
                        "size": "xxs",
                        "color": "#64748B",
                        "margin": "xs"
                    })

                card_contents.append({"type": "separator", "color": "#E2E8F0", "margin": "xs"})
                card_contents.extend(_render_assignees_ui(all_assignees))

            # Mục 7: Đóng khung mỗi đầu việc thành Card bo góc hiện đại
            subtask_card = {
                "type": "box",
                "layout": "vertical",
                "backgroundColor": card_bg,
                "borderColor": card_border,
                "borderWidth": "1px",
                "cornerRadius": "md",
                "paddingAll": "sm",
                "margin": "md",
                "spacing": "xs",
                "contents": card_contents
            }
            task_components.append(subtask_card)

        header_contents = [
            {
                "type": "box",
                "layout": "horizontal",
                "contents": [
                    {
                        "type": "box",
                        "layout": "vertical",
                        "backgroundColor": "#075985",
                        "borderColor": "#38BDF8",
                        "borderWidth": "1px",
                        "cornerRadius": "xs",
                        "paddingStart": "8px",
                        "paddingEnd": "8px",
                        "paddingTop": "2px",
                        "paddingBottom": "2px",
                        "flex": 0,
                        "contents": [
                            {
                                "type": "text",
                                "text": "⚡ SAVICO OPERATION",
                                "size": "xxs",
                                "color": "#E0F2FE",
                                "weight": "bold"
                            }
                        ]
                    }
                ]
            },
            {
                "type": "text",
                "text": "📋 BẢNG CÔNG VIỆC GIAO THÊM",
                "weight": "bold",
                "size": "md",
                "color": "#FFFFFF",
                "margin": "xs"
            },
            {
                "type": "text",
                "text": f"📅 Hôm nay, {today_display_str}  •  {len(ordered_tasks)} đầu việc",
                "size": "xxs",
                "color": "#E0F2FE",
                "margin": "xs"
            }
        ]

        def _build_adhoc_bubble(body_items):
            footer_btns = [
                {
                    "type": "button",
                    "action": {
                        "type": "postback",
                        "label": "🔔 Nhắc người chưa xong",
                        "data": "action=quick_cmd&cmd=NHACVIEC"
                    },
                    "style": "secondary",
                    "height": "sm",
                    "flex": 1
                }
            ]

            return {
                "type": "bubble",
                "size": "mega",
                "header": {
                    "type": "box",
                    "layout": "vertical",
                    "backgroundColor": "#0369A1",
                    "paddingTop": "14px",
                    "paddingBottom": "14px",
                    "paddingStart": "16px",
                    "paddingEnd": "16px",
                    "contents": header_contents
                },
                "body": {
                    "type": "box",
                    "layout": "vertical",
                    "spacing": "xs",
                    "paddingAll": "md",
                    "backgroundColor": "#FFFFFF",
                    "contents": body_items
                },
                "footer": {
                    "type": "box",
                    "layout": "horizontal",
                    "spacing": "xs",
                    "paddingAll": "sm",
                    "contents": footer_btns
                }
            }

        flex_content = _build_adhoc_bubble(task_components)

        # Chống vượt giới hạn 50KB của LINE (giữ tối đa ~36KB để ghép chung Checklist vẫn an toàn)
        if _flex_json_bytes(flex_content) > 36000 and len(ordered_tasks) > 1:
            compact_components = [task_components[0]]
            for stt_i, (item_i, full_card) in enumerate(zip(ordered_tasks, task_components[1:]), start=1):
                all_a = (
                    [a for b_list in item_i['branches'].values() for a in b_list]
                    if item_i.get('is_branched') else item_i.get('assignees', [])
                )
                d_cnt = sum(1 for a in all_a if a.get('status') == 'complete')
                t_cnt = len(all_a)
                if t_cnt > 0 and d_cnt == t_cnt:
                    # Thu gọn các đầu việc đã hoàn tất 100% thành 1 dòng gọn
                    compact_components.append({
                        "type": "box",
                        "layout": "horizontal",
                        "backgroundColor": "#F0FDF4",
                        "borderColor": "#86EFAC",
                        "borderWidth": "1px",
                        "cornerRadius": "md",
                        "paddingAll": "sm",
                        "margin": "xs",
                        "alignItems": "center",
                        "contents": [
                            {"type": "text", "text": f"✅ {stt_i}. {item_i['title']}", "size": "xs", "color": "#15803D", "weight": "bold", "flex": 1, "wrap": True},
                            {"type": "text", "text": f"{d_cnt}/{t_cnt}", "size": "xxs", "color": "#15803D", "weight": "bold", "flex": 0}
                        ]
                    })
                else:
                    compact_components.append(full_card)

            flex_content = _build_adhoc_bubble(compact_components)

            # Nếu vẫn > 38KB (quá nhiều đầu việc đang chạy cùng lúc), giữ các việc mới nhất + ghi chú mở Web App
            if _flex_json_bytes(flex_content) > 38000:
                progress_box = compact_components[0]
                cards = compact_components[1:]
                kept = []
                omitted = 0
                for c in reversed(cards):
                    candidate = [progress_box] + list(reversed(kept + [c]))
                    if _flex_json_bytes(_build_adhoc_bubble(candidate)) <= 36500:
                        kept.append(c)
                    else:
                        omitted += 1
                kept.reverse()
                if omitted > 0:
                    kept.insert(0, {
                        "type": "text",
                        "text": f"ℹ️ Đang ẩn bớt {omitted} đầu việc cũ để tránh quá tải LINE. Gõ 'app' để xem toàn bộ.",
                        "size": "xxs",
                        "color": "#B45309",
                        "wrap": True,
                        "margin": "xs"
                    })
                flex_content = _build_adhoc_bubble([progress_box] + kept)

        return flex_content
    except Exception as e:
        print(f"Lỗi khi tạo flex tổng hợp công việc trong ngày: {e}")
        return None


def generate_all_adhoc_flex(group_id, task_group_hash=None):
    return generate_today_adhoc_flex(group_id)


_group_members_ram_seen = set()  # {(group_id, user_id, display_name, date_str)}

def register_group_member(group_id, user_id, display_name):
    """
    Lưu thành viên của nhóm vào sheet group_members chạy ngầm (chỉ đồng bộ 1 lần/ngày/user để không làm chậm chat).
    """
    if not group_id or not user_id or not display_name:
        return
    if str(group_id) == str(user_id):
        return

    tz_vietnam = pytz.timezone('Asia/Ho_Chi_Minh')
    today_str = datetime.now(tz_vietnam).strftime('%Y-%m-%d')
    cache_key = (str(group_id), str(user_id), str(display_name), today_str)
    if cache_key in _group_members_ram_seen:
        return
    _group_members_ram_seen.add(cache_key)

    def _bg_reg_member(gid, uid, dname):
        ws = get_worksheet_cached_obj('group_members', create_headers=GROUP_MEMBERS_HEADERS, rows="1000", cols="10")
        if not ws:
            return
        all_vals = get_cached_values('group_members', ttl=300, create_headers=GROUP_MEMBERS_HEADERS)
        if not all_vals:
            all_vals = [list(GROUP_MEMBERS_HEADERS)]
        now_str = datetime.now(pytz.timezone('Asia/Ho_Chi_Minh')).strftime('%Y-%m-%d %H:%M:%S')
        row_idx = -1
        for i, r in enumerate(all_vals[1:], start=2):
            if len(r) >= 2 and str(r[0]) == str(gid) and str(r[1]) == str(uid):
                row_idx = i
                break
        if row_idx != -1:
            while len(all_vals[row_idx - 1]) < 4:
                all_vals[row_idx - 1].append('')
            all_vals[row_idx - 1][2] = dname
            all_vals[row_idx - 1][3] = now_str
            set_cached_values('group_members', all_vals)
            ws.update(range_name=f'C{row_idx}:D{row_idx}', values=[[dname, now_str]])
        else:
            new_row = [str(gid), str(uid), dname, now_str]
            all_vals.append(new_row)
            set_cached_values('group_members', all_vals)
            ws.append_row(new_row)

    run_bg_sheet_task(_bg_reg_member, str(group_id), str(user_id), str(display_name), desc="register_group_member")


def add_multi_adhoc_tasks(group_id, job_name, task_assignments):
    """Thêm danh sách công việc nhiều nhánh vào RAM Cache & ghi Sheet chạy ngầm."""
    if not group_id or not task_assignments:
        return None
    
    tz_vietnam = pytz.timezone('Asia/Ho_Chi_Minh')
    today_str = datetime.now(tz_vietnam).strftime('%Y-%m-%d')
    time_now_str = datetime.now(tz_vietnam).strftime('%H:%M')
    task_group_hash = uuid.uuid4().hex[:6]
    
    try:
        all_values = _ensure_clean_adhoc_ram()
        headers = all_values[0] if all_values else list(ADHOC_HEADERS)
        
        rows_to_add = []
        for index, (sub_task, assignee) in enumerate(task_assignments):
            task_id = f"multi_{task_group_hash}_{index}"
            if job_name and str(job_name).strip() and str(job_name).strip() != "Việc phát sinh":
                combined_task_name = f"{str(job_name).strip()} | {sub_task}"
            else:
                combined_task_name = sub_task
            new_row = _build_adhoc_row(
                headers=headers,
                group_id=group_id,
                date_str=today_str,
                assignee=assignee,
                task_id=task_id,
                task_name=combined_task_name,
                status='incomplete',
                comp_by='',
                comp_at='',
                created_at=time_now_str
            )
            rows_to_add.append(new_row)
            all_values.append(new_row)
            
        if rows_to_add:
            set_cached_values(WORKSHEET_ADHOC_TASKS, all_values)
            sync_table_to_sheet_bg(WORKSHEET_ADHOC_TASKS, create_headers=ADHOC_HEADERS)
            return task_group_hash
        return None
    except Exception as e:
        print(f"Lỗi khi thêm multi adhoc tasks: {e}")
        return None


def generate_multi_adhoc_flex(group_id, task_group_hash=None):
    return generate_today_adhoc_flex(group_id)


def generate_latest_adhoc_flex(group_id):
    return generate_today_adhoc_flex(group_id)


def build_work_carousel(checklist_bubble, adhoc_bubble):
    bubbles = []
    if checklist_bubble:
        bubbles.append(checklist_bubble)
    if adhoc_bubble:
        bubbles.append(adhoc_bubble)

    if len(bubbles) >= 2:
        carousel = {
            "type": "carousel",
            "contents": bubbles
        }
        # Nếu ghép cả 2 thẻ vượt giới hạn 48KB của LINE, ưu tiên trả về thẻ công việc giao thêm để không bị treo
        if _flex_json_bytes(carousel) > 48000:
            return adhoc_bubble
        return carousel
    elif len(bubbles) == 1:
        return bubbles[0]
    return None


def get_active_group_checklist_shift(group_id, all_records=None):
    """
    Xác định thẻ Checklist định kỳ thuộc về riêng `group_id` trong ngày hôm nay:
      - Nhóm Kho / Nhân viên chính (`is_kho_checklist_group`): trả về 'sang' (<15h) hoặc 'chieu' (>=15h)
        và đảm bảo ca đó đã được khởi tạo cho nhóm Kho.
      - Các nhóm khác (ví dụ SAVICO- HÌNH ẢNH, nhóm PG, nhóm Cụm...):
        TUYỆT ĐỐI KHÔNG tự ý lôi Checklist Kho ('sang'/'chieu') vào gộp khi giao việc.
        Chỉ trả về 'vs' nếu trong ngày hôm nay chính `group_id` đó đã mở Checklist Hình ảnh ('vs');
        ngược lại trả về None để chỉ hiển thị Bảng công việc giao thêm của riêng nhóm đó.
    """
    target_gid = str(group_id or '').strip()
    if not target_gid:
        return None

    tz_vietnam = pytz.timezone('Asia/Ho_Chi_Minh')
    current_hour = datetime.now(tz_vietnam).hour
    today_str = datetime.now(tz_vietnam).strftime('%Y-%m-%d')

    if is_kho_checklist_group(target_gid):
        shift = 'sang' if current_hour < 15 else 'chieu'
        initialize_daily_tasks(target_gid, shift)
        return shift

    try:
        if all_records is None:
            all_values = get_cached_values(WORKSHEET_TRACKER_NAME, ttl=60, create_headers=TRACKER_HEADERS)
            for row in (all_values[1:] if all_values and len(all_values) > 1 else []):
                if len(row) < 3:
                    continue
                if str(row[0]).strip() == target_gid and _is_date_today(row[1], today_str):
                    if str(row[2]).strip().startswith('vs'):
                        return 'vs'
        else:
            if all_records and isinstance(all_records[0], list):
                all_records = values_to_records(all_records)
            for rec in (all_records or []):
                if str(rec.get('group_id', '')).strip() == target_gid and _is_date_today(rec.get('date', ''), today_str):
                    if str(rec.get('task_id', '')).strip().startswith('vs'):
                        return 'vs'
    except Exception as e:
        print(f"Lỗi kiểm tra checklist đang hoạt động của nhóm {target_gid}: {e}")

    return None


def generate_combined_work_flex(group_id, shift_type=None, adhoc_hash=None, adhoc_mode=None, all_records_prefetched=None):
    """
    Gộp công việc của nhóm theo đúng phạm vi nhóm (`group_id`):
      - Nhóm Kho: gộp [Checklist Kho (Sáng/Chiều), Bảng công việc giao thêm của nhóm Kho].
      - Nhóm Hình ảnh / nhóm khác: chỉ gộp với thẻ Checklist thuộc đúng nhóm đó (ví dụ 'vs' nếu đã mở trong ngày),
        nếu không có thì chỉ hiển thị Bảng công việc giao thêm của riêng nhóm đó.
    """
    effective_shift = shift_type or get_active_group_checklist_shift(
        group_id, all_records=all_records_prefetched
    )
    checklist_bubble = (
        generate_checklist_flex(group_id, effective_shift, all_records_prefetched=all_records_prefetched)
        if effective_shift else None
    )
    adhoc_bubble = generate_today_adhoc_flex(group_id)

    if checklist_bubble and adhoc_bubble:
        return build_work_carousel(checklist_bubble, adhoc_bubble)
    return adhoc_bubble or checklist_bubble


# ============================================================================
# HÀM TIỆN ÍCH GỬI CHECKLIST ĐỊNH KỲ
# ============================================================================
from linebot.models import FlexSendMessage as _FlexSendMessage

def get_checklist_message(shift_type, group_id):
    """Khởi tạo công việc và trả về đối tượng FlexSendMessage cho ca làm việc."""
    try:
        if not group_id:
            print("Lỗi: Không có Group ID để tạo checklist.")
            return None
        initialize_daily_tasks(group_id, shift_type)
        if is_kho_checklist_group(group_id) or shift_type == 'vs':
            flex_content = generate_combined_work_flex(group_id, shift_type)
        else:
            flex_content = generate_checklist_flex(group_id, shift_type)
        if flex_content:
            return _FlexSendMessage(
                alt_text=f"Checklist công việc ca {shift_type}",
                contents=flex_content
            )
        return None
    except Exception as e:
        print(f"Lỗi tạo checklist message ca {shift_type}: {e}")
        return None


def send_initial_checklist(shift_type):
    import os
    from linebot import LineBotApi
    token = os.environ.get('CHANNEL_ACCESS_TOKEN')
    chk_gid = os.environ.get('CHECKLIST_GROUP_ID')
    if not token or not chk_gid:
        print("Thiếu CHANNEL_ACCESS_TOKEN hoặc CHECKLIST_GROUP_ID")
        return
    try:
        msg = get_checklist_message(shift_type, chk_gid)
        if msg:
            LineBotApi(token).push_message(chk_gid, msg)
    except Exception as e:
        print(f"Lỗi trong send_initial_checklist: {e}")


# ============================================================================
# BỘ PHÂN TÍCH CÚ PHÁP GIAO VIỆC (GIỮ NGUYÊN 100% LOGIC GỐC)
# ============================================================================
from meal_handler import clean_person_name, normalize_person_key

GROUP_KEYWORDS = {
    "all": ("PG", "NV", "QL+TC"),
    "nv": ("NV",),
    "pg": ("PG",),
    "st": ("NV", "QL+TC"),
    "ql": ("QL+TC",),
    "tc": ("QL+TC",),
}

GROUP_LABEL = {
    "all": "toàn siêu thị (PG + NV + QL + TC)",
    "nv": "nhân viên (NV)",
    "pg": "PG",
    "st": "nhân viên siêu thị (NV + QL + TC)",
    "ql": "quản lý + trưởng ca",
    "tc": "quản lý + trưởng ca",
}

PLACEHOLDER = {
    "", "khong co", "khong", "trong", "n a", "na", "none", "null",
    "khong co ai", "chua co", "-", "--", "0",
}

BULLETS = "-*•+–—‐‑−⁃"

_ONE_LINE_RE = re.compile(r"^\s*\S+\s+@[^:]+:\s*(\S.*)$")


def _clean_line_invisible(s):
    s = unicodedata.normalize('NFC', str(s or ''))
    s = re.sub(r'[\u200b\u200c\u200d\u2060\ufeff]', '', s)
    return s.replace('\u00a0', ' ').strip()


def is_work_command(lines):
    lines = [_clean_line_invisible(l) for l in lines if _clean_line_invisible(l)]
    if not lines:
        return False
    head = lines[0].lower()
    if not (
        head.startswith("việc")
        or head.startswith("viec")
        or head.startswith("giao việc")
        or head.startswith("giao viec")
    ):
        return False
    if len(lines) >= 2 and lines[1][:1] in BULLETS:
        return True
    return bool(_ONE_LINE_RE.match(lines[0]))


def _expand_one_line(lines):
    if len(lines) != 1:
        return lines
    s = lines[0]
    i = s.find(":")
    if i == -1 or "@" not in s[:i]:
        return lines
    return [s[:i].strip() + ":", "- " + s[i + 1:].strip()]


def is_placeholder(name):
    return normalize_person_key(name) in PLACEHOLDER


def split_names(cell):
    if not cell:
        return []
    out, seen = [], set()
    for token in re.split(r"[,\n;•+]", str(cell)):
        name = clean_person_name(token)
        if not name or name.isdigit() or len(name) < 2:
            continue
        if is_placeholder(name):
            continue
        key = normalize_person_key(name)
        if not key or key in seen:
            continue
        seen.add(key)
        out.append(name)
    return out


def extract_code(name):
    m = re.search(r"[-–]\s*(\d{2,8})", str(name))
    return m.group(1) if m else None


def build_token_index(names):
    idx = []
    for nm in names:
        idx.append((nm, nm))
        code = extract_code(nm)
        if code:
            idx.append((code, nm))
        alias = re.split(r"\s*[-–]\s*", nm)[0].strip()
        if alias and alias != nm and len(alias) >= 2:
            idx.append((alias, nm))
    idx.sort(key=lambda t: len(t[0]), reverse=True)
    return idx


def build_known_tokens(index):
    toks = [t for t, _ in index] + list(GROUP_KEYWORDS.keys())
    return sorted(set(toks), key=len, reverse=True)


def hint(err, names):
    if err == "ambiguous":
        return " Trùng %d người: %s." % (len(names), ", ".join(names))
    if err == "empty":
        return " Nhóm này đang không có ai trong danh sách."
    return " Không có trong danh sách nhân sự của siêu thị."


MENTION_SPACE = "\uE000"


def roster_code_set(roster_names):
    idx = build_token_index([nm for grp in roster_names.values() for nm in grp])
    return {tok for tok, _ in idx if tok.isdigit()}


def _mention_code(display, code_set):
    for m in re.finditer(r"\d{2,8}", str(display)):
        if m.group(0) in code_set:
            return m.group(0)
    return None


def merge_broken_task_lines(raw_lines):
    """
    Gộp các dòng người nhận/thông tin bổ trợ bị xuống dòng
    vào dòng gạch đầu dòng (-) trước đó.
    """
    merged = []
    for l in raw_lines:
        line_clean = _clean_line_invisible(l)
        if not line_clean:
            continue
        low = line_clean.lower()
        if not merged:
            merged.append(line_clean)
        elif (
            line_clean[0] in BULLETS
            or low.startswith("việc")
            or low.startswith("viec")
            or low.startswith("giao việc")
            or low.startswith("giao viec")
        ):
            merged.append(line_clean)
        else:
            merged[-1] += " " + line_clean
    return merged


def resolve_mentions(raw_text, mentionees, roster_names=None):
    if not mentionees or not raw_text:
        return raw_text

    all_roster = []
    if roster_names and isinstance(roster_names, dict):
        all_roster = [nm for grp in roster_names.values() for nm in grp]

    utf16_to_char = {}
    current_utf16 = 0
    for char_idx, ch in enumerate(raw_text):
        utf16_to_char[current_utf16] = char_idx
        current_utf16 += 2 if ord(ch) > 0xFFFF else 1
    utf16_to_char[current_utf16] = len(raw_text)

    sorted_mentions = sorted(mentionees, key=lambda x: int(x["index"]), reverse=True)
    out = raw_text

    for m in sorted_mentions:
        idx = int(m["index"])
        ln = int(m["length"])
        end_idx = idx + ln

        char_start = utf16_to_char.get(idx)
        if char_start is None:
            keys = sorted(utf16_to_char.keys())
            char_start = utf16_to_char[max(k for k in keys if k <= idx)] if any(k <= idx for k in keys) else 0

        char_end = utf16_to_char.get(end_idx)
        if char_end is None:
            keys = sorted(utf16_to_char.keys())
            char_end = utf16_to_char[min(k for k in keys if k >= end_idx)] if any(k >= end_idx for k in keys) else len(raw_text)

        seg = out[char_start:char_end]
        if not seg:
            continue

        overflow = ""
        if "\n" in seg:
            seg, overflow = seg.split("\n", 1)
            overflow = "\n" + overflow

        display = seg[1:] if seg.startswith("@") else seg

        if str(m.get("type", "user")).lower() == "all":
            token = "all"
        else:
            # Thông minh: nếu nick LINE chứa mã NV khớp trong roster thì thay bằng mã NV
            matched_code = None
            clean_disp = display.replace("\n", " ").strip()
            for code_match in re.finditer(r"(\d{4,8})", clean_disp):
                c = code_match.group(1)
                for r in all_roster:
                    if c in r:
                        matched_code = c
                        break
                if matched_code:
                    break

            if matched_code:
                token = matched_code
            else:
                token = display.replace(" ", MENTION_SPACE).strip() or "?"

        out = out[:char_start] + "@" + token + overflow + out[char_end:]

    return out


RETAIL_STOPWORDS = {
    "gia dung", "dien gia dung", "dung cu", "su dung", "tac dung", "noi dung",
    "cong viec", "cham cong", "thi cong", "thanh cong", "cong cu", "phan cong",
    "toan bo", "an toan", "hoan toan",
    "thang loi", "chien thang",
    "long lanh", "chien luoc",
    "thao luan", "soan thao",
    "huong duong", "thai duong",
    "tu lanh", "may giat", "tivi", "dien thoai", "vi tinh", "loa", "phu kien",
    "to mau", "bang gia", "loc nuoc", "may lanh", "kiem tra", "trung bay"
}

_MENTION_NOISE_TOKENS = {
    "svc", "aio", "aiovn", "dmx", "savico", "pg", "nv", "st", "ql", "tc",
    "dt", "đt", "gd", "ml", "tl", "mg", "tv", "vn", "hn", "lb", "kho",
    "sony", "lg", "samsung", "ss", "panasonic", "pana", "toshiba", "sharp",
    "aqua", "electrolux", "ecovacs", "sunhouse", "kangaroo", "karofi",
    "daikin", "casper", "midea", "hisense", "tcl", "oppo", "vivo", "xiaomi",
    "apple", "realme", "hp", "dell", "asus", "acer", "lenovo", "hitachi",
    "beko", "bosch", "philips", "bluestone", "tefal", "roborock", "dreame",
    "funiki", "sanaky", "nagakawa", "gree", "comfee", "karcher", "mutosi",
    "coway", "aosmith", "hoa", "phat", "hoaphat"
}

_FALLBACK_STRIP_TOKENS = {
    "svc", "aio", "aiovn", "dmx", "savico", "dt", "đt", "vn", "hn", "lb", "pg"
}

_VIET_PREFIX_SURNAMES = {
    "nguyen", "tran", "le", "pham", "hoang", "huynh", "phan", "vu", "vo",
    "dang", "bui", "do", "ho", "ngo", "duong", "ly", "pg", "nv", "ql", "tc"
}


def build_roster_indexes(roster_dict):
    """
    Tạo các bảng tra cứu từ roster:
    - code_map: ánh xạ mã nhân viên (4-8 số) -> tên đầy đủ trong danh sách.
    - alias_exact_map: ánh xạ tên gọi có dấu (viết thường NFC) -> danh sách người có tên đó.
    - alias_norm_map: ánh xạ tên gọi không dấu (viết thường) -> danh sách người có tên đó.
    """
    all_names = [nm for grp in roster_dict.values() for nm in grp]
    code_map = {}
    alias_exact_map = {}
    alias_norm_map = {}

    def _add_alias(alias_str, full_nm):
        alias_str = str(alias_str or "").strip()
        if len(alias_str) < 2 or alias_str.isdigit():
            return
        exact = unicodedata.normalize('NFC', alias_str.lower())
        if full_nm not in alias_exact_map.get(exact, []):
            alias_exact_map.setdefault(exact, []).append(full_nm)
        norm = normalize_person_key(alias_str)
        if norm and len(norm) >= 2 and full_nm not in alias_norm_map.get(norm, []):
            alias_norm_map.setdefault(norm, []).append(full_nm)

    for nm in all_names:
        for c in re.findall(r"(\d{4,8})", nm):
            code_map[c] = nm
        parts = [p for p in re.split(r"[-–_\s.]+", nm) if p and not p.isdigit()]
        if parts:
            _add_alias(parts[0], nm)
            # Nếu tên trên Sheet dạng "PG Yến" hoặc "Nguyễn Thị Yến", lập chỉ mục thêm tên gọi cuối cùng
            if len(parts) >= 2 and normalize_person_key(parts[0]) in _VIET_PREFIX_SURNAMES:
                _add_alias(parts[-1], nm)
    return all_names, code_map, alias_exact_map, alias_norm_map


def _clean_fallback_mention_name(tag_spaced):
    """
    Tạo tên hiển thị gọn đẹp từ nick LINE được tag @ (khi người đó chưa có trong Sheet schedules).
    Ví dụ:
      - 'SVC.Yến.SONY.ĐT' -> 'Yến SONY'
      - 'Hà PG LG Savico' -> 'Hà LG'
      - 'Ngân- Ecovacs' -> 'Ngân Ecovacs'
      - 'SVC😳LONG😳AIO😳90509🙂' -> 'LONG-90509'
      - 'SVC🍓Khánh 97536- AIO' -> 'Khánh-97536'
    """
    raw = str(tag_spaced or "").replace(MENTION_SPACE, " ").strip()
    # Loại bỏ emoji và ký tự đặc biệt, giữ lại chữ cái tiếng Việt và số
    tokens = re.findall(r"[a-zA-ZÀ-ỹ0-9]+", raw)
    if not tokens:
        return ""
    codes = [t for t in tokens if re.fullmatch(r"\d{4,8}", t)]
    words = [t for t in tokens if not t.isdigit()]
    kept_words = [
        w for w in words
        if normalize_person_key(w) not in _FALLBACK_STRIP_TOKENS
        and unicodedata.normalize('NFC', w.lower()) not in _FALLBACK_STRIP_TOKENS
    ]
    if not kept_words:
        kept_words = words
    if kept_words and codes:
        return f"{kept_words[0]}-{codes[0]}"
    if kept_words:
        return " ".join(kept_words[:2])
    if codes:
        return codes[0]
    return raw[:24]


def _pick_best_candidate(cands, all_tokens, roster_dict):
    """Chọn duy nhất 1 người từ danh sách trùng tên bằng các từ khóa phụ (hãng, PG, họ tên...)."""
    if not cands:
        return None
    if len(cands) == 1:
        return cands[0]

    tok_norms = {normalize_person_key(t) for t in all_tokens if t}
    pg_set = set(roster_dict.get("PG", [])) if isinstance(roster_dict, dict) else set()
    nv_set = set(roster_dict.get("NV", [])) if isinstance(roster_dict, dict) else set()

    scored = []
    for c in cands:
        c_words = set(re.findall(r"[a-z0-9]+", normalize_person_key(c)))
        score = len(c_words & tok_norms)
        if "pg" in tok_norms and c in pg_set:
            score += 2
        if ("nv" in tok_norms or "aio" in tok_norms) and c in nv_set:
            score += 1
        scored.append((score, c))

    scored.sort(key=lambda x: x[0], reverse=True)
    if len(scored) >= 2 and scored[0][0] > scored[1][0]:
        return scored[0][1]
    return None


def _resolve_single_mention_tag(raw_tag, roster_dict, code_map, alias_exact_map, alias_norm_map, allow_fallback=True):
    """
    Giải mã 1 thẻ @mention (có thể chứa dấu chấm, khoảng trắng, gạch nối, emoji, tên hãng...).
    Trả về danh sách tên người nhận tương ứng.
    """
    tag_spaced = str(raw_tag or "").lstrip("@").replace(MENTION_SPACE, " ").strip()
    if not tag_spaced:
        return []

    low_clean = re.sub(r"[^a-zA-ZÀ-ỹ0-9]+", "", tag_spaced).lower()
    # 1. Từ khóa nhóm (@all, @nv, @pg, @st, @ql, @tc)
    if low_clean in GROUP_KEYWORDS:
        out = []
        for g in GROUP_KEYWORDS[low_clean]:
            for nm in (roster_dict.get(g, []) if isinstance(roster_dict, dict) else []):
                if nm not in out:
                    out.append(nm)
        return out

    # 2. Mã nhân viên 4-8 chữ số khớp trong roster (vd: @SVC😳LONG😳AIO😳90509🙂 -> Long-90509)
    for c in re.findall(r"(\d{4,8})", tag_spaced):
        if c in code_map:
            return [code_map[c]]

    # 3. Khớp nguyên chuỗi @tag đơn giản (@Khánh, @Yến, @dung...)
    tag_exact = unicodedata.normalize('NFC', tag_spaced.lower())
    tag_norm = normalize_person_key(tag_spaced)
    tokens = re.findall(r"[a-zA-ZÀ-ỹ0-9]+", tag_spaced)

    if tag_exact in alias_exact_map:
        best = _pick_best_candidate(alias_exact_map[tag_exact], tokens, roster_dict)
        if best:
            return [best]
    if tag_norm in alias_norm_map:
        best = _pick_best_candidate(alias_norm_map[tag_norm], tokens, roster_dict)
        if best:
            return [best]

    # 4. Tách từng từ trong nick LINE phức tạp (vd: SVC.Yến.SONY.ĐT, Hà PG LG Savico, Ngân- Ecovacs)
    name_tokens = [
        t for t in tokens
        if len(t) >= 2 and not t.isdigit()
        and normalize_person_key(t) not in _MENTION_NOISE_TOKENS
        and unicodedata.normalize('NFC', t.lower()) not in _MENTION_NOISE_TOKENS
    ]

    # Ưu tiên khớp chính xác có dấu tiếng Việt (NFC)
    for t in name_tokens:
        t_exact = unicodedata.normalize('NFC', t.lower())
        if t_exact in alias_exact_map:
            best = _pick_best_candidate(alias_exact_map[t_exact], tokens, roster_dict)
            if best:
                return [best]

    # Sau đó thử khớp không dấu (vd: LONG -> Long, Yen -> Yến)
    for t in name_tokens:
        t_norm = normalize_person_key(t)
        if t_norm in alias_norm_map:
            best = _pick_best_candidate(alias_norm_map[t_norm], tokens, roster_dict)
            if best:
                return [best]

    # 5. Nếu quản lý đã chủ động tag @ người này trên LINE nhưng họ chưa có trong cột Sheet schedules
    #    (vd: PG hãng mới/PG thời vụ), tự làm sạch tên từ nick LINE để vẫn giao việc trơn tru.
    if allow_fallback:
        fb = _clean_fallback_mention_name(tag_spaced)
        if fb and len(fb) >= 2:
            return [fb]

    return []


def extract_assignees_smart(line_str, roster_dict, code_map, alias_exact_map, alias_norm_map, allow_mention_fallback=True):
    """
    Nhận diện người nhận việc thông minh và an toàn:
    1. Thẻ @mention: hỗ trợ từ khóa nhóm (@all, @nv, @pg...), mã NV, tên ngắn (@Khánh)
       và cả nick LINE phức tạp có dấu chấm/khoảng trắng/gạch nối/emoji (@SVC.Yến.SONY.ĐT, @Hà PG LG Savico...).
    2. Mã nhân viên thực tế: dãy 4-8 số có trong code_map.
    3. Tên nhân viên KHÔNG CÓ @:
       - Phải khớp chính xác dấu tiếng Việt (NFC): ví dụ 'dũng' != 'dụng', 'công' != 'cộng'.
       - Loại trừ các thuật ngữ ngành hàng (RETAIL_STOPWORDS) như 'gia dụng', 'công việc'...
       - Chỉ gán khi trong ca trực duy nhất 1 người có tên đó.
    """
    assigned = []
    _seen = set()

    def add_nm(nm):
        if nm and nm not in _seen:
            _seen.add(nm)
            assigned.append(nm)

    # 1. Quét các thẻ @mention (bao gồm cả nhóm @all/@nv/@pg và nick phức tạp có MENTION_SPACE)
    for m in re.finditer(r"@([^\s,;:()@]+)", line_str):
        for nm in _resolve_single_mention_tag(
            m.group(1),
            roster_dict,
            code_map,
            alias_exact_map,
            alias_norm_map,
            allow_fallback=allow_mention_fallback,
        ):
            add_nm(nm)

    # 2. Quét tất cả mã nhân viên (dãy 4-8 chữ số) đứng rời trong dòng
    for c in re.findall(r"(\d{4,8})", line_str):
        if c in code_map:
            add_nm(code_map[c])

    # 3. Quét tên nhân viên KHÔNG CÓ DẤU @ (ví dụ đứng cuối dòng: '- wearable, đồng hồ thời trang Công')
    clean_no_mentions = re.sub(r"@[^\s@]+", " ", line_str)
    check_text = clean_no_mentions
    for term in RETAIL_STOPWORDS:
        check_text = re.sub(r"\b" + re.escape(term) + r"\b", " ", check_text, flags=re.IGNORECASE)

    # BẮT BUỘC so sánh chính xác CẢ DẤU TIẾNG VIỆT (NFC)
    words = re.findall(r"\b[a-zA-ZÀ-ỹ]+\b", check_text)
    for w in words:
        w_exact = unicodedata.normalize('NFC', w.lower())
        if w_exact in alias_exact_map:
            cands = alias_exact_map[w_exact]
            if len(cands) == 1:
                add_nm(cands[0])

    return assigned


def _extract_assignees_from_mention_segment(seg_str, roster_dict, code_map, alias_exact_map, alias_norm_map):
    """
    Tách người nhận từ vế chứa @mention (hỗ trợ cả trường hợp người dùng copy-paste text thuần
    có khoảng trắng trong nick như '@Hà PG LG Savico' mà không có metadata mentionees của LINE).
    """
    assigned = []
    _seen = set()

    def add_nm(nm):
        if nm and nm not in _seen:
            _seen.add(nm)
            assigned.append(nm)

    if "@" in seg_str:
        # Tách theo từng dấu @ để giữ nguyên cả nick nhiều từ (vd: "@Hà PG LG Savico @Ngân- Ecovacs")
        chunks = [ch.strip(" ,;:-") for ch in re.split(r"(?=@)", seg_str) if ch.strip()]
        for ch in chunks:
            if ch.startswith("@"):
                for nm in _resolve_single_mention_tag(
                    ch[1:],
                    roster_dict,
                    code_map,
                    alias_exact_map,
                    alias_norm_map,
                    allow_fallback=True,
                ):
                    add_nm(nm)
            else:
                for nm in extract_assignees_smart(ch, roster_dict, code_map, alias_exact_map, alias_norm_map):
                    add_nm(nm)
    else:
        for nm in extract_assignees_smart(seg_str, roster_dict, code_map, alias_exact_map, alias_norm_map):
            add_nm(nm)

    return assigned


def clean_task_desc(line_str, assigned_names):
    """
    Dọn dẹp chuỗi mô tả công việc, loại bỏ token tag, mã nhân viên và tên người nhận đã gán.
    """
    s = re.sub(r"^[-*•+–—]\s*", "", line_str).strip()
    s = re.sub(r"@[^\s@]+", " ", s)
    s = re.sub(r"\b\d{4,8}\b", " ", s)
    s = re.sub(r"\b(SVC|AIO|AIOvn|vn)\b", " ", s, flags=re.IGNORECASE)
    for nm in assigned_names:
        first = re.split(r"[-–_\s]", nm)[0].strip()
        if first:
            s = re.sub(r"\b" + re.escape(first) + r"\b", " ", s, flags=re.IGNORECASE)
        s = re.sub(r"\b" + re.escape(nm) + r"\b", " ", s, flags=re.IGNORECASE)
    s = re.sub(r"[\s,;:\-_–—]+$", "", s)
    s = re.sub(r"\s+", " ", s).strip(" ,;:-_–—")
    return s


def parse_work_command(lines, roster_names):
    all_names, code_map, alias_exact_map, alias_norm_map = build_roster_indexes(roster_names)

    lines = merge_broken_task_lines([l.strip() for l in lines if l.strip()])
    lines = _expand_one_line(lines)
    if not lines:
        return {"job": None, "header_names": [], "assignments": [], "errors": ["Không có nội dung tin nhắn."]}

    header = (lines[0] if lines else "").strip()
    header_body = re.sub(r"^(?:giao\s+)?(?:việc|viec)\b", "", header, flags=re.IGNORECASE).strip(" :;-")
    header_names = extract_assignees_smart(
        header_body, roster_names, code_map, alias_exact_map, alias_norm_map, allow_mention_fallback=True
    )
    header_task = clean_task_desc(header_body, header_names)
    job = header_task or (header_body if not header_names else None)

    assignments = []
    errors = []

    for raw in lines[1:]:
        s = raw.strip()
        if not s or s[0] not in BULLETS:
            continue
        body = s[1:].strip()
        if not body:
            continue

        names = []
        task_text = ""

        # Hỗ trợ chuẩn cú pháp phân nhánh:
        #   - Tivi: @SVC.Yến.SONY.ĐT         (việc nhỏ trước dấu ':', người nhận sau dấu ':')
        #   - @SVC.Yến.SONY.ĐT: Tivi         (người nhận trước dấu ':', việc nhỏ sau dấu ':')
        if ":" in body:
            left, right = body.split(":", 1)
            left_clean = left.strip(" ,;:-_–—")
            right_clean = right.strip(" ,;:-_–—")
            if "@" in right and "@" not in left and left_clean:
                names = _extract_assignees_from_mention_segment(
                    right, roster_names, code_map, alias_exact_map, alias_norm_map
                )
                task_text = left_clean
            elif "@" in left and "@" not in right and right_clean:
                names = _extract_assignees_from_mention_segment(
                    left, roster_names, code_map, alias_exact_map, alias_norm_map
                )
                task_text = right_clean

        if not names:
            names = extract_assignees_smart(s, roster_names, code_map, alias_exact_map, alias_norm_map)
        if not names:
            names = list(header_names)
        if not names:
            errors.append("Dòng “%s”: chưa chỉ định ai làm." % s.replace(MENTION_SPACE, " "))
            continue

        if not task_text:
            task_text = clean_task_desc(s, names)
        if not task_text:
            task_text = job or "Công việc giao thêm"

        full_task = ("%s | %s" % (job, task_text)) if job else task_text
        assignments.append((full_task, names))

    if not assignments and not errors and job and header_names:
        assignments.append((job, list(header_names)))
        job = None

    if not assignments and not errors:
        errors.append("Chưa có dòng công việc nào (mỗi việc bắt đầu bằng dấu “-”).")

    return {
        "job": job,
        "header_names": header_names,
        "assignments": assignments,
        "errors": errors
    }


def plan_assignments(parsed):
    assigns = parsed["assignments"]
    job = parsed["job"]

    if job is None and len(assigns) == 1:
        task, names = assigns[0]
        return {"mode": "all", "job": task, "task": task, "names": list(names)}

    card_job = job if job else ""
    pairs = []

    if job and parsed["header_names"]:
        for n in parsed["header_names"]:
            pairs.append((job, n))

    for task_name, names in assigns:
        sub = task_name.split(" | ", 1)[-1]
        for n in names:
            pairs.append((sub, n))
    return {"mode": "multi", "job": card_job, "pairs": pairs}
