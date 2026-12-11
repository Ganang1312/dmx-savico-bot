import re
# -*- coding: utf-8 -*-
"""
Module nâng cấp vận hành toàn diện cho Bot ĐMX Savico:
  - Bảng điều khiển nút bấm 1 chạm (Menu Hub `m` / `menu`)
  - Đôn đốc / Nhắc việc còn tồn (Checklist + Giao việc + Vệ sinh)
  - Sổ Bàn Giao Ca (BG / BÀN GIAO)
  - Sổ Báo Lỗi Quầy Kệ (BÁO LỖI)
  - Kho Tra Cứu Nhanh CTKM / Trả góp / Bảo hành
  - Tổng kết vận hành & Kiểm tra sức khỏe Bot
"""

import uuid
import unicodedata
from datetime import datetime
import pytz

from config import (
    WORKSHEET_TRACKER_NAME, WORKSHEET_ADHOC_TASKS, WORKSHEET_VESINH_TRACKER_NAME,
    get_cached_values, set_cached_values, sync_table_to_sheet_bg,
    is_date_today, build_postback_data, get_bot_health_stats, get_today_str
)
from flex_handler import (
    TASKS, TRACKER_HEADERS, get_tasks_status_from_sheet,
    get_adhoc_tasks_for_group_today
)
from vesinh_handler import (
    get_current_vesinh_session, sync_vesinh_sheet
)

WORKSHEET_HANDOVER_NAME = 'shift_handover'
HANDOVER_HEADERS = ['id', 'group_id', 'date', 'created_at', 'created_by', 'content', 'status', 'resolved_by', 'resolved_at']

WORKSHEET_ISSUES_NAME = 'store_issues'
ISSUES_HEADERS = ['id', 'group_id', 'date', 'created_at', 'created_by', 'content', 'status', 'resolved_by', 'resolved_at']

WORKSHEET_NOTES_NAME = 'store_notes'
NOTES_HEADERS = ['id', 'category', 'title', 'content', 'updated_by', 'updated_at']


def _strip_accents(s):
    s = str(s or '').lower().strip()
    s = s.replace('đ', 'd')
    return ''.join(c for c in unicodedata.normalize('NFD', s) if unicodedata.category(c) != 'Mn')


def _now_vn():
    return datetime.now(pytz.timezone('Asia/Ho_Chi_Minh'))


# ============================================================================
# 1. BẢNG ĐIỀU KHIỂN NÚT BẤM 1 CHẠM (`m` / `menu`)
# ============================================================================

def _menu_btn(label, cmd=None, action_data=None, uri=None, color="#0284C7", style="primary"):
    if uri:
        action = {"type": "uri", "label": label[:20], "uri": uri}
    elif action_data:
        action = {"type": "postback", "label": label[:20], "data": action_data}
    else:
        action = {
            "type": "postback",
            "label": label[:20],
            "data": build_postback_data({"action": "quick_cmd", "cmd": cmd})
        }
    btn = {
        "type": "button",
        "action": action,
        "height": "sm",
        "flex": 1,
        "style": style
    }
    if style == "primary" and color:
        btn["color"] = color
    return btn


def build_interactive_menu_flex(liff_url=None):
    """Tạo thẻ Menu điều khiển dạng nút bấm — không cần nhớ câu lệnh."""
    sections = [
        {
            "type": "text",
            "text": "📊 BÁO CÁO & ĐẨY SỐ",
            "size": "xxs",
            "weight": "bold",
            "color": "#0369A1",
            "margin": "xs"
        },
        {
            "type": "box",
            "layout": "horizontal",
            "spacing": "xs",
            "margin": "xs",
            "contents": [
                _menu_btn("⚡ Số hôm nay", cmd="RT1", color="#0284C7"),
                _menu_btn("📊 Lũy kế", cmd="LK1", color="#1D4ED8"),
            ]
        },
        {
            "type": "box",
            "layout": "horizontal",
            "spacing": "xs",
            "margin": "xs",
            "contents": [
                _menu_btn("🎯 Đẩy số gấp", cmd="DAYSO", color="#DC2626"),
                _menu_btn("🏁 Chốt ca", cmd="CHOTCA", color="#0F766E"),
            ]
        },
        {"type": "separator", "margin": "sm", "color": "#E2E8F0"},
        {
            "type": "text",
            "text": "📋 VẬN HÀNH & ĐÔN ĐỐC",
            "size": "xxs",
            "weight": "bold",
            "color": "#B45309",
            "margin": "sm"
        },
        {
            "type": "box",
            "layout": "horizontal",
            "spacing": "xs",
            "margin": "xs",
            "contents": [
                _menu_btn("🔔 Nhắc việc tồn", cmd="NHACVIEC", color="#D97706"),
                _menu_btn("📦 Checklist ca", cmd="KHO", color="#0369A1"),
            ]
        },
        {
            "type": "box",
            "layout": "horizontal",
            "spacing": "xs",
            "margin": "xs",
            "contents": [
                _menu_btn("📝 Bàn giao ca", cmd="BANGIAO", color="#7C3AED"),
                _menu_btn("🛠️ Báo lỗi quầy", cmd="BAOLOI", color="#475569"),
            ]
        },
        {
            "type": "box",
            "layout": "horizontal",
            "spacing": "xs",
            "margin": "xs",
            "contents": [
                _menu_btn("🧹 Vệ sinh", cmd="VESINH", color="#0D9488"),
                _menu_btn("🍱 Ăn ca", cmd="AN", color="#16A34A"),
            ]
        },
        {"type": "separator", "margin": "sm", "color": "#E2E8F0"},
        {
            "type": "text",
            "text": "🎟️ BÁN HÀNG & CÁ NHÂN",
            "size": "xxs",
            "weight": "bold",
            "color": "#15803D",
            "margin": "sm"
        },
        {
            "type": "box",
            "layout": "horizontal",
            "spacing": "xs",
            "margin": "xs",
            "contents": [
                _menu_btn("🎟️ Kho mã GVGS", action_data="action=view_coupon_menu", color="#059669"),
                _menu_btn("👤 KPI của tôi", cmd="KPI", color="#2563EB"),
            ]
        },
        {
            "type": "box",
            "layout": "horizontal",
            "spacing": "xs",
            "margin": "xs",
            "contents": [
                _menu_btn("📅 Lịch NV", cmd="NV", color="#64748B"),
                _menu_btn("📢 CTKM / CS", cmd="CTKM", color="#EA580C"),
            ]
        }
    ]

    footer_contents = []
    if liff_url:
        footer_contents.append(
            _menu_btn("🚀 Mở Mini Web-App (Đầy đủ)", uri=liff_url, color="#0F172A")
        )
    footer_contents.append({
        "type": "text",
        "text": "💡 Mẹo: Chỉ cần nhớ gõ `m` hoặc `app` là mở được hết chức năng!",
        "size": "xxs",
        "color": "#64748B",
        "align": "center",
        "wrap": True,
        "margin": "xs"
    })

    return {
        "type": "bubble",
        "size": "mega",
        "header": {
            "type": "box",
            "layout": "vertical",
            "backgroundColor": "#0F172A",
            "paddingAll": "md",
            "contents": [
                {"type": "text", "text": "⚡ BẢNG ĐIỀU KHIỂN ĐMX SAVICO", "weight": "bold", "size": "md", "color": "#FFFFFF", "align": "center"},
                {"type": "text", "text": "Chạm nút để dùng ngay — Không cần nhớ câu lệnh", "size": "xxs", "color": "#94A3B8", "align": "center", "margin": "xs"}
            ]
        },
        "body": {
            "type": "box",
            "layout": "vertical",
            "paddingAll": "md",
            "spacing": "none",
            "contents": sections
        },
        "footer": {
            "type": "box",
            "layout": "vertical",
            "paddingAll": "sm",
            "contents": footer_contents
        }
    }


# ============================================================================
# 2. ĐÔN ĐỐC / NHẮC VIỆC CÒN TỒN (`NHẮC VIỆC` / `ĐÔN ĐỐC`)
# ============================================================================

def get_pending_summary(group_id):
    """Thu thập toàn bộ đầu việc CHƯA hoàn thành trong ngày của nhóm."""
    now = _now_vn()
    shift_type = 'sang' if now.hour < 15 else 'chieu'

    # 1. Checklist ca hiện tại
    shift_pending = []
    shift_total = len(TASKS.get(shift_type, []))
    try:
        status_map = get_tasks_status_from_sheet(group_id, shift_type)
        for t in TASKS.get(shift_type, []):
            st = status_map.get(t['id'], {}).get('status', 'incomplete')
            if st != 'complete':
                shift_pending.append(f"• {t['name']} (hạn {t['time']})")
    except Exception as e:
        print(f"[pending_summary shift] {e}")

    # 2. Việc giao thêm hôm nay
    adhoc_pending_by_task = {}
    adhoc_total = 0
    adhoc_done = 0
    try:
        adhoc_rows = get_adhoc_tasks_for_group_today(group_id)
        adhoc_total = len(adhoc_rows)
        for r in adhoc_rows:
            if r.get('status') == 'complete':
                adhoc_done += 1
            else:
                tname = r.get('task_name') or 'Công việc giao thêm'
                assignee = r.get('assignee') or 'NV'
                adhoc_pending_by_task.setdefault(tname, []).append(assignee)
    except Exception as e:
        print(f"[pending_summary adhoc] {e}")

    # 3. Vệ sinh ca hiện tại
    vs_session = get_current_vesinh_session()
    vs_pending = []
    vs_total = 0
    vs_done = 0
    try:
        vs_list = sync_vesinh_sheet(group_id, vs_session) or []
        vs_total = len(vs_list)
        for v in vs_list:
            if v.get('status') == 'done':
                vs_done += 1
            else:
                vs_pending.append(v.get('name', 'NV'))
    except Exception as e:
        print(f"[pending_summary vesinh] {e}")

    # 4. Bàn giao ca chưa xử lý
    open_handovers = get_open_handovers(group_id)

    return {
        'shift_type': shift_type,
        'shift_total': shift_total,
        'shift_done': max(0, shift_total - len(shift_pending)),
        'shift_pending': shift_pending,
        'adhoc_total': adhoc_total,
        'adhoc_done': adhoc_done,
        'adhoc_pending_by_task': adhoc_pending_by_task,
        'vs_session': vs_session,
        'vs_total': vs_total,
        'vs_done': vs_done,
        'vs_pending': vs_pending,
        'open_handovers': open_handovers,
    }


def _get_current_shift_staff_sets(now_vn):
    """Lấy tập mã NV và tên chuẩn của nhân sự (NV + PG) ĐANG TRONG CA hiện tại."""
    is_morning = (now_vn.hour < 14) or (now_vn.hour == 14 and now_vn.minute < 30)
    session_key = 'ansang' if is_morning else 'anchieu'
    shift_label = 'Ca Sáng' if is_morning else 'Ca Chiều'
    codes, names = set(), set()
    has_sched = False
    try:
        from meal_handler import get_working_staff, normalize_person_key
        w = get_working_staff(session_key) or {}
        combined = (w.get('NV', []) or []) + (w.get('PG', []) or [])
        if combined:
            has_sched = True
            for nm in combined:
                s = str(nm).strip()
                for c in re.findall(r"(\d{4,8})", s):
                    codes.add(c)
                first = re.split(r"[-–_\s]", s)[0].strip()
                if len(first) >= 2:
                    names.add(normalize_person_key(first))
    except Exception as e:
        print(f"[pending_reminder shift] {e}")
    return shift_label, has_sched, codes, names


def _person_in_shift(person_str, has_sched, codes, names):
    if not has_sched:
        return True
    s = str(person_str or "").strip()
    person_codes = re.findall(r"(\d{4,8})", s)
    # Nếu cả người này và lịch ca đều có mã NV -> BẮT BUỘC khớp đúng mã (tránh trùng tên Dương-62210 vs Dương-61169)
    if person_codes and codes:
        return any(c in codes for c in person_codes)
    try:
        from meal_handler import normalize_person_key
        first = re.split(r"[-–_\s]", s)[0].strip()
        if first and normalize_person_key(first) in names:
            return True
    except Exception:
        pass
    return False


def build_pending_reminder_flex(group_id, liff_url=None):
    """
    Tạo thẻ nhắc việc còn tồn trực quan, có cách dòng thoáng:
    - Tách rõ người ĐANG TRONG CA (cần đôn đốc ngay) và người ca khác/nghỉ.
    - Giữ đầy đủ Tên-Mã (vd: Dương-61169) để không nhầm người trùng tên.
    """
    now = _now_vn()
    data = get_pending_summary(group_id)
    shift_label_chk = "Ca Sáng" if data['shift_type'] == 'sang' else "Ca Chiều"
    vs_label = "Ca Sáng" if data['vs_session'] == 'vesinh_sang' else "Ca Chiều"
    cur_shift_lbl, has_sched, shift_codes, shift_names = _get_current_shift_staff_sets(now)

    total_pending = (
        len(data['shift_pending'])
        + sum(len(v) for v in data['adhoc_pending_by_task'].values())
        + len(data['vs_pending'])
        + len(data['open_handovers'])
    )

    body = []
    if total_pending == 0:
        body.append({
            "type": "box",
            "layout": "vertical",
            "backgroundColor": "#F0FDF4",
            "borderColor": "#86EFAC",
            "borderWidth": "1px",
            "cornerRadius": "md",
            "paddingAll": "lg",
            "contents": [
                {"type": "text", "text": "🎉 XUẤT SẮC! KHÔNG CÒN VIỆC TỒN", "size": "sm", "weight": "bold", "color": "#15803D", "align": "center"},
                {"type": "text", "text": "Toàn bộ Checklist kho, Việc giao thêm, Vệ sinh và Bàn giao ca đều đã hoàn tất.", "size": "xs", "color": "#166534", "wrap": True, "align": "center", "margin": "sm"}
            ]
        })
    else:
        # 1. Việc giao thêm chưa xong (ưu tiên đặt đầu vì nút nằm ngay trên bảng việc giao thêm)
        if data['adhoc_pending_by_task']:
            adhoc_items = [
                {
                    "type": "text",
                    "text": f"📌 VIỆC GIAO THÊM CHƯA XONG — {cur_shift_lbl.upper()}",
                    "size": "xxs",
                    "weight": "bold",
                    "color": "#B45309",
                    "wrap": True
                }
            ]
            for idx_t, (tname, people) in enumerate(list(data['adhoc_pending_by_task'].items())[:6]):
                if idx_t > 0:
                    adhoc_items.append({"type": "separator", "color": "#FDE68A", "margin": "sm"})
                in_shift_p = [p for p in people if _person_in_shift(p, has_sched, shift_codes, shift_names)]
                off_shift_p = [p for p in people if p not in in_shift_p]

                adhoc_items.append({
                    "type": "text",
                    "text": f"• {tname} ({len(people)} lượt)",
                    "size": "xs",
                    "weight": "bold",
                    "color": "#0F172A",
                    "wrap": True,
                    "margin": "sm"
                })
                if in_shift_p:
                    # Hiển thị rõ Tên-Mã (vd: Dương-61169), tối đa 2 người/dòng cho thoáng mắt
                    shown = in_shift_p[:10]
                    rows_txt = ["   • ".join(shown[i:i+2]) for i in range(0, len(shown), 2)]
                    if len(in_shift_p) > 10:
                        rows_txt.append(f"(+{len(in_shift_p)-10} người khác đang trong ca)")
                    prefix_lbl = f"🔴 Đang {cur_shift_lbl} chưa xong ({len(in_shift_p)}):" if has_sched else f"👉 Chưa xong ({len(in_shift_p)}):"
                    adhoc_items.append({
                        "type": "text",
                        "text": prefix_lbl + "\n" + "\n".join("  " + ln for ln in rows_txt),
                        "size": "xs",
                        "color": "#B91C1C" if has_sched else "#1E293B",
                        "wrap": True,
                        "margin": "xs"
                    })
                if off_shift_p:
                    adhoc_items.append({
                        "type": "text",
                        "text": f"⚪ Ca khác / Nghỉ ({len(off_shift_p)} người): " + ", ".join(off_shift_p[:5]) + (f" (+{len(off_shift_p)-5})" if len(off_shift_p) > 5 else ""),
                        "size": "xxs",
                        "color": "#64748B",
                        "wrap": True,
                        "margin": "xs"
                    })
            body.append({
                "type": "box",
                "layout": "vertical",
                "backgroundColor": "#FFFBEB",
                "borderColor": "#FDE68A",
                "borderWidth": "1px",
                "cornerRadius": "md",
                "paddingAll": "sm",
                "margin": "xs",
                "contents": adhoc_items
            })

        # 2. Checklist kho ca hiện tại
        if data['shift_pending']:
            chk_items = [
                {"type": "text", "text": f"📦 CHECKLIST {shift_label_chk.upper()} CHƯA XONG ({len(data['shift_pending'])})", "size": "xxs", "weight": "bold", "color": "#B91C1C"}
            ]
            for line_c in data['shift_pending'][:8]:
                chk_items.append({"type": "text", "text": line_c, "size": "xs", "color": "#1E293B", "wrap": True, "margin": "xs"})
            body.append({
                "type": "box",
                "layout": "vertical",
                "backgroundColor": "#FEF2F2",
                "borderColor": "#FECACA",
                "borderWidth": "1px",
                "cornerRadius": "md",
                "paddingAll": "sm",
                "margin": "sm",
                "contents": chk_items
            })

        # 3. Vệ sinh ca hiện tại
        if data['vs_pending']:
            vs_items = [
                {"type": "text", "text": f"🧹 VỆ SINH {vs_label.upper()} CHƯA BẤM ({len(data['vs_pending'])})", "size": "xxs", "weight": "bold", "color": "#0F766E"}
            ]
            shown_vs = data['vs_pending'][:10]
            for i in range(0, len(shown_vs), 2):
                vs_items.append({"type": "text", "text": "  " + "   • ".join(shown_vs[i:i+2]), "size": "xs", "color": "#1E293B", "wrap": True, "margin": "xs"})
            if len(data['vs_pending']) > 10:
                vs_items.append({"type": "text", "text": f"  (+{len(data['vs_pending'])-10} người khác)", "size": "xxs", "color": "#64748B", "margin": "xs"})
            body.append({
                "type": "box",
                "layout": "vertical",
                "backgroundColor": "#F0FDFA",
                "borderColor": "#99F6E4",
                "borderWidth": "1px",
                "cornerRadius": "md",
                "paddingAll": "sm",
                "margin": "sm",
                "contents": vs_items
            })

        # 4. Bàn giao ca
        if data['open_handovers']:
            ho_items = [
                {"type": "text", "text": f"📝 BÀN GIAO CA CHƯA XỬ LÝ ({len(data['open_handovers'])})", "size": "xxs", "weight": "bold", "color": "#6D28D9"}
            ]
            for h in data['open_handovers'][:5]:
                ho_items.append({"type": "text", "text": f"• {h['content']} ({h['created_by']} - {h['created_at']})", "size": "xs", "color": "#1E293B", "wrap": True, "margin": "xs"})
            body.append({
                "type": "box",
                "layout": "vertical",
                "backgroundColor": "#F5F3FF",
                "borderColor": "#DDD6FE",
                "borderWidth": "1px",
                "cornerRadius": "md",
                "paddingAll": "sm",
                "margin": "sm",
                "contents": ho_items
            })

    footer_btns = [
        _menu_btn("📦 Checklist", cmd="KHO", color="#0284C7"),
        _menu_btn("🧹 Vệ sinh", cmd="VESINH", color="#0D9488"),
    ]
    footer_contents = [{"type": "box", "layout": "horizontal", "spacing": "xs", "contents": footer_btns}]
    if liff_url:
        footer_contents.append(_menu_btn("🚀 Xử lý nhanh trên Web App", uri=liff_url, color="#0F172A"))

    return {
        "type": "bubble",
        "size": "mega",
        "header": {
            "type": "box",
            "layout": "vertical",
            "backgroundColor": "#16A34A" if total_pending == 0 else "#D97706",
            "paddingAll": "md",
            "contents": [
                {"type": "text", "text": f"🔔 NHẮC VIỆC CHƯA XONG — {cur_shift_lbl.upper()}", "weight": "bold", "size": "md", "color": "#FFFFFF", "align": "center", "wrap": True},
                {"type": "text", "text": f"🕒 {now.strftime('%H:%M • %d/%m/%Y')}  •  Còn {total_pending} mục cần xử lý", "size": "xxs", "color": "#FEF3C7", "align": "center", "margin": "xs"}
            ]
        },
        "body": {
            "type": "box",
            "layout": "vertical",
            "paddingAll": "md",
            "contents": body
        },
        "footer": {
            "type": "box",
            "layout": "vertical",
            "spacing": "xs",
            "paddingAll": "sm",
            "contents": footer_contents
        }
    }


# ============================================================================
# 3. SỔ BÀN GIAO CA (`BG` / `BÀN GIAO`) & BÁO LỖI QUẦY KỆ (`BÁO LỖI`)
# ============================================================================

def _add_log_item(ws_name, headers, group_id, user_name, content):
    now = _now_vn()
    item_id = uuid.uuid4().hex[:8]
    all_values = get_cached_values(ws_name, ttl=60, create_headers=headers)
    if not all_values:
        all_values = [list(headers)]
    new_row = [
        item_id,
        str(group_id or '').strip(),
        now.strftime('%Y-%m-%d'),
        now.strftime('%H:%M %d/%m'),
        str(user_name or 'Nhân viên').strip(),
        str(content or '').strip(),
        'open',
        '',
        ''
    ]
    all_values.append(new_row)
    set_cached_values(ws_name, all_values)
    sync_table_to_sheet_bg(ws_name, create_headers=headers)
    return item_id


def _get_open_log_items(ws_name, headers, group_id=None):
    all_values = get_cached_values(ws_name, ttl=60, create_headers=headers)
    if len(all_values) <= 1:
        return []
    target_gid = str(group_id or '').strip()
    out = []
    for row in all_values[1:]:
        if len(row) < 7:
            continue
        r_gid = str(row[1]).strip()
        r_status = str(row[6]).strip().lower()
        if r_status == 'open' and (not target_gid or not r_gid or r_gid == target_gid):
            out.append({
                'id': str(row[0]).strip(),
                'group_id': r_gid,
                'date': str(row[2]).strip(),
                'created_at': str(row[3]).strip(),
                'created_by': str(row[4]).strip(),
                'content': str(row[5]).strip(),
                'status': r_status
            })
    return out


def _resolve_log_item(ws_name, headers, item_id, user_name):
    all_values = get_cached_values(ws_name, ttl=60, create_headers=headers)
    if len(all_values) <= 1:
        return False, ""
    now_str = _now_vn().strftime('%H:%M %d/%m')
    clean_id = str(item_id or '').strip()
    for row in all_values[1:]:
        if len(row) >= 7 and str(row[0]).strip() == clean_id:
            if str(row[6]).strip().lower() == 'resolved':
                return "already", str(row[5]).strip()
            while len(row) < 9:
                row.append('')
            row[6] = 'resolved'
            row[7] = str(user_name or 'Nhân viên').strip()
            row[8] = now_str
            set_cached_values(ws_name, all_values)
            sync_table_to_sheet_bg(ws_name, create_headers=headers)
            return True, str(row[5]).strip()
    return False, ""


def add_handover_note(group_id, user_name, content):
    return _add_log_item(WORKSHEET_HANDOVER_NAME, HANDOVER_HEADERS, group_id, user_name, content)


def get_open_handovers(group_id=None):
    return _get_open_log_items(WORKSHEET_HANDOVER_NAME, HANDOVER_HEADERS, group_id)


def resolve_handover(item_id, user_name):
    return _resolve_log_item(WORKSHEET_HANDOVER_NAME, HANDOVER_HEADERS, item_id, user_name)


def add_store_issue(group_id, user_name, content):
    return _add_log_item(WORKSHEET_ISSUES_NAME, ISSUES_HEADERS, group_id, user_name, content)


def get_open_issues(group_id=None):
    return _get_open_log_items(WORKSHEET_ISSUES_NAME, ISSUES_HEADERS, group_id)


def resolve_store_issue(item_id, user_name):
    return _resolve_log_item(WORKSHEET_ISSUES_NAME, ISSUES_HEADERS, item_id, user_name)


def _build_log_list_flex(title, subtitle, bg_color, items, resolve_action, empty_hint):
    body = []
    if not items:
        body.append({
            "type": "text",
            "text": empty_hint,
            "size": "xs",
            "color": "#64748B",
            "wrap": True,
            "align": "center",
            "margin": "md"
        })
    else:
        for idx, it in enumerate(items[:12], start=1):
            body.append({
                "type": "box",
                "layout": "horizontal",
                "alignItems": "center",
                "spacing": "sm",
                "backgroundColor": "#F8FAFC",
                "borderColor": "#E2E8F0",
                "borderWidth": "1px",
                "cornerRadius": "md",
                "paddingAll": "sm",
                "margin": "xs",
                "contents": [
                    {
                        "type": "box",
                        "layout": "vertical",
                        "flex": 1,
                        "contents": [
                            {"type": "text", "text": f"{idx}. {it['content']}", "size": "xs", "weight": "bold", "color": "#0F172A", "wrap": True},
                            {"type": "text", "text": f"👤 {it['created_by']} • {it['created_at']}", "size": "xxs", "color": "#64748B", "margin": "xs"}
                        ]
                    },
                    {
                        "type": "button",
                        "action": {
                            "type": "postback",
                            "label": "✓ Xong",
                            "data": build_postback_data({"action": resolve_action, "id": it['id']})
                        },
                        "style": "primary",
                        "color": "#10B981",
                        "height": "sm",
                        "flex": 0,
                        "width": "68px"
                    }
                ]
            })
    return {
        "type": "bubble",
        "size": "mega",
        "header": {
            "type": "box",
            "layout": "vertical",
            "backgroundColor": bg_color,
            "paddingAll": "md",
            "contents": [
                {"type": "text", "text": title, "weight": "bold", "size": "md", "color": "#FFFFFF"},
                {"type": "text", "text": subtitle, "size": "xxs", "color": "#E2E8F0", "margin": "xs"}
            ]
        },
        "body": {
            "type": "box",
            "layout": "vertical",
            "paddingAll": "sm",
            "contents": body
        }
    }


def build_handover_flex(group_id):
    items = get_open_handovers(group_id)
    return _build_log_list_flex(
        title="📝 SỔ BÀN GIAO CA",
        subtitle=f"Đang mở: {len(items)} mục  |  Gõ `bg [nội dung]` để ghi thêm",
        bg_color="#6D28D9",
        items=items,
        resolve_action="resolve_handover",
        empty_hint="✅ Hiện không có mục bàn giao ca nào còn tồn.\nGõ `bg [nội dung]` để ghi bàn giao cho ca sau."
    )


def build_issues_flex(group_id):
    items = get_open_issues(group_id)
    return _build_log_list_flex(
        title="🛠️ SỔ BÁO LỖI QUẦY KỆ / MÁY DEMO",
        subtitle=f"Chưa xử lý: {len(items)} mục  |  Gõ `báo lỗi [nội dung]` để ghi mới",
        bg_color="#475569",
        items=items,
        resolve_action="resolve_issue",
        empty_hint="✅ Hiện không có lỗi quầy kệ nào tồn đọng.\nGõ `báo lỗi [nội dung]` để ghi nhận sự cố."
    )


# ============================================================================
# 4. KHO TRA CỨU NHANH CTKM / TRẢ GÓP / BẢO HÀNH (`CTKM`)
# ============================================================================

def add_store_note(category, title, content, user_name):
    all_values = get_cached_values(WORKSHEET_NOTES_NAME, ttl=60, create_headers=NOTES_HEADERS)
    if not all_values:
        all_values = [list(NOTES_HEADERS)]
    now_str = _now_vn().strftime('%H:%M %d/%m')
    note_id = uuid.uuid4().hex[:8]
    # Nếu trùng tiêu đề thì cập nhật đè luôn để kho luôn gọn
    norm_title = _strip_accents(title)
    updated = False
    for row in all_values[1:]:
        if len(row) >= 3 and _strip_accents(row[2]) == norm_title:
            while len(row) < 6:
                row.append('')
            row[1] = category
            row[2] = title.strip()
            row[3] = content.strip()
            row[4] = str(user_name or 'Quản lý').strip()
            row[5] = now_str
            updated = True
            break
    if not updated:
        all_values.append([note_id, category, title.strip(), content.strip(), str(user_name or 'Quản lý').strip(), now_str])
    set_cached_values(WORKSHEET_NOTES_NAME, all_values)
    sync_table_to_sheet_bg(WORKSHEET_NOTES_NAME, create_headers=NOTES_HEADERS)
    return True


def get_store_notes(keyword=None):
    all_values = get_cached_values(WORKSHEET_NOTES_NAME, ttl=60, create_headers=NOTES_HEADERS)
    if len(all_values) <= 1:
        return []
    kw = _strip_accents(keyword) if keyword else ''
    notes = []
    for row in all_values[1:]:
        if len(row) < 4:
            continue
        item = {
            'id': str(row[0]).strip(),
            'category': str(row[1]).strip() or 'CTKM',
            'title': str(row[2]).strip(),
            'content': str(row[3]).strip(),
            'updated_by': str(row[4]).strip() if len(row) > 4 else '',
            'updated_at': str(row[5]).strip() if len(row) > 5 else ''
        }
        if not kw or kw in _strip_accents(item['category'] + ' ' + item['title'] + ' ' + item['content']):
            notes.append(item)
    return notes


def build_store_notes_flex(keyword=None):
    notes = get_store_notes(keyword)
    body = []
    if not notes:
        body.append({
            "type": "text",
            "text": "Chưa có ghi chú khuyến mãi / chính sách nào.\nQuản lý có thể thêm nhanh bằng cú pháp:\n`THEM CTKM Tiêu đề | Nội dung chi tiết`",
            "size": "xs",
            "color": "#64748B",
            "wrap": True
        })
    else:
        for n in notes[:10]:
            body.append({
                "type": "box",
                "layout": "vertical",
                "backgroundColor": "#FFF7ED",
                "borderColor": "#FED7AA",
                "borderWidth": "1px",
                "cornerRadius": "md",
                "paddingAll": "sm",
                "margin": "xs",
                "contents": [
                    {"type": "text", "text": f"📌 {n['title']}", "size": "xs", "weight": "bold", "color": "#C2410C", "wrap": True},
                    {"type": "text", "text": n['content'], "size": "xs", "color": "#1E293B", "wrap": True, "margin": "xs"},
                    {"type": "text", "text": f"Cập nhật: {n['updated_at']} ({n['updated_by']})", "size": "xxs", "color": "#94A3B8", "margin": "xs"}
                ]
            })
    return {
        "type": "bubble",
        "size": "mega",
        "header": {
            "type": "box",
            "layout": "vertical",
            "backgroundColor": "#EA580C",
            "paddingAll": "md",
            "contents": [
                {"type": "text", "text": "📢 TRA CỨU NHANH CTKM & CHÍNH SÁCH", "weight": "bold", "size": "sm", "color": "#FFFFFF"},
                {"type": "text", "text": f"Tìm thấy {len(notes)} mục  |  Gõ `THEM CTKM Tiêu đề | Nội dung` để thêm", "size": "xxs", "color": "#FFEDD5", "margin": "xs", "wrap": True}
            ]
        },
        "body": {
            "type": "box",
            "layout": "vertical",
            "paddingAll": "sm",
            "contents": body
        }
    }


# ============================================================================
# 5. KIỂM TRA TÌNH TRẠNG BOT (`CHECK BOT`)
# ============================================================================

def build_bot_health_flex(scrape_status_info=None):
    now = _now_vn()
    stats = get_bot_health_stats()
    scrape_info = scrape_status_info or {}
    st_scrape = scrape_info.get('status', 'Chưa rõ')
    req_at = scrape_info.get('requested_at', '--')

    worker_ok = "🟢 Đang chạy" if stats.get('bg_worker_alive') else "🔴 Dừng"
    last_err = stats.get('last_error') or "Không có lỗi"

    return {
        "type": "bubble",
        "size": "mega",
        "header": {
            "type": "box",
            "layout": "vertical",
            "backgroundColor": "#0F172A",
            "paddingAll": "md",
            "contents": [
                {"type": "text", "text": "🩺 TÌNH TRẠNG HỆ THỐNG BOT", "weight": "bold", "size": "md", "color": "#FFFFFF"},
                {"type": "text", "text": f"🕒 Kiểm tra lúc {now.strftime('%H:%M • %d/%m/%Y')}", "size": "xxs", "color": "#94A3B8", "margin": "xs"}
            ]
        },
        "body": {
            "type": "box",
            "layout": "vertical",
            "paddingAll": "md",
            "spacing": "sm",
            "contents": [
                {"type": "text", "text": f"• Luồng ghi Google Sheets: {worker_ok}", "size": "xs", "color": "#0F172A"},
                {"type": "text", "text": f"• Đồng bộ thành công: {stats.get('sync_ok_count', 0)} lượt (lỗi: {stats.get('sync_err_count', 0)})", "size": "xs", "color": "#0F172A"},
                {"type": "text", "text": f"• Lần ghi gần nhất: {stats.get('last_ok_at') or 'Chưa có'}", "size": "xs", "color": "#475569"},
                {"type": "text", "text": f"• Trạng thái cào BI: {st_scrape} ({req_at})", "size": "xs", "color": "#0284C7", "wrap": True},
                {"type": "text", "text": f"• Lỗi gần nhất: {last_err}", "size": "xxs", "color": "#DC2626" if stats.get('sync_err_count', 0) > 0 else "#64748B", "wrap": True}
            ]
        }
    }
