# -*- coding: utf-8 -*-
"""
Module quản lý mã giảm giá (GVGS - Giá vạn người say / Coupon) cho Điện Máy XANH.
Hỗ trợ:
  - Nạp mã tự động từ văn bản hàng tuần
  - Xem danh sách mã theo ngành hàng (Tivi, Tủ lạnh, Máy giặt...)
  - Cấp mã 1 chạm (Claim coupon) tốc độ cao qua RAM Cache + Ghi Sheet chạy ngầm
  - Khóa mã đã dùng, chống cấp trùng lặp
"""

import re
import os
import json
import hashlib
import unicodedata
import pytz
from datetime import datetime
import time
from config import (
    get_worksheet_cached_obj, get_cached_values, set_cached_values, run_bg_sheet_task,
    is_date_today, safe_ws_update, reset_gspread_client, build_postback_data
)


def make_product_key(product_name):
    """Tạo khóa ngắn 10 ký tự ổn định cho tên sản phẩm để gắn vào nút postback LINE."""
    norm = str(product_name or '').strip().lower()
    return hashlib.md5(norm.encode('utf-8')).hexdigest()[:10]


def resolve_product_name_by_key(product_key):
    """Tra ngược tên sản phẩm đầy đủ từ khóa ngắn product_key trong sheet coupons."""
    pk = str(product_key or '').strip().lower()
    if not pk:
        return None
    try:
        all_values = get_cached_values('coupons', ttl=60, create_headers=COUPON_HEADERS)
        for row in (all_values[1:] if len(all_values) > 1 else []):
            if len(row) < 3:
                continue
            r_prod = str(row[2]).strip()
            if r_prod and make_product_key(r_prod) == pk:
                return r_prod
    except Exception as e:
        print(f"Lỗi tra tên sản phẩm theo khóa {pk}: {e}")
    return None

COUPON_HEADERS = [
    'date', 'category', 'product_name', 'coupon_code',
    'status', 'used_by', 'used_at', 'created_at'
]


def get_or_create_coupons_worksheet():
    """Lấy hoặc tạo worksheet 'coupons' trên Google Spreadsheet."""
    return get_worksheet_cached_obj('coupons', create_headers=COUPON_HEADERS, rows="1000", cols="10")


def clear_all_coupons():
    """
    Xóa toàn bộ mã giảm giá trong sheet 'coupons' đồng bộ trực tiếp lên Google Sheets,
    chỉ giữ lại hàng tiêu đề (header) để tránh xung đột với lệnh nạp mới ngay sau đó.
    """
    last_err = None
    for attempt in range(2):
        try:
            ws = get_or_create_coupons_worksheet()
            if not ws:
                raise RuntimeError("Không thể kết nối worksheet 'coupons'.")
            ws.clear()
            ws.append_row(COUPON_HEADERS, value_input_option='RAW')
            set_cached_values('coupons', [list(COUPON_HEADERS)], dirty_hold_seconds=15.0)
            return True, "🗑️ Đã xóa sạch toàn bộ mã giảm giá (GVGS) trên Google Sheets!\nKho phiếu đã được làm mới, bạn có thể nạp mã mới bằng lệnh `ADD COUPON:`."
        except Exception as e:
            last_err = e
            print(f"[clear_all_coupons attempt {attempt + 1}/2] {e}")
            try:
                reset_gspread_client()
            except Exception:
                pass
            if attempt == 0:
                time.sleep(1.0)
    return False, f"❌ Lỗi khi xóa mã giảm giá trên Google Sheets: {last_err}"


def detect_category(product_name):
    p_lower = str(product_name).lower()

    if any(k in p_lower for k in ['tủ đông', 'tu dong', 'tudong', 'freezer']):
        return 'Tủ Đông', '❄️'

    if any(k in p_lower for k in ['tủ lạnh', 'tu lanh', 'tulanh', 'fridge']):
        return 'Tủ Lạnh', '🧊'

    if any(k in p_lower for k in ['máy lọc nước', 'may loc nuoc', 'lọc nước', 'loc nuoc', 'ro nóng lạnh', 'water purifier']):
        return 'Máy lọc nước', '💧'

    if any(k in p_lower for k in ['loa thanh', 'soundbar', 'sound bar']):
        return 'Loa Thanh', '🔊'
    if any(k in p_lower for k in ['loa karaoke', 'karaoke', 'loa kéo', 'loa keo', 'dalton']):
        return 'Loa Karaoke', '🎤'
    if 'loa ' in p_lower or p_lower.startswith('loa'):
        return 'Loa Karaoke', '🎤'

    if any(k in p_lower for k in ['máy giặt', 'may giat', 'máy sấy', 'may say', 'giặt sấy', 'giat say', 'washer', 'dryer']):
        return 'Máy Giặt', '🧺'

    if any(k in p_lower for k in ['tivi', 'tv', 'tivi ', 'smart tv', 'qned', 'oled', 'qled', 'bravia', 'mini led']):
        return 'Tivi', '📺'

    if any(k in p_lower for k in ['máy lạnh', 'may lanh', 'điều hòa', 'dieu hoa', 'air conditioner']):
        return 'Máy lạnh', '❄️'

    if any(k in p_lower for k in ['nồi cơm', 'noi com', 'nồi chiên', 'noi chien', 'quạt', 'quat', 'bếp', 'bep', 'lò vi sóng', 'lo vi song', 'máy ép', 'may ep', 'máy xay', 'may xay', 'ấm siêu tốc', 'am sieu toc']):
        return 'Gia dụng', '🍳'

    if any(k in p_lower for k in ['điện thoại', 'dien thoai', 'smartphone', 'iphone', 'ipad', 'galaxy z', 'galaxy s']):
        return 'Điện thoại', '📱'

    return 'Khác', '🎁'


def _clean_coupon_product_name(prod_part):
    prod_clean = re.sub(r"^Mã\s*Coupon\s*\d*\s*[-:]?\s*", "", str(prod_part or ""), flags=re.IGNORECASE)
    prod_clean = re.sub(r"^dùng\s*cho\s*", "", prod_clean, flags=re.IGNORECASE).strip(" -:")
    return prod_clean


def parse_coupons_text(raw_text):
    results = []
    clean_text = raw_text.replace('\u00a0', ' ').replace('：', ':').replace('–', '-').replace('—', '-')
    lines = [line.strip() for line in clean_text.split('\n') if line.strip()]

    # Khớp ngày ở đầu dòng và mã coupon ở dấu ':' CUỐI CÙNG (an toàn kể cả khi tên sản phẩm có dấu ':')
    pattern_full = re.compile(
        r"^(?:Ngày\s*)?(\d{1,2}/\d{1,2}/\d{4})\s*:\s*(.+?)\s*:\s*([A-Za-z0-9_-]+)\s*$",
        re.IGNORECASE
    )

    tz_vietnam = pytz.timezone('Asia/Ho_Chi_Minh')
    default_date = datetime.now(tz_vietnam).strftime('%d/%m/%Y')

    for line in lines:
        match = pattern_full.search(line)
        if match:
            date_str = match.group(1).strip()
            prod_name = _clean_coupon_product_name(match.group(2))
            code = match.group(3).strip()
            if prod_name and code:
                cat, _ = detect_category(prod_name)
                results.append({
                    'date': date_str,
                    'category': cat,
                    'product_name': prod_name,
                    'coupon_code': code
                })
        else:
            parts = [p.strip() for p in line.split(':') if p.strip()]
            if len(parts) >= 3:
                date_match = re.search(r"(\d{1,2}/\d{1,2}/\d{4})", parts[0])
                date_str = date_match.group(1) if date_match else default_date
                prod_raw = ":".join(parts[1:-1]) if date_match else ":".join(parts[:-1])
                prod_clean = _clean_coupon_product_name(prod_raw)
                code_tokens = parts[-1].split()
                code = code_tokens[0].strip() if code_tokens else ''
                if prod_clean and code and re.match(r"^[A-Za-z0-9_-]+$", code):
                    cat, _ = detect_category(prod_clean)
                    results.append({
                        'date': date_str,
                        'category': cat,
                        'product_name': prod_clean,
                        'coupon_code': code
                    })

    return results


def import_coupons_from_text(raw_text):
    parsed = parse_coupons_text(raw_text)
    if not parsed:
        return 0, [], 0

    tz_vietnam = pytz.timezone('Asia/Ho_Chi_Minh')
    created_at = datetime.now(tz_vietnam).strftime('%Y-%m-%d %H:%M:%S')

    try:
        # Luôn đọc trực tiếp từ Google Sheets trước khi nạp để đảm bảo không lệch dữ liệu
        all_values = get_cached_values('coupons', ttl=0, force_refresh=True, create_headers=COUPON_HEADERS)
        if not all_values:
            all_values = [list(COUPON_HEADERS)]

        existing_codes = set()
        if len(all_values) > 1:
            for row in all_values[1:]:
                if len(row) > 3 and row[3]:
                    existing_codes.add(str(row[3]).strip().upper())

        rows_to_add = []
        dup_count = 0
        added_products = []

        for item in parsed:
            code = item['coupon_code'].strip().upper()
            if code in existing_codes:
                dup_count += 1
                continue

            existing_codes.add(code)
            new_row = [
                item['date'],
                item['category'],
                item['product_name'],
                item['coupon_code'],
                'available',
                '',
                '',
                created_at
            ]
            rows_to_add.append(new_row)
            all_values.append(new_row)
            added_products.append(item['product_name'])

        if rows_to_add:
            # Ghi đồng bộ trực tiếp lên Google Sheets bằng RAW (tránh lỗi đổi ngày & báo thành công ảo)
            last_err = None
            saved_ok = False
            for attempt in range(2):
                try:
                    ws = get_or_create_coupons_worksheet()
                    if not ws:
                        raise RuntimeError("Không thể kết nối worksheet 'coupons'.")
                    ws.append_rows(rows_to_add, value_input_option='RAW')
                    saved_ok = True
                    break
                except Exception as e:
                    last_err = e
                    print(f"[import_coupons attempt {attempt + 1}/2] {e}")
                    try:
                        reset_gspread_client()
                    except Exception:
                        pass
                    if attempt == 0:
                        time.sleep(1.0)

            if not saved_ok:
                return -1, [str(last_err)], dup_count

            set_cached_values('coupons', all_values, dirty_hold_seconds=15.0)
            unique_products = list(dict.fromkeys(added_products))
            return len(rows_to_add), unique_products, dup_count

        return 0, [], dup_count
    except Exception as e:
        print(f"Lỗi khi nạp coupons vào sheet: {e}")
        return -1, [str(e)], 0


def get_available_coupons_today(target_date_str=None):
    """Lấy TOÀN BỘ mã giảm giá còn khả dụng (available) trong kho, không bị ẩn do khác ngày."""
    try:
        all_values = get_cached_values('coupons', ttl=60, create_headers=COUPON_HEADERS)
        if len(all_values) <= 1:
            return []

        valid = []
        for row in all_values[1:]:
            if len(row) < 5:
                continue
            r_date = str(row[0]).strip()
            r_prod = str(row[2]).strip()
            if not r_prod:
                continue
            r_cat_auto, _ = detect_category(r_prod)
            r_cat = r_cat_auto if r_cat_auto != 'Khác' else (str(row[1]).strip() or 'Khác')
            r_code = str(row[3]).strip()
            r_status = str(row[4]).strip().lower()

            if r_status == 'available' and r_code:
                valid.append({
                    'date': r_date,
                    'category': r_cat,
                    'product_name': r_prod,
                    'coupon_code': r_code,
                    'status': r_status
                })

        return valid
    except Exception as e:
        print(f"Lỗi khi đọc coupons: {e}")
        return []


def get_coupons_summary_by_category(target_date_str=None):
    valid_coupons = get_available_coupons_today(target_date_str)
    summary = {}

    for c in valid_coupons:
        prod = c.get('product_name') or 'Sản phẩm'
        cat, icon = detect_category(prod)
        if cat == 'Khác' and c.get('category'):
            cat = c.get('category')
            _, icon = detect_category(cat)

        if cat not in summary:
            summary[cat] = {
                'icon': icon,
                'count': 0,
                'products': {}
            }
        summary[cat]['count'] += 1
        summary[cat]['products'][prod] = summary[cat]['products'].get(prod, 0) + 1

    return summary


def claim_coupon_for_user(product_name, user_display_name, target_date_str=None, product_key=None):
    """
    Cấp 1 mã giảm giá của sản phẩm cho nhân viên (cập nhật RAM tức thì chống trùng + ghi Sheet chạy ngầm).
    Hỗ trợ khớp bằng product_key (ngắn, an toàn với ký tự đặc biệt) hoặc tên sản phẩm đầy đủ,
    và tính tổng số mã còn lại trên toàn bộ kho.
    """
    tz_vietnam = pytz.timezone('Asia/Ho_Chi_Minh')
    if not target_date_str:
        target_date_str = datetime.now(tz_vietnam).strftime('%d/%m/%Y')
    time_str = datetime.now(tz_vietnam).strftime('%H:%M %d/%m/%Y')

    try:
        all_values = get_cached_values('coupons', ttl=60, create_headers=COUPON_HEADERS)
        if len(all_values) <= 1:
            cat_guess, _ = detect_category(product_name or '')
            return False, "Hiện chưa có phiếu giảm giá nào trong hệ thống.", 0, cat_guess

        target_p = str(product_name or '').strip().lower()
        target_pk = str(product_key or '').strip().lower()
        today_matches = []
        other_matches = []
        category_found = ""
        resolved_prod_display = product_name or ""

        for row_idx, row in enumerate(all_values[1:], start=2):
            if len(row) < 5:
                continue
            r_date = str(row[0]).strip()
            r_cat = str(row[1]).strip()
            r_prod_raw = str(row[2]).strip()
            r_prod = r_prod_raw.lower()
            r_code = str(row[3]).strip()
            r_status = str(row[4]).strip().lower()

            matched = False
            if target_pk and r_prod_raw and make_product_key(r_prod_raw) == target_pk:
                matched = True
            elif target_p and r_prod == target_p:
                matched = True

            if matched:
                if not resolved_prod_display:
                    resolved_prod_display = r_prod_raw
                if not category_found:
                    r_cat_auto, _ = detect_category(r_prod_raw)
                    category_found = r_cat_auto if r_cat_auto != 'Khác' else (r_cat or 'Khác')
                if r_status == 'available' and r_code:
                    if is_date_today(r_date, target_date_str) or not r_date:
                        today_matches.append((row_idx, r_code))
                    else:
                        other_matches.append((row_idx, r_code))

        available_indices = today_matches + other_matches

        if not category_found:
            category_found, _ = detect_category(resolved_prod_display)

        if not available_indices:
            return False, f"Đã hết phiếu giảm giá cho {resolved_prod_display or 'sản phẩm này'}!", 0, category_found

        target_row_idx, chosen_code = available_indices[0]
        remaining_count = len(available_indices) - 1

        # Khóa mã ngay trong RAM
        mem_row = all_values[target_row_idx - 1]
        while len(mem_row) < 7:
            mem_row.append('')
        mem_row[4] = 'used'
        mem_row[5] = user_display_name
        mem_row[6] = time_str
        set_cached_values('coupons', all_values)

        def _bg_claim_coupon(code_str, fallback_r_idx, usr, tm):
            ws = get_or_create_coupons_worksheet()
            if not ws:
                raise RuntimeError("Không thể kết nối worksheet 'coupons' khi cấp mã.")
            real_row_idx = None
            try:
                col_codes = ws.col_values(4)
                code_upper = str(code_str).strip().upper()
                for idx_1, val in enumerate(col_codes, start=1):
                    if idx_1 == 1:
                        continue
                    if str(val).strip().upper() == code_upper:
                        real_row_idx = idx_1
                        break
            except Exception as e:
                print(f"[claim_coupon lookup fallback] {e}")
            if real_row_idx is None:
                real_row_idx = fallback_r_idx
            range_update = f'E{real_row_idx}:G{real_row_idx}'
            vals = [['used', usr, tm]]
            if not safe_ws_update(ws, range_update, vals, raw=True):
                raise RuntimeError(f"Không thể cập nhật trạng thái mã {code_str} tại {range_update}")

        run_bg_sheet_task(_bg_claim_coupon, chosen_code, target_row_idx, user_display_name, time_str, desc=f"claim_coupon_{chosen_code}")
        return True, chosen_code, remaining_count, category_found
    except Exception as e:
        print(f"Lỗi khi cấp coupon: {e}")
        cat_guess, _ = detect_category(product_name)
        return False, f"Lỗi hệ thống khi cấp phiếu: {e}", 0, cat_guess


# ==================== CÁC HÀM SINH FLEX MESSAGE ====================

def build_category_menu_flex(target_date_str=None):
    tz_vietnam = pytz.timezone('Asia/Ho_Chi_Minh')
    if not target_date_str:
        target_date_str = datetime.now(tz_vietnam).strftime('%d/%m/%Y')

    summary = get_coupons_summary_by_category(target_date_str)

    if not summary:
        return {
            "type": "bubble",
            "size": "mega",
            "header": {
                "type": "box",
                "layout": "vertical",
                "backgroundColor": "#D32F2F",
                "paddingAll": "lg",
                "contents": [
                    {
                        "type": "text",
                        "text": "🎟️ PHIẾU GIẢM GIÁ (GVGS)",
                        "weight": "bold",
                        "size": "md",
                        "color": "#FFFFFF"
                    },
                    {
                        "type": "text",
                        "text": f"📅 Ngày: {target_date_str}",
                        "size": "xs",
                        "color": "#FFCDD2",
                        "margin": "xs"
                    }
                ]
            },
            "body": {
                "type": "box",
                "layout": "vertical",
                "paddingAll": "lg",
                "contents": [
                    {
                        "type": "text",
                        "text": "Hiện tại kho phiếu giảm giá đang trống.\nQuản lý có thể nạp mã bằng lệnh:\n`ADD COUPON:` kèm danh sách mã.",
                        "wrap": True,
                        "size": "sm",
                        "color": "#666666"
                    }
                ]
            }
        }

    CATEGORY_ORDER = [
        'Máy Giặt',
        'Tủ Lạnh',
        'Tủ Đông',
        'Máy lọc nước',
        'Loa Karaoke',
        'Loa Thanh',
        'Tivi',
        'Máy lạnh',
        'Gia dụng',
        'Điện thoại',
        'Khác'
    ]
    sorted_cats = sorted(
        summary.keys(),
        key=lambda c: CATEGORY_ORDER.index(c) if c in CATEGORY_ORDER else 99
    )

    cat_boxes = []
    for cat in sorted_cats:
        info = summary[cat]
        icon = info['icon']
        count = info['count']
        num_prod = len(info['products'])

        cat_row = {
            "type": "box",
            "layout": "horizontal",
            "alignItems": "center",
            "spacing": "md",
            "paddingAll": "md",
            "backgroundColor": "#F8FAFC",
            "cornerRadius": "md",
            "margin": "sm",
            "contents": [
                {
                    "type": "text",
                    "text": icon,
                    "size": "xxl",
                    "flex": 0
                },
                {
                    "type": "box",
                    "layout": "vertical",
                    "flex": 1,
                    "contents": [
                        {
                            "type": "text",
                            "text": f"{cat}",
                            "weight": "bold",
                            "size": "sm",
                            "color": "#0F172A"
                        },
                        {
                            "type": "text",
                            "text": f"Còn {count} phiếu ({num_prod} model)",
                            "size": "xs",
                            "color": "#059669",
                            "weight": "bold",
                            "margin": "xs"
                        }
                    ]
                },
                {
                    "type": "button",
                    "action": {
                        "type": "postback",
                        "label": "Xem mã",
                        "data": build_postback_data({'action': 'view_coupon_cat', 'cat': cat})
                    },
                    "style": "primary",
                    "color": "#0288D1",
                    "height": "sm",
                    "flex": 0,
                    "width": "80px"
                }
            ]
        }
        cat_boxes.append(cat_row)

    flex_content = {
        "type": "bubble",
        "size": "mega",
        "header": {
            "type": "box",
            "layout": "vertical",
            "backgroundColor": "#0288D1",
            "paddingTop": "14px",
            "paddingBottom": "14px",
            "paddingStart": "16px",
            "paddingEnd": "16px",
            "contents": [
                {
                    "type": "text",
                    "text": "🎟️ PHIẾU GIẢM GIÁ (GVGS)",
                    "weight": "bold",
                    "size": "md",
                    "color": "#FFFFFF"
                },
                {
                    "type": "text",
                    "text": f"📦 Kho còn {sum(v['count'] for v in summary.values())} phiếu  |  Bấm 'Xem mã' để chọn model",
                    "size": "xxs",
                    "color": "#B3E5FC",
                    "margin": "xs"
                }
            ]
        },
        "body": {
            "type": "box",
            "layout": "vertical",
            "spacing": "xs",
            "paddingAll": "sm",
            "contents": cat_boxes
        }
    }
    return flex_content


def build_product_list_flex(category, target_date_str=None):
    tz_vietnam = pytz.timezone('Asia/Ho_Chi_Minh')
    if not target_date_str:
        target_date_str = datetime.now(tz_vietnam).strftime('%d/%m/%Y')

    summary = get_coupons_summary_by_category(target_date_str)
    cat_info = None
    target_cat_title = category

    for c_name, c_val in summary.items():
        if c_name.strip().lower() == str(category).strip().lower():
            cat_info = c_val
            target_cat_title = c_name
            break

    _, icon = detect_category(target_cat_title)

    if not cat_info or not cat_info['products']:
        return {
            "type": "bubble",
            "size": "mega",
            "header": {
                "type": "box",
                "layout": "vertical",
                "backgroundColor": "#0288D1",
                "paddingAll": "md",
                "contents": [
                    {
                        "type": "text",
                        "text": f"{icon} PHIẾU GIẢM GIÁ {target_cat_title.upper()}",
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
                "contents": [
                    {
                        "type": "text",
                        "text": f"Đã hết phiếu giảm giá cho ngành hàng {target_cat_title} hôm nay.",
                        "size": "sm",
                        "color": "#666666"
                    }
                ]
            },
            "footer": {
                "type": "box",
                "layout": "vertical",
                "contents": [
                    {
                        "type": "button",
                        "action": {
                            "type": "postback",
                            "label": "🔙 Quay lại danh mục",
                            "data": "action=view_coupon_menu"
                        },
                        "style": "secondary",
                        "height": "sm"
                    }
                ]
            }
        }

    items_list = list(cat_info['products'].items())
    # Tự động chia trang thành carousel nếu ngành hàng có nhiều model (tránh vượt giới hạn 50KB của LINE)
    page_size = 10
    pages = [items_list[i:i + page_size] for i in range(0, len(items_list), page_size)][:10]

    def _make_prod_bubble(page_items, page_idx, total_pages):
        prod_components = []
        for prod_name, count in page_items:
            pk = make_product_key(prod_name)
            pb_data = build_postback_data({
                'action': 'claim_coupon',
                'pk': pk,
                'cat': target_cat_title
            })
            prod_box = {
                "type": "box",
                "layout": "vertical",
                "paddingAll": "sm",
                "margin": "xs",
                "contents": [
                    {
                        "type": "text",
                        "text": prod_name,
                        "weight": "bold",
                        "size": "xs",
                        "wrap": True,
                        "color": "#111111"
                    },
                    {
                        "type": "box",
                        "layout": "horizontal",
                        "alignItems": "center",
                        "spacing": "sm",
                        "marginTop": "xs",
                        "contents": [
                            {
                                "type": "text",
                                "text": f"🟢 Còn {count} phiếu",
                                "size": "xxs",
                                "color": "#059669",
                                "weight": "bold",
                                "flex": 1
                            },
                            {
                                "type": "button",
                                "action": {
                                    "type": "postback",
                                    "label": "🎟️ Lấy mã",
                                    "data": pb_data
                                },
                                "style": "primary",
                                "color": "#00B33C",
                                "height": "sm",
                                "flex": 0,
                                "width": "85px"
                            }
                        ]
                    }
                ]
            }
            prod_components.append(prod_box)
            prod_components.append({"type": "separator"})

        if prod_components and prod_components[-1].get("type") == "separator":
            prod_components.pop()

        page_suffix = f" ({page_idx}/{total_pages})" if total_pages > 1 else ""
        return {
            "type": "bubble",
            "size": "mega",
            "header": {
                "type": "box",
                "layout": "vertical",
                "backgroundColor": "#0288D1",
                "paddingTop": "14px",
                "paddingBottom": "14px",
                "paddingStart": "16px",
                "paddingEnd": "16px",
                "contents": [
                    {
                        "type": "text",
                        "text": f"{icon} PHIẾU GIẢM GIÁ {target_cat_title.upper()}{page_suffix}",
                        "weight": "bold",
                        "size": "md",
                        "color": "#FFFFFF"
                    },
                    {
                        "type": "text",
                        "text": f"📦 Còn {cat_info['count']} phiếu ({len(items_list)} model)  |  Bấm 'Lấy mã' để nhận",
                        "size": "xxs",
                        "color": "#B3E5FC",
                        "margin": "xs"
                    }
                ]
            },
            "body": {
                "type": "box",
                "layout": "vertical",
                "spacing": "xs",
                "paddingAll": "sm",
                "contents": prod_components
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
                            "label": "🔙 Quay lại danh mục",
                            "data": "action=view_coupon_menu"
                        },
                        "style": "secondary",
                        "height": "sm"
                    }
                ]
            }
        }

    bubbles = [_make_prod_bubble(pg, i + 1, len(pages)) for i, pg in enumerate(pages)]
    if len(bubbles) == 1:
        return bubbles[0]
    # Đảm bảo toàn bộ carousel luôn dưới ngưỡng 46KB của LINE
    while len(bubbles) > 1 and len(json.dumps({"type": "carousel", "contents": bubbles}, ensure_ascii=False).encode("utf-8")) > 46000:
        bubbles.pop()
    return {"type": "carousel", "contents": bubbles} if len(bubbles) > 1 else bubbles[0]


def build_claimed_coupon_flex(product_name, coupon_code, remaining_count, user_display_name):
    _, icon = detect_category(product_name)

    flex_content = {
        "type": "bubble",
        "size": "mega",
        "header": {
            "type": "box",
            "layout": "vertical",
            "backgroundColor": "#00884A",
            "paddingTop": "16px",
            "paddingBottom": "16px",
            "paddingStart": "20px",
            "paddingEnd": "20px",
            "contents": [
                {
                    "type": "text",
                    "text": "🎉 LẤY MÃ GIẢM GIÁ THÀNH CÔNG",
                    "weight": "bold",
                    "size": "sm",
                    "color": "#FFFFFF"
                },
                {
                    "type": "text",
                    "text": f"👤 Nhân viên: {user_display_name}",
                    "size": "xs",
                    "color": "#A7F3D0",
                    "margin": "xs"
                }
            ]
        },
        "body": {
            "type": "box",
            "layout": "vertical",
            "spacing": "md",
            "paddingAll": "lg",
            "contents": [
                {
                    "type": "box",
                    "layout": "vertical",
                    "spacing": "xs",
                    "contents": [
                        {
                            "type": "text",
                            "text": "📦 SẢN PHẨM ÁP DỤNG:",
                            "size": "xxs",
                            "color": "#64748B",
                            "weight": "bold"
                        },
                        {
                            "type": "text",
                            "text": f"{icon} {product_name}",
                            "weight": "bold",
                            "size": "sm",
                            "color": "#0F172A",
                            "wrap": True
                        }
                    ]
                },
                {
                    "type": "box",
                    "layout": "vertical",
                    "backgroundColor": "#F0FDF4",
                    "borderColor": "#86EFAC",
                    "borderWidth": "medium",
                    "cornerRadius": "md",
                    "paddingAll": "md",
                    "alignItems": "center",
                    "contents": [
                        {
                            "type": "text",
                            "text": "🎟️ MÃ COUPON CỦA BẠN",
                            "size": "xxs",
                            "color": "#166534",
                            "weight": "bold"
                        },
                        {
                            "type": "text",
                            "text": coupon_code,
                            "weight": "bold",
                            "size": "xl",
                            "color": "#15803D",
                            "margin": "sm"
                        }
                    ]
                },
                {
                    "type": "box",
                    "layout": "vertical",
                    "backgroundColor": "#F8FAFC",
                    "cornerRadius": "md",
                    "paddingAll": "sm",
                    "contents": [
                        {
                            "type": "text",
                            "text": "📉 Đã trừ 1 phiếu khỏi kho chung.",
                            "size": "xs",
                            "color": "#DC2626",
                            "weight": "bold"
                        },
                        {
                            "type": "text",
                            "text": f"🟢 Hiện tại còn lại: {remaining_count} phiếu cho model này.",
                            "size": "xs",
                            "color": "#059669",
                            "weight": "bold",
                            "margin": "xs"
                        }
                    ]
                },
                {
                    "type": "button",
                    "action": {
                        "type": "message",
                        "label": "📋 Dán mã ra khung chat",
                        "text": coupon_code
                    },
                    "style": "primary",
                    "color": "#0288D1",
                    "height": "sm"
                },
                {
                    "type": "text",
                    "text": "👉 Tin nhắn ngay dưới đây CHỈ có mã. Chạm đè vào mã đó để Sao chép (Copy).",
                    "size": "xxs",
                    "color": "#64748B",
                    "wrap": True,
                    "align": "center"
                }
            ]
        },
        "footer": {
            "type": "box",
            "layout": "vertical",
            "spacing": "xs",
            "paddingAll": "sm",
            "contents": [
                {
                    "type": "button",
                    "action": {
                        "type": "postback",
                        "label": "♻️ Bấm nhầm? Trả mã về kho (15p)",
                        "data": build_postback_data({"action": "return_coupon", "code": coupon_code})
                    },
                    "style": "secondary",
                    "height": "sm"
                },
                {
                    "type": "button",
                    "action": {
                        "type": "postback",
                        "label": "🎟️ Xem các phiếu khác",
                        "data": "action=view_coupon_menu"
                    },
                    "style": "link",
                    "height": "sm"
                }
            ]
        }
    }
    return flex_content


def _norm_vi(text):
    s = str(text or '').lower().strip().replace('đ', 'd')
    return ''.join(c for c in unicodedata.normalize('NFD', s) if unicodedata.category(c) != 'Mn')


def return_coupon_to_warehouse(coupon_code, user_display_name, max_minutes=15):
    """Trả mã giảm giá đã lấy nhầm về lại kho (trong vòng max_minutes phút)."""
    code_target = str(coupon_code or '').strip().upper()
    if not code_target:
        return False, "Thiếu mã giảm giá cần trả."

    tz_vietnam = pytz.timezone('Asia/Ho_Chi_Minh')
    now_dt = datetime.now(tz_vietnam)

    try:
        all_values = get_cached_values('coupons', ttl=60, create_headers=COUPON_HEADERS)
        if len(all_values) <= 1:
            return False, "Kho mã hiện đang trống."

        target_row_idx = None
        prod_name = ""
        for idx, row in enumerate(all_values[1:], start=2):
            if len(row) < 5:
                continue
            if str(row[3]).strip().upper() == code_target:
                st = str(row[4]).strip().lower()
                if st == 'available':
                    return False, f"Mã `{code_target}` hiện đã ở trạng thái sẵn dùng trong kho."
                used_at_str = str(row[6]).strip() if len(row) > 6 else ''
                if used_at_str and max_minutes > 0:
                    try:
                        used_dt = tz_vietnam.localize(datetime.strptime(used_at_str, '%H:%M %d/%m/%Y'))
                        diff_mins = (now_dt - used_dt).total_seconds() / 60.0
                        if diff_mins > max_minutes:
                            return False, f"Mã `{code_target}` đã lấy quá {max_minutes} phút (lúc {used_at_str}), không thể tự trả về kho."
                    except Exception:
                        pass
                target_row_idx = idx
                prod_name = str(row[2]).strip()
                break

        if not target_row_idx:
            return False, f"Không tìm thấy mã `{code_target}` trong hệ thống."

        mem_row = all_values[target_row_idx - 1]
        while len(mem_row) < 7:
            mem_row.append('')
        mem_row[4] = 'available'
        mem_row[5] = ''
        mem_row[6] = ''
        set_cached_values('coupons', all_values)

        def _bg_return_coupon(code_str, fallback_idx):
            ws = get_or_create_coupons_worksheet()
            if not ws:
                raise RuntimeError("Không thể kết nối worksheet 'coupons' khi trả mã.")
            real_idx = None
            try:
                col_codes = ws.col_values(4)
                for i1, val in enumerate(col_codes, start=1):
                    if i1 > 1 and str(val).strip().upper() == code_str:
                        real_idx = i1
                        break
            except Exception:
                pass
            if real_idx is None:
                real_idx = fallback_idx
            safe_ws_update(ws, f'E{real_idx}:G{real_idx}', [['available', '', '']], raw=True)

        run_bg_sheet_task(_bg_return_coupon, code_target, target_row_idx, desc=f"return_coupon_{code_target}")
        return True, f"♻️ Đã trả mã `{code_target}` ({prod_name}) về lại kho thành công!"
    except Exception as e:
        print(f"Lỗi khi trả mã coupon: {e}")
        return False, f"Lỗi khi trả mã về kho: {e}"


def search_available_coupons(keyword):
    """Tìm kiếm nhanh các model còn mã trong kho theo từ khóa không dấu."""
    kw_norm = _norm_vi(keyword)
    if not kw_norm:
        return []
    tokens = [t for t in kw_norm.split() if t]
    valid = get_available_coupons_today()
    grouped = {}
    for c in valid:
        prod = c.get('product_name', '')
        cat = c.get('category', 'Khác')
        hay = _norm_vi(f"{cat} {prod}")
        if all(t in hay for t in tokens):
            if prod not in grouped:
                grouped[prod] = {'product_name': prod, 'category': cat, 'count': 0}
            grouped[prod]['count'] += 1
    return sorted(grouped.values(), key=lambda x: (-x['count'], x['product_name']))


def build_coupon_search_flex(keyword):
    """Tạo thẻ kết quả tìm mã nhanh 1 bước (ví dụ `gvgs lg`, `gvgs tivi 55`)."""
    matches = search_available_coupons(keyword)
    if not matches:
        return {
            "type": "bubble",
            "size": "mega",
            "header": {
                "type": "box",
                "layout": "vertical",
                "backgroundColor": "#0288D1",
                "paddingAll": "md",
                "contents": [
                    {"type": "text", "text": f"🔍 TÌM MÃ GVGS: {keyword.upper()}", "weight": "bold", "size": "sm", "color": "#FFFFFF"}
                ]
            },
            "body": {
                "type": "box",
                "layout": "vertical",
                "paddingAll": "md",
                "contents": [
                    {"type": "text", "text": f"Không tìm thấy mã nào trong kho khớp từ khóa '{keyword}'.\nBấm nút bên dưới để xem toàn bộ danh mục kho.", "size": "xs", "color": "#64748B", "wrap": True}
                ]
            },
            "footer": {
                "type": "box",
                "layout": "vertical",
                "paddingAll": "sm",
                "contents": [
                    {
                        "type": "button",
                        "action": {"type": "postback", "label": "🎟️ Xem toàn bộ kho GVGS", "data": "action=view_coupon_menu"},
                        "style": "primary",
                        "color": "#0288D1",
                        "height": "sm"
                    }
                ]
            }
        }

    prod_components = []
    for item in matches[:10]:
        prod_name = item['product_name']
        cat_name = item['category']
        count = item['count']
        pk = make_product_key(prod_name)
        pb_data = build_postback_data({'action': 'claim_coupon', 'pk': pk, 'cat': cat_name})
        prod_components.append({
            "type": "box",
            "layout": "vertical",
            "paddingAll": "sm",
            "margin": "xs",
            "contents": [
                {"type": "text", "text": prod_name, "weight": "bold", "size": "xs", "wrap": True, "color": "#111111"},
                {
                    "type": "box",
                    "layout": "horizontal",
                    "alignItems": "center",
                    "spacing": "sm",
                    "marginTop": "xs",
                    "contents": [
                        {"type": "text", "text": f"🟢 Còn {count} phiếu • {cat_name}", "size": "xxs", "color": "#059669", "weight": "bold", "flex": 1},
                        {
                            "type": "button",
                            "action": {"type": "postback", "label": "🎟️ Lấy mã", "data": pb_data},
                            "style": "primary",
                            "color": "#00B33C",
                            "height": "sm",
                            "flex": 0,
                            "width": "85px"
                        }
                    ]
                }
            ]
        })
        prod_components.append({"type": "separator"})
    if prod_components and prod_components[-1].get("type") == "separator":
        prod_components.pop()

    return {
        "type": "bubble",
        "size": "mega",
        "header": {
            "type": "box",
            "layout": "vertical",
            "backgroundColor": "#0288D1",
            "paddingAll": "md",
            "contents": [
                {"type": "text", "text": f"🔍 KẾT QUẢ MÃ: {keyword.upper()}", "weight": "bold", "size": "sm", "color": "#FFFFFF"},
                {"type": "text", "text": f"Tìm thấy {len(matches)} model còn mã — Bấm 'Lấy mã' ngay", "size": "xxs", "color": "#B3E5FC", "margin": "xs"}
            ]
        },
        "body": {
            "type": "box",
            "layout": "vertical",
            "paddingAll": "sm",
            "contents": prod_components
        },
        "footer": {
            "type": "box",
            "layout": "vertical",
            "paddingAll": "sm",
            "contents": [
                {
                    "type": "button",
                    "action": {"type": "postback", "label": "🔙 Xem toàn bộ danh mục", "data": "action=view_coupon_menu"},
                    "style": "secondary",
                    "height": "sm"
                }
            ]
        }
    }


def build_coupon_audit_flex():
    """Báo cáo kiểm soát kho GVGS cho quản lý: lịch sử lấy mã hôm nay & cảnh báo sắp hết."""
    tz_vietnam = pytz.timezone('Asia/Ho_Chi_Minh')
    today_dmy = datetime.now(tz_vietnam).strftime('%d/%m/%Y')
    all_values = get_cached_values('coupons', ttl=60, create_headers=COUPON_HEADERS)

    avail_by_prod = {}
    used_today = []
    total_avail = 0
    for row in (all_values[1:] if len(all_values) > 1 else []):
        if len(row) < 5:
            continue
        r_prod = str(row[2]).strip()
        r_code = str(row[3]).strip()
        r_st = str(row[4]).strip().lower()
        r_by = str(row[5]).strip() if len(row) > 5 else ''
        r_at = str(row[6]).strip() if len(row) > 6 else ''
        if r_st == 'available' and r_code:
            total_avail += 1
            avail_by_prod[r_prod] = avail_by_prod.get(r_prod, 0) + 1
        elif r_st == 'used' and today_dmy in r_at:
            used_today.append({'prod': r_prod, 'code': r_code, 'by': r_by or 'NV', 'at': r_at.split()[0] if r_at else ''})

    low_stock = sorted([(p, c) for p, c in avail_by_prod.items() if c <= 2], key=lambda x: x[1])

    body = [
        {
            "type": "box",
            "layout": "horizontal",
            "spacing": "sm",
            "contents": [
                {
                    "type": "box", "layout": "vertical", "flex": 1, "backgroundColor": "#F0FDF4", "cornerRadius": "md", "paddingAll": "sm",
                    "contents": [
                        {"type": "text", "text": "🟢 Tồn kho", "size": "xxs", "color": "#166534", "align": "center", "weight": "bold"},
                        {"type": "text", "text": f"{total_avail} mã", "size": "md", "color": "#15803D", "align": "center", "weight": "bold"}
                    ]
                },
                {
                    "type": "box", "layout": "vertical", "flex": 1, "backgroundColor": "#EFF6FF", "cornerRadius": "md", "paddingAll": "sm",
                    "contents": [
                        {"type": "text", "text": "📤 Đã cấp hôm nay", "size": "xxs", "color": "#1E40AF", "align": "center", "weight": "bold"},
                        {"type": "text", "text": f"{len(used_today)} mã", "size": "md", "color": "#1D4ED8", "align": "center", "weight": "bold"}
                    ]
                }
            ]
        }
    ]

    if used_today:
        lines = [f"• {u['at']} | {u['by']} → {u['prod'][:32]} (`{u['code']}`)" for u in used_today[-10:]]
        body.append({
            "type": "box", "layout": "vertical", "backgroundColor": "#F8FAFC", "cornerRadius": "md", "paddingAll": "sm", "margin": "sm",
            "contents": [
                {"type": "text", "text": f"📋 LỊCH SỬ LẤY MÃ HÔM NAY (mới nhất {len(lines)})", "size": "xxs", "weight": "bold", "color": "#0F172A"},
                {"type": "text", "text": "\n".join(lines), "size": "xxs", "color": "#334155", "wrap": True, "margin": "xs"}
            ]
        })
    else:
        body.append({"type": "text", "text": "Hôm nay chưa có nhân viên nào lấy mã.", "size": "xs", "color": "#64748B", "margin": "sm"})

    if low_stock:
        low_lines = [f"• {p[:38]}: còn {c} mã" for p, c in low_stock[:8]]
        body.append({
            "type": "box", "layout": "vertical", "backgroundColor": "#FEF2F2", "borderColor": "#FECACA", "borderWidth": "1px", "cornerRadius": "md", "paddingAll": "sm", "margin": "sm",
            "contents": [
                {"type": "text", "text": f"⚠️ MODEL SẮP HẾT MÃ (≤ 2 mã)", "size": "xxs", "weight": "bold", "color": "#B91C1C"},
                {"type": "text", "text": "\n".join(low_lines), "size": "xxs", "color": "#7F1D1D", "wrap": True, "margin": "xs"}
            ]
        })

    return {
        "type": "bubble",
        "size": "mega",
        "header": {
            "type": "box", "layout": "vertical", "backgroundColor": "#0F766E", "paddingAll": "md",
            "contents": [
                {"type": "text", "text": "📊 KIỂM SOÁT KHO COUPON (GVGS)", "weight": "bold", "size": "sm", "color": "#FFFFFF"},
                {"type": "text", "text": f"📅 Ngày {today_dmy}", "size": "xxs", "color": "#CCFBF1", "margin": "xs"}
            ]
        },
        "body": {"type": "box", "layout": "vertical", "paddingAll": "md", "contents": body}
    }


def get_coupons_flat_for_web():
    """Trả về danh sách model còn mã dạng JSON cho Mini Web-App."""
    summary = get_coupons_summary_by_category()
    items = []
    for cat, info in summary.items():
        for prod_name, cnt in info.get('products', {}).items():
            items.append({
                'category': cat,
                'icon': info.get('icon', '🎟️'),
                'product_name': prod_name,
                'product_key': make_product_key(prod_name),
                'count': cnt
            })
    items.sort(key=lambda x: (x['category'], -x['count'], x['product_name']))
    return items
