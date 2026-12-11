# -*- coding: utf-8 -*-
"""
Giao diện Mini Web-App (LINE LIFF) 5-Tab chuẩn Mobile cho ĐMX Savico Long Biên.
"""

LIFF_HTML_TEMPLATE = """<!DOCTYPE html>
<html lang="vi">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0, maximum-scale=1.0, user-scalable=no" />
  <title>ĐMX Savico • Điều Hành Siêu Thị</title>
  <script src="https://static.line-scdn.net/liff/edge/2/sdk.js"></script>
  <style>
    :root {
      --primary: #0284c7;
      --green: #16a34a;
      --green-bg: #f0fdf4;
      --green-border: #bbf7d0;
      --red: #dc2626;
      --amber: #d97706;
      --purple: #6d28d9;
      --bg: #f1f5f9;
      --card: #ffffff;
      --text: #0f172a;
      --muted: #64748b;
      --border: #e2e8f0;
    }
    * { box-sizing: border-box; margin: 0; padding: 0; font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif; }
    body { background: var(--bg); color: var(--text); padding-bottom: 84px; }
    .topbar {
      background: linear-gradient(135deg, #0284c7, #1e3a8a);
      color: #fff; padding: 12px 14px; position: sticky; top: 0; z-index: 50;
      box-shadow: 0 2px 10px rgba(0,0,0,0.12);
    }
    .topbar-row { display: flex; justify-content: space-between; align-items: center; gap: 8px; }
    .topbar h1 { font-size: 15px; font-weight: 800; letter-spacing: -0.2px; }
    .topbar-sub { font-size: 11px; color: #bae6fd; margin-top: 4px; display: flex; justify-content: space-between; }
    .user-pill {
      background: rgba(255,255,255,0.18); border: 1px solid rgba(255,255,255,0.3);
      color: #fff; border-radius: 999px; padding: 4px 10px; font-size: 11px; font-weight: 600; max-width: 155px;
    }
    .user-pill option { color: #0f172a; background: #fff; }
    .tabs {
      display: flex; background: #fff; border-bottom: 1px solid var(--border);
      position: sticky; top: 58px; z-index: 40; overflow-x: auto;
    }
    .tab-btn {
      flex: 1; min-width: 68px; text-align: center; padding: 10px 4px; font-size: 11px; font-weight: 700;
      color: var(--muted); border: none; background: none; border-bottom: 3px solid transparent; cursor: pointer; white-space: nowrap;
    }
    .tab-btn.active { color: var(--primary); border-bottom-color: var(--primary); background: #f8fafc; }
    .container { max-width: 600px; margin: 0 auto; padding: 10px; }
    .card {
      background: var(--card); border-radius: 12px; padding: 13px; margin-bottom: 10px;
      border: 1px solid var(--border); box-shadow: 0 1px 3px rgba(0,0,0,0.04);
    }
    .card-title { font-size: 13px; font-weight: 800; margin-bottom: 9px; display: flex; justify-content: space-between; align-items: center; gap: 6px; }
    .badge {
      font-size: 11px; font-weight: 700; padding: 2px 8px; border-radius: 999px;
      background: #e0f2fe; color: #0369a1; white-space: nowrap;
    }
    .badge.green { background: #dcfce7; color: #15803d; }
    .badge.red { background: #fee2e2; color: #b91c1c; }
    .badge.amber { background: #fef3c7; color: #b45309; }
    .kpi-grid { display: grid; grid-template-columns: 1fr 1fr; gap: 8px; margin-bottom: 10px; }
    .kpi-box { border-radius: 10px; padding: 10px; color: #fff; text-align: center; }
    .kpi-lbl { font-size: 11px; opacity: 0.9; font-weight: 600; }
    .kpi-val { font-size: 18px; font-weight: 800; margin-top: 2px; }
    .progress-wrap { background: #e2e8f0; height: 8px; border-radius: 999px; overflow: hidden; margin: 6px 0 10px; }
    .progress-bar { background: var(--green); height: 100%; border-radius: 999px; transition: width 0.25s ease; }
    .task-item {
      display: flex; align-items: center; justify-content: space-between; gap: 8px;
      padding: 9px 10px; border-radius: 10px; border: 1px solid var(--border);
      background: #f8fafc; margin-bottom: 7px;
    }
    .task-item.done { background: var(--green-bg); border-color: var(--green-border); }
    .task-info { flex: 1; min-width: 0; }
    .task-name { font-size: 12.5px; font-weight: 700; color: var(--text); word-break: break-word; }
    .task-item.done .task-name { text-decoration: line-through; color: var(--muted); }
    .task-meta { font-size: 11px; color: var(--red); font-weight: 600; margin-top: 2px; }
    .task-done-by { font-size: 11px; color: var(--green); font-weight: 700; margin-top: 2px; }
    .btn {
      border: none; border-radius: 8px; padding: 7px 11px; font-size: 11.5px; font-weight: 700;
      cursor: pointer; white-space: nowrap;
    }
    .btn-primary { background: var(--primary); color: #fff; }
    .btn-green { background: var(--green); color: #fff; }
    .btn-muted { background: #94a3b8; color: #fff; }
    .btn-danger { background: #fee2e2; color: #b91c1c; }
    .btn-amber { background: #fef3c7; color: #b45309; border: 1px solid #fde68a; }
    .shift-switch { display: flex; gap: 6px; margin-bottom: 10px; }
    .shift-switch button {
      flex: 1; padding: 7px; border-radius: 8px; border: 1px solid var(--border);
      background: #f8fafc; font-size: 11.5px; font-weight: 700; color: var(--muted); cursor: pointer;
    }
    .shift-switch button.active { background: var(--primary); color: #fff; border-color: var(--primary); }
    .grid-2 { display: grid; grid-template-columns: 1fr 1fr; gap: 6px; margin-top: 8px; }
    .chip-btn {
      display: flex; align-items: center; justify-content: space-between;
      padding: 7px 8px; border-radius: 8px; border: 1px solid #cbd5e1; background: #fff;
      font-size: 11px; font-weight: 700; color: var(--text); cursor: pointer; text-align: left;
    }
    .chip-btn.done { background: #dcfce7; border-color: #86efac; color: #15803d; cursor: default; }
    textarea, select, input[type="text"] {
      width: 100%; border: 1px solid #cbd5e1; border-radius: 8px; padding: 8px 10px;
      font-size: 13px; margin-bottom: 8px; background: #fff;
    }
    .group-pills { display: flex; flex-wrap: wrap; gap: 5px; margin-bottom: 8px; }
    .pill {
      padding: 5px 9px; border-radius: 999px; font-size: 11px; font-weight: 700;
      border: 1px solid #cbd5e1; background: #f8fafc; cursor: pointer;
    }
    .pill.preset { background: #eff6ff; border-color: #bfdbfe; color: #1d4ed8; }
    .pill.urgent { background: #fef2f2; border-color: #fecaca; color: #dc2626; }
    .roster-grid { display: grid; grid-template-columns: 1fr 1fr; gap: 6px; max-height: 200px; overflow-y: auto; padding: 4px 0; }
    .staff-chk {
      display: flex; align-items: center; gap: 6px; padding: 6px 8px;
      border: 1px solid var(--border); border-radius: 8px; font-size: 11px; font-weight: 600; background: #f8fafc;
    }
    .claimed-banner {
      background: #f0fdf4; border: 2px solid #86efac; border-radius: 10px; padding: 12px;
      margin-bottom: 10px; text-align: center;
    }
    .claimed-code { font-size: 20px; font-weight: 900; color: #15803d; letter-spacing: 1px; margin: 6px 0; }
    .row-line { display: flex; justify-content: space-between; align-items: center; padding: 6px 0; border-bottom: 1px solid #f1f5f9; font-size: 12px; }
    .row-line:last-child { border-bottom: none; }
    .toast {
      position: fixed; bottom: 18px; left: 50%; transform: translateX(-50%);
      background: #0f172a; color: #fff; padding: 9px 16px; border-radius: 999px;
      font-size: 12px; font-weight: 700; display: none; z-index: 100; max-width: 90%; text-align: center;
    }
    pre.sched-box {
      white-space: pre-wrap; font-size: 12px; line-height: 1.5; color: #334155;
      background: #f8fafc; padding: 10px; border-radius: 8px; border: 1px solid var(--border);
    }
  </style>
</head>
<body>
  <div class="topbar">
    <div class="topbar-row">
      <h1>⚡ ĐMX SAVICO • MINI APP</h1>
      <select id="userSelect" class="user-pill" onchange="saveCurrentUser(this.value)">
        <option value="Nhân viên">👤 Chọn tên...</option>
      </select>
    </div>
    <div class="topbar-sub">
      <span id="clockText">Đang tải dữ liệu...</span>
      <span onclick="loadState()" style="cursor:pointer;text-decoration:underline;">🔄 Làm mới</span>
    </div>
  </div>

  <div class="tabs">
    <button class="tab-btn active" onclick="switchTab('overview', this)">📊 Tổng Quan</button>
    <button class="tab-btn" onclick="switchTab('work', this)">📋 Việc</button>
    <button class="tab-btn" onclick="switchTab('assign', this)">➕ Giao & BG</button>
    <button class="tab-btn" onclick="switchTab('coupon', this)">🎟️ Coupon</button>
    <button class="tab-btn" onclick="switchTab('ops', this)">🧹 Khác</button>
  </div>

  <div class="container">
    <!-- TAB 1: TỔNG QUAN -->
    <div id="tab-overview">
      <div class="kpi-grid">
        <div class="kpi-box" style="background:linear-gradient(135deg,#0284c7,#1d4ed8);">
          <div class="kpi-lbl">💰 DTQĐ Hôm nay</div>
          <div id="ov-dt" class="kpi-val">-- Tr</div>
        </div>
        <div class="kpi-box" style="background:linear-gradient(135deg,#0f766e,#16a34a);">
          <div class="kpi-lbl">🎯 Tiến độ ngày</div>
          <div id="ov-ht" class="kpi-val">--%</div>
        </div>
      </div>

      <div class="card">
        <div class="card-title"><span>🔥 Nhóm Thi Đua Sát Đích (75–99% DK)</span></div>
        <div id="ov-near-td" style="font-size:12px;color:var(--muted);">Đang tải...</div>
      </div>

      <div class="card">
        <div class="card-title"><span>🏆 Top 5 Nhân Sự Hôm Nay</span><span id="ov-zero-badge" class="badge red">0 chưa có số</span></div>
        <div id="ov-top-staff" style="font-size:12px;color:var(--muted);">Đang tải...</div>
      </div>

      <div class="card">
        <div class="card-title"><span>📋 Nhịp Vận Hành Hôm Nay</span></div>
        <div id="ov-ops-summary" style="font-size:12px;line-height:1.7;"></div>
      </div>
    </div>

    <!-- TAB 2: CÔNG VIỆC -->
    <div id="tab-work" style="display:none;">
      <div class="card">
        <div class="shift-switch">
          <button id="btn-shift-sang" onclick="changeShift('sang')">☀️ Ca Sáng</button>
          <button id="btn-shift-chieu" onclick="changeShift('chieu')">🌙 Ca Chiều</button>
          <button id="btn-shift-vs" onclick="changeShift('vs')">📸 Hình Ảnh 10h</button>
        </div>
        <div class="card-title">
          <span>📦 Checklist Kho & Vận Hành</span>
          <span id="shift-badge" class="badge">0/0</span>
        </div>
        <div class="progress-wrap"><div id="shift-progress" class="progress-bar" style="width:0%"></div></div>
        <div id="shift-tasks-list"></div>
      </div>

      <div class="card">
        <div class="card-title">
          <span>📌 Công Việc Giao Thêm Hôm Nay</span>
          <span id="adhoc-badge" class="badge">0/0</span>
        </div>
        <div class="progress-wrap"><div id="adhoc-progress" class="progress-bar" style="width:0%"></div></div>
        <div id="adhoc-tasks-list"></div>
      </div>
    </div>

    <!-- TAB 3: GIAO VIỆC, BÀN GIAO CA & BÁO LỖI -->
    <div id="tab-assign" style="display:none;">
      <div class="card">
        <div class="card-title"><span>🚀 Giao Việc Nhanh (Chọn Mẫu 1 Chạm)</span></div>
        <div class="group-pills">
          <span class="pill urgent" onclick="prependUrgent()">🔥 Gắn [GẤP]</span>
          <span class="pill preset" onclick="usePreset('Thay bảng giá khuyến mãi toàn siêu thị')">🏷️ Thay bảng giá</span>
          <span class="pill preset" onclick="usePreset('Kiểm tra trưng bày & vệ sinh quầy kệ')">✨ Kiểm tra trưng bày</span>
          <span class="pill preset" onclick="usePreset('Kiểm kê phụ kiện & sắp xếp kho')">📦 Kiểm kê kho</span>
          <span class="pill preset" onclick="usePreset('Đẩy đơn tồn giao lắp hôm nay')">🚚 Đẩy đơn tồn</span>
          <span class="pill preset" onclick="usePreset('Chụp ảnh trưng bày gửi nhóm trước 10h')">📸 Ảnh trước 10h</span>
        </div>
        <textarea id="assignTaskInput" rows="3" placeholder="Chọn mẫu nhanh ở trên hoặc tự gõ nội dung việc (mỗi dòng 1 việc)..."></textarea>

        <div class="group-pills">
          <span class="pill" onclick="selectRosterGroup('ALL')">👥 @All</span>
          <span class="pill" onclick="selectRosterGroup('NV')">👨‍💼 @NV</span>
          <span class="pill" onclick="selectRosterGroup('PG')">👩‍💼 @PG</span>
          <span class="pill" onclick="selectRosterGroup('QL+TC')">⭐ @QL+TC</span>
          <span class="pill" onclick="selectRosterGroup('NONE')">✖ Bỏ chọn</span>
        </div>
        <div id="rosterCheckboxes" class="roster-grid"></div>

        <div style="display:flex;gap:8px;margin-top:10px;">
          <button class="btn btn-primary" style="flex:2;padding:10px;" onclick="submitAssignTask()">🚀 Giao Việc Ngay</button>
          <button class="btn btn-danger" style="flex:1;padding:10px;" onclick="cancelLatestTask()">🗑 Hủy việc cuối</button>
        </div>
      </div>

      <div class="card">
        <div class="card-title"><span>📝 Sổ Bàn Giao Ca</span><span id="ho-badge" class="badge">0</span></div>
        <div style="display:flex;gap:6px;margin-bottom:8px;">
          <input id="handoverInput" type="text" placeholder="Ví dụ: Khách anh Hùng hẹn 16h lấy máy giặt..." style="margin-bottom:0;" />
          <button class="btn btn-primary" onclick="submitHandover()">Ghi</button>
        </div>
        <div id="handover-list"></div>
      </div>

      <div class="card">
        <div class="card-title"><span>🛠️ Sổ Báo Lỗi Quầy Kệ / Máy Demo</span><span id="iss-badge" class="badge red">0</span></div>
        <div style="display:flex;gap:6px;margin-bottom:8px;">
          <input id="issueInput" type="text" placeholder="Ví dụ: Đèn quầy Tivi nhấp nháy, tem giá máy lạnh sai..." style="margin-bottom:0;" />
          <button class="btn btn-danger" onclick="submitIssue()">Báo lỗi</button>
        </div>
        <div id="issue-list"></div>
      </div>
    </div>

    <!-- TAB 4: KHO COUPON GVGS -->
    <div id="tab-coupon" style="display:none;">
      <div id="claimedBox" class="claimed-banner" style="display:none;">
        <div style="font-size:11px;font-weight:700;color:#166534;">🎉 MÃ COUPON BẠN VỪA LẤY</div>
        <div id="claimedProd" style="font-size:12px;font-weight:700;color:#0f172a;margin-top:3px;"></div>
        <div id="claimedCode" class="claimed-code"></div>
        <div style="display:flex;gap:8px;justify-content:center;margin-top:8px;">
          <button class="btn btn-primary" onclick="copyClaimedCode()">📋 Copy mã</button>
          <button class="btn btn-amber" onclick="returnClaimedCode()">♻️ Trả lại kho (15p)</button>
        </div>
      </div>

      <div class="card">
        <div class="card-title"><span>🎟️ Kho Phiếu Giảm Giá (GVGS)</span><span id="coupon-badge" class="badge green">0 mã</span></div>
        <input id="couponSearch" type="text" placeholder="🔍 Gõ tên hãng hoặc model (vd: lg, tivi 55, tủ lạnh)..." oninput="renderCoupons()" />
        <div id="coupon-list"></div>
      </div>
    </div>

    <!-- TAB 5: VỆ SINH, ĂN CA, LỊCH & CTKM -->
    <div id="tab-ops" style="display:none;">
      <div class="card">
        <div class="card-title"><span id="vesinh-title">🧹 Phân Công Vệ Sinh</span><span id="vesinh-badge" class="badge">0/0</span></div>
        <div id="vesinh-list"></div>
      </div>

      <div class="card">
        <div class="card-title"><span id="meal-title">🍱 Điểm Danh Ăn Ca</span><span id="meal-badge" class="badge">0/0</span></div>
        <div id="meal-list" class="grid-2"></div>
      </div>

      <div class="card">
        <div class="card-title"><span>📢 Tra Cứu Nhanh CTKM & Chính Sách</span></div>
        <div id="notes-list" style="margin-bottom:8px;"></div>
        <input id="noteTitle" type="text" placeholder="Tiêu đề CTKM (vd: Trả góp 0% Tivi)..." />
        <textarea id="noteContent" rows="2" placeholder="Nội dung tóm tắt..."></textarea>
        <button class="btn btn-primary" style="width:100%;" onclick="submitNote()">➕ Lưu ghi chú CTKM</button>
      </div>

      <div class="card">
        <div class="card-title"><span>👨‍💼 Lịch Nhân Viên Hôm Nay</span></div>
        <pre id="sched-nv" class="sched-box">Đang tải...</pre>
      </div>
      <div class="card">
        <div class="card-title"><span>👩‍💼 Lịch PG Hôm Nay</span></div>
        <pre id="sched-pg" class="sched-box">Đang tải...</pre>
      </div>
    </div>
  </div>

  <div id="toast" class="toast"></div>

  <script>
    const LIFF_ID = "__LIFF_ID__";
    const urlParams = new URLSearchParams(window.location.search);
    const GROUP_ID = urlParams.get('group_id') || "__DEFAULT_GID__";
    const ACCESS_KEY = urlParams.get('k') || "__ACCESS_KEY__";
    let currentShift = "";
    let allCoupons = [];
    let lastClaimedCode = "";

    function showToast(msg) {
      const el = document.getElementById('toast');
      el.textContent = msg;
      el.style.display = 'block';
      setTimeout(() => { el.style.display = 'none'; }, 2500);
    }

    function getCurrentUser() {
      return localStorage.getItem('dmx_user_name') || document.getElementById('userSelect').value || 'Nhân viên';
    }

    function saveCurrentUser(val) {
      if (val) localStorage.setItem('dmx_user_name', val);
    }

    function normVi(s) {
      return (s || '').toLowerCase().replace(/đ/g, 'd').normalize('NFD').replace(/[\\u0300-\\u036f]/g, '');
    }

    function switchTab(tab, btn) {
      ['overview', 'work', 'assign', 'coupon', 'ops'].forEach(t => {
        document.getElementById('tab-' + t).style.display = (t === tab) ? 'block' : 'none';
      });
      document.querySelectorAll('.tab-btn').forEach(b => b.classList.remove('active'));
      if (btn) btn.classList.add('active');
    }

    function changeShift(s) { currentShift = s; loadState(); }

    async function initLiffIfAvailable() {
      if (!LIFF_ID) return;
      try {
        await liff.init({ liffId: LIFF_ID });
        if (liff.isLoggedIn()) {
          const prof = await liff.getProfile();
          if (prof && prof.displayName) saveCurrentUser(prof.displayName);
        }
      } catch (e) {}
    }

    async function loadState() {
      try {
        const qs = new URLSearchParams({ group_id: GROUP_ID, k: ACCESS_KEY });
        if (currentShift) qs.set('shift', currentShift);
        const res = await fetch('/api/liff/state?' + qs.toString(), { headers: { 'X-Admin-Key': ACCESS_KEY } });
        const data = await res.json();
        if (!data.ok) return;
        currentShift = data.current_shift;
        allCoupons = data.coupons || [];
        renderAll(data);
      } catch (e) {}
    }

    function renderAll(data) {
      document.getElementById('clockText').textContent = data.day_of_week + ' • ' + data.now_str;
      ['sang', 'chieu', 'vs'].forEach(s => {
        const b = document.getElementById('btn-shift-' + s);
        if (b) b.classList.toggle('active', s === data.current_shift);
      });

      // Populate user selector
      const allStaff = [];
      ['NV', 'PG', 'QL+TC'].forEach(g => {
        (data.roster[g] || []).forEach(n => { if (!allStaff.includes(n)) allStaff.push(n); });
      });
      const sel = document.getElementById('userSelect');
      const savedUser = localStorage.getItem('dmx_user_name');
      if (sel.options.length <= 1 && allStaff.length > 0) {
        allStaff.forEach(n => {
          const opt = document.createElement('option');
          opt.value = n; opt.textContent = '👤 ' + n;
          sel.appendChild(opt);
        });
        if (savedUser) sel.value = savedUser;
      }

      // TAB 1: Overview
      const snap = data.rt_snapshot || {};
      document.getElementById('ov-dt').textContent = Math.round(snap.rt_total || 0).toLocaleString() + ' Tr';
      document.getElementById('ov-ht').textContent = Math.round((snap.ht_today || 0) * 100) + '%';
      const nearTd = snap.near_target_td || [];
      document.getElementById('ov-near-td').innerHTML = nearTd.length
        ? nearTd.map(t => `<div class="row-line"><span><b>${t.name}</b> ${t.unit_tag}</span><span style="color:#b45309;font-weight:700;">${Math.round(t.ht_dk*100)}% DK • cần ${t.mt_ngay} ${t.unit}/ng</span></div>`).join('')
        : '<div style="color:#15803d;font-weight:600;">✅ Không có nhóm nào mấp mé 75–99% cần kéo gấp.</div>';

      const topSt = snap.top_staff || [];
      document.getElementById('ov-zero-badge').textContent = (snap.zero_staff_count || 0) + ' chưa có số';
      document.getElementById('ov-top-staff').innerHTML = topSt.length
        ? topSt.map((s, i) => `<div class="row-line"><span>${['🥇','🥈','🥉','4.','5.'][i]} <b>${s.name}</b></span><span style="color:#0284c7;font-weight:700;">${Math.round(s.dt)} Tr (${Math.round(s.ht*100)}%)</span></div>`).join('')
        : 'Chưa có phát sinh doanh thu hôm nay.';

      // Shift tasks
      const stList = document.getElementById('shift-tasks-list');
      stList.innerHTML = '';
      let stDone = 0;
      (data.shift_tasks || []).forEach(t => {
        const isDone = t.status === 'complete';
        if (isDone) stDone++;
        const div = document.createElement('div');
        div.className = 'task-item' + (isDone ? ' done' : '');
        div.innerHTML = `
          <div class="task-info">
            <div class="task-name">${isDone ? '✅' : t.icon} ${t.name}</div>
            <div class="task-meta">⏰ Hạn: ${t.time}</div>
            ${isDone && t.user_name ? `<div class="task-done-by">✓ ${t.user_name}</div>` : ''}
          </div>
          <button class="btn ${isDone ? 'btn-muted' : 'btn-primary'}"
            ${isDone ? 'disabled style="opacity:0.75;cursor:default;"' : `onclick="toggleShiftTask('${t.id}', 'complete')"`}>
            ${isDone ? '✓ Đã xong' : 'Hoàn tất'}
          </button>`;
        stList.appendChild(div);
      });
      const stTotal = (data.shift_tasks || []).length;
      const stPct = stTotal ? Math.round((stDone / stTotal) * 100) : 0;
      document.getElementById('shift-badge').textContent = `${stDone}/${stTotal} (${stPct}%)`;
      document.getElementById('shift-progress').style.width = stPct + '%';

      // Adhoc tasks
      const adhocWrap = document.getElementById('adhoc-tasks-list');
      adhocWrap.innerHTML = '';
      const rawAdhoc = data.adhoc_tasks || [];
      let adDone = 0;
      rawAdhoc.forEach(r => { if (r.status === 'complete') adDone++; });
      const adTotal = rawAdhoc.length;
      const adPct = adTotal ? Math.round((adDone / adTotal) * 100) : 0;
      document.getElementById('adhoc-badge').textContent = `${adDone}/${adTotal} (${adPct}%)`;
      document.getElementById('adhoc-progress').style.width = adPct + '%';

      if (rawAdhoc.length === 0) {
        adhocWrap.innerHTML = '<div style="font-size:12px;color:var(--muted);text-align:center;padding:10px;">Hôm nay chưa có công việc giao thêm nào.</div>';
      } else {
        const groups = [], map = {};
        const extractToken = (tid) => {
          const parts = String(tid || '').split('_');
          return (parts.length >= 3 && (parts[0] === 'all' || parts[0] === 'multi')) ? parts[1] : String(tid || '');
        };
        rawAdhoc.forEach(r => {
          const tok = extractToken(r.task_id);
          const lead = String(r.task_name || '').includes(' | ') ? String(r.task_name).split(' | ')[0].trim() : String(r.task_name || '');
          const gKey = tok + '::' + lead;
          if (!(gKey in map)) { map[gKey] = groups.length; groups.push({ token: tok, title: lead, created_at: r.created_at, items: [] }); }
          groups[map[gKey]].items.push(r);
        });
        groups.forEach((g, idx) => {
          const gDone = g.items.filter(i => i.status === 'complete').length;
          const box = document.createElement('div');
          box.className = 'task-item' + (gDone === g.items.length ? ' done' : '');
          box.style.flexDirection = 'column'; box.style.alignItems = 'stretch';
          const safeTitle = String(g.title || '').replace(/'/g, "\\'");
          let chipsHtml = '<div class="grid-2">';
          g.items.forEach(item => {
            const comp = item.status === 'complete';
            const timeLabel = comp && item.completed_at ? ` • ${item.completed_at}` : '';
            const subLabel = String(item.task_name || '').includes(' | ') ? `<b style="color:#0284c7;">${String(item.task_name).split(' | ').slice(1).join(' | ')}:</b> ` : '';
            const safeAssignee = String(item.assignee || '').replace(/'/g, "\\'");
            chipsHtml += `<div style="display:flex;gap:4px;align-items:stretch;">`
              + `<button class="chip-btn ${comp ? 'done' : ''}" style="flex:1;min-width:0;" ${comp ? 'disabled' : `onclick="toggleAdhocTask('${item.task_id}', 'complete')"`}><span>${comp ? '✓' : '⏳'} ${subLabel}${item.assignee}${timeLabel}</span></button>`
              + `<button title="Xoá riêng lượt này" onclick="deleteAdhocRow('${item.task_id}', '${safeAssignee}')" style="border:1px solid #fecaca;background:#fef2f2;color:#dc2626;border-radius:8px;padding:0 7px;font-size:11px;font-weight:700;cursor:pointer;">✕</button>`
              + `</div>`;
          });
          chipsHtml += '</div>';
          box.innerHTML = `<div style="display:flex;justify-content:space-between;align-items:center;gap:6px;">`
            + `<div class="task-name" style="flex:1;">${idx + 1}. ${g.title}</div>`
            + `<span class="badge ${gDone === g.items.length ? 'green' : ''}">${gDone}/${g.items.length}</span>`
            + `<button onclick="deleteAdhocGroup('${g.token}', '${safeTitle}')" style="border:1px solid #fecaca;background:#fef2f2;color:#dc2626;border-radius:8px;padding:3px 8px;font-size:11px;font-weight:700;cursor:pointer;">🗑️ Xoá</button>`
            + `</div>`
            + `<div style="font-size:11px;color:var(--muted);margin-top:2px;">🕒 Giao lúc: ${g.created_at || '--:--'} • Mã: <b>${g.token}</b></div>`
            + chipsHtml;
          adhocWrap.appendChild(box);
        });
      }

      // Overview ops summary
      const vsList = data.vesinh_list || [];
      const vsDone = vsList.filter(v => v.status === 'done').length;
      const hos = data.handovers || [];
      const isss = data.issues || [];
      document.getElementById('ov-ops-summary').innerHTML = `
        <div>• Checklist kho: <b>${stDone}/${stTotal}</b> xong</div>
        <div>• Việc giao thêm: <b>${adDone}/${adTotal}</b> lượt xong</div>
        <div>• Vệ sinh ca: <b>${vsDone}/${vsList.length}</b> xong</div>
        <div>• Bàn giao ca đang mở: <b style="color:#6d28d9;">${hos.length}</b> • Lỗi quầy kệ: <b style="color:#dc2626;">${isss.length}</b></div>`;

      // Roster checkboxes
      const rBox = document.getElementById('rosterCheckboxes');
      if (rBox.children.length === 0 && allStaff.length > 0) {
        ['NV', 'PG', 'QL+TC'].forEach(grp => {
          (data.roster[grp] || []).forEach(nm => {
            const lbl = document.createElement('label');
            lbl.className = 'staff-chk';
            lbl.innerHTML = `<input type="checkbox" class="chk-staff" data-group="${grp}" value="${nm}" /> <span>[${grp}] ${nm}</span>`;
            rBox.appendChild(lbl);
          });
        });
      }

      // Handovers & Issues
      document.getElementById('ho-badge').textContent = hos.length;
      document.getElementById('handover-list').innerHTML = hos.length
        ? hos.map(h => `<div class="task-item"><div class="task-info"><div class="task-name">${h.content}</div><div style="font-size:10.5px;color:var(--muted);">👤 ${h.created_by} • ${h.created_at}</div></div><button class="btn btn-green" onclick="resolveHandover('${h.id}')">✓ Xong</button></div>`).join('')
        : '<div style="font-size:12px;color:var(--muted);">Không có bàn giao ca tồn đọng.</div>';

      document.getElementById('iss-badge').textContent = isss.length;
      document.getElementById('issue-list').innerHTML = isss.length
        ? isss.map(it => `<div class="task-item"><div class="task-info"><div class="task-name">${it.content}</div><div style="font-size:10.5px;color:var(--muted);">👤 ${it.created_by} • ${it.created_at}</div></div><button class="btn btn-green" onclick="resolveIssue('${it.id}')">✓ Đã sửa</button></div>`).join('')
        : '<div style="font-size:12px;color:var(--muted);">Không có lỗi quầy kệ nào.</div>';

      // Coupons
      renderCoupons();

      // Vesinh & Meal
      const vsWrap = document.getElementById('vesinh-list');
      vsWrap.innerHTML = '';
      vsList.forEach(v => {
        const isDone = v.status === 'done';
        const d = document.createElement('div');
        d.className = 'task-item' + (isDone ? ' done' : '');
        d.innerHTML = `<div class="task-info"><div class="task-name">[${v.type}] ${v.name}</div><div style="font-size:11px;color:var(--muted);margin-top:2px;">📍 ${v.zone}</div>${isDone ? `<div class="task-done-by">✅ Xong lúc ${v.time_clicked}</div>` : ''}</div><button class="btn ${isDone ? 'btn-muted' : 'btn-primary'}" ${isDone ? 'disabled style="opacity:0.75;cursor:default;"' : `onclick="toggleVesinh('${data.vesinh_session}', '${v.name}', 'done')"`}>${isDone ? '✓ Đã xong' : 'Hoàn tất'}</button>`;
        vsWrap.appendChild(d);
      });
      document.getElementById('vesinh-badge').textContent = `${vsDone}/${vsList.length}`;

      const mealWrap = document.getElementById('meal-list');
      mealWrap.innerHTML = '';
      const mList = data.meal_list || [];
      let mDone = 0;
      mList.forEach(m => {
        const isDone = m.status === 'done';
        if (isDone) mDone++;
        const btn = document.createElement('button');
        btn.className = 'chip-btn' + (isDone ? ' done' : '');
        if (isDone) { btn.disabled = true; } else { btn.onclick = () => toggleMeal(data.meal_session, m.name, 'done'); }
        btn.innerHTML = `<span>${isDone ? '🟢' : '🍲'} ${m.name}</span><span>${m.time_clicked || ''}</span>`;
        mealWrap.appendChild(btn);
      });
      document.getElementById('meal-badge').textContent = `${mDone}/${mList.length}`;

      // Notes / CTKM
      const notes = data.notes || [];
      document.getElementById('notes-list').innerHTML = notes.length
        ? notes.map(n => `<div class="task-item" style="flex-direction:column;align-items:flex-start;background:#fff7ed;border-color:#fed7aa;"><div class="task-name" style="color:#c2410c;">📌 ${n.title}</div><div style="font-size:12px;color:#1e293b;margin-top:3px;white-space:pre-wrap;">${n.content}</div><div style="font-size:10px;color:#94a3b8;margin-top:3px;">${n.updated_at} • ${n.updated_by}</div></div>`).join('')
        : '<div style="font-size:12px;color:var(--muted);">Chưa có ghi chú CTKM nào.</div>';

      document.getElementById('sched-nv').textContent = (data.today_schedule && data.today_schedule.employee) || 'Chưa có dữ liệu';
      document.getElementById('sched-pg').textContent = (data.today_schedule && data.today_schedule.pg) || 'Chưa có dữ liệu';
    }

    function renderCoupons() {
      const q = normVi(document.getElementById('couponSearch').value || '');
      const tokens = q.split(/\\s+/).filter(Boolean);
      const filtered = allCoupons.filter(c => {
        if (!tokens.length) return true;
        const hay = normVi(c.category + ' ' + c.product_name);
        return tokens.every(t => hay.includes(t));
      });
      const tot = filtered.reduce((s, c) => s + (c.count || 0), 0);
      document.getElementById('coupon-badge').textContent = `${tot} mã (${filtered.length} model)`;
      const wrap = document.getElementById('coupon-list');
      if (!filtered.length) {
        wrap.innerHTML = '<div style="font-size:12px;color:var(--muted);text-align:center;padding:12px;">Không tìm thấy mã giảm giá phù hợp.</div>';
        return;
      }
      wrap.innerHTML = filtered.slice(0, 60).map(c => `
        <div class="task-item">
          <div class="task-info">
            <div class="task-name">${c.icon} ${c.product_name}</div>
            <div style="font-size:11px;color:#059669;font-weight:700;margin-top:2px;">🟢 Còn ${c.count} phiếu • ${c.category}</div>
          </div>
          <button class="btn btn-green" onclick="claimCoupon('${c.product_key}')">🎟️ Lấy mã</button>
        </div>`).join('');
    }

    function usePreset(text) {
      const el = document.getElementById('assignTaskInput');
      el.value = el.value.trim() ? (el.value.trim() + '\\n' + text) : text;
    }
    function prependUrgent() {
      const el = document.getElementById('assignTaskInput');
      if (!el.value.trim().startsWith('[GẤP]')) el.value = '[GẤP] ' + el.value.trim();
    }
    function selectRosterGroup(grp) {
      document.querySelectorAll('.chk-staff').forEach(chk => {
        if (grp === 'ALL') chk.checked = true;
        else if (grp === 'NONE') chk.checked = false;
        else chk.checked = (chk.getAttribute('data-group') === grp);
      });
    }

    async function postJson(url, payload) {
      const res = await fetch(url, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json', 'X-Admin-Key': ACCESS_KEY },
        body: JSON.stringify(Object.assign({}, payload, { k: ACCESS_KEY }))
      });
      return res.json();
    }

    async function toggleShiftTask(taskId, targetStatus) {
      await postJson('/api/liff/toggle-shift-task', { group_id: GROUP_ID, task_id: taskId, shift: currentShift, target_status: targetStatus, user_name: getCurrentUser() });
      showToast('✅ Đã đánh dấu hoàn tất!'); loadState();
    }
    async function toggleAdhocTask(taskId, targetStatus) {
      await postJson('/api/liff/toggle-adhoc-task', { group_id: GROUP_ID, task_id: taskId, target_status: targetStatus, user_name: getCurrentUser() });
      showToast('✅ Đã hoàn tất công việc!'); loadState();
    }
    async function submitAssignTask() {
      const title = document.getElementById('assignTaskInput').value.trim();
      const selected = Array.from(document.querySelectorAll('.chk-staff:checked')).map(c => c.value);
      if (!title) { showToast('⚠️ Vui lòng nhập nội dung việc!'); return; }
      if (!selected.length) { showToast('⚠️ Vui lòng chọn người nhận việc!'); return; }
      const out = await postJson('/api/liff/assign-task', { group_id: GROUP_ID, task_title: title, assignees: selected });
      if (out.ok) { document.getElementById('assignTaskInput').value = ''; showToast(`🚀 Đã giao việc (${out.count} mục)!`); switchTab('work', document.querySelectorAll('.tab-btn')[1]); loadState(); }
      else showToast('❌ ' + (out.error || 'Lỗi giao việc'));
    }
    async function cancelLatestTask() {
      if (!confirm('Xoá đợt giao việc gần nhất trong hôm nay?')) return;
      const out = await postJson('/api/liff/cancel-latest-task', { group_id: GROUP_ID });
      showToast(out.ok ? `🗑️ Đã xoá (${out.removed} mục)!` : '⚠️ ' + (out.error || 'Không có việc để xoá'));
      if (out.ok) loadState();
    }
    async function deleteAdhocGroup(token, title) {
      if (!confirm(`Xoá toàn bộ việc "${title}" (Mã: ${token})?`)) return;
      const out = await postJson('/api/liff/delete-adhoc-task', { group_id: GROUP_ID, token });
      showToast(out.ok ? `🗑️ Đã xoá "${title}" (${out.removed} lượt)!` : '⚠️ ' + (out.error || 'Không xoá được việc'));
      if (out.ok) loadState();
    }
    async function deleteAdhocRow(taskId, assignee) {
      if (!confirm(`Xoá riêng lượt giao cho "${assignee}"?`)) return;
      const out = await postJson('/api/liff/delete-adhoc-task', { group_id: GROUP_ID, task_id: taskId });
      showToast(out.ok ? `🗑️ Đã bỏ "${assignee}" khỏi đầu việc!` : '⚠️ ' + (out.error || 'Không xoá được'));
      if (out.ok) loadState();
    }
    async function submitHandover() {
      const content = document.getElementById('handoverInput').value.trim();
      if (!content) return;
      const out = await postJson('/api/liff/add-handover', { group_id: GROUP_ID, user_name: getCurrentUser(), content });
      if (out.ok) { document.getElementById('handoverInput').value = ''; showToast('📝 Đã ghi bàn giao ca!'); loadState(); }
    }
    async function resolveHandover(id) {
      await postJson('/api/liff/resolve-handover', { id, user_name: getCurrentUser() });
      showToast('✅ Đã xử lý bàn giao!'); loadState();
    }
    async function submitIssue() {
      const content = document.getElementById('issueInput').value.trim();
      if (!content) return;
      const out = await postJson('/api/liff/add-issue', { group_id: GROUP_ID, user_name: getCurrentUser(), content });
      if (out.ok) { document.getElementById('issueInput').value = ''; showToast('🛠️ Đã ghi nhận lỗi quầy!'); loadState(); }
    }
    async function resolveIssue(id) {
      await postJson('/api/liff/resolve-issue', { id, user_name: getCurrentUser() });
      showToast('✅ Đã xử lý xong lỗi!'); loadState();
    }
    async function claimCoupon(pk) {
      const out = await postJson('/api/liff/claim-coupon', { pk, user_name: getCurrentUser() });
      if (out.ok) {
        lastClaimedCode = out.code;
        document.getElementById('claimedProd').textContent = out.product_name;
        document.getElementById('claimedCode').textContent = out.code;
        document.getElementById('claimedBox').style.display = 'block';
        showToast('🎉 Đã lấy mã: ' + out.code);
        loadState();
      } else {
        showToast('⚠️ ' + (out.error || 'Không lấy được mã'));
      }
    }
    function copyClaimedCode() {
      if (!lastClaimedCode) return;
      navigator.clipboard && navigator.clipboard.writeText(lastClaimedCode);
      showToast('📋 Đã copy mã: ' + lastClaimedCode);
    }
    async function returnClaimedCode() {
      if (!lastClaimedCode) return;
      const out = await postJson('/api/liff/return-coupon', { code: lastClaimedCode, user_name: getCurrentUser() });
      showToast(out.message || (out.ok ? '♻️ Đã trả mã về kho!' : '⚠️ Không thể trả mã'));
      if (out.ok) { document.getElementById('claimedBox').style.display = 'none'; lastClaimedCode = ''; loadState(); }
    }
    async function submitNote() {
      const title = document.getElementById('noteTitle').value.trim();
      const content = document.getElementById('noteContent').value.trim();
      if (!title || !content) { showToast('⚠️ Nhập đủ tiêu đề và nội dung!'); return; }
      const out = await postJson('/api/liff/add-note', { title, content, user_name: getCurrentUser() });
      if (out.ok) { document.getElementById('noteTitle').value = ''; document.getElementById('noteContent').value = ''; showToast('📢 Đã lưu CTKM!'); loadState(); }
    }
    async function toggleMeal(session, name, targetStatus) {
      await postJson('/api/liff/toggle-meal', { group_id: GROUP_ID, session, name, user_name: getCurrentUser(), target_status: targetStatus });
      showToast('🍱 Đã điểm danh ăn!'); loadState();
    }
    async function toggleVesinh(session, name, targetStatus) {
      await postJson('/api/liff/toggle-vesinh', { group_id: GROUP_ID, session, name, user_name: getCurrentUser(), target_status: targetStatus });
      showToast('🧹 Đã hoàn tất vệ sinh!'); loadState();
    }

    initLiffIfAvailable().then(loadState);
  </script>
</body>
</html>
"""


def render_liff_html(liff_id="", default_gid="", access_key=""):
    return (
        LIFF_HTML_TEMPLATE
        .replace("__LIFF_ID__", str(liff_id or ""))
        .replace("__DEFAULT_GID__", str(default_gid or ""))
        .replace("__ACCESS_KEY__", str(access_key or ""))
    )
