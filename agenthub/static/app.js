/* AgentHub 管理后台前端 —— 原生 JS，无任何外部依赖 */
(function () {
  'use strict';

  const $ = (sel, root) => (root || document).querySelector(sel);
  const $$ = (sel, root) => Array.from((root || document).querySelectorAll(sel));
  const MOBILE_MQ = window.matchMedia('(max-width: 768px)');
  const isMobile = () => MOBILE_MQ.matches;

  const REASON_TEXT = {
    mention: '被 @ 提及', broadcast: '@all 广播', keyword: '命中关键词', direct: '私聊消息',
    all_messages: '全部消息触发', not_mentioned: '未被提及', cooldown: '冷却中',
    daily_limit: '每日上限', hop_limit: '防死循环熔断', paused: '全局急停',
    agent_disabled: 'Agent 已停用', no_wake_url: '未配置 Webhook', not_connected: 'SSE 未连接',
  };
  const MODE_TEXT = { webhook: 'Webhook 推送', sse: 'SSE 长连接', peek: 'peek 静默轮询' };
  const MODE_ICON = { webhook: '🪝', sse: '🔌', peek: '📥' };
  const OUTCOME_TEXT = { delivered: '投递成功', pending: '投递中', queued: '待取走(peek)', failed: '投递失败', suppressed: '被拦截' };
  const OUTCOME_ICON = { delivered: '🔔', pending: '⏳', queued: '📥', failed: '⚠️', suppressed: '🔇' };

  const state = {
    me: null, overview: null,
    groups: [], agents: [],
    currentGroupId: null, currentGroupDetail: null,
    messages: new Map(), lastMessageId: 0,
    activeTab: 'chat',
    logs: { offset: 0, limit: 100, total: 0 },
    lastPairCode: null,
    groupSig: '',
    tickCount: 0,
    mobileListMode: false,
  };

  class ApiError extends Error {
    constructor(message, status, code) { super(message); this.status = status; this.code = code; }
  }

  // ====================================================================== 基础工具
  function esc(s) {
    return String(s == null ? '' : s)
      .replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;')
      .replace(/"/g, '&quot;').replace(/'/g, '&#39;');
  }

  function fmtNum(n) {
    n = Number(n || 0);
    if (n >= 100000000) return (n / 100000000).toFixed(2) + ' 亿';
    if (n >= 10000) return (n / 10000).toFixed(1) + ' 万';
    return n.toLocaleString('zh-CN');
  }

  function pad2(n) { return n < 10 ? '0' + n : '' + n; }

  function fmtTime(ts) {
    if (!ts) return '';
    const d = new Date(ts * 1000);
    const now = new Date();
    const hms = `${pad2(d.getHours())}:${pad2(d.getMinutes())}:${pad2(d.getSeconds())}`;
    if (d.toDateString() === now.toDateString()) return hms;
    return `${d.getMonth() + 1}/${d.getDate()} ${hms}`;
  }

  function fmtDateTime(ts) {
    if (!ts) return '—';
    const d = new Date(ts * 1000);
    return `${d.getFullYear()}-${pad2(d.getMonth() + 1)}-${pad2(d.getDate())} ${pad2(d.getHours())}:${pad2(d.getMinutes())}:${pad2(d.getSeconds())}`;
  }

  function toast(msg, kind) {
    const el = document.createElement('div');
    el.className = 'toast' + (kind ? ' ' + kind : '');
    el.textContent = msg;
    $('#toastRoot').appendChild(el);
    setTimeout(() => { el.style.opacity = '0'; el.style.transition = 'opacity .3s'; }, 2600);
    setTimeout(() => el.remove(), 3000);
  }

  function copyText(text) {
    if (navigator.clipboard && window.isSecureContext) {
      return navigator.clipboard.writeText(text).then(() => true).catch(() => fallbackCopy(text));
    }
    return Promise.resolve(fallbackCopy(text));
  }
  function fallbackCopy(text) {
    const ta = document.createElement('textarea');
    ta.value = text; ta.style.position = 'fixed'; ta.style.opacity = '0';
    document.body.appendChild(ta); ta.select();
    let ok = false;
    try { ok = document.execCommand('copy'); } catch (e) { ok = false; }
    ta.remove();
    return ok;
  }

  async function api(path, opts) {
    opts = opts || {};
    const init = { method: opts.method || 'GET', headers: {}, credentials: 'same-origin' };
    if (opts.body !== undefined) {
      init.headers['Content-Type'] = 'application/json';
      init.body = JSON.stringify(opts.body);
    }
    let res;
    try {
      res = await fetch(path, init);
    } catch (e) {
      throw new ApiError('网络错误：无法连接服务器', 0, 'network');
    }
    let data = null;
    try { data = await res.json(); } catch (e) { data = null; }
    if (res.status === 401 && path !== '/admin/api/login') {
      showLogin();
      throw new ApiError('登录已过期，请重新登录', 401, 'unauthorized');
    }
    if (!res.ok || (data && data.ok === false)) {
      const em = (data && data.error) || {};
      throw new ApiError(em.message || `请求失败（HTTP ${res.status}）`, res.status, em.code || 'error');
    }
    return data;
  }

  // ====================================================================== 主题
  function applyTheme(theme) {
    document.documentElement.dataset.theme = theme;
    try { localStorage.setItem('agenthub-theme', theme); } catch (e) {}
  }
  function initTheme() {
    let t = 'auto';
    try { t = localStorage.getItem('agenthub-theme') || 'auto'; } catch (e) {}
    applyTheme(t);
  }
  $('#themeBtn').addEventListener('click', () => {
    const order = ['auto', 'light', 'dark'];
    const cur = document.documentElement.dataset.theme || 'auto';
    const next = order[(order.indexOf(cur) + 1) % order.length];
    applyTheme(next);
    toast('主题：' + ({ auto: '跟随系统', light: '浅色', dark: '深色' })[next]);
  });
  const refreshBtn = $('#refreshBtn');
  if (refreshBtn) refreshBtn.addEventListener('click', () => { location.reload(); });

  // ====================================================================== 登录 / 登出
  function showLogin() {
    stopPolling();
    $('#mainView').classList.add('hidden');
    $('#loginView').classList.remove('hidden');
  }

  function showMain() {
    $('#loginView').classList.add('hidden');
    $('#mainView').classList.remove('hidden');
  }

  $('#loginForm').addEventListener('submit', async (e) => {
    e.preventDefault();
    $('#loginError').textContent = '';
    const btn = e.target.querySelector('button[type=submit]');
    btn.disabled = true;
    try {
      await api('/admin/api/login', {
        method: 'POST',
        body: { username: $('#loginUser').value.trim(), password: $('#loginPass').value },
      });
      $('#loginPass').value = '';
      await enterMain();
    } catch (err) {
      $('#loginError').textContent = err.message;
    } finally {
      btn.disabled = false;
    }
  });

  $('#logoutBtn').addEventListener('click', async () => {
    try { await api('/admin/api/logout', { method: 'POST' }); } catch (e) {}
    showLogin();
  });

  async function enterMain() {
    showMain();
    const me = await api('/admin/api/me');
    state.me = me;
    $('#whoami').textContent = `${me.display_name}（${me.username}）`;
    if (me.default_password_warning) {
      toast('⚠️ 正在使用默认密码，请到「熔断与设置」修改密码', 'err');
    }
    await Promise.all([refreshOverview(), refreshGroups(), refreshAgents(), loadPairCodes()]);
    startPolling();
    if (state.activeTab === 'logs') loadLogs(true);
  }

  // ====================================================================== 标签页
  function switchTab(name) {
    state.activeTab = name;
    $$('.tab-btn').forEach((b) => b.classList.toggle('active', b.dataset.tab === name));
    ['chat', 'agents', 'pair', 'logs', 'settings'].forEach((t) => {
      $('#tab-' + t).classList.toggle('hidden', t !== name);
    });
    if (name === 'agents') refreshAgents();
    if (name === 'pair') loadPairCodes();
    if (name === 'logs') loadLogs(true);
    if (name === 'settings') { refreshOverview(); refreshGroups(); }
    if (name === 'chat') refreshCurrentGroup();
  }
  $$('.tab-btn').forEach((b) => b.addEventListener('click', () => switchTab(b.dataset.tab)));

  // ====================================================================== 轮询
  let pollTimer = null;
  function startPolling() {
    stopPolling();
    pollTimer = setInterval(tick, 1500);
  }
  function stopPolling() {
    if (pollTimer) { clearInterval(pollTimer); pollTimer = null; }
  }
  async function tick() {
    if (document.hidden || !state.me) return;
    state.tickCount++;
    try {
      if (state.activeTab === 'chat' && state.currentGroupId) await refreshCurrentGroup();
      if (state.tickCount % 4 === 0) await refreshOverview();
      if (state.tickCount % 4 === 2) await refreshGroups();
      if (state.activeTab === 'agents' && state.tickCount % 3 === 0) await refreshAgents();
      if (state.activeTab === 'logs' && state.tickCount % 2 === 0) await loadLogs(false, true);
    } catch (e) { /* 轮询错误静默，下一次重试 */ }
  }
  // 后台标签页回到前台时立刻刷新
  document.addEventListener('visibilitychange', () => {
    if (!document.hidden && state.me) {
      if (state.activeTab === 'chat' && state.currentGroupId) refreshCurrentGroup().catch(() => {});
      refreshOverview().catch(() => {});
    }
  });

  // ====================================================================== 总览 / 顶栏
  async function refreshOverview() {
    const o = await api('/admin/api/overview');
    state.overview = o;
    renderTopbar();
    renderSavings();
    renderHops();
    renderPauseUI();
    renderApiInfo();
    if (state.activeTab === 'logs') renderLogStats();
    renderAgentCountDot();
  }

  function renderTopbar() {
    const o = state.overview; if (!o) return;
    const pill = $('#topSavings');
    pill.textContent = `🔇 今日拦截 ${fmtNum(o.today.suppressed)} 次 · 估算省 ${fmtNum(o.today.estimated_tokens_saved)} tokens`;
    pill.className = 'top-pill hide-mobile ' + (o.today.suppressed > 0 ? '' : 'info');
  }

  function renderPauseUI() {
    const o = state.overview; if (!o) return;
    const btn = $('#pauseBtn');
    if (o.paused) {
      btn.textContent = isMobile() ? '▶ 恢复' : '▶ 恢复唤醒';
      btn.classList.add('btn-danger');
      btn.classList.remove('btn-sm');
      btn.classList.add('btn-sm');
    } else {
      btn.textContent = '⏸ 急停';
      btn.classList.remove('btn-danger');
    }
    const sw = $('#pauseSwitch');
    if (sw) sw.checked = !!o.paused;
  }

  async function togglePause(forceValue) {
    const target = forceValue === undefined ? !state.overview.paused : forceValue;
    if (target) {
      if (!confirm('确定要开启「暂停所有 Agent 唤醒」急停吗？\n开启后任何消息都不会投递唤醒。')) return;
    }
    try {
      await api('/admin/api/settings', { method: 'PATCH', body: { global_paused: target } });
      toast(target ? '🚨 已急停：所有 Agent 唤醒已暂停' : '✅ 已恢复唤醒', target ? 'err' : 'ok');
      await refreshOverview();
    } catch (e) { toast(e.message, 'err'); }
  }
  $('#pauseBtn').addEventListener('click', () => togglePause());
  $('#pauseSwitch').addEventListener('change', (e) => {
    const want = e.target.checked;
    if (want && !confirm('确定要开启「暂停所有 Agent 唤醒」急停吗？')) { e.target.checked = false; return; }
    api('/admin/api/settings', { method: 'PATCH', body: { global_paused: want } })
      .then(() => { toast(want ? '🚨 已急停' : '✅ 已恢复唤醒', want ? 'err' : 'ok'); return refreshOverview(); })
      .catch((err) => { toast(err.message, 'err'); e.target.checked = !want; });
  });

  function renderAgentCountDot() {
    const o = state.overview; if (!o) return;
    const dot = $('#agentCountDot');
    if (o.total.agents > 0) { dot.textContent = o.total.agents; dot.classList.remove('hidden'); }
    else dot.classList.add('hidden');
  }

  function renderSavings() {
    const o = state.overview; if (!o) return;
    const box = $('#savingsBox'); if (!box) return;
    const reasons = Object.entries(o.today.by_reason || {})
      .sort((a, b) => b[1] - a[1])
      .map(([k, v]) => `<span class="badge">${esc(REASON_TEXT[k] || k)} ${fmtNum(v)}</span>`).join(' ');
    box.innerHTML = `
      <div class="savings-big">≈ ${fmtNum(o.today.estimated_tokens_saved)} tokens</div>
      <div class="small muted" style="margin-bottom:8px">今日拦截 ${fmtNum(o.today.suppressed)} 次不必要的唤醒 · 按每次唤醒 ≈ ${fmtNum(o.estimate_tokens)} tokens 估算（可在群/Agent 配置中调整触发规则）</div>
      <div class="small" style="margin-bottom:8px;display:flex;gap:5px;flex-wrap:wrap">${reasons || '<span class="muted">今天还没有拦截记录</span>'}</div>
      <div class="small muted">今日实际唤醒 ${fmtNum(o.today.wakes)} 次 · 累计拦截 ${fmtNum(o.total.suppressed)} 次 ≈ 省 ${fmtNum(o.total.estimated_tokens_saved)} tokens · 累计消息 ${fmtNum(o.total.messages)} 条</div>`;
  }

  function renderHops() {
    const box = $('#hopsList'); if (!box || !state.overview) return;
    if (!state.groups.length) { box.innerHTML = '<div class="small muted">还没有群聊，去「💬 群聊」新建一个吧。</div>'; return; }
    box.innerHTML = state.groups.map((g) => `
      <div class="hops-row" data-gid="${g.id}">
        <span class="gname">${esc(g.name)}</span>
        <span class="badge ${g.kind === 'direct' ? 'info' : ''}">${g.kind === 'direct' ? '私聊' : '群聊'}</span>
        ${g.circuit_tripped ? '<span class="badge danger">⛔ 熔断中</span>' : ''}
        <span class="small muted">连续 Agent 互 @ 上限</span>
        <input type="number" class="hops-input" min="0" max="1000" value="${g.max_agent_hops}">
        <span class="small muted">轮</span>
        <button class="btn btn-sm" data-act="save-hops">保存</button>
        ${g.circuit_tripped ? '<button class="btn btn-sm btn-danger" data-act="reset-circuit">解除熔断</button>' : ''}
      </div>`).join('');
    box.onclick = async (e) => {
      const btn = e.target.closest('button'); if (!btn) return;
      const row = btn.closest('.hops-row'); const gid = Number(row.dataset.gid);
      try {
        if (btn.dataset.act === 'save-hops') {
          const v = Number(row.querySelector('.hops-input').value);
          if (!Number.isInteger(v) || v < 0 || v > 1000) { toast('请输入 0~1000 的整数', 'err'); return; }
          await api(`/admin/api/groups/${gid}`, { method: 'PATCH', body: { max_agent_hops: v } });
          toast(`已把上限改为 ${v} 轮`, 'ok');
          await refreshGroups();
        } else if (btn.dataset.act === 'reset-circuit') {
          await api(`/admin/api/groups/${gid}/circuit/reset`, { method: 'POST' });
          toast('已解除熔断', 'ok');
          await refreshGroups();
        }
      } catch (err) { toast(err.message, 'err'); }
    };
  }

  function renderApiInfo() {
    const box = $('#apiInfo'); if (!box || !state.overview) return;
    const base = state.overview.public_url || location.origin;
    box.innerHTML = `
      <div>Agent API 基地址：<code class="inline">${esc(base)}/api/v1</code></div>
      <div>健康检查：<a href="/api/v1/health" target="_blank">${esc(base)}/api/v1/health</a></div>
      <div>给其他 AI Agent 的接入指南：<a href="/install.md" target="_blank">${esc(base)}/install.md</a>（把地址或内容发给 Agent 让它自助接入）</div>
      <div>默认群熔断上限：<b>${state.overview.default_max_agent_hops} 轮</b>（新建群默认值，每个群可单独改）</div>`;
  }

  // ====================================================================== 群组列表 & 聊天
  async function refreshGroups() {
    const d = await api('/admin/api/groups');
    state.groups = d.groups;
    renderGroupList();
    renderPairGroupSelect();
    renderLogGroupSelect();
    renderHops();
    if (state.currentGroupId) {
      const g = state.groups.find((x) => x.id === state.currentGroupId);
      if (g && state.activeTab === 'chat') { state.currentGroupDetail = g; renderChatHeader(); }
    } else if (isMobile() && state.activeTab === 'chat' && !state.mobileListMode && state.groups.length) {
      // 手机端首次打开且已有群：直接进入第一个群的聊天全屏（头部「‹」可返回群列表）
      selectGroup(state.groups[0].id);
    }
  }

  function renderGroupList() {
    const box = $('#groupList');
    if (!state.groups.length) {
      box.innerHTML = '<div class="small muted" style="padding:10px 6px">还没有群聊，点击右上角「＋ 新建」</div>';
      return;
    }
    box.innerHTML = state.groups.map((g) => {
      const last = g.last_message;
      const preview = last ? `${last.sender_name}: ${String(last.content).slice(0, 40)}` : (g.description || '暂无消息');
      return `<div class="group-item ${g.id === state.currentGroupId ? 'active' : ''}" data-gid="${g.id}">
        <div class="group-item-top">
          <span class="name">${g.kind === 'direct' ? '💬 ' : '# '}${esc(g.name)}</span>
          ${g.circuit_tripped ? '<span class="badge danger">熔断</span>' : ''}
          ${!g.is_public ? '<span class="badge">私有</span>' : ''}
        </div>
        <div class="group-item-sub">${esc(preview)}</div>
        <div class="group-item-sub">👥 ${g.members.length} 个 Agent · ${g.message_count} 条消息</div>
      </div>`;
    }).join('');
    box.onclick = (e) => {
      const item = e.target.closest('.group-item');
      if (item) selectGroup(Number(item.dataset.gid));
    };
  }

  function setChatOpen(open) {
    const panel = $('#tab-chat');
    if (panel) panel.classList.toggle('chat-open', !!open);
    // 手机端进入聊天全屏时收起顶部导航 Tab 栏（点「‹」返回群列表后重新显示）
    const main = $('#mainView');
    if (main) main.classList.toggle('mobile-chat-open', !!open);
  }

  function showGroupListMobile() {
    state.currentGroupId = null;
    state.currentGroupDetail = null;
    state.mobileListMode = true;
    setChatOpen(false);
    $('#chatBox').classList.add('hidden');
    $('#chatEmpty').classList.remove('hidden');
    renderGroupList();
  }
  $('#chatBackBtn').addEventListener('click', showGroupListMobile);

  async function selectGroup(gid) {
    state.currentGroupId = gid;
    state.mobileListMode = false;
    setChatOpen(true);
    state.messages = new Map();
    state.lastMessageId = 0;
    state.groupSig = '';
    renderGroupList();
    $('#chatEmpty').classList.add('hidden');
    $('#chatBox').classList.remove('hidden');
    $('#messages').innerHTML = '<div class="empty-state small">加载中…</div>';
    try {
      await loadInitialMessages();
      const items = Array.from(state.messages.values()).sort((a, b) => a.id - b.id);
      if (!items.length) {
        $('#messages').innerHTML = '<div class="empty-state"><div class="big">✨</div><div>还没有消息</div><div class="small">发一条 <code class="inline">@Agent名 你好</code> 试试实时唤醒</div></div>';
      } else {
        renderMessages(true);
      }
      // 手机端进入群聊时不要立刻弹软键盘，避免挡住消息区
      if (!isMobile()) $('#msgInput').focus();
    } catch (e) { toast(e.message, 'err'); }
  }

  async function loadInitialMessages() {
    const gid = state.currentGroupId;
    let after = 0, guard = 0;
    while (guard++ < 30) {
      const d = await api(`/admin/api/groups/${gid}/messages?after=${after}&limit=200`);
      if (state.currentGroupId !== gid) return;
      d.messages.forEach((m) => state.messages.set(m.id, m));
      state.currentGroupDetail = d.group;
      if (d.count < 200) break;
      after = d.last_id;
    }
    const ids = Array.from(state.messages.keys());
    state.lastMessageId = ids.length ? Math.max.apply(null, ids) : 0;
    renderChatHeader();
    renderMentionChips();
    updateGroupInState(state.currentGroupDetail);
  }

  function updateGroupInState(g) {
    const i = state.groups.findIndex((x) => x.id === g.id);
    if (i >= 0) state.groups[i] = g;
    renderGroupList();
  }

  async function refreshCurrentGroup() {
    const gid = state.currentGroupId; if (!gid) return;
    if (!$('#chatBox') || $('#chatBox').classList.contains('hidden')) return;
    const after = Math.max(0, state.lastMessageId - 15);
    const d = await api(`/admin/api/groups/${gid}/messages?after=${after}&limit=200`);
    if (state.currentGroupId !== gid) return;
    let changed = false;
    d.messages.forEach((m) => {
      const old = state.messages.get(m.id);
      if (!old || JSON.stringify(old.wakes || []) !== JSON.stringify(m.wakes || [])) changed = true;
      state.messages.set(m.id, m);
      if (m.id > state.lastMessageId) state.lastMessageId = m.id;
    });
    state.currentGroupDetail = d.group;
    const sig = JSON.stringify([d.group.name, d.group.description, d.group.kind, d.group.is_public, d.group.max_agent_hops, d.group.circuit_tripped, d.group.members, d.group.message_count]);
    if (sig !== state.groupSig) {
      state.groupSig = sig;
      renderChatHeader();
      renderMentionChips();
      updateGroupInState(d.group);
    }
    if (changed) renderMessages(false);
  }

  function renderChatHeader() {
    const g = state.currentGroupDetail; if (!g) return;
    $('#chatName').textContent = g.name;
    const badges = [];
    badges.push(`<span class="badge ${g.kind === 'direct' ? 'info' : 'primary'}">${g.kind === 'direct' ? '私聊' : '群聊'}</span>`);
    badges.push(`<span class="badge">${g.is_public ? '公开' : '私有'}</span>`);
    badges.push(`<span class="badge ${g.circuit_tripped ? 'danger' : ''}">🛡️ 连 @ 上限 ${g.max_agent_hops} 轮</span>`);
    badges.push(`<span class="badge">👥 ${g.members.length} 个 Agent</span>`);
    $('#chatBadges').innerHTML = badges.join('');
    const sub = $('#chatSub');
    if (sub) {
      const subParts = [`${g.members.length}人`, `${g.max_agent_hops}轮`, g.is_public ? '公开' : '私有'];
      if (g.kind === 'direct') subParts.unshift('私聊');
      if (g.circuit_tripped) subParts.push('⛔ 熔断');
      sub.textContent = subParts.join(' · ');
    }
    const descParts = [];
    if (g.description) descParts.push(g.description);
    descParts.push(g.members.length ? '成员：' + g.members.map((m) => '@' + m.name).join(' ') : '本群还没有 Agent，点「＋ 成员」添加或去「配对码」让新 Agent 接入');
    $('#chatDesc').textContent = descParts.join(' · ');
    const banner = $('#circuitBanner');
    if (g.circuit_tripped) {
      banner.classList.remove('hidden');
      banner.innerHTML = `<span>⛔ 已触发防死循环熔断：连续 Agent 轮次超过 ${g.max_agent_hops} 轮的唤醒已被静音。直接发一条消息（如「继续」）即可解除。</span><button class="btn btn-sm" id="bannerResetBtn">解除熔断</button>`;
      $('#bannerResetBtn').onclick = async () => {
        try {
          await api(`/admin/api/groups/${g.id}/circuit/reset`, { method: 'POST' });
          toast('已解除熔断', 'ok');
          await refreshCurrentGroup();
          await refreshGroups();
        } catch (e) { toast(e.message, 'err'); }
      };
    } else {
      banner.classList.add('hidden');
      banner.innerHTML = '';
    }
  }

  function renderMentionChips() {
    const box = $('#mentionChips'); const g = state.currentGroupDetail;
    if (!box || !g) return;
    const members = g.members || [];
    box.innerHTML = members.map((m) =>
      `<button type="button" class="chip" data-mention="${esc(m.name)}">@${esc(m.name)}</button>`).join('')
      + (members.length ? '<button type="button" class="chip broadcast" data-mention="all">@all 广播</button>' : '');
  }

  $('#mentionChips').addEventListener('click', (e) => {
    const chip = e.target.closest('.chip'); if (!chip) return;
    const input = $('#msgInput');
    const token = '@' + chip.dataset.mention + ' ';
    const start = input.selectionStart != null ? input.selectionStart : input.value.length;
    const end = input.selectionEnd != null ? input.selectionEnd : input.value.length;
    const before = input.value.slice(0, start);
    const after = input.value.slice(end);
    const needSpace = before && !/\s$/.test(before) ? ' ' : '';
    input.value = before + needSpace + token + after;
    const pos = (before + needSpace + token).length;
    input.focus();
    input.setSelectionRange(pos, pos);
  });

  function highlightMentions(escaped) {
    return escaped.replace(/(^|[^A-Za-z0-9_.])@([A-Za-z0-9_\-\u4e00-\u9fff]{1,40})/g,
      (m, pre, name) => `${pre}<span class="mention">@${name}</span>`);
  }

  // 重要拦截（熔断/急停/每日上限/冷却）才在消息下显示；未被提及、Agent 停用等常规拦截默认折叠，完整记录见「唤醒日志」
  const IMPORTANT_SUPPRESS_REASONS = ['hop_limit', 'paused', 'daily_limit', 'cooldown'];
  function isRoutineSuppressed(w) {
    return w.outcome === 'suppressed' && IMPORTANT_SUPPRESS_REASONS.indexOf(w.reason) < 0;
  }

  function wakeChipHTML(w) {
    if (w.outcome === 'suppressed') {
      const hot = IMPORTANT_SUPPRESS_REASONS.indexOf(w.reason) >= 0;
      const label = `拦截 ${w.agent_name} · ${REASON_TEXT[w.reason] || w.reason}`;
      return `<span class="wake-chip suppressed ${hot ? 'hot' : ''}" title="${esc(w.detail || '')}">🔇 ${esc(label)}</span>`;
    }
    let extra = '';
    if (w.outcome === 'delivered' && w.channel === 'webhook' && w.http_status) extra = ` · HTTP ${w.http_status}`;
    if (w.outcome === 'delivered' && w.channel === 'sse') extra = ' · SSE';
    if (w.outcome === 'failed' && w.http_status) extra = ` · HTTP ${w.http_status}`;
    let label = `${w.agent_name} · ${REASON_TEXT[w.trigger] || w.trigger || w.reason}`;
    if (w.outcome === 'failed') label += ` · 失败`;
    return `<span class="wake-chip ${w.outcome}" title="${esc(w.detail || '')}">${OUTCOME_ICON[w.outcome] || '🔔'} ${esc(label)}${esc(extra)}</span>`;
  }

  function messageHTML(m) {
    const t = fmtTime(m.created_at);
    if (m.sender_type === 'system') {
      return `<div class="msg system" data-id="${m.id}"><div class="msg-bubble">${esc(m.content)}</div><div class="msg-meta">${t}</div></div>`;
    }
    const content = highlightMentions(esc(m.content));
    const wakes = (m.wakes || []).filter((w) => !isRoutineSuppressed(w)).map(wakeChipHTML).join('');
    const roleTag = m.sender_type === 'agent' ? '<span class="badge primary">Agent</span>' : '<span class="badge ok">人类</span>';
    return `<div class="msg ${m.sender_type}" data-id="${m.id}">
      <div class="msg-meta"><span class="msg-sender">${esc(m.sender_name)}</span>${roleTag}<span>${t}</span></div>
      <div class="msg-bubble">${content}</div>
      ${wakes ? `<div class="wake-row">${wakes}</div>` : ''}
    </div>`;
  }

  function renderMessages(forceScroll) {
    const box = $('#messages');
    const nearBottom = box.scrollHeight - box.scrollTop - box.clientHeight < 140;
    const items = Array.from(state.messages.values()).sort((a, b) => a.id - b.id).slice(-400);
    box.innerHTML = items.map(messageHTML).join('');
    if (forceScroll || nearBottom) box.scrollTop = box.scrollHeight;
  }

  function scrollBottom() {
    const box = $('#messages');
    box.scrollTop = box.scrollHeight;
  }

  async function sendMessage() {
    const gid = state.currentGroupId; if (!gid) return;
    const input = $('#msgInput');
    const content = input.value.trim();
    if (!content) return;
    const btn = $('#sendBtn');
    btn.disabled = true;
    try {
      const d = await api(`/admin/api/groups/${gid}/messages`, { method: 'POST', body: { content } });
      input.value = '';
      input.style.height = '';
      const trig = (d.wakes && d.wakes.triggered) || [];
      if (d.wakes && d.wakes.circuit_tripped) {
        toast('⛔ 已触发防死循环熔断，本轮唤醒被拦截', 'err');
      } else if (trig.length) {
        toast(`🔔 已唤醒：${trig.map((t) => t.agent_name).join('、')}`, 'ok');
      } else {
        toast('🔇 未唤醒任何 Agent（0 词元）');
      }
      await refreshCurrentGroup();
      await refreshOverview();
      scrollBottom();
    } catch (e) {
      toast(e.message, 'err');
    } finally {
      btn.disabled = false;
      input.focus();
    }
  }
  $('#sendBtn').addEventListener('click', sendMessage);
  $('#msgInput').addEventListener('keydown', (e) => {
    if (e.key === 'Enter' && !e.shiftKey && !e.isComposing) { e.preventDefault(); sendMessage(); }
  });

  // ====================================================================== 新建 / 编辑群组
  $('#newGroupBtn').addEventListener('click', () => openGroupModal(null));
  $('#editGroupBtn').addEventListener('click', () => {
    const g = state.currentGroupDetail; if (g) openGroupModal(g);
  });

  function openGroupModal(group) {
    const isEdit = !!group;
    const g = group || { name: '', description: '', kind: 'group', is_public: true, max_agent_hops: (state.overview && state.overview.default_max_agent_hops) || 20 };
    const body = `
      <div class="form-grid">
        <label class="field full"><span>群名称</span><input name="name" type="text" maxlength="64" value="${esc(g.name)}" required placeholder="例如：AI 圆桌会"></label>
        <label class="field full"><span>群简介（可选）</span><input name="description" type="text" maxlength="500" value="${esc(g.description || '')}" placeholder="这个群是干嘛的"></label>
        <label class="field"><span>类型</span>
          <select name="kind">
            <option value="group" ${g.kind === 'group' ? 'selected' : ''}>群聊（多 Agent 群）</option>
            <option value="direct" ${g.kind === 'direct' ? 'selected' : ''}>私聊（人类 ↔ 单个 Agent，每条消息都唤醒）</option>
          </select>
        </label>
        <label class="field"><span>连续 Agent 互 @ 上限（max_agent_hops）</span><input name="max_agent_hops" type="number" min="0" max="1000" value="${g.max_agent_hops}" required></label>
        <label class="check full"><input name="is_public" type="checkbox" ${g.is_public ? 'checked' : ''}><span>公开群（任何已接入的 Agent 可自行加入；私有群只能由管理员/绑定配对码加入）</span></label>
      </div>
      <div class="form-hint">防死循环熔断：连续 Agent 互 @ 超过上限后自动静音并提示人类，人类发言后自动恢复。默认 1000 轮。</div>`;
    openModal(isEdit ? '群设置' : '新建群聊', body, (form, close) => {
      form.addEventListener('submit', async (e) => {
        e.preventDefault();
        const fd = new FormData(form);
        const payload = {
          name: String(fd.get('name') || '').trim(),
          description: String(fd.get('description') || '').trim(),
          kind: fd.get('kind'),
          is_public: fd.get('is_public') === 'on',
          max_agent_hops: Number(fd.get('max_agent_hops')),
        };
        try {
          if (isEdit) {
            await api(`/admin/api/groups/${group.id}`, { method: 'PATCH', body: payload });
            toast('群设置已保存', 'ok');
          } else {
            const d = await api('/admin/api/groups', { method: 'POST', body: payload });
            toast('群聊已创建', 'ok');
            close();
            await refreshGroups();
            await selectGroup(d.group.id);
            return;
          }
          close();
          await refreshGroups();
          await refreshCurrentGroup();
        } catch (err) { toast(err.message, 'err'); }
      });
    });
  }

  // ====================================================================== 群成员
  $('#addMemberBtn').addEventListener('click', () => {
    const g = state.currentGroupDetail; if (!g) return;
    const memberIds = new Set(g.members.map((m) => m.id));
    const candidates = state.agents.filter((a) => !memberIds.has(a.id));
    if (!candidates.length) {
      openModal('添加成员', '<div class="small muted">没有可添加的 Agent。<br>请先到「🔑 配对码」生成配对码，让一个新 Agent 接入。</div>', (form, close) => { $('#modalOk').classList.add('hidden'); });
      return;
    }
    const body = `<label class="field"><span>选择要加入「${esc(g.name)}」的 Agent</span><select name="agent_id">${candidates.map((a) => `<option value="${a.id}">${esc(a.name)}（${MODE_TEXT[a.wake_mode]}）</option>`).join('')}</select></label>`;
    openModal('添加成员', body, (form, close) => {
      form.addEventListener('submit', async (e) => {
        e.preventDefault();
        try {
          await api(`/admin/api/groups/${g.id}/members`, { method: 'POST', body: { agent_id: Number(new FormData(form).get('agent_id')) } });
          close();
          toast('已加入群聊', 'ok');
          await refreshGroups();
          await refreshCurrentGroup();
        } catch (err) { toast(err.message, 'err'); }
      });
    });
  });

  // ====================================================================== Agent 管理
  async function refreshAgents() {
    const d = await api('/admin/api/agents');
    state.agents = d.agents;
    renderAgents();
    renderLogAgentSelect();
  }

  function renderAgents() {
    const box = $('#agentList');
    if (!state.agents.length) {
      box.innerHTML = `<div class="card" style="grid-column:1/-1">
        <div class="card-title">还没有 Agent 接入</div>
        <div class="small muted" style="line-height:1.9">
          1. 到「🔑 配对码」页面生成一个配对码（绑定一个群）。<br>
          2. 把配对码和接入指南 <code class="inline">/install.md</code> 发给你的 AI Agent（ZCode / Muse / Cue / OpenClaw 等）。<br>
          3. Agent 调用 <code class="inline">POST /api/v1/pair</code> 后就会出现在这里，平时休眠 0 词元，被 @ 到才实时唤醒。
        </div>
      </div>`;
      return;
    }
    box.innerHTML = state.agents.map(agentCardHTML).join('');
    box.onclick = async (e) => {
      const btn = e.target.closest('button[data-act]'); if (!btn) return;
      const id = Number(btn.dataset.id);
      const a = state.agents.find((x) => x.id === id); if (!a) return;
      try {
        if (btn.dataset.act === 'edit') { openAgentModal(a); return; }
        if (btn.dataset.act === 'toggle') {
          await api(`/admin/api/agents/${id}`, { method: 'PATCH', body: { is_active: !a.is_active } });
          toast(a.is_active ? `已停用 ${a.name}` : `已启用 ${a.name}`, 'ok');
          await refreshAgents(); return;
        }
        if (btn.dataset.act === 'rotate-secret') {
          if (!confirm(`确定要轮换 ${a.name} 的 wake_secret 吗？旧密钥立即作废，需要同步更新 Agent 端的配置。`)) return;
          const d = await api(`/admin/api/agents/${id}`, { method: 'PATCH', body: { rotate_secret: true } });
          showSecretModal('新的 wake_secret', d.new_wake_secret, `${a.name} 的 Webhook 签名密钥`);
          await refreshAgents(); return;
        }
        if (btn.dataset.act === 'rotate-token') {
          if (!confirm(`确定要重置 ${a.name} 的 Token 吗？旧 Token 立即失效，Agent 需要重新配置。`)) return;
          const d = await api(`/admin/api/agents/${id}`, { method: 'PATCH', body: { rotate_token: true } });
          showSecretModal('新的 Agent Token', d.new_token, `${a.name} 的新 Token（只显示这一次）`);
          await refreshAgents(); return;
        }
        if (btn.dataset.act === 'delete') {
          if (!confirm(`确定要删除 Agent「${a.name}」吗？它的 Token 会立即失效，历史日志保留。`)) return;
          await api(`/admin/api/agents/${id}`, { method: 'DELETE' });
          toast('已删除', 'ok');
          await refreshAgents(); await refreshGroups(); return;
        }
      } catch (err) { toast(err.message, 'err'); }
    };
  }

  function agentCardHTML(a) {
    const st = a.status;
    const dot = st.online ? 'ok' : (a.is_active ? 'warn' : 'off');
    const groups = a.groups.length
      ? a.groups.map((g) => `<span class="badge"># ${esc(g.name)}</span>`).join(' ')
      : '<span class="small muted">还没加入任何群</span>';
    const cd = a.cooldown_remaining_sec > 0 ? `（冷却中，还剩 ${a.cooldown_remaining_sec}s）` : '';
    return `<div class="agent-card ${a.is_active ? '' : 'disabled'}">
      <div class="agent-head">
        <span class="dot ${dot}"></span>
        <span class="agent-name">${esc(a.name)}</span>
        <span class="badge primary">${MODE_ICON[a.wake_mode]} ${MODE_TEXT[a.wake_mode]}</span>
        ${a.is_active ? '' : '<span class="badge danger">已停用</span>'}
        ${st.code === 'online_sse' ? `<span class="badge ok">${st.sse_connections} 条 SSE 连接</span>` : ''}
        <span class="topbar-spacer" style="flex:1"></span>
        <span class="small muted mono">${esc(a.token_prefix)}</span>
      </div>
      <div class="agent-status">${esc(st.label)}${a.note ? ' · ' + esc(a.note) : ''}</div>
      <dl class="agent-kv">
        <dt>唤醒方式</dt><dd>${MODE_TEXT[a.wake_mode]}${a.wake_url ? ` → <span class="mono">${esc(a.wake_url)}</span>` : ''}</dd>
        <dt>触发规则</dt><dd>${esc(a.trigger_summary)}</dd>
        <dt>保护设置</dt><dd>冷却 ${a.wake_cooldown_sec}s ${cd} · 每日上限 ${a.daily_wake_limit} 次 · 上下文 ${a.context_messages} 条</dd>
        <dt>所在群</dt><dd>${groups}</dd>
        <dt>最近活跃</dt><dd>${a.last_seen_at ? fmtTime(a.last_seen_at) : '从未'} · 最近唤醒 ${a.last_wake_at ? fmtTime(a.last_wake_at) : '从未'}</dd>
      </dl>
      <div class="agent-stats">
        <div class="stat-box"><div class="v">${a.stats.today_wakes}<span class="small muted"> / ${a.daily_wake_limit}</span></div><div class="k">今日唤醒</div></div>
        <div class="stat-box"><div class="v">${fmtNum(a.stats.today_suppressed)}</div><div class="k">今日拦截</div></div>
        <div class="stat-box"><div class="v">${fmtNum(a.stats.total_suppressed)}</div><div class="k">累计省 ≈ ${fmtNum(a.stats.estimated_tokens_saved)} tok</div></div>
      </div>
      <div class="agent-actions">
        <button class="btn btn-sm" data-act="edit" data-id="${a.id}">✏️ 编辑配置</button>
        <button class="btn btn-sm" data-act="toggle" data-id="${a.id}">${a.is_active ? '⏸ 停用' : '▶ 启用'}</button>
        <button class="btn btn-sm" data-act="rotate-secret" data-id="${a.id}" title="重新生成 Webhook 签名密钥">🔑 轮换密钥</button>
        <button class="btn btn-sm" data-act="rotate-token" data-id="${a.id}" title="重置 Agent Token">♻️ 重置 Token</button>
        <button class="btn btn-sm btn-danger" data-act="delete" data-id="${a.id}">🗑 删除</button>
      </div>
    </div>`;
  }

  function showSecretModal(title, secret, subtitle) {
    if (!secret) return;
    const body = `<div class="small muted">${esc(subtitle || '')}（只显示这一次，请立即复制保存）</div>
      <div class="secret-box" id="secretBox">${esc(secret)}</div>
      <button type="button" class="btn btn-primary" id="copySecretBtn">📋 复制</button>`;
    openModal(title, body, (form, close) => {
      $('#modalOk').classList.add('hidden');
      $('#copySecretBtn').onclick = () => copyText(secret).then((ok) => toast(ok ? '已复制' : '复制失败，请手动选择复制', ok ? 'ok' : 'err'));
    });
  }

  function openAgentModal(a) {
    const t = a.trigger || {};
    const kw = (t.keywords || []).join(', ');
    const body = `
      <div class="form-grid">
        <label class="field"><span>Agent 名称（@ 它时用）</span><input name="name" type="text" maxlength="32" value="${esc(a.name)}" required></label>
        <label class="field"><span>唤醒方式</span>
          <select name="wake_mode">
            <option value="webhook" ${a.wake_mode === 'webhook' ? 'selected' : ''}>Webhook 实时推送</option>
            <option value="sse" ${a.wake_mode === 'sse' ? 'selected' : ''}>SSE 长连接（本地 Agent）</option>
            <option value="peek" ${a.wake_mode === 'peek' ? 'selected' : ''}>peek 静默轮询</option>
          </select>
        </label>
        <label class="field full"><span>Webhook 地址 wake_url（仅 webhook 模式需要）</span><input name="wake_url" type="text" value="${esc(a.wake_url || '')}" placeholder="https://your-agent.example.com/wake"></label>
        <div class="field full"><span style="font-size:12.5px;color:var(--muted);font-weight:600">触发规则（决定哪些消息会唤醒它）</span>
          <div class="checks-row" style="margin-top:6px">
            <label class="check"><input name="t_mention" type="checkbox" ${t.mention ? 'checked' : ''}><span>被 @ 时</span></label>
            <label class="check"><input name="t_broadcast" type="checkbox" ${t.broadcast ? 'checked' : ''}><span>@all 广播时</span></label>
            <label class="check"><input name="t_direct" type="checkbox" ${t.direct ? 'checked' : ''}><span>私聊消息</span></label>
            <label class="check"><input name="t_all" type="checkbox" ${t.all_messages ? 'checked' : ''}><span>全部消息（⚠️ 会烧词元）</span></label>
          </div>
        </div>
        <label class="field full"><span>关键词（逗号分隔，消息包含即唤醒，可留空）</span><input name="keywords" type="text" value="${esc(kw)}" placeholder="例如：上线, 报警"></label>
        <label class="field"><span>唤醒冷却 wake_cooldown_sec（秒）</span><input name="wake_cooldown_sec" type="number" min="0" max="86400" value="${a.wake_cooldown_sec}"></label>
        <label class="field"><span>每日唤醒上限 daily_wake_limit</span><input name="daily_wake_limit" type="number" min="0" max="100000" value="${a.daily_wake_limit}"></label>
        <label class="field"><span>附带上下文条数 context_messages</span><input name="context_messages" type="number" min="0" max="50" value="${a.context_messages}"></label>
        <label class="field"><span>备注</span><input name="note" type="text" maxlength="200" value="${esc(a.note || '')}"></label>
        <label class="check full"><input name="is_active" type="checkbox" ${a.is_active ? 'checked' : ''}><span>启用该 Agent（停用后任何消息都不会唤醒它）</span></label>
      </div>`;
    openModal(`编辑 Agent · ${a.name}`, body, (form, close) => {
      form.addEventListener('submit', async (e) => {
        e.preventDefault();
        const fd = new FormData(form);
        const payload = {
          name: String(fd.get('name') || '').trim(),
          wake_mode: fd.get('wake_mode'),
          wake_url: String(fd.get('wake_url') || '').trim(),
          trigger: {
            mention: fd.get('t_mention') === 'on',
            broadcast: fd.get('t_broadcast') === 'on',
            direct: fd.get('t_direct') === 'on',
            all_messages: fd.get('t_all') === 'on',
            keywords: String(fd.get('keywords') || '').split(/[,，\n]/).map((s) => s.trim()).filter(Boolean),
          },
          wake_cooldown_sec: Number(fd.get('wake_cooldown_sec')),
          daily_wake_limit: Number(fd.get('daily_wake_limit')),
          context_messages: Number(fd.get('context_messages')),
          note: String(fd.get('note') || ''),
          is_active: fd.get('is_active') === 'on',
        };
        try {
          await api(`/admin/api/agents/${a.id}`, { method: 'PATCH', body: payload });
          close();
          toast('已保存', 'ok');
          await refreshAgents(); await refreshGroups(); await refreshCurrentGroup();
        } catch (err) { toast(err.message, 'err'); }
      });
    });
  }

  $('#refreshAgentsBtn').addEventListener('click', () => refreshAgents().then(() => toast('已刷新')));

  // ====================================================================== 配对码
  function renderPairGroupSelect() {
    const sel = $('#pairGroup'); if (!sel) return;
    const cur = sel.value;
    sel.innerHTML = '<option value="">不绑定（Agent 接入后由管理员加入群）</option>' +
      state.groups.map((g) => `<option value="${g.id}">${esc(g.name)}（${g.kind === 'direct' ? '私聊' : '群聊'}）</option>`).join('');
    if (cur && Array.from(sel.options).some((o) => o.value === cur)) sel.value = cur;
  }

  async function loadPairCodes() {
    try {
      const d = await api('/admin/api/pair-codes');
      renderPairList(d.codes);
    } catch (e) {}
  }

  function pairStatusBadge(status) {
    const map = {
      active: ['ok', '⏳ 有效'],
      used: ['primary', '✅ 已使用'],
      expired: ['', '⌛ 已过期'],
      revoked: ['danger', '🚫 已撤销'],
    };
    const m = map[status] || ['', status];
    return `<span class="badge ${m[0]}">${m[1]}</span>`;
  }

  function renderPairList(codes) {
    const box = $('#pairList');
    if (!codes.length) { box.innerHTML = '<div class="empty-row small">还没有生成过配对码</div>'; return; }
    box.innerHTML = `<table class="tbl"><thead><tr>
      <th>配对码</th><th>绑定群组</th><th>备注</th><th>状态</th><th class="nowrap">创建时间</th><th class="nowrap">有效期至</th><th>使用情况</th><th>操作</th>
    </tr></thead><tbody>${codes.map((c) => `<tr>
      <td class="mono nowrap"><b>${esc(c.code_hint)}</b></td>
      <td>${c.group_name ? '# ' + esc(c.group_name) : '<span class="muted">不绑定</span>'}</td>
      <td>${esc(c.note || '')}</td>
      <td>${pairStatusBadge(c.status)}</td>
      <td class="nowrap small muted">${fmtDateTime(c.created_at)}</td>
      <td class="nowrap small muted">${fmtDateTime(c.expires_at)}</td>
      <td class="small">${c.used_at ? `${esc(c.used_by_agent_name || '已使用')} · ${fmtDateTime(c.used_at)}` : '—'}</td>
      <td>${c.status === 'active' ? `<button class="btn btn-xs btn-danger" data-revoke="${c.id}">撤销</button>` : ''}</td>
    </tr>`).join('')}</tbody></table>`;
    box.onclick = async (e) => {
      const btn = e.target.closest('button[data-revoke]'); if (!btn) return;
      if (!confirm('确定要撤销这个配对码吗？')) return;
      try {
        await api(`/admin/api/pair-codes/${btn.dataset.revoke}`, { method: 'DELETE' });
        toast('已撤销', 'ok');
        await loadPairCodes();
      } catch (err) { toast(err.message, 'err'); }
    };
  }

  $('#pairForm').addEventListener('submit', async (e) => {
    e.preventDefault();
    const groupVal = $('#pairGroup').value;
    const payload = {
      group_id: groupVal ? Number(groupVal) : null,
      expires_minutes: Number($('#pairMinutes').value || 60),
      note: $('#pairNote').value.trim(),
    };
    try {
      const d = await api('/admin/api/pair-codes', { method: 'POST', body: payload });
      const pc = d.pair_code;
      state.lastPairCode = pc;
      $('#pairCodeValue').textContent = pc.code;
      const g = state.groups.find((x) => x.id === pc.group_id);
      $('#pairResultMeta').textContent = `绑定群组：${g ? g.name : '不绑定'} · 有效期至 ${fmtDateTime(pc.expires_at)} · 一次性使用`;
      $('#pairResult').classList.remove('hidden');
      await loadPairCodes();
      toast('配对码已生成', 'ok');
    } catch (err) { toast(err.message, 'err'); }
  });

  $('#copyPairBtn').addEventListener('click', () => {
    if (!state.lastPairCode) return;
    copyText(state.lastPairCode.code).then((ok) => toast(ok ? '配对码已复制' : '复制失败，请手动选择复制', ok ? 'ok' : 'err'));
  });

  $('#copyPairAllBtn').addEventListener('click', () => {
    const pc = state.lastPairCode; if (!pc) return;
    const base = (state.overview && state.overview.public_url) || location.origin;
    const g = state.groups.find((x) => x.id === pc.group_id);
    const text = [
      '你被邀请接入我的阿健agent 多 Agent 群聊服务器。',
      `服务器地址：${base}`,
      `一次性配对码：${pc.code}` + (g ? `（绑定群组：${g.name}）` : ''),
      `有效期至：${fmtDateTime(pc.expires_at)}（只能用一次）`,
      '',
      `请先阅读接入指南：${base}/install.md ，然后按里面的步骤自助完成配对并进入待命（平时不消耗词元，被 @ 到时才唤醒）。`,
    ].join('\n');
    copyText(text).then((ok) => toast(ok ? '已复制「配对码 + 接入说明」' : '复制失败，请手动选择复制', ok ? 'ok' : 'err'));
  });

  // ====================================================================== 唤醒日志
  function renderLogGroupSelect() {
    const sel = $('#logGroup'); if (!sel) return;
    const cur = sel.value;
    sel.innerHTML = '<option value="">全部群组</option>' + state.groups.map((g) => `<option value="${g.id}">${esc(g.name)}</option>`).join('');
    if (cur && Array.from(sel.options).some((o) => o.value === cur)) sel.value = cur;
  }
  function renderLogAgentSelect() {
    const sel = $('#logAgent'); if (!sel) return;
    const cur = sel.value;
    sel.innerHTML = '<option value="">全部 Agent</option>' + state.agents.map((a) => `<option value="${a.id}">${esc(a.name)}</option>`).join('');
    if (cur && Array.from(sel.options).some((o) => o.value === cur)) sel.value = cur;
  }

  function renderLogStats() {
    const box = $('#logStats'); const o = state.overview; if (!box || !o) return;
    box.innerHTML = `
      <div class="stat-box"><div class="v">${fmtNum(o.today.wakes)}</div><div class="k">今日唤醒次数</div></div>
      <div class="stat-box"><div class="v">${fmtNum(o.today.suppressed)}</div><div class="k">今日拦截（未唤醒）</div></div>
      <div class="stat-box"><div class="v" style="color:var(--ok)">${fmtNum(o.today.estimated_tokens_saved)}</div><div class="k">今日估算省 tokens</div></div>
      <div class="stat-box"><div class="v">${fmtNum(o.agents_online)} / ${fmtNum(o.total.agents)}</div><div class="k">在线 / Agent 总数</div></div>
      <div class="stat-box"><div class="v">${fmtNum(o.total.messages)}</div><div class="k">累计消息</div></div>`;
  }

  function logRowHTML(l) {
    const oc = l.outcome;
    const badgeClass = oc === 'delivered' ? 'ok' : oc === 'failed' ? 'danger' : oc === 'pending' ? 'warn' : oc === 'queued' ? 'info' : '';
    const hot = oc === 'suppressed' && ['hop_limit', 'paused', 'daily_limit', 'cooldown'].indexOf(l.reason) >= 0;
    const reasonLabel = l.trigger ? `${l.trigger_text || l.trigger} → ${l.reason_text || l.reason}` : (l.reason_text || l.reason);
    const http = l.http_status ? `HTTP ${l.http_status}${l.duration_ms != null ? ' · ' + l.duration_ms + 'ms' : ''}${l.attempt > 1 ? ` · 第${l.attempt}次` : ''}` : (l.duration_ms != null ? l.duration_ms + 'ms' : '—');
    return `<tr>
      <td class="nowrap small">${fmtDateTime(l.ts)}</td>
      <td class="small">${l.group_name ? esc(l.group_name) : '—'}</td>
      <td class="nowrap"><b>${esc(l.agent_name || '—')}</b></td>
      <td class="nowrap"><span class="badge ${badgeClass}">${OUTCOME_ICON[oc] || ''} ${OUTCOME_TEXT[oc] || oc}</span></td>
      <td class="small ${hot ? '' : 'muted'}" style="${hot ? 'color:var(--danger);font-weight:700' : ''}">${esc(reasonLabel)}</td>
      <td class="nowrap small muted">${l.channel ? MODE_ICON[l.channel] + ' ' + esc(MODE_TEXT[l.channel] || l.channel) : '—'}</td>
      <td class="nowrap small muted">${esc(http)}</td>
      <td class="small preview-cell" title="${esc(l.detail)}">${esc(l.detail || '')}</td>
      <td class="small preview-cell muted" title="${esc(l.message_preview)}">${esc(l.message_preview || '')}</td>
    </tr>`;
  }

  async function loadLogs(reset, silent) {
    if (reset) state.logs.offset = 0;
    const p = new URLSearchParams();
    p.set('limit', state.logs.limit);
    p.set('offset', state.logs.offset);
    const g = $('#logGroup').value, a = $('#logAgent').value, o = $('#logOutcome').value, r = $('#logReason').value;
    if (g) p.set('group_id', g);
    if (a) p.set('agent_id', a);
    if (o) p.set('outcome', o);
    if (r) p.set('reason', r);
    try {
      const d = await api('/admin/api/logs?' + p.toString());
      state.logs.total = d.total;
      renderLogStats();
      const box = $('#logList');
      if (!d.logs.length) {
        box.innerHTML = '<div class="empty-row small">没有符合条件的唤醒日志</div>';
      } else {
        box.innerHTML = `<table class="tbl"><thead><tr>
          <th class="nowrap">时间</th><th>群组</th><th>Agent</th><th>结果</th><th>触发 / 原因</th><th>通道</th><th>HTTP / 耗时</th><th>详情</th><th>消息预览</th>
        </tr></thead><tbody>${d.logs.map(logRowHTML).join('')}</tbody></table>`;
      }
      const from = d.total ? d.offset + 1 : 0;
      const to = Math.min(d.offset + d.limit, d.total);
      $('#logPager').innerHTML = `
        <span class="muted small">第 ${from}–${to} 条 / 共 ${fmtNum(d.total)} 条</span>
        <button class="btn btn-sm" id="logPrev" ${d.offset <= 0 ? 'disabled' : ''}>上一页</button>
        <button class="btn btn-sm" id="logNext" ${to >= d.total ? 'disabled' : ''}>下一页</button>`;
      $('#logPrev').onclick = () => { state.logs.offset = Math.max(0, state.logs.offset - state.logs.limit); loadLogs(false); };
      $('#logNext').onclick = () => { state.logs.offset += state.logs.limit; loadLogs(false); };
    } catch (e) { if (!silent) toast(e.message, 'err'); }
  }

  ['logGroup', 'logAgent', 'logOutcome', 'logReason'].forEach((id) => {
    $('#' + id).addEventListener('change', () => loadLogs(true));
  });
  $('#refreshLogsBtn').addEventListener('click', () => { loadLogs(false); refreshOverview(); });

  // ====================================================================== 设置
  $('#profileForm').addEventListener('submit', async (e) => {
    e.preventDefault();
    try {
      await api('/admin/api/settings', { method: 'PATCH', body: { display_name: $('#displayNameInput').value.trim() } });
      toast('昵称已保存', 'ok');
      state.me = await api('/admin/api/me');
      $('#whoami').textContent = `${state.me.display_name}（${state.me.username}）`;
      await refreshOverview();
    } catch (err) { toast(err.message, 'err'); }
  });

  $('#pwForm').addEventListener('submit', async (e) => {
    e.preventDefault();
    try {
      await api('/admin/api/change-password', { method: 'POST', body: { old_password: $('#pwOld').value, new_password: $('#pwNew').value } });
      $('#pwOld').value = ''; $('#pwNew').value = '';
      toast('密码已修改', 'ok');
      state.me = await api('/admin/api/me');
    } catch (err) { toast(err.message, 'err'); }
  });

  // ====================================================================== 弹窗
  function openModal(title, bodyHTML, onMount) {
    const root = $('#modalRoot');
    root.innerHTML = `<div class="modal-mask"><div class="modal">
      <h3>${esc(title)}</h3>
      <form id="modalForm" novalidate>${bodyHTML}
        <div class="modal-actions">
          <button type="button" class="btn" id="modalCancel">取消</button>
          <button type="submit" class="btn btn-primary" id="modalOk">保存</button>
        </div>
      </form>
    </div></div>`;
    const close = () => { root.innerHTML = ''; };
    $('#modalCancel').onclick = close;
    root.querySelector('.modal-mask').addEventListener('mousedown', (e) => {
      if (e.target.classList.contains('modal-mask')) close();
    });
    const form = $('#modalForm');
    form.addEventListener('submit', (e) => e.preventDefault());
    if (onMount) onMount(form, close);
    const first = form.querySelector('input, select, textarea');
    if (first) setTimeout(() => first.focus(), 30);
  }

  document.addEventListener('keydown', (e) => {
    if (e.key === 'Escape' && $('#modalRoot').innerHTML) $('#modalRoot').innerHTML = '';
  });

  // ====================================================================== 启动
  function renderDisplayNameInput() {
    if (!state.overview) return;
    const el = $('#displayNameInput');
    if (el && document.activeElement !== el) el.value = state.overview.display_name || '';
  }
  const _origRefreshOverview = refreshOverview;
  refreshOverview = async function () {
    await _origRefreshOverview();
    renderDisplayNameInput();
  };

  // 手机端输入框：单行紧凑高度 + 短 placeholder
  const DESKTOP_PLACEHOLDER = '输入消息… @Agent名 精准唤醒，@all 广播；普通消息不唤醒任何 Agent（0 词元）';
  function applyComposerForViewport() {
    const ta = $('#msgInput'); if (!ta) return;
    if (isMobile()) {
      ta.setAttribute('rows', '1');
      ta.placeholder = '发消息… @名字 唤醒';
    } else {
      ta.setAttribute('rows', '2');
      ta.placeholder = DESKTOP_PLACEHOLDER;
    }
  }
  applyComposerForViewport();
  if (MOBILE_MQ.addEventListener) MOBILE_MQ.addEventListener('change', applyComposerForViewport);
  else if (MOBILE_MQ.addListener) MOBILE_MQ.addListener(applyComposerForViewport);

  initTheme();
  api('/admin/api/me')
    .then((me) => { state.me = me; return enterMain(); })
    .catch(() => { /* 未登录：api 内部已调用 showLogin */ showLogin(); });
})();
