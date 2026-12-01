/* Redis 集群客户端前端（DBX 插件版，原生 JS，无构建链） */
(() => {
  'use strict';

  const $ = (id) => document.getElementById(id);

  // rpc.js 提供：rpc(method, params, {timeoutMs})、host.storage 读写、宿主可用性。
  const bridge = window.DbxRpc || {
    available: false,
    rpc: async (method) => {
      throw new Error(`当前环境不支持 DBX 插件 RPC（${method}），请在 DBX 宿主中打开本插件`);
    },
    storageGet: async () => null,
    storageSet: async () => {},
  };
  const { rpc, storageGet, storageSet } = bridge;
  const rpcReady = bridge.available;

  const CACHE_KEY = 'connections';
  const SCAN_SETTINGS_KEY = 'scanSettings';
  const LONG_TIMEOUT = 180000;
  const LAST_CONN_KEY = 'redisClient.lastConnId';

  // 与 sidecar 的 clamp 规则保持一致：<=0 回落默认值，超出区间夹到边界。
  const SCAN_DEFAULTS = { scanCount: 5000, rounds: 100 };
  const SCAN_MIN = { scanCount: 100, rounds: 1 };
  const SCAN_MAX = { scanCount: 50000, rounds: 500 };

  const state = {
    connections: [],
    connId: null,
    isCluster: false,
    history: [],
    historyIndex: -1,
    sessionId: null,
    sessionDone: true,
    currentKey: null,
    detail: null,
    editingConnId: null,
    auditPath: '',
    scanSettings: { ...SCAN_DEFAULTS },
    appliedScan: { ...SCAN_DEFAULTS },
  };

  // ---------- 连接缓存（host.storage 副本，不权威；权威是 sidecar 的 connections.json） ----------

  function readLastConnId() {
    try {
      return localStorage.getItem(LAST_CONN_KEY);
    } catch {
      return null;
    }
  }

  function writeLastConnId(id) {
    try {
      localStorage.setItem(LAST_CONN_KEY, id);
    } catch {
      /* 存储不可用时忽略 */
    }
  }

  function normalizeCache(value) {
    let list = value;
    if (typeof list === 'string') {
      try {
        list = JSON.parse(list);
      } catch {
        return [];
      }
    }
    if (!Array.isArray(list)) return [];
    return list.filter((item) => item && item.id);
  }

  async function readCache() {
    try {
      return normalizeCache(await storageGet(CACHE_KEY));
    } catch {
      return [];
    }
  }

  async function writeCache(list) {
    try {
      await storageSet(CACHE_KEY, JSON.stringify(list, null, 2));
    } catch (err) {
      console.warn('[dbx-redis] 写入连接缓存失败：', err);
    }
  }

  async function cacheConnection(id, body) {
    const list = await readCache();
    const idx = list.findIndex((c) => c.id === id);
    const entry = {
      id,
      name: body.name,
      host: body.host,
      port: body.port,
      password: body.password || '',
      tls: body.tls,
      caCertPath: body.caCertPath,
      caPem: body.caPem,
      skipHostnameVerify: body.skipHostnameVerify,
      cluster: body.cluster,
      db: body.db,
      savedAt: new Date().toISOString(),
    };
    if (idx >= 0) list[idx] = entry;
    else list.push(entry);
    await writeCache(list);
  }

  async function removeFromCache(id) {
    await writeCache((await readCache()).filter((c) => c.id !== id));
  }

  async function syncCacheFromServer() {
    const cache = await readCache();
    const merged = state.connections.map((c) => {
      const old = cache.find((x) => x.id === c.id) || {};
      return {
        id: c.id,
        name: c.name,
        host: c.host,
        port: c.port,
        password: c.password || old.password || '',
        tls: c.tls,
        caCertPath: c.caCertPath,
        caPem: c.caPem,
        skipHostnameVerify: c.skipHostnameVerify,
        cluster: c.cluster,
        db: c.db,
        savedAt: old.savedAt,
      };
    });
    await writeCache(merged);
  }

  async function updateRestoreButton() {
    const cached = await readCache();
    const btn = $('btnRestoreCache');
    if (!btn) return;
    btn.hidden = !(state.connections.length === 0 && cached.length > 0);
    btn.textContent = `从浏览器缓存恢复连接（${cached.length}）`;
  }

  // ---------- 扫描配置（host.storage 持久化，服务端回显为准） ----------

  function clampScanValue(name, value) {
    const n = Math.round(Number(value));
    if (!Number.isFinite(n) || n <= 0) return SCAN_DEFAULTS[name];
    if (n < SCAN_MIN[name]) return SCAN_MIN[name];
    if (n > SCAN_MAX[name]) return SCAN_MAX[name];
    return n;
  }

  function normalizeScanSettings(raw) {
    let value = raw;
    if (typeof value === 'string') {
      try {
        value = JSON.parse(value);
      } catch {
        value = null;
      }
    }
    const source = value && typeof value === 'object' ? value : {};
    return {
      scanCount: clampScanValue('scanCount', source.scanCount),
      rounds: clampScanValue('rounds', source.rounds),
    };
  }

  function applyScanInputs(settings) {
    $('scanCountInput').value = String(settings.scanCount);
    $('roundsInput').value = String(settings.rounds);
  }

  async function loadScanSettings() {
    let raw = null;
    try {
      raw = await storageGet(SCAN_SETTINGS_KEY);
    } catch (err) {
      console.warn('[dbx-redis] 读取扫描配置失败，使用默认值：', err);
    }
    state.scanSettings = normalizeScanSettings(raw);
    applyScanInputs(state.scanSettings);
  }

  // 读取输入框并按 sidecar 规则 clamp，越界值立即回显到输入框。
  function readScanSettingsInputs() {
    state.scanSettings = {
      scanCount: clampScanValue('scanCount', $('scanCountInput').value),
      rounds: clampScanValue('rounds', $('roundsInput').value),
    };
    applyScanInputs(state.scanSettings);
    return state.scanSettings;
  }

  async function persistScanSettings() {
    try {
      await storageSet(SCAN_SETTINGS_KEY, JSON.stringify(state.scanSettings));
    } catch (err) {
      console.warn('[dbx-redis] 保存扫描配置失败：', err);
    }
  }

  async function onScanSettingsChanged() {
    readScanSettingsInputs();
    await persistScanSettings();
  }

  // redis/keys 响应带回服务端实际生效的 scanCount/rounds（已 clamp），以此为准回显。
  function applyEffectiveScan(page) {
    const scanCount = Number(page && page.scanCount);
    const rounds = Number(page && page.rounds);
    if (!Number.isFinite(scanCount) || scanCount <= 0) return;
    if (!Number.isFinite(rounds) || rounds <= 0) return;
    state.scanSettings = { scanCount, rounds };
    applyScanInputs(state.scanSettings);
    $('scanEffective').textContent = `当前生效：COUNT=${scanCount} · 轮数=${rounds}`;
  }

  // ---------- 工具 ----------

  function escapeHtml(value) {
    return String(value ?? '').replace(/[&<>"']/g, (ch) => ({
      '&': '&amp;',
      '<': '&lt;',
      '>': '&gt;',
      '"': '&quot;',
      "'": '&#39;',
    }[ch]));
  }

  let toastTimer = null;
  function toast(message, kind = 'info') {
    const el = $('toast');
    el.textContent = message;
    el.className = `toast${kind === 'error' ? ' error' : ''}`;
    el.hidden = false;
    clearTimeout(toastTimer);
    toastTimer = setTimeout(() => { el.hidden = true; }, kind === 'error' ? 6000 : 3000);
  }

  function auditHint() {
    return state.auditPath
      ? `该操作会写入插件审计日志（${state.auditPath}），且不可撤销。`
      : '该操作会写入插件审计日志，且不可撤销。';
  }

  function formatTtl(ttl) {
    if (ttl === -1) return '无过期';
    if (ttl === -2 || ttl === null || ttl === undefined) return '—';
    const s = Number(ttl);
    const d = Math.floor(s / 86400);
    const h = Math.floor((s % 86400) / 3600);
    const m = Math.floor((s % 3600) / 60);
    if (d > 0) return `${d}d ${h}h`;
    if (h > 0) return `${h}h ${m}m`;
    return `${s}s`;
  }

  function currentConn() {
    return state.connections.find((c) => c.id === state.connId) || null;
  }

  function requireConn() {
    if (!state.connId) {
      toast('请先连接一个 Redis', 'error');
      return false;
    }
    return true;
  }

  function connLabel() {
    const conn = currentConn();
    return conn ? `${conn.name} (${conn.host}:${conn.port})` : '当前连接';
  }

  // ---------- 连接列表 ----------

  async function loadConnections(selectId) {
    const loaded = await rpc('config/load', {});
    state.connections = Array.isArray(loaded && loaded.connections) ? loaded.connections : [];
    const sel = $('connSelect');
    if (!state.connections.length) {
      sel.innerHTML = '<option value="">（还没有连接，点击“＋ 新建连接”）</option>';
      await updateRestoreButton();
      return;
    }
    sel.innerHTML = state.connections
      .map((c) => {
        const tags = `${c.tls ? ' (TLS)' : ''}${c.cluster ? ' [集群]' : ''}`;
        return `<option value="${escapeHtml(c.id)}">${escapeHtml(c.name)} · ${escapeHtml(c.host)}:${c.port}${tags}</option>`;
      })
      .join('');
    const remembered = selectId || readLastConnId();
    if (remembered && state.connections.some((c) => c.id === remembered)) sel.value = remembered;
    await syncCacheFromServer();
    await updateRestoreButton();
  }

  async function connect() {
    const id = $('connSelect').value;
    if (!id) {
      toast('请选择或新建一个连接', 'error');
      return;
    }
    const conn = state.connections.find((c) => c.id === id);
    state.connId = id;
    state.isCluster = Boolean(conn && conn.cluster);
    writeLastConnId(id);
    $('connStatus').textContent = '连接中…';
    $('connStatus').className = 'badge gray';
    $('topologyBar').hidden = true;
    try {
      if (conn && conn.cluster) {
        renderTopology(await rpc('redis/topology', { connId: id }));
      } else {
        renderTopology({ masters: [], slots: [] });
      }
      $('connStatus').textContent = '已连接';
      $('connStatus').className = 'badge';
      await refreshBrowse();
    } catch (err) {
      $('connStatus').textContent = '未连接';
      $('connStatus').className = 'badge gray';
      toast(`连接失败：${err.message}`, 'error');
    }
  }

  function renderTopology(topo) {
    const bar = $('topologyBar');
    const masters = (topo && topo.masters) || [];
    if (topo && topo.clusterHint) toast(topo.clusterHint, 'error');
    bar.hidden = false;
    if (!masters.length) {
      bar.textContent = '单机模式（无集群拓扑）';
      return;
    }
    const slots = topo.slots || [];
    const masterList = slots
      .map((s) => {
        const replicas = (s.replicas || []).map((r) => `${r.host}:${r.port}`).join(', ');
        return (
          `<span class="topo-master">${escapeHtml(s.master.host)}:${s.master.port}` +
          ` <span class="muted">(${s.start}-${s.end})</span></span>` +
          (replicas ? ` <span class="topo-replica muted">副本 ${escapeHtml(replicas)}</span>` : '')
        );
      })
      .join(' · ');
    bar.innerHTML = `拓扑：${masterList}`;
  }

  // ---------- 浏览 ----------

  async function refreshBrowse() {
    if (!requireConn()) return;
    // 扫描配置只在点「刷新」时生效，避免改输入框就影响正在进行的翻页。
    state.appliedScan = { ...readScanSettingsInputs() };
    await persistScanSettings();
    state.history = [];
    state.historyIndex = -1;
    state.sessionId = null;
    state.sessionDone = false;
    await autoScan();
  }

  // 稀疏 pattern（如 137 万 key 里的 15 条 pnl:netflow:*）自动连续扫描，
  // 直到累计找到一页的量 / 扫完 / 达到轮次上限，避免用户手动翻几百页。
  async function autoScan() {
    const target = Number($('countSelect').value) || 50;
    let guard = 0;
    let allKeys = [];
    let allErrors = [];
    let dedupeLimited = false;
    let totalRounds = 0;
    try {
      do {
        guard += 1;
        $('pageInfo').textContent = `扫描中…第 ${guard} 轮（已找到 ${allKeys.length} 条，稀疏 pattern 会自动连续扫描）`;
        const page = await fetchNextPageOnce({ collectOnly: true });
        totalRounds += page.scannedRounds || 0;
        allKeys = allKeys.concat(page.keys);
        allErrors = allErrors.concat(page.errors || []);
        dedupeLimited = dedupeLimited || Boolean(page.dedupeLimited);
        if (page.done || allKeys.length >= target) break;
      } while (!state.sessionDone && guard < 10);

      // 合并本次连续扫描的结果成一页显示（避免停在最后一个空批）
      if (allKeys.length > 0 || state.sessionDone) {
        pushScanPage(allKeys, allErrors, dedupeLimited, totalRounds);
      }
      if (!state.sessionDone && guard >= 10) {
        $('pageInfo').textContent = `已连续扫描 10 轮，累计找到 ${allKeys.length} 条，可点「下一页」继续`;
      }
    } catch (err) {
      const message = (err && err.message) || '扫描失败';
      if (/timeout|超时/i.test(message)) {
        // 长扫描在 sidecar 侧可能仍在继续：不能把会话标记为结束，
        // 否则 nextPage 首行直接 return，「下一页」再也点不动、已收集的 key 也丢了。
        state.sessionDone = false;
        const resumable = Boolean(state.sessionId);
        if (resumable) {
          pushScanPage(allKeys, allErrors, dedupeLimited, totalRounds);
          $('pageInfo').textContent = `扫描超时，已保留 ${allKeys.length} 条；扫描仍在后台继续，可点「下一页」接着取`;
          toast('扫描仍在后台继续，可点「下一页」接着取', 'error');
        } else {
          $('pageInfo').textContent = '扫描超时，本次未取到数据，请重试';
          toast('扫描超时，本次未取到数据，请重试', 'error');
        }
        return;
      }
      toast(message, 'error');
      state.sessionDone = true;
    }
  }

  function pushScanPage(keys, errors, dedupeLimited, scannedRounds) {
    state.history.push({
      keys,
      sessionId: state.sessionId,
      done: state.sessionDone,
      errors,
      dedupeLimited,
      scannedRounds,
    });
    state.historyIndex = state.history.length - 1;
    renderCurrentPage();
  }

  async function fetchNextPageOnce(options = {}) {
    const collectOnly = Boolean(options.collectOnly);
    const pattern = $('patternInput').value.trim();
    const count = Number($('countSelect').value) || 50;
    const scan = state.appliedScan;
    const params = { connId: state.connId, count, scanCount: scan.scanCount, rounds: scan.rounds };
    if (pattern) params.pattern = pattern;
    if (state.sessionId) params.sessionId = state.sessionId;

    const page = await rpc('redis/keys', params, { timeoutMs: LONG_TIMEOUT });
    applyEffectiveScan(page);
    state.sessionId = page.sessionId;
    state.sessionDone = page.done;
    if (!collectOnly && (page.keys.length > 0 || page.done)) {
      state.history.push({
        keys: page.keys,
        sessionId: page.sessionId,
        done: page.done,
        errors: page.errors || [],
        dedupeLimited: Boolean(page.dedupeLimited),
        scannedRounds: page.scannedRounds || 0,
      });
      state.historyIndex = state.history.length - 1;
      renderCurrentPage();
    } else if (!collectOnly) {
      setScanErrors(page.errors || [], Boolean(page.dedupeLimited));
      $('pageInfo').textContent = `本页扫描 ${page.scannedRounds || 0} 轮，暂未找到匹配 key…`;
    }
    if (page.errors && page.errors.length) {
      toast(`部分节点扫描失败：${page.errors.map((e) => e.node).join(', ')}（结果可能不完整）`, 'error');
    }
    return page;
  }

  async function nextPage() {
    if (!requireConn()) return;
    if (state.historyIndex < state.history.length - 1) {
      state.historyIndex += 1;
      renderCurrentPage();
      return;
    }
    if (state.sessionDone) return;
    await autoScan();
  }

  function prevPage() {
    if (state.historyIndex > 0) {
      state.historyIndex -= 1;
      renderCurrentPage();
    }
  }

  function setScanErrors(errors, dedupeLimited) {
    const box = $('scanErrors');
    const lines = [];
    if (errors && errors.length) {
      lines.push(`部分节点扫描失败（结果不完整）：${errors.map((e) => `${e.node}：${e.message}`).join('；')}`);
    }
    if (dedupeLimited) lines.push('去重已降级：本次浏览 key 数超过上限，可能出现少量重复行');
    box.hidden = lines.length === 0;
    box.textContent = lines.join('\n');
  }

  function renderCurrentPage() {
    const entry = state.history[state.historyIndex];
    const keys = entry ? entry.keys : [];
    setScanErrors(entry ? entry.errors : null, entry ? entry.dedupeLimited : false);
    const tbody = document.querySelector('#keyTable tbody');
    tbody.innerHTML = keys
      .map((k) => {
        // 非 UTF-8 key 由 sidecar 以 hex 字符串返回（keyEncoding="hex"）：原始字节过不了
        // JSON 边界，因此只展示 + 标 HEX 并禁止点击，避免“点了打不开”。
        const hex = k.keyEncoding === 'hex';
        const openable = k.openable !== false && !hex;
        const label = hex ? `hex:${k.key}` : k.key;
        return (
          `<tr data-key="${escapeHtml(k.key)}" data-openable="${openable ? '1' : '0'}" class="${openable ? '' : 'disabled'}">` +
          `<td>${escapeHtml(label)}${hex ? ' <span class="type-tag">HEX 只读</span>' : ''}</td>` +
          `<td><span class="type-tag">${escapeHtml(k.type || '?')}</span></td>` +
          `<td class="right">${escapeHtml(formatTtl(k.ttl))}</td></tr>`
        );
      })
      .join('');
    for (const tr of tbody.querySelectorAll('tr')) {
      if (tr.dataset.openable !== '1') continue;
      tr.addEventListener('click', () => {
        tbody.querySelectorAll('tr.sel').forEach((x) => x.classList.remove('sel'));
        tr.classList.add('sel');
        loadDetail(tr.dataset.key);
      });
    }
    const hasErrors = Boolean(entry && entry.errors && entry.errors.length);
    const statusText = entry && entry.done ? (hasErrors ? '部分节点失败，结果不完整' : '已到底') : '还有更多';
    const roundsText = entry && entry.scannedRounds ? ` · 本页扫 ${entry.scannedRounds} 轮` : '';
    $('pageInfo').textContent = `${keys.length} 条 · 第 ${state.historyIndex + 1} 批${roundsText} · ${statusText}`;
    $('btnPrev').disabled = state.historyIndex <= 0;
    $('btnNext').disabled = Boolean(entry && entry.done) && state.historyIndex >= state.history.length - 1;
  }

  // ---------- 详情 ----------

  async function loadDetail(key, opts = {}) {
    if (!requireConn()) return;
    try {
      const params = { connId: state.connId, key, count: 50 };
      if (opts.cursor) params.cursor = opts.cursor;
      if (opts.start !== undefined) params.start = opts.start;
      if (opts.end !== undefined) params.end = opts.end;

      const detail = await rpc('redis/key', params);
      state.currentKey = key;
      state.detail = detail;
      if (detail.exists === false || !detail.type) {
        $('detailBody').hidden = true;
        $('detailEmpty').hidden = false;
        $('detailEmpty').textContent = `key 不存在：${key}`;
        return;
      }
      $('detailEmpty').hidden = true;
      $('detailBody').hidden = false;
      renderDetail(detail);
    } catch (err) {
      toast(err.message, 'error');
    }
  }

  function renderDetail(detail) {
    $('dKey').textContent = state.currentKey;
    const meta = detail.meta || {};
    $('dSlot').textContent =
      meta.slot !== undefined && meta.ownerNode
        ? `slot ${meta.slot} → ${meta.ownerNode.host}:${meta.ownerNode.port}`
        : '单机';
    $('dType').textContent = meta.type || detail.type;
    $('dTtl').textContent = formatTtl(meta.ttl);

    const area = $('valueArea');
    area.innerHTML = '';
    const type = detail.type;
    if (type === 'string') renderString(area, detail);
    else if (type === 'hash') renderHash(area, detail);
    else if (type === 'list') renderList(area, detail);
    else if (type === 'set') renderSet(area, detail);
    else if (type === 'zset') renderZset(area, detail);
  }

  function hexBadge() {
    return ' <span class="type-tag">HEX 只读</span>';
  }

  function renderString(area, detail) {
    const value = detail.value || {};
    if (!value.editable) {
      const note = document.createElement('div');
      note.className = 'hex-note';
      const box = document.createElement('div');
      box.className = 'hex-box';
      if (value.truncated) {
        note.textContent = `超大值（${detail.length} 字节）仅展示前 64KB，禁止编辑以免丢失其余数据；如需修改请用 redis-cli`;
        box.textContent = value.text || '';
        box.style.whiteSpace = 'pre-wrap';
        box.style.wordBreak = 'break-all';
      } else {
        note.textContent = '非 UTF-8 二进制值，仅可查看（禁止编辑，以免损坏业务数据）';
        box.textContent = value.hex || '';
      }
      area.append(note, box);
      return;
    }
    const ta = document.createElement('textarea');
    ta.className = 'editor';
    ta.value = value.text || '';

    const bar = document.createElement('div');
    bar.className = 'new-row';

    const pretty = document.createElement('button');
    pretty.textContent = 'JSON 格式化';
    pretty.addEventListener('click', () => {
      try {
        ta.value = JSON.stringify(JSON.parse(ta.value), null, 2);
      } catch {
        toast('当前内容不是合法 JSON', 'error');
      }
    });

    const save = document.createElement('button');
    save.className = 'primary';
    save.textContent = '保存值';
    save.addEventListener('click', () => doEdit({ op: 'setString', value: ta.value }, '覆盖 key 的值'));

    if (value.truncated) {
      const tip = document.createElement('span');
      tip.className = 'muted';
      tip.textContent = `（超大值已截断显示，共 ${detail.length} 字节）`;
      bar.append(tip);
    }
    bar.append(pretty, save);
    area.append(ta, bar);
  }

  function itemText(decoded) {
    return decoded && decoded.editable ? decoded.text : decoded && decoded.hex ? decoded.hex : '';
  }

  function renderHash(area, detail) {
    const table = document.createElement('table');
    table.innerHTML = '<thead><tr><th>field</th><th>value</th><th></th></tr></thead><tbody></tbody>';
    const tbody = table.querySelector('tbody');
    for (const item of detail.items) {
      const tr = document.createElement('tr');
      const fieldEditable = Boolean(item.field && item.field.editable);
      const fieldText = itemText(item.field);
      tr.innerHTML = `<td>${escapeHtml(fieldText)}${fieldEditable ? '' : hexBadge()}</td><td>${escapeHtml(itemText(item.value))}${item.value.editable ? '' : hexBadge()}</td><td></td>`;
      if (item.value.editable && fieldEditable) {
        const editBtn = document.createElement('button');
        editBtn.className = 'ghost';
        editBtn.textContent = '改';
        editBtn.addEventListener('click', () => {
          const next = window.prompt('新的字段值', item.value.text);
          if (next === null) return;
          doEdit({ op: 'hset', field: fieldText, value: next }, `修改 hash 字段「${fieldText}」`);
        });
        tr.lastElementChild.append(editBtn);
      }
      // 二进制 field 以 hex 字符串展示，改/删都会打到错误字段，直接不给按钮。
      if (fieldEditable) {
        const delBtn = document.createElement('button');
        delBtn.className = 'ghost';
        delBtn.textContent = '删';
        delBtn.addEventListener('click', () => doEdit({ op: 'hdel', field: fieldText }, `删除 hash 字段「${fieldText}」`));
        tr.lastElementChild.append(delBtn);
      }
      tbody.appendChild(tr);
    }
    area.appendChild(table);

    const addRow = document.createElement('div');
    addRow.className = 'new-row';
    addRow.innerHTML = '<input placeholder="field" class="f-field"><input placeholder="value" class="f-value"><button>＋ 添加字段</button>';
    addRow.querySelector('button').addEventListener('click', () => {
      const field = addRow.querySelector('.f-field').value;
      const value = addRow.querySelector('.f-value').value;
      if (!field) {
        toast('field 不能为空', 'error');
        return;
      }
      doEdit({ op: 'hset', field, value }, `新增/修改 hash 字段「${field}」`);
    });
    area.appendChild(addRow);
    appendMoreButton(area, detail);
  }

  function renderList(area, detail) {
    const table = document.createElement('table');
    table.innerHTML = '<thead><tr><th>#</th><th>value</th><th></th></tr></thead><tbody></tbody>';
    const tbody = table.querySelector('tbody');
    for (const item of detail.items) {
      const tr = document.createElement('tr');
      tr.innerHTML = `<td>${item.index}</td><td>${escapeHtml(itemText(item.value))}${item.value.editable ? '' : hexBadge()}</td><td></td>`;
      if (item.value.editable) {
        const editBtn = document.createElement('button');
        editBtn.className = 'ghost';
        editBtn.textContent = '改';
        editBtn.addEventListener('click', () => {
          const next = window.prompt(`修改下标 ${item.index} 的值`, item.value.text);
          if (next === null) return;
          doEdit({ op: 'lset', index: item.index, value: next }, `修改 list 下标 ${item.index}`);
        });
        tr.lastElementChild.append(editBtn);

        const delBtn = document.createElement('button');
        delBtn.className = 'ghost';
        delBtn.textContent = '删';
        delBtn.addEventListener('click', () =>
          doEdit(
            { op: 'lrem', value: item.value.text, count: 0 },
            `删除 list 中所有等于「${item.value.text}」的元素（下标 ${item.index}）`
          )
        );
        tr.lastElementChild.append(delBtn);
      }
      tbody.appendChild(tr);
    }
    area.appendChild(table);

    const bar = document.createElement('div');
    bar.className = 'new-row';
    bar.innerHTML = '<input placeholder="值" class="l-value"><button data-dir="lpush">← 左端插入</button><button data-dir="rpush">右端插入 →</button>';
    bar.querySelectorAll('button').forEach((btn) =>
      btn.addEventListener('click', () => {
        const value = bar.querySelector('.l-value').value;
        doEdit({ op: btn.dataset.dir, value }, `向 list ${btn.dataset.dir === 'lpush' ? '左端' : '右端'}插入`);
      })
    );
    area.appendChild(bar);

    const pageRow = document.createElement('div');
    pageRow.className = 'new-row';
    if (detail.start > 0) pageRow.appendChild(pageButton('← 上一段', detail.start - 50, detail.start - 1));
    pageRow.appendChild(pageButton('下一段 →', detail.end + 1, detail.end + 50));
    area.appendChild(pageRow);
  }

  function renderSet(area, detail) {
    const table = document.createElement('table');
    table.innerHTML = '<thead><tr><th>member</th><th></th></tr></thead><tbody></tbody>';
    const tbody = table.querySelector('tbody');
    for (const item of detail.items) {
      const tr = document.createElement('tr');
      const text = itemText(item);
      tr.innerHTML = `<td>${escapeHtml(text)}${item.editable ? '' : hexBadge()}</td><td></td>`;
      // 二进制 member 以 hex 展示，删除会作用到错误的字符串，直接不给按钮。
      if (item.editable) {
        const delBtn = document.createElement('button');
        delBtn.className = 'ghost';
        delBtn.textContent = '删';
        delBtn.addEventListener('click', () => doEdit({ op: 'srem', member: text }, `从 set 删除成员「${text}」`));
        tr.lastElementChild.append(delBtn);
      }
      tbody.appendChild(tr);
    }
    area.appendChild(table);

    const addRow = document.createElement('div');
    addRow.className = 'new-row';
    addRow.innerHTML = '<input placeholder="member"><button>＋ 添加成员</button>';
    addRow.querySelector('button').addEventListener('click', () => {
      const member = addRow.querySelector('input').value;
      if (!member) {
        toast('member 不能为空', 'error');
        return;
      }
      doEdit({ op: 'sadd', member }, `向 set 添加成员「${member}」`);
    });
    area.appendChild(addRow);
    appendMoreButton(area, detail);
  }

  function renderZset(area, detail) {
    const table = document.createElement('table');
    table.innerHTML = '<thead><tr><th>member</th><th class="right">score</th><th></th></tr></thead><tbody></tbody>';
    const tbody = table.querySelector('tbody');
    for (const item of detail.items) {
      const tr = document.createElement('tr');
      const memberEditable = Boolean(item.member && item.member.editable);
      const memberText = itemText(item.member);
      tr.innerHTML = `<td>${escapeHtml(memberText)}${memberEditable ? '' : hexBadge()}</td><td class="right">${item.score}</td><td></td>`;
      // 二进制 member 以 hex 展示，改 score / 删成员都会作用到错误的字符串。
      if (memberEditable) {
        const editBtn = document.createElement('button');
        editBtn.className = 'ghost';
        editBtn.textContent = '改';
        editBtn.addEventListener('click', () => {
          const next = window.prompt(`修改成员「${memberText}」的 score`, String(item.score));
          if (next === null) return;
          const score = Number(next);
          if (Number.isNaN(score)) {
            toast('score 必须是数字', 'error');
            return;
          }
          doEdit({ op: 'zadd', member: memberText, score }, `修改 zset 成员「${memberText}」的 score`);
        });
        const delBtn = document.createElement('button');
        delBtn.className = 'ghost';
        delBtn.textContent = '删';
        delBtn.addEventListener('click', () => doEdit({ op: 'zrem', member: memberText }, `从 zset 删除成员「${memberText}」`));
        tr.lastElementChild.append(editBtn, delBtn);
      }
      tbody.appendChild(tr);
    }
    area.appendChild(table);

    const addRow = document.createElement('div');
    addRow.className = 'new-row';
    addRow.innerHTML = '<input placeholder="member"><input placeholder="score" value="1" style="max-width:90px"><button>＋ 添加成员</button>';
    addRow.querySelector('button').addEventListener('click', () => {
      const inputs = addRow.querySelectorAll('input');
      const member = inputs[0].value;
      const score = Number(inputs[1].value);
      if (!member) {
        toast('member 不能为空', 'error');
        return;
      }
      if (Number.isNaN(score)) {
        toast('score 必须是数字', 'error');
        return;
      }
      doEdit({ op: 'zadd', member, score }, `向 zset 添加成员「${member}」`);
    });
    area.appendChild(addRow);
    appendMoreButton(area, detail);
  }

  function appendMoreButton(area, detail) {
    if (!detail.cursor || detail.cursor === '0') return;
    const row = document.createElement('div');
    row.className = 'new-row';
    const btn = document.createElement('button');
    btn.textContent = '加载更多';
    btn.addEventListener('click', () => loadDetail(state.currentKey, { cursor: detail.cursor }));
    row.appendChild(btn);
    area.appendChild(row);
  }

  function pageButton(label, start, end) {
    const btn = document.createElement('button');
    btn.textContent = label;
    btn.addEventListener('click', () => loadDetail(state.currentKey, { start, end }));
    return btn;
  }

  // ---------- 写操作 ----------

  function confirmDialog(text) {
    return new Promise((resolve) => {
      $('confirmText').textContent = text;
      $('confirmModal').hidden = false;
      const cleanup = () => {
        $('btnConfirmOk').removeEventListener('click', onOk);
        $('btnConfirmCancel').removeEventListener('click', onCancel);
      };
      const onOk = () => {
        cleanup();
        $('confirmModal').hidden = true;
        resolve(true);
      };
      const onCancel = () => {
        cleanup();
        $('confirmModal').hidden = true;
        resolve(false);
      };
      $('btnConfirmOk').addEventListener('click', onOk);
      $('btnConfirmCancel').addEventListener('click', onCancel);
    });
  }

  async function doEdit(edit, description, reloadKey) {
    if (!state.currentKey) return false;
    const ok = await confirmDialog(
      `${description}\n\n连接：${connLabel()}\nkey：${state.currentKey}\n命令：${edit.op}\n\n${auditHint()}`
    );
    if (!ok) return false;
    try {
      const result = await rpc(
        'redis/edit',
        { connId: state.connId, key: state.currentKey, edit },
        { timeoutMs: LONG_TIMEOUT }
      );
      if (result.warning) toast(result.warning, 'error');
      else toast('操作成功');
      await loadDetail(reloadKey || state.currentKey);
      return true;
    } catch (err) {
      toast(err.message, 'error');
      return false;
    }
  }

  async function onTtl() {
    if (!state.currentKey) return;
    const input = window.prompt('新的 TTL（秒）', '3600');
    if (input === null) return;
    const seconds = Number(input);
    if (!Number.isInteger(seconds) || seconds <= 0) {
      toast('TTL 必须是正整数秒', 'error');
      return;
    }
    doEdit({ op: 'expire', seconds }, `设置 TTL 为 ${seconds} 秒`);
  }

  function onPersist() {
    if (!state.currentKey) return;
    doEdit({ op: 'persist' }, '移除 TTL（改为永久）');
  }

  async function onDelete() {
    if (!state.currentKey) return;
    const key = state.currentKey;
    if (!(await doEdit({ op: 'unlink' }, '删除 key（UNLINK）', key))) return;
    $('detailBody').hidden = true;
    $('detailEmpty').hidden = false;
    $('detailEmpty').textContent = 'key 已删除';
    state.currentKey = null;
    refreshBrowse();
  }

  async function onRename() {
    if (!state.currentKey) return;
    const newKey = window.prompt('新的 key 名', state.currentKey);
    if (!newKey || newKey === state.currentKey) return;
    const ok = await doEdit({ op: 'rename', newKey }, `重命名为「${newKey}」`, newKey);
    if (!ok) return;
    state.currentKey = newKey;
    refreshBrowse();
  }

  async function onNewKey() {
    if (!requireConn()) return;
    const key = window.prompt('新 key 名（建议带上业务前缀）');
    if (!key) return;
    const type = (window.prompt('类型：string / hash / list / set / zset', 'string') || '').trim().toLowerCase();
    if (!['string', 'hash', 'list', 'set', 'zset'].includes(type)) {
      toast('不支持的 key 类型', 'error');
      return;
    }
    const edit = { op: 'create', type };
    if (type === 'hash') {
      edit.field = window.prompt('字段名', 'field');
      edit.value = window.prompt('字段值', '');
      if (!edit.field) return;
    } else if (type === 'zset') {
      edit.member = window.prompt('成员', '');
      edit.score = Number(window.prompt('score', '1'));
      if (edit.member === null) return;
    } else if (type === 'set') {
      edit.member = window.prompt('成员', '');
      if (edit.member === null) return;
    } else {
      edit.value = window.prompt('值', '');
      if (edit.value === null) return;
    }

    const ok = await confirmDialog(
      `新建 key（${type}）\n\n连接：${connLabel()}\nkey：${key}\n\n${auditHint()}`
    );
    if (!ok) return;
    try {
      await performCreate(key, edit, false);
    } catch (err) {
      // 后端发现 key 已存在：没有确认就返回 400，提示需要 confirmOverwriteExisting。
      if (!String((err && err.message) || '').includes('confirmOverwriteExisting')) {
        toast(err.message, 'error');
        return;
      }
      const overwrite = await confirmDialog(
        `key 已存在：${key}\n\n继续创建（${type}）会把新数据写入已有 key，string 类型会整 key 覆盖，可能丢失原有数据。\n\n连接：${connLabel()}\n\n${auditHint()}`
      );
      if (!overwrite) return;
      try {
        await performCreate(key, edit, true);
      } catch (retryErr) {
        toast(retryErr.message, 'error');
      }
    }
  }

  async function performCreate(key, edit, confirmExisting) {
    const payload = confirmExisting ? { ...edit, confirmOverwriteExisting: true } : edit;
    await rpc('redis/edit', { connId: state.connId, key, edit: payload }, { timeoutMs: LONG_TIMEOUT });
    toast('创建成功');
    state.currentKey = key;
    await loadDetail(key);
    refreshBrowse();
  }

  // ---------- 连接编辑 ----------

  function openConnModal(conn) {
    state.editingConnId = conn ? conn.id : null;
    $('connModalTitle').textContent = conn ? `编辑连接：${conn.name}` : '新建连接';
    $('fName').value = conn ? conn.name : '';
    $('fHost').value = conn ? conn.host : '';
    $('fPort').value = conn ? conn.port : 7001;
    $('fPassword').value = '';
    $('fPassword').placeholder = conn && (conn.password || conn.hasPassword) ? '留空表示不修改密码' : '留空表示无密码';
    $('fTls').checked = conn ? Boolean(conn.tls) : false;
    $('fCa').value = conn ? conn.caCertPath || '' : '';
    $('fCaPem').value = conn ? conn.caPem || '' : '';
    $('fSkipHost').checked = conn ? Boolean(conn.skipHostnameVerify) : false;
    $('fCluster').checked = conn ? Boolean(conn.cluster) : true;
    $('fDb').value = conn ? conn.db || 0 : 0;
    $('connTestResult').textContent = '';
    $('connTestResult').className = 'test-result';
    $('btnTestConn').disabled = !conn;
    $('btnDeleteConn').hidden = !conn;
    $('connModal').hidden = false;
  }

  function collectConnForm() {
    const body = {
      name: $('fName').value.trim(),
      host: $('fHost').value.trim(),
      port: Number($('fPort').value),
      tls: $('fTls').checked,
      caCertPath: $('fCa').value.trim(),
      caPem: $('fCaPem').value.trim(),
      skipHostnameVerify: $('fSkipHost').checked,
      cluster: $('fCluster').checked,
      db: Number($('fDb').value || 0),
    };
    if (state.editingConnId) body.id = state.editingConnId;
    const pwd = $('fPassword').value;
    if (pwd) {
      body.password = pwd;
    } else if (state.editingConnId) {
      // 留空表示不修改密码：config/load 返回含密码的配置，直接复用，
      // 避免把占位符写进 connections.json 导致连接失效。
      const existing = state.connections.find((c) => c.id === state.editingConnId);
      body.password = existing && existing.password ? existing.password : '';
    }
    return body;
  }

  async function saveConn() {
    try {
      const body = collectConnForm();
      if (!body.name) {
        toast('请填写连接名称', 'error');
        return;
      }
      if (!body.host) {
        toast('请填写 Host', 'error');
        return;
      }
      const saved = await rpc('config/save', { connection: body });
      const conn = (saved && saved.connection) || body;
      await cacheConnection(conn.id, body);
      $('connModal').hidden = true;
      const wasCurrent = state.connId === conn.id;
      await loadConnections(conn.id);
      toast('连接已保存');
      if (wasCurrent) await connect();
    } catch (err) {
      toast(err.message, 'error');
    }
  }

  async function testConn() {
    if (!state.editingConnId) return;
    const out = $('connTestResult');
    out.className = 'test-result';
    out.textContent = '测试中…（先保存当前表单）';
    try {
      const body = collectConnForm();
      const saved = await rpc('config/save', { connection: body });
      const conn = (saved && saved.connection) || body;
      await loadConnections(conn.id);
      const result = await rpc('redis/test', { connId: conn.id });
      if (result.ok) {
        out.className = 'test-result ok';
        const topo = (result.topology || [])
          .map((t) => `${t.master.host}:${t.master.port}(${t.start}-${t.end})`)
          .join(' · ');
        out.textContent = topo ? `连接成功：${topo}` : '连接成功（单机）';
        if (state.connId === conn.id) await connect();
      } else {
        out.className = 'test-result err';
        out.textContent = `连接失败：${result.message}`;
      }
    } catch (err) {
      out.className = 'test-result err';
      out.textContent = `连接失败：${err.message}`;
    }
  }

  async function restoreCache() {
    const cached = await readCache();
    if (!cached.length) return;
    const ok = await confirmDialog(
      `将从浏览器缓存恢复 ${cached.length} 个连接配置（含密码）到插件配置。\n\n（插件当前没有连接，恢复后可继续使用）`
    );
    if (!ok) return;
    let restored = 0;
    for (const c of cached) {
      try {
        const saved = await rpc('config/save', {
          connection: {
            name: c.name,
            host: c.host,
            port: c.port,
            password: c.password === '__KEEP__' ? '' : c.password || '',
            tls: !!c.tls,
            caCertPath: c.caCertPath || '',
            caPem: c.caPem || '',
            skipHostnameVerify: !!c.skipHostnameVerify,
            cluster: !!c.cluster,
            db: c.db || 0,
          },
        });
        c.id = (saved && saved.connection && saved.connection.id) || c.id;
        restored += 1;
      } catch (err) {
        toast(`恢复「${c.name}」失败：${err.message}`, 'error');
      }
    }
    await writeCache(cached);
    await loadConnections();
    toast(`已从浏览器缓存恢复 ${restored} 个连接`);
  }

  async function deleteConn() {
    if (!state.editingConnId) return;
    const conn = state.connections.find((c) => c.id === state.editingConnId);
    const ok = await confirmDialog(
      `删除连接「${conn ? conn.name : state.editingConnId}」？\n（只删除本地连接配置，不会动 Redis 数据）`
    );
    if (!ok) return;
    try {
      await rpc('config/delete', { id: state.editingConnId });
      await removeFromCache(state.editingConnId);
      if (state.connId === state.editingConnId) {
        state.connId = null;
        $('connStatus').textContent = '未连接';
        $('connStatus').className = 'badge gray';
        $('topologyBar').hidden = true;
        $('detailBody').hidden = true;
        $('detailEmpty').hidden = false;
        $('detailEmpty').textContent = '在左侧点击一个 key，或先连接 Redis';
      }
      $('connModal').hidden = true;
      await loadConnections();
      toast('连接已删除');
    } catch (err) {
      toast(err.message, 'error');
    }
  }

  // ---------- 绑定与初始化 ----------

  function bind() {
    $('btnConnect').addEventListener('click', connect);
    $('btnNewConn').addEventListener('click', () => openConnModal(null));
    $('btnEditConn').addEventListener('click', () => {
      const conn = currentConn();
      if (!conn) {
        toast('请先选择一个连接', 'error');
        return;
      }
      openConnModal(conn);
    });
    $('btnRefresh').addEventListener('click', refreshBrowse);
    $('btnPrev').addEventListener('click', prevPage);
    $('btnNext').addEventListener('click', nextPage);
    $('patternPreset').addEventListener('change', () => {
      const value = $('patternPreset').value;
      if (value === '__custom__') $('patternInput').focus();
      else $('patternInput').value = value;
    });
    $('patternInput').addEventListener('keydown', (e) => {
      if (e.key === 'Enter') refreshBrowse();
    });
    $('countSelect').addEventListener('change', refreshBrowse);
    $('scanCountInput').addEventListener('change', onScanSettingsChanged);
    $('roundsInput').addEventListener('change', onScanSettingsChanged);
    $('btnCancelConn').addEventListener('click', () => {
      $('connModal').hidden = true;
    });
    $('btnSaveConn').addEventListener('click', saveConn);
    $('btnTestConn').addEventListener('click', testConn);
    $('btnTtl').addEventListener('click', onTtl);
    $('btnPersist').addEventListener('click', onPersist);
    $('btnDelete').addEventListener('click', onDelete);
    $('btnRename').addEventListener('click', onRename);
    $('btnNewKey').addEventListener('click', onNewKey);
    $('btnDeleteConn').addEventListener('click', deleteConn);
    $('btnRestoreCache').addEventListener('click', restoreCache);
  }

  function showEnvBanner(text) {
    const banner = $('envBanner');
    if (!banner) return;
    banner.textContent = text;
    banner.hidden = false;
  }

  async function loadPluginInfo() {
    try {
      const info = await rpc('plugin/data', {});
      state.auditPath = (info && info.auditPath) || '';
      if (state.auditPath) {
        const bar = $('auditInfo');
        bar.textContent = `审计日志：${state.auditPath}`;
        bar.title = state.auditPath;
        bar.hidden = false;
      }
    } catch (err) {
      console.warn('[dbx-redis] 读取插件数据目录失败：', err);
    }
  }

  async function init() {
    bind();
    await loadScanSettings();
    if (!rpcReady) {
      showEnvBanner(
        '未检测到 DBX 宿主（window.dbxPlugin 不存在）：页面只能展示界面，无法读取连接或访问 Redis。请在 DBX 中通过插件工作台打开本插件。'
      );
      $('connStatus').textContent = '缺少 DBX 宿主';
      $('connStatus').className = 'badge gray';
      $('pageInfo').textContent = '未连接 DBX 宿主，RPC 不可用';
      $('detailEmpty').textContent = '未检测到 DBX 宿主，无法加载数据';
      return;
    }
    try {
      await loadPluginInfo();
      await loadConnections();
      const last = readLastConnId();
      if (last && state.connections.some((c) => c.id === last)) await connect();
    } catch (err) {
      toast(err.message, 'error');
    }
  }

  init();
})();
