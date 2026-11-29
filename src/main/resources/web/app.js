(() => {
  "use strict";
  const $ = id => document.getElementById(id);
  const state = {
    id: null, token: "", report: null, operator: null, subtask: null,
    preview: null, applied: null, schemas: [], history: [], pageIndex: -1,
    revision: 0, generation: 0, busy: false, operation: "", files: [],
    raw: false, errors: []
  };
  const fields = ["state-name", "key-contains", "value-contains", "map-key-contains", "timer-from", "timer-to", "page-limit"];
  const labels = {
    UNAUTHORIZED: "访问令牌无效，请重新输入团队访问令牌。",
    SESSION_LIMIT: "服务器分析会话已达上限。请结束空闲会话后重试。",
    BUSY: "当前会话正在执行其他操作，请稍后重试。",
    INVALID_STATE: "会话当前无法执行此操作，请检查导入状态。",
    PAYLOAD_TOO_LARGE: "上传内容超过服务器限额，请减少文件大小或联系管理员。",
    DISK_LIMIT: "快照超过会话磁盘限额。请选择较小快照或联系管理员。",
    IMPORT_FAILED: "导入失败。请检查 MinIO 地址、凭据、对象 Key 和快照引用文件是否完整。",
    PREVIEW_FAILED: "状态读取失败。请查看诊断，核对快照版本、文件完整性和作业 JAR。",
    INVALID_QUERY: "筛选条件无效，请检查状态名、每页上限和 Timer 时间范围。",
    NOT_FOUND: "分析会话已失效或不存在，请重新导入快照。"
  };
  const availability = {PRESENT: "可读取", EMBEDDED: "内嵌", MISSING: "缺失", SIZE_MISMATCH: "大小不符", UNMAPPED: "未映射", REJECTED: "拒绝", UNSUPPORTED: "未支持", UNREADABLE: "读取失败"};
  const text = (node, value) => { node.textContent = String(value ?? ""); };
  const clip = (value, limit = 160) => String(value).length > limit ? String(value).slice(0, limit) + "…" : String(value);
  const bytes = value => {
    const n = Number(value);
    if (!Number.isFinite(n) || n < 0) return "—";
    if (n < 1024) return `${n} B`;
    const rank = Math.min(Math.floor(Math.log(n) / Math.log(1024)), 4);
    return `${(n / 1024 ** rank).toFixed(1)} ${["B", "KiB", "MiB", "GiB", "TiB"][rank]}`;
  };
  const opLabel = op => op.operatorName || op.operatorUid || `未命名算子 · ${String(op.operatorId).slice(0, 8)}`;
  const selectedSubtask = () => !!state.report && !!state.operator && Number.isInteger(state.subtask);
  const delay = milliseconds => new Promise(resolve => setTimeout(resolve, milliseconds));

  class RequestError extends Error {
    constructor(code, message, status) { super(message); this.code = code; this.status = status; }
  }

  async function api(path, options = {}) {
    const headers = new Headers(options.headers || {});
    headers.set("Authorization", `Bearer ${state.token}`);
    let response;
    try { response = await fetch(path, {...options, headers, cache: "no-store", credentials: "same-origin"}); }
    catch (_) { throw new RequestError("NETWORK", "无法连接分析服务。请检查网络后重试。", 0); }
    if (response.status === 204) return null;
    let payload;
    try { payload = await response.json(); }
    catch (_) { throw new RequestError("RESPONSE", "服务返回了无法读取的响应，请重试或联系管理员。", response.status); }
    if (!response.ok) {
      const code = payload.error || (response.status === 404 ? "NOT_FOUND" : "REQUEST_FAILED");
      throw new RequestError(code, labels[code] || payload.message || `请求失败（${response.status}）`, response.status);
    }
    return payload;
  }

  const jsonPost = (path, body) => api(path, {method: "POST", headers: {"Content-Type": "application/json"}, body: JSON.stringify(body)});
  const sessionPath = id => `/api/sessions/${encodeURIComponent(id)}`;

  function showError(error, scope = "操作") {
    const message = error instanceof Error ? error.message : String(error);
    text($("notice"), message);
    $("notice").hidden = false;
    state.errors.push({scope, severity: "ERROR", message});
    if (state.errors.length > 20) state.errors.shift();
    renderDiagnostics();
    if (error.status === 401) {
      $("import-panel").open = true;
      $("token").focus();
    }
  }

  function clearNotice() { $("notice").hidden = true; text($("notice"), ""); }

  function setBusy(busy, operation = "") {
    state.busy = busy;
    state.operation = operation;
    document.querySelectorAll("#import-form input, #import-form select, #import-form button").forEach(node => { node.disabled = busy; });
    document.querySelectorAll(".subtask-button").forEach(node => { node.disabled = busy; });
    $("operator-search").disabled = busy || !state.report;
    $("filter-fields").disabled = busy || !selectedSubtask();
    $("export-report").disabled = busy || !state.report;
    $("export-csv").disabled = busy || !state.preview?.entries?.length;
    $("previous-page").disabled = busy || !state.preview || state.pageIndex <= 0;
    $("next-page").disabled = busy || !state.preview?.page?.hasMore || !(state.preview.page.nextOffset > state.preview.page.offset);
    $("end-session").disabled = !state.id || operation === "import" || operation === "closing";
    $("end-session").textContent = busy && operation === "preview" ? "取消读取并结束会话" : "结束当前会话";
    $("cancel-import").disabled = operation === "closing";
    $("load-data").textContent = busy && operation === "preview" ? "正在读取…" : "加载数据";
    $("workspace").setAttribute("aria-busy", String(busy && operation === "preview"));
    document.querySelectorAll("#schema-table button").forEach(node => { node.disabled = busy; });
  }

  function emptyData(title, message) {
    $("data-table-wrap").hidden = true;
    $("data-empty").hidden = false;
    text($("data-empty").querySelector("h3"), title);
    const paragraphs = $("data-empty").querySelectorAll("p");
    text(paragraphs[0], message);
    text(paragraphs[1], "读取范围是一个子任务的当前页，其他子任务需要分别选择并加载。");
  }

  function dataStatus(message, tone = "") {
    text($("data-status"), message);
    $("data-status").className = `data-status ${tone}`.trim();
  }

  function updateScope() {
    const parts = [state.report ? `快照 ${state.report.checkpointId}` : "快照",
      state.operator ? opLabel(state.operator) : "选择算子",
      Number.isInteger(state.subtask) ? `子任务 ${state.subtask}/${state.operator.parallelism}` : "选择子任务",
      state.preview ? `第 ${state.pageIndex + 1} 页` : "尚未读取"];
    $("scope-trail").replaceChildren(...parts.map((value, i) => {
      const node = document.createElement(i === parts.length - 1 ? "strong" : "span");
      text(node, value); return node;
    }));
    if (state.operator) {
      text($("selection-info"), `名称：${state.operator.operatorName || "未记录"} · UID：${state.operator.operatorUid || "未记录"} · Hash：${state.operator.operatorId} · 并行度 ${state.operator.parallelism}`);
    } else text($("selection-info"), state.report ? "展开算子并选择具体子任务；子任务编号表示并行实例。" : "先导入快照，再选择一个具体子任务查看状态数据。");
  }

  function resetPreview(resetConditions = true) {
    state.preview = null; state.applied = null; state.history = []; state.pageIndex = -1; state.revision++;
    if (resetConditions) {
      state.schemas = [];
      fields.filter(id => id !== "page-limit").forEach(id => { $(id).value = ""; });
      $("state-name").replaceChildren(new Option("全部状态", ""));
    }
    text($("page-summary"), "未加载页面");
    updateScope(); renderSchema(); renderDiagnostics();
    setBusy(state.busy, state.operation);
  }

  function selectOperator(op, subtask = null) {
    if (state.busy || state.operator?.operatorId === op.operatorId && state.subtask === subtask) return;
    state.operator = op; state.subtask = subtask; state.errors = [];
    clearNotice(); resetPreview(); renderFiles();
    document.querySelectorAll(".operator-node").forEach(node => node.classList.toggle("selected", node.dataset.operator === op.operatorId && subtask === null));
    document.querySelectorAll(".subtask-button").forEach(node => node.setAttribute("aria-current", String(node.dataset.operator === op.operatorId && Number(node.dataset.subtask) === subtask)));
    if (Number.isInteger(subtask)) {
      emptyData(`子任务 ${subtask} 尚未读取`, "可先填写筛选条件，或直接点击“加载数据”读取第一页和状态 Schema。");
      dataStatus("尚未读取当前子任务。请点击“加载数据”。");
    } else {
      emptyData("请选择具体子任务", "当前选中的是算子。请选择其下的一个并行实例，读取该子任务保存的状态。");
      dataStatus("当前范围为算子；选择具体子任务后可读取状态数据。");
    }
  }

  function renderOperators() {
    const container = $("operator-tree"); container.replaceChildren();
    $("operator-search").value = "";
    $("operator-search-status").hidden = true;
    const ops = state.report?.operators || [];
    text($("operator-count"), state.report ? String(ops.length) : "—");
    if (!ops.length) {
      const note = document.createElement("p"); note.className = "rail-empty";
      text(note, state.report ? "快照未记录可展示的算子。请查看诊断。" : "导入后显示快照中实际记录的算子。");
      container.append(note); return;
    }
    for (const op of ops) {
      const node = document.createElement("details"); node.className = "operator-node";
      node.dataset.operator = op.operatorId;
      node.dataset.search = `${opLabel(op)} ${op.operatorUid || ""} ${op.operatorId}`.toLowerCase();
      const summary = document.createElement("summary"); text(summary, opLabel(op));
      summary.title = `名称：${op.operatorName || "未记录"}\nUID：${op.operatorUid || "未记录"}\nHash：${op.operatorId}`;
      const hash = document.createElement("span"); hash.className = "operator-id";
      text(hash, `${String(op.operatorId).slice(0, 12)} · ${op.parallelism} 个并行实例`); summary.append(hash);
      summary.addEventListener("click", event => { if (state.busy) event.preventDefault(); else selectOperator(op); });
      const children = document.createElement("div"); children.className = "subtask-list";
      for (const child of op.subtasks || []) {
        const button = document.createElement("button"); button.type = "button"; button.className = "subtask-button";
        button.dataset.operator = op.operatorId; button.dataset.subtask = String(child.index);
        button.setAttribute("aria-current", "false");
        const label = document.createElement("span"), size = document.createElement("span");
        text(label, `子任务 ${child.index}/${op.parallelism}`); text(size, bytes(child.referencedStateBytes));
        button.append(label, size); button.addEventListener("click", () => selectOperator(op, child.index));
        children.append(button);
      }
      node.append(summary, children); container.append(node);
    }
  }

  function renderReport(report) {
    state.report = report; state.operator = null; state.subtask = null; state.errors = [];
    text($("snapshot-title"), `快照 ${report.checkpointId}`);
    text($("snapshot-meta"), `Flink ${report.runtimeVersion} · 元数据 v${report.metadataVersion} · ${report.operators?.length || 0} 个算子 · 引用 ${bytes(report.referencedStateBytes)}`);
    resetPreview(); renderOperators(); renderFiles();
    emptyData("选择一个子任务开始分析", "左侧展开目标算子，选择一个具体子任务后加载数据。名称和 UID 缺失时显示元数据中的 Hash。");
    dataStatus("快照已导入。尚未读取任何子任务的状态数据。");
    $("import-panel").open = false;
    $("workspace").focus({preventScroll: true});
  }

  function detail(label, value, context = "") {
    text($("value-title"), label); text($("value-context"), context);
    text($("value-content"), value === null || value === undefined ? "此字段无值或无法读取。" : String(value));
    text($("copy-status"), "");
    $("value-dialog").dataset.copyable = String(value !== null && value !== undefined);
    $("copy-value").disabled = value === null || value === undefined;
    $("value-dialog").showModal();
  }

  function cell(row, label, value, options = {}) {
    const td = document.createElement("td");
    if (value === null || value === undefined) {
      td.className = "cell-empty"; td.textContent = "—"; td.title = "此字段无值或无法读取";
    } else {
      const button = document.createElement("button"); button.type = "button"; button.className = "cell-value";
      if (options.mono) button.classList.add("mono");
      const display = String(value) === "" ? '""' : String(value);
      text(button, clip(display));
      button.title = `${clip(display, 240)}\n查看已读取内容`;
      let context = options.context || "";
      if (options.time && Number.isFinite(Number(value))) {
        try { context = `UTC：${new Date(Number(value)).toISOString()} · 原始毫秒值`; } catch (_) { /* The stored long can exceed calendar range. */ }
      }
      button.addEventListener("click", () => detail(label, value, context));
      td.append(button);
    }
    row.append(td); return td;
  }

  function renderData() {
    const preview = state.preview;
    if (!preview) return;
    if (!preview.entries?.length) {
      emptyData("当前条件未返回记录", preview.page?.complete ? "这不表示整个算子没有状态。可调整筛选条件，或分别读取其他子任务。" : "当前读取不完整。请在诊断中检查未支持的类型、解码问题或读取错误。");
    } else {
      $("data-empty").hidden = true; $("data-table-wrap").hidden = false;
      const table = $("data-table");
      const columns = state.raw ? [
        ["状态名", "stateName"], ["Key-group", "keyGroup"], ["Key 原始 HEX", "keyHex"], ["Value 原始 HEX", "valueHex"], ["解码结果", "decodeStatus"]
      ] : [
        ["状态名", "stateName"], ["Key", "key"], ["Map key", "mapKey"], ["Value", "value"], ["Timer 时间（ms）", "timerTimestamp"], ["Timer 类型", "timerType"], ["Namespace", "namespace"], ["TTL 时间戳（ms）", "ttlTimestamp"], ["Key-group", "keyGroup"], ["解码结果", "decodeStatus"]
      ];
      const heading = document.createElement("tr");
      columns.forEach(([label]) => { const th = document.createElement("th"); th.scope = "col"; text(th, label); heading.append(th); });
      table.tHead.replaceChildren(heading);
      const body = document.createDocumentFragment();
      for (const entry of preview.entries) {
        const row = document.createElement("tr");
        for (const [label, key] of columns) {
          const td = cell(row, label, entry[key], {mono: key.endsWith("Hex"), time: key === "timerTimestamp" || key === "ttlTimestamp"});
          if (key === "decodeStatus") td.className = String(entry[key]).startsWith("DECODED") ? "status-word decoded" : "status-word raw";
        }
        body.append(row);
      }
      table.tBodies[0].replaceChildren(body);
      $("data-table-wrap").scrollTop = 0;
    }
    const page = preview.page || {};
    let message, tone;
    if (page.hasMore) {
      message = page.complete ? "还有下一页。使用“下一页”继续读取当前条件。" : "还有下一页；已遇到未解码或未支持的数据，结果可能不完整。请查看诊断。";
      tone = page.complete ? "" : "partial";
    } else {
      message = page.complete ? "已遍历全部符合条件的可解码记录，仅限当前子任务的受支持读取范围。" : "已到当前可读数据末尾；存在解码、未支持类型或读取缺口，结果不完整。请查看诊断。";
      tone = page.complete ? "complete" : "partial";
    }
    const decoded = preview.entries.filter(entry => String(entry.decodeStatus).startsWith("DECODED")).length;
    const partial = preview.entries.filter(entry => String(entry.decodeStatus).startsWith("PARTIAL")).length;
    dataStatus(`${message} 本页完整解码 ${decoded} 条，部分解码 ${partial} 条，其他 ${preview.entries.length - decoded - partial} 条。`, tone);
    text($("page-summary"), `第 ${state.pageIndex + 1} 页 · 本页 ${preview.entries.length} 条 · 本次已扫描 ${page.scanned ?? "—"} 条 · 游标 ${page.offset ?? 0}`);
    $("page-summary").title = "扫描量是本次请求检查的记录数，不代表累计或总记录数。TTL 为存储的访问时间，工具不判断过期。";
    updateScope();
  }

  function renderSchema() {
    const schemas = state.schemas;
    text($("schema-count"), schemas.length ? String(schemas.length) : "");
    $("schema-table-wrap").hidden = !schemas.length;
    text($("schema-summary"), schemas.length ? `当前子任务已读取 ${schemas.length} 个状态 Schema。可将某个状态填入数据筛选；更改筛选后需重新加载。` : selectedSubtask() ? "当前子任务尚未返回 Schema。点击状态数据页的“加载数据”读取；未返回不表示没有状态。" : "选择具体子任务并加载数据后，显示实际状态 Schema。");
    const body = $("schema-table").tBodies[0]; body.replaceChildren();
    schemas.forEach(schema => {
      const row = document.createElement("tr");
      for (const [label, key] of [["状态名", "name"], ["类型", "type"], ["Key 序列化器", "keySerializer"], ["Namespace 序列化器", "namespaceSerializer"], ["Value 序列化器", "valueSerializer"]]) cell(row, label, schema[key]);
      const td = document.createElement("td"), button = document.createElement("button");
      button.type = "button"; button.className = "button quiet"; button.textContent = "筛选此状态";
      button.addEventListener("click", () => {
        if (state.busy) return;
        if ($("state-name").value !== schema.name) { $("state-name").value = schema.name; filterChanged(); }
        switchTab("data"); $("load-data").focus();
      }); td.append(button); row.append(td); body.append(row);
    });
  }

  function renderFiles() {
    const files = (state.report?.files || []).filter(file => !state.operator || file.operatorId === state.operator.operatorId && (state.subtask === null || file.subtask === state.subtask));
    text($("file-count"), state.report ? String(files.length) : "");
    text($("files-summary"), state.report ? `当前选择范围内 ${files.length} 个文件引用。文件数与声明大小来自快照句柄，不是状态记录数。` : "导入后显示元数据引用的状态文件；选择算子或子任务可缩小范围。");
    $("files-table-wrap").hidden = !files.length;
    const body = $("files-table").tBodies[0]; body.replaceChildren();
    files.forEach(file => {
      const row = document.createElement("tr");
      cell(row, "子任务", file.subtask); cell(row, "类别", file.category); cell(row, "句柄类型", file.handleType);
      cell(row, "本地状态", availability[file.availability] || file.availability); cell(row, "声明大小", bytes(file.declaredBytes));
      cell(row, "原始路径", file.logicalPath); cell(row, "服务器本地路径", file.localPath); body.append(row);
    });
  }

  function renderDiagnostics() {
    const entries = (state.report?.diagnostics || []).map(item => ({scope: "快照", ...item}));
    for (const warning of state.preview?.warnings || []) entries.push({scope: `数据第 ${state.pageIndex + 1} 页`, severity: state.preview.page.complete ? "INFO" : "WARN", message: warning});
    entries.push(...state.errors);
    text($("diagnostic-count"), entries.length ? String(entries.length) : "");
    text($("diagnostics-summary"), entries.length ? `${entries.length} 条诊断。数据页提示只对应当前子任务与条件；点击说明可查看并复制详情。` : "当前没有诊断提示。未读取状态数据前，不代表全部状态已验证。");
    $("diagnostics-table-wrap").hidden = !entries.length;
    const body = $("diagnostics-table").tBodies[0]; body.replaceChildren();
    entries.forEach(item => {
      const row = document.createElement("tr");
      cell(row, "范围", item.scope); cell(row, "级别", item.severity); cell(row, "诊断说明", item.message); body.append(row);
    });
  }

  function switchTab(name, focus = false) {
    document.querySelectorAll("[data-tab]").forEach(button => {
      const active = button.dataset.tab === name;
      button.classList.toggle("active", active); button.setAttribute("aria-selected", String(active));
      button.tabIndex = active ? 0 : -1;
      $(`panel-${button.dataset.tab}`).hidden = !active;
      if (active && focus) button.focus();
    });
  }

  function filterChanged() {
    if (state.busy || !selectedSubtask()) return;
    state.errors = [];
    resetPreview(false); clearNotice();
    emptyData("筛选条件已修改", "当前页和翻页游标已清除。点击“加载数据”从第一页应用条件；不会自动发起读取。");
    dataStatus("尚未应用当前筛选条件。文本区分大小写，多个条件同时满足。");
  }

  function parseTime(input, label) {
    const value = input.trim();
    if (!value) return null;
    let timestamp;
    if (/^[+-]?\d+$/.test(value)) timestamp = Number(value);
    else {
      if (!/(?:Z|[+-]\d{2}:\d{2})$/i.test(value) || !/^\d{4}-\d{2}-\d{2}T/.test(value)) throw new Error(`${label}需使用毫秒整数或带时区的 ISO 时间，如 2026-01-01T00:00:00Z。`);
      const fraction = value.match(/\.(\d+)(?:Z|[+-]\d{2}:\d{2})$/i)?.[1];
      if (fraction && /[1-9]/.test(fraction.slice(3))) throw new Error(`${label}仅支持毫秒精度，请不要填写更细的时间。`);
      timestamp = Date.parse(value);
    }
    if (!Number.isSafeInteger(timestamp)) throw new Error(`${label}无效或超出浏览器可精确表示的毫秒整数范围。`);
    return timestamp;
  }

  function requestConditions() {
    const from = parseTime($("timer-from").value, "Timer 起始时间"), to = parseTime($("timer-to").value, "Timer 截止时间");
    if (from !== null && to !== null && from > to) throw new Error("Timer 起始时间不能晚于截止时间。");
    const valueContains = $("value-contains").value || null, mapKeyContains = $("map-key-contains").value || null;
    if ((from !== null || to !== null) && (valueContains || mapKeyContains)) throw new Error("Timer 没有业务 Value 或 Map key。使用 Timer 时间条件时，请清空这两项。");
    return {limit: Number($("page-limit").value), stateName: $("state-name").value || null,
      keyContains: $("key-contains").value || null, valueContains, mapKeyContains, timerFrom: from, timerTo: to};
  }

  async function loadPage(offset = 0, targetIndex = 0, conditions = null) {
    if (state.busy || !selectedSubtask()) return;
    let request;
    try { request = {...(conditions || requestConditions()), operatorId: state.operator.operatorId, subtask: state.subtask, offset}; }
    catch (error) { showError(error, "筛选"); return; }
    const id = state.id, revision = state.revision, generation = state.generation;
    clearNotice(); setBusy(true, "preview");
    dataStatus(`正在读取子任务 ${state.subtask} 的第 ${targetIndex + 1} 页…${state.preview ? ` 暂时保留第 ${state.pageIndex + 1} 页结果。` : ""}`);
    try {
      const result = await jsonPost(sessionPath(id) + "/preview", request);
      if (id !== state.id || revision !== state.revision || generation !== state.generation) return;
      if (!result.page || !Array.isArray(result.entries) || !Array.isArray(result.schemas)) throw new Error("服务返回的数据页结构不完整，请重试。");
      state.preview = result; state.applied = request; state.schemas = result.schemas;
      state.history = state.history.slice(0, targetIndex); state.history.push(result.page.offset); state.pageIndex = targetIndex;
      const selectedState = $("state-name").value;
      $("state-name").replaceChildren(new Option("全部状态", ""));
      const names = new Set(result.schemas.map(schema => schema.name));
      if (selectedState) names.add(selectedState);
      names.forEach(name => { if (name) $("state-name").add(new Option(name, name)); });
      $("state-name").value = selectedState;
      renderData(); renderSchema(); renderDiagnostics(); switchTab("data");
    } catch (error) {
      if (id !== state.id || generation !== state.generation) return;
      if (state.preview) renderData();
      else { emptyData("读取未完成", "请查看诊断，检查版本、文件和作业 JAR 后重试。已有 Schema 会保留。"); dataStatus("本次读取失败，未获得当前条件的数据页。", "partial"); }
      showError(error, `读取第 ${targetIndex + 1} 页`);
    } finally { if (id === state.id && generation === state.generation) setBusy(false); }
  }

  async function pollImport(id, generation) {
    while (id === state.id && generation === state.generation) {
      const session = await api(sessionPath(id));
      if (id !== state.id || generation !== state.generation) return;
      if (session.status === "READY") {
        if (!session.report) throw new Error("导入已完成，但服务没有返回快照报告，请重新导入。");
        renderReport(session.report); $("import-progress").hidden = true; setBusy(false); return;
      }
      if (session.status === "FAILED") throw new RequestError(session.error?.error || "IMPORT_FAILED", session.error?.message || labels.IMPORT_FAILED, 400);
      const progress = session.progress || {};
      const phase = {STARTING: "正在准备导入会话…", METADATA: "正在读取快照元数据…", DOWNLOADING: "正在下载元数据引用的状态文件…", ANALYZING: "正在解析快照并检查文件完整性…", COMPLETE: "正在完成快照导入…"};
      text($("progress-message"), phase[progress.phase] || "正在下载并解析快照引用文件，请稍候。");
      text($("progress-count"), `${progress.files ?? 0} 个文件 · ${bytes(progress.bytes ?? 0)}`);
      await delay(900);
    }
  }

  async function startImport(event) {
    event.preventDefault();
    if (state.busy) return;
    const form = $("import-form");
    if (!form.reportValidity()) return;
    $("import-validation").hidden = true;
    state.token = $("token").value.trim();
    if (!state.token) { showError(new Error("请输入团队访问令牌。")); $("token").focus(); return; }
    const payload = {endpoint: $("endpoint").value.trim(), bucket: $("bucket").value.trim(), metadataKey: $("metadata-key").value.trim(),
      accessKey: $("access-key").value.trim(), secretKey: $("secret-key").value, region: $("region").value.trim() || "us-east-1",
      pathStyle: $("path-style").checked, originalPrefix: $("original-prefix").value.trim() || null};
    const generation = ++state.generation;
    clearNotice(); setBusy(true, "import");
    $("import-progress").hidden = false; text($("progress-title"), "正在导入快照"); text($("progress-message"), "创建服务器分析会话…");
    text($("progress-count"), "等待文件信息");
    try {
      if (state.id) { try { await api(sessionPath(state.id), {method: "DELETE"}); } catch (e) { if (e.status !== 404) throw e; } }
      if (generation !== state.generation) return;
      state.id = null; clearWorkspace();
      const session = await api("/api/sessions", {method: "POST"});
      if (generation !== state.generation) {
        if (session.id) { try { await api(sessionPath(session.id), {method: "DELETE"}); } catch (_) { /* The server also expires abandoned sessions. */ } }
        return;
      }
      state.id = session.id;
      if (!state.id) throw new Error("服务没有返回分析会话 ID，请重试。");
      for (let index = 0; index < state.files.length; index++) {
        const file = state.files[index];
        text($("progress-message"), `上传 JAR ${index + 1}/${state.files.length}：${file.name}`);
        await api(sessionPath(state.id) + "/jars?name=" + encodeURIComponent(file.name), {method: "POST", headers: {"Content-Type": "application/java-archive"}, body: file});
        if (generation !== state.generation) return;
      }
      text($("progress-message"), "正在读取快照元数据…");
      try { await jsonPost(sessionPath(state.id) + "/import", payload); }
      finally {
        payload.accessKey = ""; payload.secretKey = "";
        if (generation === state.generation) { $("access-key").value = ""; $("secret-key").value = ""; }
      }
      text($("source-summary"), `${payload.bucket} / ${payload.metadataKey}`);
      await pollImport(state.id, generation);
    } catch (error) {
      if (generation !== state.generation) return;
      $("import-progress").hidden = true; $("import-panel").open = true;
      showError(error, "导入"); setBusy(false);
    } finally {
      payload.accessKey = ""; payload.secretKey = "";
      if (generation === state.generation) { $("access-key").value = ""; $("secret-key").value = ""; }
    }
  }

  function clearWorkspace() {
    state.report = null; state.operator = null; state.subtask = null; state.errors = [];
    resetPreview(); renderOperators(); renderFiles();
    text($("snapshot-title"), "尚未导入快照"); text($("snapshot-meta"), "从 MinIO 读取已有快照，无需连接 Flink 集群。");
    emptyData("从快照找到问题的线索", "导入快照后，展开算子并选择子任务。加载得到真实 Schema、解码值和原始字节。");
    dataStatus("请选择具体子任务，再点击“加载数据”。");
    text($("source-summary"), "上传作业 JAR，定位快照元数据");
  }

  async function endSession() {
    if (!state.id && !state.busy) return;
    const id = state.id;
    ++state.generation; setBusy(true, "closing");
    try {
      if (id) await api(sessionPath(id), {method: "DELETE"});
      state.id = null; clearWorkspace(); clearNotice();
      $("access-key").value = ""; $("secret-key").value = "";
      $("import-progress").hidden = true; $("import-panel").open = true; setBusy(false);
      text($("source-summary"), "会话已结束，可重新导入快照");
    } catch (error) {
      if (error.status === 404) { state.id = null; clearWorkspace(); $("import-progress").hidden = true; }
      showError(error, "结束会话"); setBusy(false);
    }
  }

  function download(name, data, type) {
    const url = URL.createObjectURL(new Blob([data], {type})), link = document.createElement("a");
    link.href = url; link.download = name; document.body.append(link); link.click(); link.remove();
    setTimeout(() => URL.revokeObjectURL(url), 1000);
  }

  function renderJars() {
    $("jar-list").replaceChildren(...state.files.map((file, index) => {
      const li = document.createElement("li"), name = document.createElement("span"), remove = document.createElement("button");
      text(name, `${file.name} · ${bytes(file.size)}`); remove.type = "button"; remove.textContent = "移除";
      remove.setAttribute("aria-label", `移除 ${file.name}`); remove.disabled = state.busy;
      remove.addEventListener("click", () => { if (!state.busy) { state.files.splice(index, 1); renderJars(); } });
      li.append(name, remove); return li;
    }));
  }

  $("import-form").addEventListener("submit", startImport);
  $("import-form").addEventListener("invalid", event => {
    event.target.setAttribute("aria-invalid", "true");
    $("import-validation").hidden = false;
  }, true);
  $("import-form").addEventListener("input", event => {
    if (event.target.validity?.valid) event.target.removeAttribute("aria-invalid");
  });
  $("jars").addEventListener("change", event => {
    for (const file of event.target.files) {
      if (!/\.jar$/i.test(file.name)) { showError(new Error("仅支持上传 .jar 文件。"), "上传 JAR"); continue; }
      if (!state.files.some(existing => existing.name === file.name && existing.size === file.size && existing.lastModified === file.lastModified)) state.files.push(file);
    }
    event.target.value = ""; renderJars();
  });
  $("end-session").addEventListener("click", endSession);
  $("cancel-import").addEventListener("click", endSession);
  $("operator-search").addEventListener("input", event => {
    const query = event.target.value.trim().toLowerCase();
    const nodes = [...document.querySelectorAll(".operator-node")];
    nodes.forEach(node => { node.hidden = !node.dataset.search.includes(query); });
    const count = nodes.filter(node => !node.hidden).length;
    $("operator-search-status").hidden = !query;
    text($("operator-search-status"), count ? `找到 ${count} 个算子` : "未找到匹配算子，可尝试名称、UID 或 Hash。");
  });
  document.querySelectorAll("[data-tab]").forEach(button => {
    button.addEventListener("click", () => switchTab(button.dataset.tab));
    button.addEventListener("keydown", event => {
      const tabs = [...document.querySelectorAll("[data-tab]")], current = tabs.indexOf(button);
      let next;
      if (event.key === "ArrowRight") next = (current + 1) % tabs.length;
      if (event.key === "ArrowLeft") next = (current + tabs.length - 1) % tabs.length;
      if (event.key === "Home") next = 0;
      if (event.key === "End") next = tabs.length - 1;
      if (next !== undefined) { event.preventDefault(); switchTab(tabs[next].dataset.tab, true); }
    });
  });
  fields.forEach(id => $(id).addEventListener($(id).tagName === "SELECT" ? "change" : "input", filterChanged));
  $("reset-filters").addEventListener("click", () => {
    if (state.busy) return;
    fields.filter(id => id !== "page-limit").forEach(id => { $(id).value = ""; }); filterChanged();
  });
  $("filter-form").addEventListener("submit", event => { event.preventDefault(); loadPage(); });
  $("previous-page").addEventListener("click", () => { if (state.pageIndex > 0 && state.applied) loadPage(state.history[state.pageIndex - 1], state.pageIndex - 1, state.applied); });
  $("next-page").addEventListener("click", () => { if (state.preview?.page.hasMore && state.applied) loadPage(state.preview.page.nextOffset, state.pageIndex + 1, state.applied); });
  for (const [id, raw] of [["show-decoded", false], ["show-raw", true]]) $(id).addEventListener("click", () => {
    state.raw = raw; $("show-decoded").setAttribute("aria-pressed", String(!raw)); $("show-raw").setAttribute("aria-pressed", String(raw)); renderData();
  });
  $("export-report").addEventListener("click", () => {
    if (!state.report || state.busy) return;
    download("flink-state-report.json", JSON.stringify({tool: "Flink State Lens", snapshot: state.report,
      selectedOperatorId: state.operator?.operatorId || null, selectedSubtask: state.subtask,
      exportScope: "CURRENT_PAGE_ONLY", appliedPreviewRequest: state.applied, boundedPreview: state.preview}, null, 2), "application/json;charset=utf-8");
  });
  $("export-csv").addEventListener("click", () => {
    if (!state.preview?.entries.length || state.busy) return;
    const names = ["stateName", "key", "mapKey", "value", "timerTimestamp", "timerType", "namespace", "ttlTimestamp", "keyGroup", "decodeStatus", "keyHex", "valueHex"];
    const quote = value => '"' + String(value ?? "").replaceAll('"', '""') + '"';
    const lines = [["exportScope", "operatorId", "subtask", "pageOffset", ...names].map(quote).join(",")];
    state.preview.entries.forEach(entry => lines.push(["CURRENT_PAGE_ONLY", state.operator.operatorId, state.subtask, state.preview.page.offset, ...names.map(name => entry[name])].map(quote).join(",")));
    download("flink-state-page.csv", "\ufeff" + lines.join("\r\n") + "\r\n", "text/csv;charset=utf-8");
  });
  $("close-value").addEventListener("click", () => $("value-dialog").close());
  $("copy-value").addEventListener("click", async () => {
    try { await navigator.clipboard.writeText($("value-content").textContent); text($("copy-status"), "已复制"); }
    catch (_) { const range = document.createRange(); range.selectNodeContents($("value-content")); window.getSelection().removeAllRanges(); window.getSelection().addRange(range); text($("copy-status"), "请复制已选中的文本"); }
  });
  async function health() {
    try { const response = await fetch("/api/health", {cache: "no-store"}); if (!response.ok) throw new Error(); text($("server-health"), "服务已连接"); $("server-health").classList.add("online"); }
    catch (_) { text($("server-health"), "服务暂时不可用"); $("server-health").classList.remove("online"); }
  }
  setBusy(false); health(); setInterval(health, 30000);
})();
