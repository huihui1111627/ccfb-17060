// Shared-scan dashboard: polls /api/snapshot once per second and renders
// sharing groups, stacked progress bars, block service counts and I/O stats.

const fmtBytes = (n) => {
  if (n === 0) return "0 B";
  const units = ["B", "KB", "MB", "GB", "TB"];
  const i = Math.min(units.length - 1, Math.floor(Math.log(n) / Math.log(1024)));
  return (n / Math.pow(1024, i)).toFixed(i === 0 ? 0 : 1) + " " + units[i];
};
const fmtMs = (ms) => {
  if (ms <= 0) return "0ms";
  if (ms < 1000) return ms + "ms";
  return (ms / 1000).toFixed(2) + "s";
};
const pct = (done, total) => (total > 0 ? Math.min(100, (done / total) * 100) : 0);

async function fetchSnapshot() {
  const res = await fetch("/api/snapshot", { cache: "no-store" });
  return res.json();
}

function barClass(q) {
  if (q.status === "canceled" || q.status === "failed") return "canceled";
  if (q.status === "finished") return "finished";
  if (q.blocksFromCache > 0 && q.blocksFromDisk > 0) return "mixed";
  if (q.blocksFromCache > 0) return "cache";
  return "disk";
}

function renderStats(s) {
  document.getElementById("logical-bytes").textContent = fmtBytes(s.logicalReadBytes);
  document.getElementById("physical-bytes").textContent = fmtBytes(s.physicalReadBytes);
  document.getElementById("saved-bytes").textContent = fmtBytes(s.savedBytes);
  document.getElementById("saved-ratio").textContent = (s.savedRatio * 100).toFixed(1) + "% 更少磁盘 I/O";
  document.getElementById("physical-reads").textContent = s.physicalReads.toLocaleString();
  document.getElementById("blocks-served").textContent = s.blocksServed.toLocaleString();
  document.getElementById("active-q").textContent = s.activeQueries;
  document.getElementById("done-q").textContent = s.finishedQueries;
  document.getElementById("cancel-q").textContent = s.canceledQueries;
  document.getElementById("resident").textContent =
    s.residentBlocks + " 块 · " + fmtBytes(s.residentBytes);

  const toggle = document.getElementById("sharing-toggle");
  if (toggle.checked !== s.sharing) toggle.checked = s.sharing;
  document.getElementById("mode-label").textContent =
    s.sharing ? "共享读取：开启" : "共享读取：关闭（独立扫描基线）";
}

function queryCard(q) {
  const row = document.createElement("div");
  row.className = "query-row";

  const top = document.createElement("div");
  top.className = "query-top";

  const id = document.createElement("span");
  id.className = "query-id";
  id.textContent = q.id;
  top.appendChild(id);

  const badge = document.createElement("span");
  badge.className = "badge " + q.status;
  badge.textContent = statusLabel(q.status);
  top.appendChild(badge);

  if (q.slowFilter) {
    const slow = document.createElement("span");
    slow.className = "badge slow";
    slow.textContent = "慢过滤";
    top.appendChild(slow);
  }

  const detail = document.createElement("span");
  detail.className = "query-detail";
  detail.textContent =
    q.table + " · 块 " + q.blockRange + " · " + q.columns.length + " 列 · " +
    q.filterCount + " 过滤 · 命中共享 " + q.blocksFromCache + "/" + q.blocksTotal;
  top.appendChild(detail);
  row.appendChild(top);

  // Stacked track: every query in the group renders into the same visual
  // column, so bars over a shared physical scan visibly overlap.
  const track = document.createElement("div");
  track.className = "bar-track";

  const fill = document.createElement("div");
  fill.className = "bar-fill " + barClass(q);
  fill.style.width = pct(q.blocksDone, q.blocksTotal) + "%";
  const label = document.createElement("span");
  label.className = "bar-label";
  label.textContent =
    q.blocksDone + "/" + q.blocksTotal + " 块 · " + pct(q.blocksDone, q.blocksTotal).toFixed(0) +
    "% · 行 " + q.rowsEmitted.toLocaleString();
  fill.appendChild(label);
  track.appendChild(fill);
  row.appendChild(track);

  const timing = document.createElement("div");
  timing.className = "timing";
  const soloEst = q.estimatedSoloMs > 0 ? fmtMs(q.estimatedSoloMs) : "校准中";
  timing.innerHTML =
    "单独跑预计 <b>" + soloEst + "</b> · 实际已用 <b>" + fmtMs(q.elapsedMs) +
    "</b> · 提交到首个块等待 <b>" + fmtMs(q.waitForFirstMs) + "</b>";
  row.appendChild(timing);
  return row;
}

function statusLabel(st) {
  return { queued: "排队", running: "扫描中", finished: "完成", canceled: "已取消", failed: "失败" }[st] || st;
}

function renderGroups(s) {
  const host = document.getElementById("groups");
  host.innerHTML = "";

  // Map serial -> query snapshot for group rendering.
  const bySerial = new Map();
  s.queries.forEach((q) => bySerial.set(q.serial, q));

  if (s.groups.length === 0 && s.queries.length === 0) {
    const note = document.createElement("div");
    note.className = "empty-note";
    note.textContent = "暂无查询。启动 serve 模式并提交工作负载后，这里会实时显示扫描与共享情况。";
    host.appendChild(note);
    return;


  }
  const grouped = new Set();
  s.groups.forEach((g) => {
    const section = document.createElement("div");
    section.className = "group";

    const head = document.createElement("div");
    head.className = "group-head";
    head.innerHTML =
      '<span class="group-title">共享组 #' + g.id + '</span>' +
      '<span class="group-meta">' + g.size + " 个查询 · 共同涉及 " + g.blockCount +
      " 个数据块 · 平均进度 " + (g.progress * 100).toFixed(0) + "%</span>";
    section.appendChild(head);

    g.querySerials.forEach((serial) => {
      const q = bySerial.get(serial);
      if (!q) return;
      grouped.add(serial);
      section.appendChild(queryCard(q));
    });
    host.appendChild(section);
  });

  // Queries not in any current group (solo mode, or no overlapping block yet).
  s.queries.forEach((q) => {
    if (grouped.has(q.serial)) return;
    const section = document.createElement("div");
    section.className = "group";
    const head = document.createElement("div");
    head.className = "group-head";
    head.innerHTML =
      '<span class="group-title">独立查询</span><span class="group-meta">当前没有与其他查询重叠的块</span>';
    section.appendChild(head);
    section.appendChild(queryCard(q));
    host.appendChild(section);
  });
}

function renderBlocks(s) {
  const tbody = document.getElementById("block-rows");
  tbody.innerHTML = "";
  s.topBlocks.forEach((b) => {
    const tr = document.createElement("tr");
    const servedCls = b.served > 1 ? "served-pill served-n" : "served-pill served-1";
    tr.innerHTML =
      "<td>" + b.table + "</td>" +
      "<td>#" + b.blockIdx + "</td>" +
      '<td><span class="phase ' + b.phase + '">' + b.phase + "</span></td>" +
      '<td><span class="' + servedCls + '">' + b.served + "</span></td>" +
      "<td>" + b.loadCount + "</td>" +
      "<td>" + (b.colsLoaded || 0) + "</td>" +
      "<td>" + fmtBytes(b.bytes || 0) + "</td>" +
      '<td class="recent">Q' + (b.recent || []).map((x) => String(x).padStart(4, "0")).join(", Q") + "</td>";
    tbody.appendChild(tr);
  });
  if (s.topBlocks.length === 0) {
    const tr = document.createElement("tr");
    tr.innerHTML = '<td colspan="8" class="empty-note">暂无驻留数据块</td>';
    tbody.appendChild(tr);
  }
}

async function tick() {
  try {
    const s = await fetchSnapshot();
    renderStats(s);
    renderGroups(s);
    renderBlocks(s);
    document.getElementById("updated").textContent =
      "更新于 " + new Date().toLocaleTimeString();
  } catch (err) {
    document.getElementById("updated").textContent = "刷新失败：" + err;
  }
}

document.getElementById("sharing-toggle").addEventListener("change", async (e) => {
  await fetch("/api/sharing", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ sharing: e.target.checked }),
  });
  tick();
});

tick();
setInterval(tick, 1000);
