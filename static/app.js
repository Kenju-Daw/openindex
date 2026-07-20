const $ = (id) => document.getElementById(id);

let pollTimer = null;
let logCollapsed = false;
let corpusRepoCount = 0;
let corpusFileCounts = { total: 0, code: 0, semantic: 0, other: 0 };
let ingestEventSeq = 0;
let narrationFollow = true;
let ingestEventsLoading = false;

function fmtBytes(n) {
  if (!n) return "0 B";
  const u = ["B", "KB", "MB", "GB"];
  let i = 0;
  let v = n;
  while (v >= 1024 && i < u.length - 1) {
    v /= 1024;
    i += 1;
  }
  return `${v.toFixed(i ? 1 : 0)} ${u[i]}`;
}

function setBadge(id, state, label) {
  const el = $(id);
  el.dataset.state = state;
  el.textContent = label;
}

function applyJobControls(job) {
  const st = (job && job.status) || "idle";
  const running = st === "running";
  const paused = st === "paused";
  const active = running || paused;

  $("btn-start").disabled = active;
  $("btn-pause").disabled = !running;
  $("btn-resume").disabled = !paused;
  $("btn-stop").disabled = !active;

  const phase = (job && job.phase) || st;
  $("phase-line").textContent = `Phase: ${phase}${job?.pid ? ` · pid ${job.pid}` : ""}`;

  if (job && (job.text || job.error) && (st === "done" || st === "error" || st === "stopped")) {
    const head = st === "done"
      ? `OK · ${job.latency_ms ?? "—"} ms · in/out ${job.tokens_in_est ?? 0}/${job.tokens_out_est ?? 0}`
      : `${st.toUpperCase()} · ${job.error || ""}`;
    $("task-out").textContent = `${head}\n\n${job.text || ""}`.trim();
  } else if (running || paused) {
    $("task-out").textContent = [
      `${st.toUpperCase()} · ${phase}`,
      job.prompt ? `prompt: ${job.prompt}` : "",
      job.skill ? `skill: ${job.skill}` : "",
      "Streaming via oh -p… (poll /api/oh/job)",
    ].filter(Boolean).join("\n");
  }
}

function setFlowState(id, state) {
  $(id).dataset.state = state;
}

function renderExecutionFlowLegacy(job, corpusRepos) {
  const st = job?.status || "idle";
  const mode = job?.mode || "code";
  const total = Number(job?.total || 0);
  const done = Number(job?.done || 0);
  const failed = Number(job?.failed || 0);
  const current = job?.current || "";
  const paused = st === "paused";
  const running = st === "running";
  const activeState = paused ? "paused" : "active";
  const recent = (job?.log_tail || []).slice(-10).join("\n").toLowerCase();
  const semanticActive =
    mode === "semantic" &&
    /(ollama|gemma|llm request|document chunk|dispatching chunk|semantic extraction)/.test(recent);
  const checkpointActive =
    /(wrote .*graph|writing .*graph|checkpoint)/.test(recent) &&
    !/complete\n.*starting/.test(recent);

  ["flow-discover", "flow-queue", "flow-extract", "flow-semantic", "flow-checkpoint", "flow-next"]
    .forEach((id) => setFlowState(id, "waiting"));

  $("flow-discover-detail").textContent = `${corpusRepos} repos found`;
  $("flow-queue-detail").textContent = total ? `${total} in this run` : "Not started";
  $("flow-chart").dataset.running = running ? "1" : "0";
  $("lane-cpu").dataset.state = "ready";
  $("lane-disk").dataset.state = "ready";
  $("lane-gpu").dataset.state = mode === "semantic" ? "ready" : "skipped";
  $("lane-cpu").textContent = "CPU · ready";
  $("lane-gpu").textContent = mode === "semantic" ? "GPU · scheduled" : "GPU · not needed";
  $("lane-disk").textContent = "Disk · ready";

  if (corpusRepos > 0) setFlowState("flow-discover", "complete");

  if (st === "idle") {
    $("flow-caption").textContent = "Corpus discovered. Start indexing to create the repository queue.";
    return;
  }

  if (st === "done") {
    ["flow-discover", "flow-queue", "flow-extract", "flow-checkpoint", "flow-next"]
      .forEach((id) => setFlowState(id, "complete"));
    setFlowState("flow-semantic", mode === "semantic" ? "complete" : "skipped");
    $("flow-caption").textContent = `Run complete: ${done} indexed, ${failed} failed.`;
    $("lane-gpu").dataset.state = mode === "semantic" ? "ready" : "skipped";
    $("lane-gpu").textContent = mode === "semantic" ? "GPU · complete" : "GPU · not used";
    return;
  }

  if (st === "error" || st === "stopped") {
    setFlowState("flow-queue", "complete");
    setFlowState("flow-extract", st === "error" ? "error" : "waiting");
    setFlowState("flow-semantic", mode === "semantic" ? "waiting" : "skipped");
    $("flow-caption").textContent = st === "error"
      ? `Stopped by an error${current ? ` while processing ${current}` : ""}.`
      : "Run stopped. Completed repository checkpoints remain on disk.";
    return;
  }

  setFlowState("flow-queue", "complete");
  setFlowState("flow-next", done > 0 ? "complete" : "waiting");

  if (checkpointActive) {
    setFlowState("flow-extract", "complete");
    setFlowState("flow-semantic", mode === "semantic" ? "complete" : "skipped");
    setFlowState("flow-checkpoint", activeState);
    $("lane-disk").dataset.state = paused ? "paused" : "active";
    $("lane-disk").textContent = paused ? "Disk · paused" : "Disk · writing";
    $("flow-caption").textContent = `${paused ? "Paused" : "Writing"} checkpoint for ${current || "current repository"}.`;
  } else if (semanticActive) {
    setFlowState("flow-extract", "complete");
    setFlowState("flow-semantic", activeState);
    $("lane-gpu").dataset.state = paused ? "paused" : "active";
    $("lane-gpu").textContent = paused ? "GPU · paused" : "GPU · Gemma active";
    $("flow-caption").textContent = `${paused ? "Paused" : "Gemma is enriching"} documents for ${current || "current repository"}.`;
  } else {
    setFlowState("flow-extract", activeState);
    setFlowState("flow-semantic", mode === "semantic" ? "waiting" : "skipped");
    $("lane-cpu").dataset.state = paused ? "paused" : "active";
    $("lane-cpu").textContent = paused ? "CPU · paused" : "CPU · Graphify active";
    $("flow-caption").textContent = `${paused ? "Paused" : "Graphify is extracting"} ${current || "the current repository"}${mode === "semantic" ? "; Gemma follows for documents." : "."}`;
  }
}

function fmtDuration(seconds) {
  if (seconds == null || Number.isNaN(Number(seconds))) return "—";
  const total = Math.max(0, Math.round(Number(seconds)));
  if (total < 60) return `${total}s`;
  const hours = Math.floor(total / 3600);
  const minutes = Math.ceil((total % 3600) / 60);
  return hours ? `${hours}h ${minutes}m` : `${minutes}m`;
}

function renderExecutionFlow(job, corpusRepos) {
  const st = job?.status || "idle";
  const workers = job?.workers || [];
  const gpu = job?.gpu || {};
  const running = st === "running";
  const paused = st === "paused";
  const stateFor = (worker) => {
    if (paused && worker?.repo) return "paused";
    if (!worker?.repo) return st === "done" ? "complete" : "waiting";
    if (worker.stage === "error") return "error";
    return worker.status === "paused" ? "paused" : "active";
  };

  ["flow-discover", "flow-queue", "flow-worker-a", "flow-worker-b", "flow-semantic", "flow-checkpoint", "flow-next"]
    .forEach((id) => setFlowState(id, "waiting"));
  $("flow-chart").dataset.running = running ? "1" : "0";
  $("flow-discover-detail").textContent = `${corpusRepos} repos found`;
  $("flow-queue-detail").textContent = job?.total ? `${job.queue_depth || 0} waiting` : "Not started";

  if (corpusRepos) setFlowState("flow-discover", "complete");
  if (job?.total) setFlowState("flow-queue", ["idle", "interrupted"].includes(st) ? "waiting" : "complete");

  workers.slice(0, 2).forEach((worker, index) => {
    const suffix = index === 0 ? "a" : "b";
    setFlowState(`flow-worker-${suffix}`, stateFor(worker));
    $(`flow-worker-${suffix}-detail`).textContent = worker?.repo
      ? `${worker.repo} · ${worker.stage || "working"}`
      : "CPU · idle";
  });

  const gpuActive = gpu.status === "running";
  setFlowState(
    "flow-semantic",
    gpuActive ? (paused ? "paused" : "active") :
      job?.mode === "semantic" ? (st === "done" ? "complete" : "waiting") : "skipped"
  );
  $("flow-gpu-detail").textContent = gpuActive
    ? `${gpu.repo} · active`
    : `${gpu.queue_depth || 0} queued · idle`;

  const checkpointing = workers.some((worker) => ["validating", "checkpoint"].includes(worker.stage));
  setFlowState(
    "flow-checkpoint",
    checkpointing ? (paused ? "paused" : "active") :
      st === "done" ? "complete" : "waiting"
  );
  if ((job?.done || 0) > 0) setFlowState("flow-next", st === "done" ? "complete" : "active");

  $("lane-cpu").dataset.state = paused ? "paused" : workers.some((w) => w.repo) ? "active" : "ready";
  $("lane-cpu").textContent = paused ? "CPU · paused" : workers.some((w) => w.repo) ? "CPU · 2 lanes" : "CPU · ready";
  $("lane-gpu").dataset.state = paused && (gpuActive || gpu.queue_depth) ? "paused" : gpuActive ? "active" : job?.mode === "semantic" ? "ready" : "skipped";
  $("lane-gpu").textContent = gpuActive ? "GPU · Gemma active" : job?.mode === "semantic" ? `GPU · ${gpu.queue_depth || 0} queued` : "GPU · not needed";
  $("lane-disk").dataset.state = checkpointing ? "active" : "ready";
  $("lane-disk").textContent = checkpointing ? "Disk · checkpoint" : "Disk · ready";

  if (st === "done") {
    $("flow-caption").textContent = `Run complete: ${job.done || 0} indexed, ${job.failed || 0} failed.`;
  } else if (st === "paused") {
    $("flow-caption").textContent = "Both CPU workers and the shared GPU lane are paused.";
  } else if (st === "stopped") {
    $("flow-caption").textContent = "Run stopped. Completed repository checkpoints remain valid.";
  } else if (st === "interrupted") {
    $("flow-caption").textContent = "Previous run was interrupted; Graphify manifests allow an incremental restart.";
  } else if (gpuActive) {
    $("flow-caption").textContent = `Gemma is enriching ${gpu.repo}; CPU workers remain independently scheduled.`;
  } else if (workers.some((w) => w.repo)) {
    $("flow-caption").textContent = "Two CPU lanes extract repositories in parallel; semantic work enters one GPU queue.";
  } else {
    $("flow-caption").textContent = "Hash watcher is active. Start indexing to create the repository queue.";
  }
}

function renderWorkerCards(job) {
  const workers = job?.workers || [];
  ["a", "b"].forEach((suffix, index) => {
    const worker = workers[index] || {};
    const state = worker.status || "idle";
    $(`worker-${suffix}-card`).dataset.state = state;
    $(`worker-${suffix}-state`).textContent = state;
    $(`worker-${suffix}-repo`).textContent = worker.repo || "Waiting for work";
    const files = worker.files?.total ? ` · ${Number(worker.files.total).toLocaleString()} files` : "";
    const progress = worker.file_progress || {};
    const liveProgress = progress.total
      ? ` · ${Number(progress.current || 0).toLocaleString()}/${Number(progress.total).toLocaleString()} new`
      : "";
    const cached = progress.cache_hits
      ? ` · ${Number(progress.cache_hits).toLocaleString()} cached`
      : "";
    $(`worker-${suffix}-detail`).textContent =
      `${worker.stage || "idle"}${files}${liveProgress}${cached} · ETA ${fmtDuration(worker.eta_seconds)}`;
  });
  const gpu = job?.gpu || {};
  $("gpu-card").dataset.state = gpu.status || "idle";
  $("gpu-state").textContent = gpu.status || "idle";
  $("gpu-repo").textContent = gpu.repo || "Gemma is not running";
  $("gpu-detail").textContent = `Queue depth ${gpu.queue_depth || 0} · concurrency 1`;
}

function renderWatcher(watcher) {
  if (!watcher) return;
  $("watcher-dot").dataset.state = watcher.status || "starting";
  $("watcher-state").textContent = `Hash watcher · ${watcher.status || "starting"}`;
  $("watcher-detail").textContent = watcher.error
    ? watcher.error
    : `${watcher.repos_checked || 0} repos checked · ${watcher.changed_repos || 0} changed · next ${watcher.next_scan_at || "after baseline"}`;
  renderApprovals(watcher.approvals || []);
}

function renderApprovals(approvals) {
  const block = $("approval-block");
  const list = $("approval-list");
  block.hidden = !approvals.length;
  list.innerHTML = "";
  approvals.forEach((approval) => {
    const row = document.createElement("article");
    row.className = "approval-row";
    const copy = document.createElement("div");
    const title = document.createElement("strong");
    title.textContent = approval.repo;
    const detail = document.createElement("span");
    detail.textContent = `${approval.reason} ${approval.files || 0} semantic files observed.`;
    copy.append(title, detail);
    const actions = document.createElement("div");
    [["approve", "Approve Gemma"], ["dismiss", "Dismiss"]].forEach(([action, label]) => {
      const button = document.createElement("button");
      button.type = "button";
      button.className = action === "approve" ? "btn-go sm" : "btn-ghost sm";
      button.textContent = label;
      button.addEventListener("click", () => resolveApproval(approval.id, action));
      actions.appendChild(button);
    });
    row.append(copy, actions);
    list.appendChild(row);
  });
}

async function resolveApproval(id, action) {
  const res = await fetch("/api/ingest/approval", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ id, action }),
  });
  const data = await res.json();
  if (data.watcher) renderWatcher(data.watcher);
  if (action === "approve") startFastPoll();
}

function appendNarration(events) {
  const box = $("narration");
  if (!events.length) return;
  box.querySelector(".narration-empty")?.remove();
  events.forEach((event) => {
    const row = document.createElement("p");
    row.className = `narration-event ${event.level || "info"}`;
    row.dataset.resource = event.resource || "";
    const time = document.createElement("time");
    time.textContent = (event.ts || "").slice(11, 19);
    const message = document.createElement("span");
    message.textContent = event.message || "";
    row.append(time, message);
    box.appendChild(row);
  });
  while (box.children.length > 160) box.firstElementChild.remove();
  if (narrationFollow) {
    requestAnimationFrame(() => {
      box.scrollTop = box.scrollHeight;
    });
  }
}

async function loadIngestEvents() {
  if (ingestEventsLoading) return;
  ingestEventsLoading = true;
  try {
    const res = await fetch(`/api/ingest/events?after=${ingestEventSeq}&limit=250`);
    const data = await res.json();
    const events = data.events || [];
    appendNarration(events);
    if (events.length) ingestEventSeq = Number(events[events.length - 1].seq || ingestEventSeq);
    renderWatcher(data.watcher);
  } catch (_) { /* next poll retries */ }
  finally {
    ingestEventsLoading = false;
  }
}

function renderIngestJob(job, corpusRepos = 0) {
  const st = job?.status || "idle";
  const running = st === "running";
  const paused = st === "paused";
  const active = running || paused;
  const total = Number(job?.total || 0);
  const done = Number(job?.done || 0);
  const failed = Number(job?.failed || 0);
  const finished = done + failed;
  const percent = total ? Math.min(100, Math.round((finished / total) * 100)) : 0;
  const fileStats = job?.files || {};
  const filesTotal = Number(fileStats.total_discovered || corpusFileCounts.total || 0);
  const filesProcessed = Number(fileStats.processed || 0);
  const filesCached = Number(fileStats.cached_skipped || 0);
  const filesChanged = Number(fileStats.changed || 0);
  const filesRemaining = fileStats.remaining != null
    ? Number(fileStats.remaining)
    : Math.max(0, filesTotal - filesProcessed);

  $("f-total").textContent = filesTotal.toLocaleString();
  $("f-processed").textContent = filesProcessed.toLocaleString();
  $("f-cached").textContent = filesCached.toLocaleString();
  $("f-changed").textContent = filesChanged.toLocaleString();
  $("f-remaining").textContent = filesRemaining.toLocaleString();

  $("ingest-start").disabled = active || !corpusRepos;
  $("ingest-pause").disabled = !running;
  $("ingest-resume").disabled = !paused;
  $("ingest-stop").disabled = !active;

  $("m-corpus").textContent = corpusRepos;
  $("m-indexed").textContent = done;
  $("m-failed").textContent = failed;
  $("m-progress").textContent = `${percent}%`;
  $("m-engine").textContent = job?.mode === "semantic" ? "Semantic" : "Code";
  $("m-eta").textContent = active && job?.eta_calibrating
    ? `~${fmtDuration(job?.eta_seconds)}`
    : active ? fmtDuration(job?.eta_seconds) : "—";
  const activeRepos = (job?.workers || []).map((worker) => worker.repo).filter(Boolean);
  $("m-current").textContent = activeRepos.join(" · ") || (st === "done" ? "Queue complete" : "Nothing running");

  $("ingest-progress").setAttribute("aria-valuenow", String(percent));
  $("ingest-progress-fill").style.width = `${percent}%`;
  $("ingest-state").dataset.state = st;
  $("ingest-state").textContent =
    st === "running" ? "Indexing" :
    st === "paused" ? "Paused" :
    st === "done" ? "Complete" :
    st === "error" ? "Error" :
    st === "interrupted" ? "Interrupted" :
    st === "stopped" ? "Stopped" : "Idle";

  $("ingest-progress-text").textContent = total
    ? `${finished} of ${total} repositories processed`
    : "Ready to index";
  $("ingest-current").textContent = activeRepos.length
    ? `Active: ${activeRepos.join(" · ")}`
    : st === "done" ? `Finished · ${done} indexed · ${failed} failed` : "No repository active";
  $("ingest-eta").textContent = active
    ? `${job?.eta_calibrating ? "Calibrating · " : ""}ETA ${fmtDuration(job?.eta_seconds)}`
    : "ETA —";

  const resources = job?.resources || {};
  const outputs = job?.outputs || {};
  $("run-started").textContent = job?.started_at
    ? new Date(job.started_at).toLocaleString([], { dateStyle: "short", timeStyle: "medium" })
    : "—";
  $("run-runtime").textContent = fmtDuration(job?.runtime_seconds);
  $("run-cpu").textContent = `${resources.cpu_load_percent ?? 0}% · 2 repository lanes`;
  $("run-gpu").textContent = resources.gpu_util_percent
    ? `${resources.gpu_util_percent}% · ${resources.gpu_power_w || 0} W`
    : `Idle · ${resources.gpu_power_w || 0} W · ${resources.gpu_memory_mb || 0} MB`;
  const gpuEnergy = Number(resources.gpu_energy_wh || 0);
  $("run-energy").textContent = resources.cpu_energy_wh == null
    ? `GPU ${gpuEnergy.toFixed(3)} Wh · CPU meter unavailable`
    : `${(gpuEnergy + Number(resources.cpu_energy_wh || 0)).toFixed(3)} Wh measured`;
  $("run-output").textContent = `${Number(outputs.graph_nodes || 0).toLocaleString()} nodes · ${Number(outputs.graph_edges || 0).toLocaleString()} links`;
  $("run-articles").textContent = outputs.article_cache_hits
    ? `${Number(outputs.articles_written || 0).toLocaleString()} · ${outputs.article_cache_hits} repo cache hit`
    : Number(outputs.articles_written || 0).toLocaleString();
  $("run-cache").textContent = Number(outputs.cached_files || 0).toLocaleString();

  const logs = job?.log_tail || [];
  if (logs.length) {
    $("ingest-log").textContent = logs.join("\n");
    $("ingest-log").scrollTop = $("ingest-log").scrollHeight;
  } else if (st === "idle") {
    $("ingest-log").textContent = "Choose a corpus and start indexing.";
  }

  if (running) setBadge("badge-job", "running", "Ingesting");
  else if (paused) setBadge("badge-job", "paused", "Ingest paused");
  else if (st === "error") setBadge("badge-job", "error", "Ingest error");
  else if (st === "interrupted") setBadge("badge-job", "warn", "Resume available");
  else if (st === "stopped") setBadge("badge-job", "stopped", "Ingest stopped");
  else if (st === "done") setBadge("badge-job", "ready", "Ingest complete");
  else setBadge("badge-job", "idle", "Ingest idle");

  renderWorkerCards(job);
  renderExecutionFlow(job, corpusRepos);
}

function renderSkills(skillsPayload) {
  const neededBox = $("skills-needed");
  const allBox = $("skills-all");
  const sel = $("task-skill");
  neededBox.innerHTML = "";
  allBox.innerHTML = "";
  const keep = sel.value;
  sel.innerHTML = `<option value="">none</option>`;

  const skills = skillsPayload?.skills || [];
  const needed = skills.filter((s) => s.needed);
  const rest = skills.filter((s) => !s.needed);

  function addChip(box, s, markNeeded) {
    const btn = document.createElement("button");
    btn.type = "button";
    btn.className = "chip" + (markNeeded ? " needed" : "");
    btn.textContent = s.name;
    btn.title = s.description || s.source || "";
    btn.addEventListener("click", () => {
      sel.value = s.name;
      $("task-prompt").focus();
    });
    box.appendChild(btn);
    const opt = document.createElement("option");
    opt.value = s.name;
    opt.textContent = (markNeeded ? "★ " : "") + s.name;
    sel.appendChild(opt);
  }

  for (const s of needed) addChip(neededBox, s, true);
  for (const s of rest) addChip(allBox, s, false);
  if (keep) sel.value = keep;
}

function renderActivity(rows) {
  const ul = $("activity");
  ul.innerHTML = "";
  const list = (rows || []).slice().reverse();
  if (!list.length) {
    ul.innerHTML = `<li class="muted">No activity yet.</li>`;
    return;
  }
  for (const e of list) {
    const li = document.createElement("li");
    const st = e.status || e.kind || "";
    const cls = e.ok === false || st === "error" || st === "timeout" ? "err" : "ok";
    li.innerHTML = `<div class="when">${e.ts || ""} · <span class="${cls}">${st}</span>${e.skill ? " · " + e.skill : ""}</div>
      <div>${(e.prompt || e.preview || "").slice(0, 180)}</div>
      ${e.preview && e.prompt ? `<div class="preview">${e.preview.slice(0, 280)}</div>` : ""}
      ${e.latency_ms != null ? `<div class="when">${e.latency_ms} ms · in ${e.tokens_in ?? "—"} / out ${e.tokens_out ?? "—"}</div>` : ""}`;
    ul.appendChild(li);
  }
}

function renderSessions(sessions) {
  const ul = $("sessions");
  ul.innerHTML = "";
  if (!sessions || !sessions.length) {
    ul.innerHTML = `<li class="muted">No sessions yet.</li>`;
    return;
  }
  for (const s of sessions) {
    const li = document.createElement("li");
    const when = s.created_at ? new Date(s.created_at * 1000).toISOString().replace("T", " ").slice(0, 19) : "";
    li.innerHTML = `<div class="when">${when} · ${s.model || ""} · msgs ${s.message_count ?? "—"}</div>
      <div>${(s.summary || s.session_id || "").slice(0, 160)}</div>`;
    ul.appendChild(li);
  }
}

async function jobAction(action, extra = {}) {
  const res = await fetch("/api/oh/job", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ action, ...extra }),
  });
  const d = await res.json();
  applyJobControls(d.job || {});
  if (!d.ok && d.error) {
    $("task-out").textContent = `FAIL · ${d.error}`;
  }
  return d;
}

async function startTask() {
  const prompt = $("task-prompt").value.trim();
  if (!prompt) {
    $("task-prompt").focus();
    return;
  }
  $("task-out").textContent = "Starting…";
  await jobAction("start", {
    prompt,
    skill: $("task-skill").value || null,
    max_turns: Number($("task-turns").value || 3),
  });
  startFastPoll();
}

async function runDryRun() {
  $("dryrun-out").textContent = "Running oh --dry-run…";
  setBadge("badge-job", "running", "Dry-run");
  try {
    const res = await fetch("/api/oh/dry-run?force=1");
    const d = await res.json();
    const p = d.parsed || {};
    $("dryrun-out").textContent = [
      d.ok ? "OK" : "FAIL",
      d.cached ? `(cached ${d.age_s || 0}s)` : "(fresh)",
      p.level && `level=${p.level}`,
      p.tools != null && `tools=${p.tools}`,
      p.skills != null && `skills=${p.skills}`,
      p.model && `model=${p.model}`,
      d.error || "",
      d.snippet ? "\n\n" + d.snippet : "",
    ].filter(Boolean).join(" · ");
  } catch (e) {
    $("dryrun-out").textContent = String(e);
  }
  await load(false);
}

function startFastPoll() {
  if (pollTimer) clearInterval(pollTimer);
  pollTimer = setInterval(async () => {
    try {
      const [agentRes, ingestRes] = await Promise.all([
        fetch("/api/oh/job"),
        fetch("/api/ingest/job"),
      ]);
      const agentData = await agentRes.json();
      const ingestData = await ingestRes.json();
      const agentJob = agentData.job || {};
      const ingestJob = ingestData.job || {};
      applyJobControls(agentJob);
      renderIngestJob(ingestJob, corpusRepoCount);
      await loadIngestEvents();
      const active =
        ["running", "paused"].includes(agentJob.status) ||
        ["running", "paused"].includes(ingestJob.status);
      if (!active) {
        clearInterval(pollTimer);
        pollTimer = null;
        await load(false);
      }
    } catch (_) { /* keep trying */ }
  }, 900);
}

async function load(showPhase = true) {
  try {
    const res = await fetch("/api/status");
    if (!res.ok) throw new Error(`status ${res.status}`);
    const d = await res.json();
    $("meta").textContent = `Updated ${d.generated_at}`;

    const oh = d.openharness || {};
    const ready = oh.readiness || "not_ready";
    if (ready === "ready") setBadge("badge-ready", "ready", "Ready");
    else if (ready === "warn") setBadge("badge-ready", "warn", "Warn");
    else setBadge("badge-ready", "error", "Not ready");

    const g = d.gpu || oh.gpu || {};
    if (g.hot) setBadge("badge-gpu", "ready", g.hot.split(":")[0]);
    else setBadge("badge-gpu", "warn", "GPU idle");
    $("policy-model").textContent = oh.model || d.pipeline?.model || "Gemma unavailable";
    $("policy-gpu").textContent = g.hot ? "RTX 5060 Ti · Ollama" : "RTX 5060 Ti · idle";

    applyJobControls(d.job || {});
    renderSkills(d.skills);
    renderActivity(d.activity);
    renderSessions(d.sessions);

    const stages = $("stages");
    stages.innerHTML = "";
    for (const st of d.state?.stages || []) {
      const li = document.createElement("li");
      li.innerHTML = `<span>${st.label}</span><span class="stage-badge ${st.status || "pending"}">${st.status || "pending"}</span>`;
      stages.appendChild(li);
    }
    $("notes").textContent = d.state?.notes || "";

    const ing = d.ingest || {};
    const rawPath = ing.raw_resolved || ing.raw || "—";
    $("raw-path").textContent = rawPath;
    $("raw-path-full").textContent = rawPath;
    if (!$("raw-input").matches(":focus")) {
      $("raw-input").value = ing.raw || "";
    }
    const corpus = ing.corpus || {};
    const repos = corpus.repos ?? ing.raw_repos ?? 0;
    corpusRepoCount = repos;
    corpusFileCounts = corpus.files || d.watcher?.files || corpusFileCounts;
    renderIngestJob(d.ingest_job || {}, repos);
    renderWatcher(d.watcher || {});
    await loadIngestEvents();
    $("corpus-repos").textContent = repos;
    $("corpus-cached").textContent = ing.cache_manifest_repos || 0;
    $("corpus-articles").textContent = ing.article_files || 0;
    $("corpus-mode").textContent = corpus.shallow || ing.shallow_scan_active ? "shallow" : (corpus.mode || "—");
    $("shallow-badge").dataset.on = corpus.shallow || ing.shallow_scan_active ? "1" : "0";
    $("shallow-badge").textContent = corpus.shallow || ing.shallow_scan_active ? "Shallow scan active" : "Deep scan";
    const rawSrc = (d.sources || {}).raw || ing.scan || {};
    $("raw-stats").textContent = rawSrc.exists || ing.raw_exists
      ? `${repos} source folders currently present · ${ing.cache_manifest_repos || 0} have reusable checkpoints`
      : "raw missing — set a folder path";
    $("raw-hint").textContent = ing.raw_exists
      ? `This exact folder is saved across restarts and hash-checked every 30 seconds. Add more top-level repositories here to grow beyond ${repos}; nested repositories are not double-indexed.`
      : (ing.hint || "Choose an existing folder.");

    const tb = $("events");
    tb.innerHTML = "";
    for (const e of (d.telemetry_recent || []).slice().reverse()) {
      const tr = document.createElement("tr");
      tr.innerHTML = `<td>${(e.ts || "").replace("T", " ").replace("Z", "")}</td>
        <td>${e.agent || ""}</td><td>${e.tokens_in ?? 0}</td><td>${e.tokens_out ?? 0}</td>
        <td>${e.latency_ms ?? 0}</td><td>${e.task || ""}</td>`;
      tb.appendChild(tr);
    }

    const box = $("sources");
    box.innerHTML = "";
    for (const [name, s] of Object.entries(d.sources || {})) {
      const div = document.createElement("div");
      div.className = "source";
      if (!s.exists) {
        div.innerHTML = `<h3>${name}</h3><div class="path">Missing: ${s.path || "—"}</div>`;
      } else {
        const count =
          s.mode === "top_level_dirs"
            ? `${s.dirs || 0} dirs`
            : `${s.files || 0} files · ${fmtBytes(s.bytes)}`;
        const sample = (s.sample || []).slice(0, 8).map((f) => `<li>${f}</li>`).join("");
        div.innerHTML = `<h3>${name} · ${count}</h3>
          <div class="path">${s.resolved || s.path || ""}</div>
          ${sample ? `<ul>${sample}</ul>` : ""}`;
      }
      box.appendChild(div);
    }

    if (d.links?.khl) $("link-khl").href = d.links.khl;
    if (d.links?.filebrowser) $("link-files").href = d.links.filebrowser;
    if (d.links?.filebrowser_openharness) $("link-harness").href = d.links.filebrowser_openharness;
    if (d.links?.filebrowser_raw) $("link-raw").href = d.links.filebrowser_raw;

    if (
      showPhase &&
      (
        ["running", "paused"].includes((d.job || {}).status) ||
        ["running", "paused"].includes((d.ingest_job || {}).status)
      )
    ) {
      startFastPoll();
    }
  } catch (e) {
    setBadge("badge-ready", "error", "Down");
    $("meta").textContent = String(e);
    $("task-out").textContent = "Dashboard not reachable on :3090";
  }
}

$("btn-start").addEventListener("click", () => startTask());
$("btn-pause").addEventListener("click", () => jobAction("pause"));
$("btn-resume").addEventListener("click", () => jobAction("resume"));
$("btn-stop").addEventListener("click", () => jobAction("stop").then(() => load(false)));
$("btn-dryrun").addEventListener("click", () => runDryRun());
$("btn-refresh").addEventListener("click", () => load(true));
$("toggle-log").addEventListener("click", () => {
  logCollapsed = !logCollapsed;
  $("task-out").classList.toggle("collapsed", logCollapsed);
  $("toggle-log").textContent = logCollapsed ? "Expand" : "Collapse";
});

async function ingestAction(action) {
  const payload = {
    action,
    mode: $("ingest-mode").value,
    max_workers: Number($("ingest-workers").value || 4),
    max_repos: Number($("ingest-limit").value || 0),
  };
  if (action === "start" && payload.mode === "semantic") {
    const ok = window.confirm(
      "Semantic indexing reads documents with the local Gemma model and can take hours. Start now?"
    );
    if (!ok) return;
  }
  $("ingest-log").textContent = `${action === "start" ? "Preparing ingestion" : action + " requested"}…`;
  try {
    const res = await fetch("/api/ingest/job", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(payload),
    });
    const d = await res.json();
    if (!d.ok) {
      $("ingest-log").textContent = `Cannot ${action}: ${d.error || "unknown error"}`;
      return;
    }
    renderIngestJob(d.job || {}, corpusRepoCount);
    startFastPoll();
  } catch (e) {
    $("ingest-log").textContent = String(e);
  }
}

$("ingest-start").addEventListener("click", () => ingestAction("start"));
$("ingest-pause").addEventListener("click", () => ingestAction("pause"));
$("ingest-resume").addEventListener("click", () => ingestAction("resume"));
$("ingest-stop").addEventListener("click", () => ingestAction("stop"));
$("narration-follow").addEventListener("click", () => {
  narrationFollow = !narrationFollow;
  $("narration-follow").setAttribute("aria-pressed", String(narrationFollow));
  $("narration-follow").textContent = narrationFollow ? "Following" : "Scroll paused";
  if (narrationFollow) $("narration").scrollTop = $("narration").scrollHeight;
});

function updateModeGuidance() {
  const semantic = $("ingest-mode").value === "semantic";
  $("mode-guidance").textContent = semantic
    ? "Gemma reads documents through OpenHarness. Concurrency is locked to 1 for 16 GB VRAM."
    : "Deterministic AST indexing. Gemma is not called.";
}

$("ingest-mode").addEventListener("change", updateModeGuidance);
updateModeGuidance();

async function setRawPath(reset, confirm = false) {
  $("raw-stats").textContent = reset ? "Resetting…" : "Setting raw…";
  try {
    const body = reset
      ? { reset: true }
      : { path: $("raw-input").value.trim(), confirm: !!confirm };
    const res = await fetch("/api/ingest", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    });
    const d = await res.json();
    if (d.needs_confirm) {
      const ok = window.confirm(
        `${d.error || "Huge folder"}\n\nSet as raw anyway? (shallow scan only)`
      );
      if (ok) return setRawPath(false, true);
      $("raw-stats").textContent = "Cancelled — huge folder not set";
      return;
    }
    if (!d.ok) {
      $("raw-stats").textContent = `FAIL · ${d.error || "unknown"}`;
      return;
    }
    if (d.warnings && d.warnings.length) {
      $("raw-hint").textContent = d.warnings.join(" · ");
    }
    await load(false);
  } catch (e) {
    $("raw-stats").textContent = String(e);
  }
}

$("btn-raw-use").addEventListener("click", () => setRawPath(false));
$("btn-raw-reset").addEventListener("click", () => setRawPath(true));
$("raw-input").addEventListener("keydown", (e) => {
  if (e.key === "Enter") {
    e.preventDefault();
    setRawPath(false);
  }
});

/* —— Folder / file picker —— */
const browseState = {
  path: "",
  selected: null,
  selectedType: "dir",
  offset: 0,
  nextOffset: null,
  hasMore: false,
};

function fmtShortBytes(n) {
  if (n == null) return "";
  if (n < 1024) return `${n} B`;
  if (n < 1024 * 1024) return `${(n / 1024).toFixed(1)} KB`;
  return `${(n / (1024 * 1024)).toFixed(1)} MB`;
}

function openBrowse() {
  const dlg = $("browse-dialog");
  const start = $("raw-input").value.trim() || undefined;
  browseState.offset = 0;
  browseLoad(start, false);
  if (typeof dlg.showModal === "function") dlg.showModal();
  else dlg.setAttribute("open", "");
}

function closeBrowse() {
  const dlg = $("browse-dialog");
  if (typeof dlg.close === "function") dlg.close();
  else dlg.removeAttribute("open");
}

function appendBrowseItems(list, d, append) {
  if (!append) list.innerHTML = "";
  if (!append && !(d.dirs || []).length && !(d.files || []).length) {
    list.innerHTML = `<button type="button" class="browse-item" disabled>(empty)</button>`;
  }
  for (const item of d.dirs || []) {
    const btn = document.createElement("button");
    btn.type = "button";
    btn.className = "browse-item dir";
    btn.setAttribute("role", "option");
    btn.innerHTML = `<span class="ico">DIR</span><span>${item.name}</span><span class="meta">open</span>`;
    btn.addEventListener("click", () => {
      browseState.selected = item.path;
      browseState.selectedType = "dir";
      $("browse-sel").textContent = `Selected: ${item.path}`;
      list.querySelectorAll(".browse-item").forEach((el) => el.setAttribute("aria-selected", "false"));
      btn.setAttribute("aria-selected", "true");
    });
    btn.addEventListener("dblclick", () => {
      browseState.offset = 0;
      browseLoad(item.path, false);
    });
    list.appendChild(btn);
  }
  for (const item of d.files || []) {
    const btn = document.createElement("button");
    btn.type = "button";
    btn.className = "browse-item file";
    btn.setAttribute("role", "option");
    btn.innerHTML = `<span class="ico">FILE</span><span>${item.name}</span><span class="meta">${fmtShortBytes(item.bytes)}</span>`;
    btn.addEventListener("click", () => {
      browseState.selected = item.path;
      browseState.selectedType = "file";
      $("browse-sel").textContent = `Selected file → parent: ${item.path}`;
      list.querySelectorAll(".browse-item").forEach((el) => el.setAttribute("aria-selected", "false"));
      btn.setAttribute("aria-selected", "true");
    });
    list.appendChild(btn);
  }
}

async function browseLoad(path, append) {
  const showFiles = $("browse-show-files").checked;
  const list = $("browse-list");
  if (!append) {
    browseState.offset = 0;
    list.innerHTML = `<button type="button" class="browse-item" disabled>Loading…</button>`;
  }
  try {
    const q = new URLSearchParams();
    if (path) q.set("path", path);
    q.set("files", showFiles ? "1" : "0");
    q.set("limit", "400");
    q.set("offset", String(append ? (browseState.nextOffset || 0) : 0));
    const res = await fetch("/api/browse?" + q.toString());
    const d = await res.json();
    if (!d.ok) {
      list.innerHTML = `<button type="button" class="browse-item" disabled>${d.error || "browse failed"}</button>`;
      return;
    }
    browseState.path = d.path;
    if (!append) {
      browseState.selected = d.path;
      browseState.selectedType = "dir";
      $("browse-sel").textContent = `Selected: ${d.path}`;
    }
    browseState.hasMore = !!d.has_more;
    browseState.nextOffset = d.next_offset;
    browseState.offset = d.offset || 0;

    $("browse-path").textContent = d.path;
    $("browse-up").disabled = !d.parent;
    $("browse-up").dataset.parent = d.parent || "";
    $("browse-shallow-badge").dataset.on = d.shallow_scan_active || d.is_active_raw ? "1" : "0";
    $("browse-shallow-badge").textContent = d.is_active_raw
      ? "Active RAW · shallow"
      : d.shallow_scan_active
        ? "Shallow scan active"
        : "Folder browse";
    $("browse-page").textContent = `Showing ${Math.min((d.offset || 0) + (d.dirs || []).length + (d.files || []).length, d.total_items || 0)} / ${d.total_items || 0} · dirs ${d.dir_count || 0} · files ${d.file_count || 0}`;
    $("browse-more").hidden = !d.has_more;

    const shortcuts = $("browse-shortcuts");
    if (!append) {
      shortcuts.innerHTML = "";
      for (const s of d.shortcuts || []) {
        const b = document.createElement("button");
        b.type = "button";
        b.textContent = s.name;
        b.addEventListener("click", () => {
          browseState.offset = 0;
          browseLoad(s.path, false);
        });
        shortcuts.appendChild(b);
      }
    }

    appendBrowseItems(list, d, append);
  } catch (e) {
    list.innerHTML = `<button type="button" class="browse-item" disabled>${String(e)}</button>`;
  }
}

async function browseUseSelected() {
  const path = browseState.selected || browseState.path;
  if (!path) return;
  $("raw-input").value = path;
  closeBrowse();
  await setRawPath(false);
}

$("btn-raw-browse").addEventListener("click", () => openBrowse());
$("browse-close").addEventListener("click", () => closeBrowse());
$("browse-cancel").addEventListener("click", () => closeBrowse());
$("browse-up").addEventListener("click", () => {
  const p = $("browse-up").dataset.parent;
  if (p) {
    browseState.offset = 0;
    browseLoad(p, false);
  }
});
$("browse-use").addEventListener("click", () => browseUseSelected());
$("browse-more").addEventListener("click", () => {
  if (browseState.hasMore) browseLoad(browseState.path, true);
});
$("browse-show-files").addEventListener("change", () => {
  browseState.offset = 0;
  browseLoad(browseState.path || undefined, false);
});
$("browse-dialog").addEventListener("cancel", (e) => {
  e.preventDefault();
  closeBrowse();
});

load(true);
setInterval(() => load(false), 12000);
