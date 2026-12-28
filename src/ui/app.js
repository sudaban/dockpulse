const MINUTE = 60_000;
const MAX_SAMPLES_PER_REQUEST = 5_000;
const RESOLVED_LIMIT = 100;
const RESOLVED_SHOWN = 20;
const HEALTH_CHECK_INTERVAL = 30_000;
const CLOCK_INTERVAL = 10_000;
const RECONNECT_DELAY = 3_000;
const TRACE_HEIGHT = 56;
const TRACE_FLOOR_PERCENT = 25;
const SVG_NAMESPACE = "http://www.w3.org/2000/svg";
const SEVERITY_SHAPES = {
  critical: "M8 0a8 8 0 1 0 0 16A8 8 0 0 0 8 0ZM7 4h2v5H7V4Zm0 6.5h2v2H7v-2Z",
  warning: "M8 1 16 15H0L8 1ZM7 6v4h2V6H7Zm0 5v2h2v-2H7Z",
};
const SEVERITY_RANK = { critical: 0, warning: 1 };
const STATE_LABELS = {
  running: "Running",
  paused: "Paused",
  restarting: "Restarting",
  exited: "Stopped",
  created: "Not started",
  dead: "Dead",
  removing: "Being removed",
};
const PLOT_HEIGHT = 176;
const PLOT_MARGIN = { top: 14, right: 12, bottom: 22, left: 68 };
const TABLE_ROWS = 60;
const EVERYWHERE = ["restart_loop", "unexpected_exit"];
const PLOTS = [
  {
    title: "CPU",
    series: [{ label: "CPU", field: "cpu", format: formatPercent }],
    axis: formatAxisPercent,
    ceiling: (peak) => niceCeiling(Math.max(peak, 1)),
    kinds: ["cpu_spike", ...EVERYWHERE],
    thresholdKind: "cpu_spike",
  },
  {
    title: "Memory",
    series: [{ label: "Memory", field: "memory", format: formatBytes }],
    axis: formatBytes,
    ceiling: binaryCeiling,
    kinds: ["memory_spike", "memory_near_limit", ...EVERYWHERE],
    thresholdKind: "memory_spike",
    hasLimit: true,
  },
  {
    title: "Network",
    series: [
      { label: "Received", field: "received", format: formatRate },
      { label: "Sent", field: "sent", format: formatRate },
    ],
    axis: formatRate,
    ceiling: (peak) => binaryCeiling(Math.max(peak, 1_024)),
    kinds: EVERYWHERE,
  },
];

const page = Object.fromEntries(
  [
    "summary",
    "notice",
    "problems",
    "problem-list",
    "containers",
    "container-rows",
    "trace-title",
    "time-axis",
    "empty",
    "history",
    "history-list",
  ].map((id) => [id, document.getElementById(id)]),
);

const state = {
  containers: new Map(),
  anomalies: new Map(),
  range: 15 * MINUTE,
  latest: 0,
  clockOffset: 0,
  cursor: null,
  isLoaded: false,
  isConnected: true,
  isCollecting: true,
  loadToken: 0,
  frame: 0,
};

function create(tag, properties = {}, ...children) {
  const element = Object.assign(document.createElement(tag), properties);
  element.append(...children);
  return element;
}

function createSvg(tag, attributes = {}, ...children) {
  const element = document.createElementNS(SVG_NAMESPACE, tag);
  for (const [name, value] of Object.entries(attributes)) {
    element.setAttribute(name, value);
  }
  element.append(...children);
  return element;
}

function setText(element, text) {
  if (element.textContent !== text) {
    element.textContent = text;
  }
}

function formatPercent(value) {
  return `${value.toFixed(value < 100 ? 1 : 0)}%`;
}

function formatBytes(value) {
  const units = ["B", "KiB", "MiB", "GiB", "TiB"];
  let unit = 0;
  let amount = value;
  while (amount >= 1_024 && unit < units.length - 1) {
    amount /= 1_024;
    unit += 1;
  }
  const digits = unit === 0 || amount >= 100 || Number.isInteger(amount) ? 0 : 1;
  return `${amount.toFixed(digits)} ${units[unit]}`;
}

function formatRate(value) {
  return `${formatBytes(value)}/s`;
}

function formatClock(time, withSeconds = false) {
  return new Date(time).toLocaleTimeString("en-GB", {
    hour: "2-digit",
    minute: "2-digit",
    second: withSeconds ? "2-digit" : undefined,
  });
}

function formatMoment(time) {
  const isToday = new Date(time).toDateString() === new Date(serverNow()).toDateString();
  const day = new Date(time).toLocaleDateString("en-GB", { day: "numeric", month: "short" });
  return isToday ? formatClock(time) : `${day}, ${formatClock(time)}`;
}

function formatDuration(milliseconds) {
  const seconds = Math.max(0, Math.round(milliseconds / 1_000));
  if (seconds < 60) {
    return `${seconds} s`;
  }
  const minutes = Math.floor(seconds / 60);
  if (minutes < 60) {
    return `${minutes} min`;
  }
  const hours = Math.floor(minutes / 60);
  return hours < 48 ? `${hours} h ${minutes % 60} min` : `${Math.floor(hours / 24)} days`;
}

function serverNow() {
  return Date.now() + state.clockOffset;
}

function rangeStart() {
  return state.latest - state.range;
}

function hasExited(container) {
  return !["running", "paused", "restarting"].includes(container.state);
}

function toSample(metrics) {
  return {
    time: metrics.collected_at,
    cpu: metrics.cpu_percent,
    memory: metrics.memory_usage_bytes,
    limit: metrics.memory_limit_bytes,
    receivedTotal: metrics.network_rx_bytes,
    sentTotal: metrics.network_tx_bytes,
    received: null,
    sent: null,
  };
}

function setRates(sample, previous) {
  if (!previous) {
    return;
  }
  const seconds = (sample.time - previous.time) / 1_000;
  const rate = (current, before) => (current >= before ? (current - before) / seconds : null);
  sample.received = rate(sample.receivedTotal, previous.receivedTotal);
  sample.sent = rate(sample.sentTotal, previous.sentTotal);
}

function appendSample(container, metrics) {
  const previous = container.samples.at(-1);
  if (previous && metrics.collected_at <= previous.time) {
    return;
  }
  const sample = toSample(metrics);
  setRates(sample, previous);
  container.samples.push(sample);
}

function trimSamples(container) {
  const start = rangeStart();
  const firstKept = container.samples.findIndex((sample) => sample.time >= start);
  container.samples.splice(0, firstKept === -1 ? container.samples.length : firstKept);
}

function gapLimit(samples) {
  if (samples.length < 3) {
    return Infinity;
  }
  const steps = samples.slice(1).map((sample, index) => sample.time - samples[index].time);
  steps.sort((left, right) => left - right);
  return steps[Math.floor(steps.length / 2)] * 3;
}

function sampleAt(container, time) {
  const { samples } = container;
  let low = 0;
  let high = samples.length;
  while (low < high) {
    const middle = (low + high) >> 1;
    if (samples[middle].time < time) {
      low = middle + 1;
    } else {
      high = middle;
    }
  }
  const candidates = [samples[low - 1], samples[low]].filter(Boolean);
  const distance = (sample) => Math.abs(sample.time - time);
  const nearest = candidates.sort((left, right) => distance(left) - distance(right))[0];
  return nearest && distance(nearest) <= gapLimit(samples) ? nearest : null;
}

function visibleSample(container) {
  if (state.cursor !== null) {
    return sampleAt(container, state.cursor);
  }
  const last = container.samples.at(-1);
  const isCurrent = last && last.time >= state.latest;
  return isCurrent && !hasExited(container) ? last : null;
}

async function fetchJson(path) {
  const response = await fetch(path);
  if (!response.ok) {
    throw new Error(`${path} returned ${response.status}`);
  }
  return response.json();
}

function trackContainer(details) {
  const known = state.containers.get(details.id);
  if (known) {
    known.name = details.name;
    known.image = details.image;
    known.state = details.state;
    known.restarts = details.restart_count ?? known.restarts;
    return known;
  }
  const container = {
    id: details.id,
    name: details.name,
    image: details.image,
    state: details.state,
    restarts: details.restart_count,
    samples: [],
    view: createRow(details.id),
  };
  state.containers.set(details.id, container);
  return container;
}

function forgetMissingContainers(present) {
  for (const [id, container] of state.containers) {
    if (!present.has(id)) {
      container.view.row.remove();
      container.view.detail?.row.remove();
      state.containers.delete(id);
    }
  }
}

async function loadHistory(container) {
  const id = encodeURIComponent(container.id);
  const from = Math.max(0, rangeStart());
  const history = await fetchJson(
    `/api/containers/${id}/metrics?from=${from}&limit=${MAX_SAMPLES_PER_REQUEST}`,
  );
  const live = container.samples;
  container.samples = [];
  history.forEach((metrics) => appendSample(container, metrics));
  const lastTime = container.samples.at(-1)?.time ?? 0;
  container.samples.push(...live.filter((sample) => sample.time > lastTime));
}

async function loadAnomalies() {
  const [open, resolved] = await Promise.all([
    fetchJson("/api/anomalies?status=open&limit=500"),
    fetchJson(`/api/anomalies?status=resolved&limit=${RESOLVED_LIMIT}`),
  ]);
  state.anomalies = new Map([...resolved, ...open].map((anomaly) => [anomaly.id, anomaly]));
}

async function loadEverything() {
  state.loadToken += 1;
  const token = state.loadToken;
  try {
    const [records] = await Promise.all([fetchJson("/api/containers"), loadAnomalies()]);
    if (token !== state.loadToken) {
      return;
    }
    const present = records.filter((record) => record.state !== "removed");
    state.latest = Math.max(state.latest, ...records.map((record) => record.last_seen_at));
    present.forEach(trackContainer);
    forgetMissingContainers(new Set(present.map((record) => record.id)));
    state.isLoaded = true;
    scheduleRender();
    await Promise.all([...state.containers.values()].map(loadHistory));
    state.isConnected = true;
    openFromAddress();
    scheduleRender();
  } catch (error) {
    if (token === state.loadToken) {
      console.error(error);
      state.isConnected = false;
      scheduleRender();
      setTimeout(loadEverything, RECONNECT_DELAY);
    }
  }
}

function receiveRound(round) {
  state.latest = Math.max(state.latest, round.collected_at);
  state.clockOffset = round.collected_at - Date.now();
  state.isCollecting = true;
  for (const details of round.containers) {
    const container = trackContainer(details);
    if (details.metrics) {
      appendSample(container, details.metrics);
    }
    trimSamples(container);
  }
  forgetMissingContainers(new Set(round.containers.map((details) => details.id)));
  state.isLoaded = true;
  scheduleRender();
}

function connect() {
  const source = new EventSource("/api/stream");
  let wasInterrupted = false;
  source.addEventListener("open", () => {
    state.isConnected = true;
    if (wasInterrupted) {
      wasInterrupted = false;
      loadEverything();
    }
    scheduleRender();
  });
  source.addEventListener("metrics", (event) => receiveRound(JSON.parse(event.data)));
  source.addEventListener("anomaly", (event) => {
    const anomaly = JSON.parse(event.data);
    state.anomalies.set(anomaly.id, anomaly);
    scheduleRender();
  });
  source.addEventListener("error", () => {
    wasInterrupted = true;
    state.isConnected = false;
    scheduleRender();
    if (source.readyState === EventSource.CLOSED) {
      setTimeout(() => {
        connect();
        loadEverything();
      }, RECONNECT_DELAY);
    }
  });
}

async function checkHealth() {
  if (!state.isConnected) {
    return;
  }
  try {
    const health = await fetchJson("/api/health");
    state.isCollecting = health.status === "ok";
    if (openAnomalies().length > 0) {
      await loadAnomalies();
    }
    scheduleRender();
  } catch (error) {
    console.error(error);
  }
}

function openAnomalies() {
  return [...state.anomalies.values()]
    .filter((anomaly) => anomaly.resolved_at === null)
    .sort(
      (left, right) =>
        SEVERITY_RANK[left.severity] - SEVERITY_RANK[right.severity] || right.started_at - left.started_at,
    );
}

function resolvedAnomalies() {
  return [...state.anomalies.values()]
    .filter((anomaly) => anomaly.resolved_at !== null)
    .sort((left, right) => right.resolved_at - left.resolved_at);
}

function createSeverityIcon(severity) {
  return createSvg(
    "svg",
    { viewBox: "0 0 16 16", class: `severity ${severity}`, role: "img", "aria-label": severity },
    createSvg("path", { d: SEVERITY_SHAPES[severity], "fill-rule": "evenodd" }),
  );
}

function createContainerLink(anomaly) {
  if (state.containers.has(anomaly.container_id)) {
    const link = create("button", {
      type: "button",
      className: "link",
      textContent: anomaly.container_name,
    });
    link.addEventListener("click", () => {
      openDetail(anomaly.container_id);
      state.containers.get(anomaly.container_id)?.view.row.scrollIntoView({ block: "start" });
    });
    return link;
  }
  return create("strong", { textContent: anomaly.container_name });
}

function replaceList(list, signature, createItems) {
  if (list.dataset.signature !== signature) {
    list.dataset.signature = signature;
    list.replaceChildren(...createItems());
  }
}

function renderProblems() {
  const open = openAnomalies();
  const known = open.map(({ id, message, container_id: containerId }) => [
    id,
    message,
    state.containers.has(containerId),
  ]);
  page.problems.hidden = open.length === 0;
  replaceList(page["problem-list"], JSON.stringify(known), () =>
    open.map((anomaly) =>
      create(
        "li",
        {},
        createSeverityIcon(anomaly.severity),
        createContainerLink(anomaly),
        create("span", { className: "message", textContent: anomaly.message }),
        create("span", { className: "when" }),
      ),
    ),
  );
  page["problem-list"].querySelectorAll(".when").forEach((element, index) => {
    setText(element, `for ${formatDuration(serverNow() - open[index].started_at)}`);
  });
}

function renderHistory() {
  const resolved = resolvedAnomalies().slice(0, RESOLVED_SHOWN);
  page.history.hidden = resolved.length === 0;
  const signature = JSON.stringify(resolved.map(({ id }) => id));
  replaceList(page["history-list"], signature, () =>
    resolved.map((anomaly) =>
      create(
        "li",
        {},
        create("span", { className: "when", textContent: formatMoment(anomaly.started_at) }),
        create("strong", { textContent: anomaly.container_name }),
        create("span", { className: "message", textContent: anomaly.message }),
        create("span", {
          className: "when",
          textContent: `lasted ${formatDuration(anomaly.resolved_at - anomaly.started_at)}`,
        }),
      ),
    ),
  );
}

function renderSummary() {
  if (!state.isLoaded) {
    setText(page.summary, state.isConnected ? "Connecting" : "Can't reach dockpulse");
    return;
  }
  const affected = new Set(openAnomalies().map((anomaly) => anomaly.container_id)).size;
  const total = state.containers.size;
  const running = [...state.containers.values()].filter((item) => item.state === "running").length;
  const counts = `${running} of ${total} running`;
  const summary =
    affected === 0
      ? `No problems, ${counts}`
      : `${affected} ${affected === 1 ? "container needs" : "containers need"} attention, ${counts}`;
  setText(page.summary, summary);
  document.title = affected === 0 ? "dockpulse" : `(${affected}) dockpulse`;
}

function renderNotice() {
  let message = "";
  if (!state.isConnected) {
    message = state.isLoaded
      ? `Lost the connection to dockpulse. Showing data up to ${formatClock(state.latest, true)} and retrying.`
      : "dockpulse isn't answering. Check that its container is running. Retrying.";
  } else if (!state.isCollecting) {
    message = `No new data since ${formatClock(state.latest, true)}. dockpulse can't read from Docker; its logs say why.`;
  }
  page.notice.hidden = message === "";
  setText(page.notice, message);
}

function createRow(id) {
  const name = create("button", { type: "button", className: "link" });
  name.setAttribute("aria-expanded", "false");
  name.addEventListener("click", () => toggleDetail(id));
  const status = create("span", { className: "state" });
  const trace = create("td", { className: "trace" });
  const cells = ["cpu", "memory", "network", "restarts"].map((field) => {
    const value = create("span");
    const secondary = create("span", { className: "secondary" });
    const cell = create("td", { className: "number" }, value, secondary);
    return [field, { cell, value, secondary }];
  });
  const heading = create("th", { scope: "row" }, name, status);
  const row = create("tr", {}, heading, trace, ...cells.map(([, { cell }]) => cell));
  followPointer(trace, () => ({ left: 0, right: 0 }));
  return { row, name, status, trace, cells: Object.fromEntries(cells), detail: null };
}

function followPointer(element, margins) {
  element.addEventListener("pointermove", (event) => {
    const bounds = element.getBoundingClientRect();
    const { left, right } = margins();
    const share = (event.clientX - bounds.left - left) / (bounds.width - left - right);
    moveCursor(rangeStart() + Math.min(1, Math.max(0, share)) * state.range);
  });
  element.addEventListener("pointerleave", () => moveCursor(null));
}

function moveCursor(time) {
  state.cursor = time;
  scheduleRender(true);
}

function niceCeiling(peak) {
  const magnitude = 10 ** Math.floor(Math.log10(peak));
  return [1, 2, 5, 10].map((step) => step * magnitude).find((step) => step >= peak);
}

function timeTicks(count) {
  const steps = [1, 2, 3, 5, 10, 15, 20, 30].map((minutes) => minutes * MINUTE);
  const step = steps.find((candidate) => state.range / candidate <= count) ?? 30 * MINUTE;
  const ticks = [];
  for (let time = Math.ceil(rangeStart() / step) * step; time <= state.latest; time += step) {
    ticks.push(time);
  }
  return ticks;
}

function linePath(samples, field, toX, toY) {
  const limit = gapLimit(samples);
  const segments = [];
  let previous = null;
  for (const sample of samples) {
    if (sample[field] === null) {
      previous = null;
      continue;
    }
    if (!previous || sample.time - previous.time > limit) {
      segments.push([]);
    }
    segments.at(-1).push([toX(sample.time).toFixed(1), toY(sample[field]).toFixed(1)]);
    previous = sample;
  }
  return segments;
}

function toLine(segments) {
  return segments.map((points) => `M${points.map((point) => point.join(" ")).join("L")}`).join("");
}

function toArea(segments, baseline) {
  return segments
    .filter((points) => points.length > 1)
    .map((points) => {
      const outline = points.map((point) => point.join(" ")).join("L");
      return `M${points[0][0]} ${baseline}L${outline}L${points.at(-1)[0]} ${baseline}Z`;
    })
    .join("");
}

function anomalySpans(containerId, kinds, toX, top, height) {
  const start = rangeStart();
  return [...state.anomalies.values()]
    .filter((anomaly) => anomaly.container_id === containerId)
    .filter((anomaly) => !kinds || kinds.includes(anomaly.kind))
    .filter((anomaly) => (anomaly.resolved_at ?? state.latest) >= start)
    .flatMap((anomaly) => {
      const left = toX(Math.max(start, anomaly.started_at));
      const right = toX(Math.min(state.latest, anomaly.resolved_at ?? state.latest));
      const width = Math.max(3, right - left);
      const x = Math.min(left, toX(state.latest) - width);
      const box = { x, width, y: top };
      return [
        createSvg("rect", { ...box, height, class: `span ${anomaly.severity}` }),
        createSvg("rect", { ...box, height: 3, class: `span-edge ${anomaly.severity}` }),
      ];
    });
}

function createCursorLine(top, bottom) {
  return createSvg("line", { class: "cursor", y1: top, y2: bottom });
}

function placeCursor(line, toX) {
  if (!line) {
    return;
  }
  line.style.visibility = state.cursor === null ? "hidden" : "visible";
  if (state.cursor !== null) {
    const x = toX(state.cursor).toFixed(1);
    line.setAttribute("x1", x);
    line.setAttribute("x2", x);
  }
}

function renderTrace(container) {
  const { view, samples } = container;
  const width = view.trace.clientWidth;
  if (width === 0) {
    return;
  }
  const peak = Math.max(TRACE_FLOOR_PERCENT, ...samples.map((sample) => sample.cpu ?? 0));
  const toX = (time) => ((time - rangeStart()) / state.range) * width;
  const toY = (value) => TRACE_HEIGHT - 2 - (value / peak) * (TRACE_HEIGHT - 10);
  const segments = linePath(samples, "cpu", toX, toY);
  view.toX = toX;
  view.cursorLine = createCursorLine(0, TRACE_HEIGHT);
  view.trace.replaceChildren(
    createSvg(
      "svg",
      { viewBox: `0 0 ${width} ${TRACE_HEIGHT}`, "aria-hidden": "true" },
      ...timeTicks(width / 90).map((time) =>
        createSvg("line", {
          class: "gridline",
          x1: toX(time),
          x2: toX(time),
          y1: 0,
          y2: TRACE_HEIGHT,
        }),
      ),
      ...anomalySpans(container.id, null, toX, 0, TRACE_HEIGHT),
      createSvg("path", { class: "area", d: toArea(segments, TRACE_HEIGHT) }),
      createSvg("path", { class: "line", d: toLine(segments) }),
      view.cursorLine,
    ),
  );
}

function renderTimeAxis() {
  const axis = page["time-axis"];
  const width = axis.clientWidth;
  if (width === 0) {
    return;
  }
  axis.replaceChildren(
    ...timeTicks(width / 90)
      .map((time) => [time, ((time - rangeStart()) / state.range) * width])
      .filter(([, x]) => x > 20 && x < width - 20)
      .map(([time, x]) => {
        const label = create("span", { textContent: formatClock(time) });
        label.style.left = `${x}px`;
        return label;
      }),
  );
}

function renderReadings(container) {
  const { view } = container;
  const sample = visibleSample(container);
  const { cpu, memory, network, restarts } = view.cells;
  const show = (value, format) => (value === null || value === undefined ? "–" : format(value));
  setText(cpu.value, show(sample?.cpu, formatPercent));
  setText(memory.value, show(sample?.memory, formatBytes));
  setText(memory.secondary, sample?.limit ? `of ${formatBytes(sample.limit)}` : "");
  setText(network.value, sample ? `${show(sample.received, formatRate)} in` : "–");
  setText(network.secondary, sample ? `${show(sample.sent, formatRate)} out` : "");
  setText(restarts.value, show(container.restarts, String));
  placeCursor(view.cursorLine, view.toX);
}

function orderedContainers() {
  const severities = new Map();
  for (const { container_id: id, severity } of openAnomalies()) {
    severities.set(id, Math.min(SEVERITY_RANK[severity], severities.get(id) ?? Infinity));
  }
  const rank = (container) => severities.get(container.id) ?? (hasExited(container) ? 3 : 2);
  return [...state.containers.values()].sort(
    (left, right) => rank(left) - rank(right) || left.name.localeCompare(right.name, "en", { numeric: true }),
  );
}

function renderRows() {
  const containers = orderedContainers();
  const rows = containers.flatMap(({ view }) =>
    view.detail ? [view.row, view.detail.row] : [view.row],
  );
  const body = page["container-rows"];
  if (rows.length !== body.children.length || rows.some((row, i) => row !== body.children[i])) {
    const focused = document.activeElement;
    body.replaceChildren(...rows);
    if (focused?.isConnected && focused !== document.body) {
      focused.focus({ preventScroll: true });
    }
  }
  page.containers.hidden = containers.length === 0;
  page.empty.hidden = !state.isLoaded || containers.length > 0;
  for (const container of containers) {
    const { view } = container;
    setText(view.name, container.name);
    view.name.title = container.name;
    setText(view.status, STATE_LABELS[container.state] ?? container.state);
    view.row.classList.toggle("is-stopped", hasExited(container));
    renderTrace(container);
  }
}

function binaryCeiling(peak) {
  let unit = 1;
  while (peak / unit >= 1_000) {
    unit *= 1_024;
  }
  return niceCeiling(Math.max(peak / unit, 1)) * unit;
}

function formatAxisPercent(value) {
  return `${Number(value.toFixed(2))}%`;
}

function toggleDetail(id) {
  if (state.containers.get(id)?.view.detail) {
    closeDetail(id);
    history.replaceState(null, "", location.pathname);
  } else {
    openDetail(id);
  }
  scheduleRender();
}

function openFromAddress() {
  const prefix = location.hash.slice(1);
  const match = [...state.containers.keys()].find((id) => prefix && id.startsWith(prefix));
  if (match) {
    openDetail(match);
  }
}

function openDetail(id) {
  const container = state.containers.get(id);
  if (!container || container.view.detail) {
    return;
  }
  for (const [otherId, other] of state.containers) {
    if (other.view.detail) {
      closeDetail(otherId);
    }
  }
  container.view.detail = createDetail(container);
  container.view.name.setAttribute("aria-expanded", "true");
  history.replaceState(null, "", `#${id.slice(0, 12)}`);
  renderNow();
}

function closeDetail(id) {
  const { view } = state.containers.get(id);
  view.detail.row.remove();
  view.detail = null;
  view.name.setAttribute("aria-expanded", "false");
}

function createFact(label, value) {
  return create(
    "div",
    {},
    create("dt", { textContent: label }),
    create("dd", { textContent: value }),
  );
}

function createPlot(container, plot) {
  const readings = plot.series.map(() => create("span"));
  const captions = plot.series.map((series, index) =>
    plot.series.length === 1
      ? readings[index]
      : create("span", { className: `key key-${index + 1}` }, `${series.label} `, readings[index]),
  );
  const canvas = create("div", { className: "canvas", tabIndex: 0 });
  canvas.setAttribute("role", "img");
  followPointer(canvas, () => PLOT_MARGIN);
  canvas.addEventListener("keydown", (event) => stepCursor(event, container));
  canvas.addEventListener("blur", () => moveCursor(null));
  const figure = create(
    "figure",
    { className: "plot" },
    create("figcaption", {}, create("strong", { textContent: plot.title }), ...captions),
    canvas,
  );
  return { plot, figure, canvas, readings, cursorLine: null, toX: null };
}

function stepCursor(event, container) {
  const direction = { ArrowLeft: -1, ArrowRight: 1 }[event.key];
  if (event.key === "Escape") {
    moveCursor(null);
  } else if (direction && container.samples.length > 0) {
    event.preventDefault();
    const { samples } = container;
    const current = state.cursor === null ? samples.at(-1) : sampleAt(container, state.cursor);
    const index = current ? samples.indexOf(current) : samples.length - 1;
    const next = Math.min(samples.length - 1, Math.max(0, index + direction));
    moveCursor(samples[next].time);
  }
}

function createDetail(container) {
  const plots = PLOTS.map((plot) => createPlot(container, plot));
  const table = create("div", { className: "samples-scroll", tabIndex: 0 });
  const samples = create(
    "details",
    { className: "samples" },
    create("summary", { textContent: "Show samples as a table" }),
    table,
  );
  samples.addEventListener("toggle", () => scheduleRender());
  const cell = create(
    "td",
    { colSpan: 6 },
    create(
      "dl",
      { className: "facts" },
      createFact("Image", container.image),
      createFact("ID", container.id.slice(0, 12)),
    ),
    create("div", { className: "plots" }, ...plots.map(({ figure }) => figure)),
    samples,
  );
  return { row: create("tr", { className: "detail" }, cell), plots, samples, table };
}

function plotReferences(container, plot, peak) {
  const references = [];
  const limit = container.samples.at(-1)?.limit;
  if (plot.hasLimit && limit && peak >= limit / 2) {
    references.push({ value: limit, label: `limit ${plot.axis(limit)}` });
  }
  const spike = openAnomalies().find(
    (anomaly) => anomaly.container_id === container.id && anomaly.kind === plot.thresholdKind,
  );
  if (spike) {
    const value = spike.threshold_value;
    references.push({ value, label: `alert threshold ${plot.series[0].format(value)}` });
  }
  return references;
}

function renderPlot(container, view) {
  const { plot, canvas } = view;
  const width = canvas.clientWidth;
  if (width === 0) {
    return;
  }
  const { top, right, bottom, left } = PLOT_MARGIN;
  const { samples } = container;
  const baseline = PLOT_HEIGHT - bottom;
  const values = plot.series.flatMap(({ field }) => samples.map((sample) => sample[field] ?? 0));
  const peak = Math.max(0, ...values);
  const references = plotReferences(container, plot, peak);
  const ceiling = plot.ceiling(Math.max(peak, ...references.map(({ value }) => value)));
  const toX = (time) => left + ((time - rangeStart()) / state.range) * (width - left - right);
  const toY = (value) => baseline - (value / ceiling) * (baseline - top);
  const horizontal = (value, className) =>
    createSvg("line", {
      class: className,
      x1: left,
      x2: width - right,
      y1: toY(value),
      y2: toY(value),
    });
  const text = (content, attributes) => {
    const label = createSvg("text", attributes);
    label.textContent = content;
    return label;
  };
  const lines = plot.series.map(({ field }) => linePath(samples, field, toX, toY));
  view.toX = toX;
  view.cursorLine = createCursorLine(top, baseline);
  canvas.setAttribute("aria-label", describePlot(container, plot, peak));
  canvas.replaceChildren(
    createSvg(
      "svg",
      { viewBox: `0 0 ${width} ${PLOT_HEIGHT}`, "aria-hidden": "true" },
      ...[0, ceiling / 2, ceiling].flatMap((value) => [
        horizontal(value, "gridline"),
        text(plot.axis(value), { x: left - 8, y: toY(value) + 4, "text-anchor": "end" }),
      ]),
      ...timeTicks((width - left - right) / 80)
        .filter((time) => toX(time) > left + 16 && toX(time) < width - right - 14)
        .map((time) =>
          text(formatClock(time), { x: toX(time), y: PLOT_HEIGHT - 6, "text-anchor": "middle" }),
        ),
      ...anomalySpans(container.id, plot.kinds, toX, top, baseline - top),
      ...references.flatMap(({ value, label }) => [
        horizontal(value, "reference"),
        text(label, { x: left + 6, y: toY(value) + 14 }),
      ]),
      ...(lines.length === 1
        ? [createSvg("path", { class: "area", d: toArea(lines[0], baseline) })]
        : []),
      ...lines.map((segments, index) =>
        createSvg("path", { class: `line series-${index + 1}`, d: toLine(segments) }),
      ),
      view.cursorLine,
    ),
  );
}

function describePlot(container, plot, peak) {
  const latest = container.samples.at(-1);
  if (!latest) {
    return `${plot.title}: no samples in this range`;
  }
  const readings = plot.series
    .filter(({ field }) => latest[field] !== null)
    .map(({ label, field, format }) => `${label} ${format(latest[field])}`);
  return `${plot.title} of ${container.name}. Latest: ${readings.join(", ")}. Peak ${plot.axis(peak)}. Use the arrow keys to read earlier values.`;
}

function renderDetail(container) {
  const { detail } = container.view;
  if (!detail) {
    return;
  }
  detail.plots.forEach((view) => renderPlot(container, view));
  if (detail.samples.open) {
    detail.table.replaceChildren(createSampleTable(container));
  }
}

function createSampleTable(container) {
  const columns = [
    ["Time", ({ time }) => formatClock(time, true)],
    ["CPU", ({ cpu }) => (cpu === null ? "–" : formatPercent(cpu))],
    ["Memory", ({ memory }) => formatBytes(memory)],
    ["Received", ({ received }) => (received === null ? "–" : formatRate(received))],
    ["Sent", ({ sent }) => (sent === null ? "–" : formatRate(sent))],
  ];
  const heading = columns.map(([label]) => create("th", { scope: "col", textContent: label }));
  const rows = container.samples
    .slice(-TABLE_ROWS)
    .reverse()
    .map((sample) =>
      create("tr", {}, ...columns.map(([, read]) => create("td", { textContent: read(sample) }))),
    );
  return create(
    "table",
    {},
    create("thead", {}, create("tr", {}, ...heading)),
    create("tbody", {}, ...rows),
  );
}

function renderDetailReadings(container) {
  const sample = visibleSample(container);
  for (const view of container.view.detail?.plots ?? []) {
    view.plot.series.forEach(({ field, format }, index) => {
      const value = sample?.[field] ?? null;
      setText(view.readings[index], value === null ? "–" : format(value));
    });
    placeCursor(view.cursorLine, view.toX);
  }
}

function renderCursor() {
  const title =
    state.cursor === null
      ? `CPU, last ${formatDuration(state.range).replace(" 0 min", "")}`
      : `CPU, readings at ${formatClock(state.cursor, true)}`;
  setText(page["trace-title"], title);
  for (const container of state.containers.values()) {
    renderReadings(container);
    renderDetailReadings(container);
  }
}

function renderNow() {
  renderSummary();
  renderNotice();
  renderProblems();
  renderHistory();
  renderRows();
  renderTimeAxis();
  state.containers.forEach(renderDetail);
  renderCursor();
}

let needsFullRender = false;

function scheduleRender(isCursorOnly = false) {
  needsFullRender ||= !isCursorOnly;
  if (state.frame) {
    return;
  }
  state.frame = requestAnimationFrame(() => {
    state.frame = 0;
    const render = needsFullRender ? renderNow : renderCursor;
    needsFullRender = false;
    render();
  });
}

document.querySelectorAll("input[name=range]").forEach((input) => {
  input.addEventListener("change", () => {
    state.range = Number(input.value);
    loadEverything();
  });
  if (input.checked) {
    state.range = Number(input.value);
  }
});
addEventListener("hashchange", openFromAddress);
new ResizeObserver(() => scheduleRender()).observe(page.containers);
setInterval(() => scheduleRender(), CLOCK_INTERVAL);
setInterval(checkHealth, HEALTH_CHECK_INTERVAL);
connect();
loadEverything();
