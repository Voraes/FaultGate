const byId = (id) => document.getElementById(id);
const state = { snapshot: null, rates: [], timer: null };

const fmt = {
  number: (value, digits = 0) => Number(value || 0).toLocaleString(undefined, { maximumFractionDigits: digits, minimumFractionDigits: digits }),
  ms: (value) => `${Number(value || 0).toFixed(value >= 100 ? 0 : 1)} ms`,
  percent: (value) => `${(Number(value || 0) * 100).toFixed(1)}%`,
  time: (value) => new Date(value).toLocaleTimeString([], { hour12: false, hour: '2-digit', minute: '2-digit', second: '2-digit' }),
  uptime: (seconds) => {
    const s = Math.max(0, Math.floor(seconds || 0));
    const hours = Math.floor(s / 3600);
    const minutes = Math.floor((s % 3600) / 60);
    return hours ? `${hours}h ${minutes}m` : `${minutes}m ${s % 60}s`;
  }
};

function element(tag, className, text) {
  const node = document.createElement(tag);
  if (className) node.className = className;
  if (text !== undefined) node.textContent = text;
  return node;
}

function setConnection(mode) {
  const root = byId('connection-label').parentElement;
  root.className = `connection ${mode}`;
  byId('connection-label').textContent = mode === 'online' ? 'STREAMING' : mode === 'offline' ? 'RECONNECTING' : 'CONNECTING';
}

async function refresh() {
  try {
    const response = await fetch('/api/snapshot', { cache: 'no-store' });
    if (!response.ok) throw new Error(`snapshot ${response.status}`);
    state.snapshot = await response.json();
    render(state.snapshot);
  } catch (_) {
    setConnection('offline');
  }
}

function scheduleRefresh() {
  if (state.timer) return;
  state.timer = setTimeout(() => { state.timer = null; refresh(); }, 180);
}

function render(snapshot) {
  const summary = snapshot.summary;
  byId('uptime').textContent = fmt.uptime(snapshot.uptimeSeconds);
  byId('updated').textContent = fmt.time(snapshot.generatedAt);
  byId('rps').textContent = fmt.number(summary.requestsPerSecond, 2);
  byId('p50').textContent = fmt.ms(summary.p50Ms);
  byId('p95').textContent = fmt.ms(summary.p95Ms);
  byId('p99').textContent = fmt.ms(summary.p99Ms);
  byId('error-rate').textContent = fmt.percent(summary.errorRate);
  byId('active').textContent = fmt.number(summary.activeRequests);
  byId('retries').textContent = fmt.number(summary.retries);
  byId('rate-limited').textContent = fmt.number(summary.rateLimited);
  byId('request-total').textContent = `${fmt.number(summary.requests)} requests`;
  byId('shadow-total').textContent = `${fmt.number(summary.shadowRequests)} shadowed`;
  state.rates.push(summary.requestsPerSecond);
  if (state.rates.length > 40) state.rates.shift();
  renderSparkline();
  renderRoutes(snapshot.routes || []);
  renderFlows(snapshot.events || []);
  renderCircuits(snapshot.events || []);
  renderShadows(snapshot.events || []);
}

function renderSparkline() {
  const svg = byId('rps-chart');
  svg.replaceChildren();
  if (state.rates.length < 2) return;
  const max = Math.max(1, ...state.rates);
  const points = state.rates.map((value, index) => `${(index / (state.rates.length - 1)) * 160},${32 - (value / max) * 29}`).join(' ');
  const line = document.createElementNS('http://www.w3.org/2000/svg', 'polyline');
  line.setAttribute('points', points);
  svg.append(line);
}

function renderRoutes(routes) {
  const root = byId('routes');
  root.replaceChildren();
  if (!routes.length) { root.append(element('p', 'empty', 'No routes configured.')); return; }
  for (const route of routes) {
    const card = element('article', 'route');
    const head = element('div', 'route-head');
    const title = element('div', 'route-title');
    title.append(element('strong', '', route.name), element('code', '', route.strategy));
    const stats = element('div', 'route-stats');
    const rps = element('span'); rps.append(element('b', '', fmt.number(route.requestsPerSecond, 2)), ' req/s');
    const p95 = element('span'); p95.append('P95 ', element('b', '', fmt.ms(route.p95Ms)));
    stats.append(rps, p95);
    head.append(title, stats); card.append(head);
    const upstreams = element('div', 'upstreams');
    for (const upstream of route.upstreams || []) upstreams.append(renderUpstream(upstream));
    card.append(upstreams); root.append(card);
  }
}

function renderUpstream(upstream) {
  const row = element('div', 'upstream');
  const name = element('div', 'upstream-name');
  name.append(element('strong', '', upstream.name), element('small', '', upstream.url));
  let statusText = 'HEALTHY', statusClass = 'good';
  if (!upstream.healthy) { statusText = 'UNHEALTHY'; statusClass = 'bad'; }
  if (upstream.circuitState === 'open') { statusText = 'CIRCUIT OPEN'; statusClass = 'bad'; }
  if (upstream.circuitState === 'half-open') { statusText = 'HALF-OPEN'; statusClass = 'warn'; }
  const status = element('span', `status ${statusClass}`, statusText);
  const rate = datum('REQ / SEC', fmt.number(upstream.requestsPerSecond, 2));
  const active = datum('ACTIVE', fmt.number(upstream.activeRequests));
  const latency = datum('P95', fmt.ms(upstream.p95Ms));
  const bar = element('div', 'distribution');
  const fill = element('i'); fill.style.width = `${Math.min(100, upstream.distribution * 100)}%`; bar.append(fill); latency.append(bar);
  row.append(name, status, rate, active, latency);
  return row;
}

function datum(label, value) { const node = element('div', 'datum'); node.append(element('small', '', label), element('span', '', value)); return node; }

function renderFlows(events) {
  const root = byId('flows'); root.replaceChildren();
  const grouped = new Map();
  for (const event of events) {
    if (!event.requestId) continue;
    if (!grouped.has(event.requestId)) grouped.set(event.requestId, []);
    grouped.get(event.requestId).push(event);
  }
  const flows = [...grouped.values()].sort((a,b) => b[0].requestId - a[0].requestId).slice(0, 12);
  if (!flows.length) { root.append(element('p', 'empty', 'Requests will appear here.')); return; }
  for (const eventsForRequest of flows) {
    const first = eventsForRequest.find((item) => item.type === 'request_started') || eventsForRequest[0];
    const row = element('article', 'flow');
    const summary = element('div', 'flow-summary');
    const request = element('div'); request.append(element('span', 'method', first.method || 'HTTP'), element('span', 'path', first.path || '/'));
    summary.append(request, element('span', 'flow-time', fmt.time(first.timestamp))); row.append(summary);
    const steps = element('div', 'steps');
    const visible = eventsForRequest;
    for (const [index, event] of visible.entries()) {
      if (index) steps.append(element('span', 'arrow', '→'));
      steps.append(flowStep(event));
    }
    row.append(steps); root.append(row);
  }
}

function flowStep(event) {
  let text = event.type.replaceAll('_', ' ').toUpperCase(), className = 'step';
  if (event.type === 'request_started') text = `ROUTE MATCH / ${event.route}`;
  if (event.type === 'rate_limit_passed') text = 'RATE LIMIT / PASS';
  if (event.type === 'eligibility_checked') { text = event.status ? 'HEALTH + CIRCUIT / NONE' : 'HEALTH + CIRCUIT / PASS'; if (event.status) className += ' error'; }
  if (event.type === 'backend_selected') text = `LOAD BALANCER / ${event.upstream} / ATTEMPT ${event.attempt}`;
  if (event.type === 'attempt_completed') text = `${event.status || 'ERR'} / ${fmt.ms(event.durationMs)}`;
  if (event.type === 'retry_attempted') text = `BACKOFF ${fmt.ms(event.durationMs)}`;
  if (event.type === 'fault_injected') { text = `FAULT / ${event.detail}${event.durationMs ? ` +${fmt.ms(event.durationMs)}` : ''}`; className += ' fault'; }
  if (event.type === 'request_rate_limited') { text = 'RATE LIMITED / 429'; className += ' error'; }
  if (event.type === 'shadow_started') text = 'SHADOW STARTED';
  if (event.type === 'request_completed') { text = `${event.status} / ${fmt.ms(event.durationMs)}`; className += event.status >= 500 ? ' error' : ' success'; }
  return element('span', className, text);
}

function renderCircuits(events) {
  const root = byId('circuits'); root.replaceChildren();
  const transitions = events.filter((event) => event.type === 'circuit_changed').reverse().slice(0, 12);
  if (!transitions.length) { root.append(element('p', 'empty', 'No recent transitions.')); return; }
  for (const event of transitions) {
    const row = element('div', 'event-row');
    const transition = element('div', 'transition');
    transition.append(element('b', event.from, event.from.toUpperCase()), element('span', '', '→'), element('b', event.to, event.to.toUpperCase()));
    row.append(element('time', '', fmt.time(event.timestamp)), element('span', '', `${event.route} / ${event.upstream}`), transition); root.append(row);
  }
}

function renderShadows(events) {
  const root = byId('shadows'); root.replaceChildren();
  const comparisons = events.filter((event) => event.type === 'shadow_compared' && event.shadow).reverse().slice(0, 10);
  if (!comparisons.length) { root.append(element('p', 'empty', 'No comparisons yet.')); return; }
  for (const event of comparisons) {
    const shadow = event.shadow;
    const card = element('article', 'shadow-card');
    card.append(shadowSide('PRIMARY', shadow.primaryStatus, shadow.primaryMs));
    card.append(element('span', `shadow-verdict ${shadow.statusMatch ? 'match' : 'different'}`, shadow.statusMatch ? 'STATUS MATCH' : 'STATUS DIFF'));
    card.append(shadowSide('SHADOW', shadow.shadowStatus || 'ERR', shadow.shadowMs));
    let hash = 'NOT COMPARED';
    if (shadow.bodyHashMatch === true) hash = 'MATCH';
    if (shadow.bodyHashMatch === false) hash = 'DIFFERENT';
    const detail = element('div', 'hash-result'); detail.append('BODY HASH ', element('b', '', hash), ` · HEADERS ${shadow.headersMatched ? 'MATCH' : 'DIFFERENT'}`);
    card.append(detail); root.append(card);
  }
}

function shadowSide(label, status, duration) { const side = element('div', 'shadow-side'); side.append(element('small', '', label), element('strong', '', String(status)), element('span', '', fmt.ms(duration))); return side; }

refresh();
setInterval(refresh, 5000);
const stream = new EventSource('/api/events');
stream.addEventListener('open', () => setConnection('online'));
stream.addEventListener('update', scheduleRefresh);
stream.addEventListener('error', () => setConnection('offline'));
