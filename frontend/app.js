const state = {
  overview: null,
  pipes: [],
  alerts: [],
  anomalies: [],
  connections: [],
  historicalConnections: [],
  networkMode: "live",
  networkAvailable: false,
  history: [],
  reservoir: [],
  selectedPipe: 'PIPE-007',
  selectedMinutes: 720,
  charts: {}
};

const networkModel = {
  zones: [
    { id: 'ZONE-01', label: 'Zone 01', x: 40,  y: 60,  pipes: ['PIPE-001', 'PIPE-002', 'PIPE-003', 'PIPE-004'] },
    { id: 'ZONE-02', label: 'Zone 02', x: 370, y: 60,  pipes: ['PIPE-005', 'PIPE-006', 'PIPE-007', 'PIPE-008'] },
    { id: 'ZONE-03', label: 'Zone 03', x: 700, y: 60,  pipes: ['PIPE-009', 'PIPE-010', 'PIPE-011', 'PIPE-012'] }
  ],
  connections: [
    ['PIPE-001', 'PIPE-002'],
    ['PIPE-002', 'PIPE-003'],
    ['PIPE-003', 'PIPE-004'],
    ['PIPE-005', 'PIPE-006'],
    ['PIPE-006', 'PIPE-007'],
    ['PIPE-007', 'PIPE-008'],
    ['PIPE-009', 'PIPE-010'],
    ['PIPE-010', 'PIPE-011'],
    ['PIPE-011', 'PIPE-012']
  ]
};

const el = id => document.getElementById(id);

async function fetchJson(path) {
  const res = await fetch(path);
  if (!res.ok) throw new Error(`Request failed: ${path}`);
  return res.json();
}

function formatNumber(value, digits = 0) {
  if (value === null || value === undefined || value === '') return '—';
  return Number(value).toLocaleString(undefined, { maximumFractionDigits: digits, minimumFractionDigits: digits });
}

function formatDate(value) {
  if (!value) return '—';
  const d = new Date(value);
  return d.toLocaleString();
}

function severityClass(row) {
  const a = row.anomaly_type || '';
  const s = row.severity || '';
  if (a === 'PIPE_BURST' || s === 'CRITICAL') return 'critical';
  if (a === 'MAJOR_LEAK') return 'critical';
  if (a === 'LOW_RESERVOIR' || s === 'WARNING') return 'warning';
  return 'normal';
}

function pipeState(pipeId) {
  const row = state.pipes.find(p => p.pipe_id === pipeId);
  if (!row) return { color: '#cbd5e1', status: 'Inactive', className: 'inactive' };
  const cls = severityClass(row);
  if (cls === 'critical') return { color: '#dc2626', status: row.anomaly_type || 'Critical', className: cls };
  if (cls === 'warning') return { color: '#f59e0b', status: row.anomaly_type || 'Warning', className: cls };
  return { color: '#3b82f6', status: 'Normal', className: 'normal' };
}

function connectionAlertSet() {
  return new Set(
    state.connections
      .filter(c => c.persistent_gap_detected)
      .map(c => `${c.upstream_pipe}->${c.downstream_pipe}`)
  );
}

function renderOverview() {
  const o = state.overview || {};
  el('totalReadings').textContent = formatNumber(o.total_readings || 0);
  el('pipelineCount').textContent = formatNumber(o.pipelines || 0);
  el('anomalyCount').textContent = formatNumber(o.anomalous_readings || 0);
  el('connectionLeakCount').textContent = formatNumber(state.historicalConnections.length);
  el('lastReading').textContent = formatDate(o.last_reading);
}

function renderPipeSelect() {
  const select = el('pipeSelect');
  const ids = state.pipes.map(p => p.pipe_id).sort();
  select.innerHTML = ids.map(id => `<option value="${id}">${id}</option>`).join('');
  if (ids.includes(state.selectedPipe)) select.value = state.selectedPipe;
  else if (ids.length) {
    state.selectedPipe = ids[0];
    select.value = ids[0];
  }
}

function renderPipeTable() {
  const tbody = el('pipeTableBody');
  tbody.innerHTML = state.pipes
    .sort((a,b) => a.pipe_id.localeCompare(b.pipe_id))
    .map(row => {
      const cls = severityClass(row);
      return `
        <tr>
          <td class="mono">${row.pipe_id}</td>
          <td>${row.zone_id}</td>
          <td>${formatNumber(row.pressure_bar, 2)} bar</td>
          <td>${formatNumber(row.loss_pct ?? 0, 2)}%</td>
          <td><span class="badge ${cls}">${row.anomaly_type}</span></td>
        </tr>`;
    }).join('');
}

function groupConnectionWindows(rows) {
  const groups=[], last=new Map();
  for(const r of [...rows].filter(r=>r.persistent_gap_detected===true).sort((a,b)=>Date.parse(a.window_start)-Date.parse(b.window_start))) {
    const key=JSON.stringify([r.zone_id,r.upstream_pipe,r.downstream_pipe]);
    const start=Date.parse(r.window_start), end=Date.parse(r.window_end);
    if(!Number.isFinite(start)||!Number.isFinite(end)) continue;
    const prev=last.get(key);
    if(prev && start<=Date.parse(prev.window_end)) {
      if(end>Date.parse(prev.window_end)) prev.window_end=r.window_end;
      prev.maxGap=Math.max(prev.maxGap,Number(r.avg_gap_lps));
      prev.maxPct=Math.max(prev.maxPct,Number(r.gap_pct)); prev.count++;
    } else {const g={...r,maxGap:Number(r.avg_gap_lps),maxPct:Number(r.gap_pct),count:1};groups.push(g);last.set(key,g);}
  }
  return groups.sort((a,b)=>Date.parse(b.window_end)-Date.parse(a.window_end));
}
function renderConnections() {
  const tbody=el('connectionTableBody');tbody.replaceChildren();
  const rows=groupConnectionWindows(state.historicalConnections);
  for(const r of rows){const tr=tbody.insertRow();for(const v of [r.upstream_pipe,r.downstream_pipe,formatDate(r.window_start),formatDate(r.window_end),formatNumber(r.maxGap,2),formatNumber(r.maxPct,2)+'%',r.count])tr.insertCell().textContent=v;tr.cells[5].className='incident-critical';}
  if(!rows.length){const td=tbody.insertRow().insertCell();td.colSpan=7;td.textContent='No persistent connection gaps recorded in the returned windows.';}
}

// Group consecutive readings of the same anomaly; preserve the raw records.
function groupAlerts(rows) {
  const groups = [], last = new Map();
  for (const row of [...rows].sort((a,b)=>Date.parse(a.event_time)-Date.parse(b.event_time))) {
    const key = JSON.stringify([row.pipe_id,row.zone_id,row.anomaly_type,row.severity]);
    const prev = last.get(key), time = Date.parse(row.event_time);
    if (prev && time-Date.parse(prev.event_time)<=30000) {
      prev.event_time=row.event_time; prev.count++;
      prev.pressure_bar=Math.min(prev.pressure_bar,row.pressure_bar);
      prev.reservoir_level_pct=Math.min(prev.reservoir_level_pct,row.reservoir_level_pct);
    } else { const g={...row,first:row.event_time,count:1}; groups.push(g);last.set(key,g); }
  }
  return groups.sort((a,b)=>Date.parse(b.event_time)-Date.parse(a.event_time));
}
function renderAlerts() {
  const tbody=el('alertsTableBody');
  const cutoff=Date.parse(state.overview?.last_reading)-15*3600000;
  const rows=groupAlerts(state.alerts.filter(r=>Date.parse(r.event_time)>=cutoff)).slice(0,20);
  tbody.replaceChildren();
  for(const r of rows){const tr=tbody.insertRow();
    for(const v of [formatDate(r.first),formatDate(r.event_time),r.pipe_id,r.zone_id,r.anomaly_type,r.severity,formatNumber(r.pressure_bar,2)+' bar',formatNumber(r.reservoir_level_pct,2)+'%',r.count]){const td=tr.insertCell();td.textContent=v;}
    tr.cells[4].className=severityClass(r)==='critical'?'incident-critical':'incident-warning';
  }
  if(!rows.length){const td=tbody.insertRow().insertCell();td.colSpan=9;td.textContent='No abnormal readings in the selected lookback.';}
}

function renderAnomalyChart() {
  const ctx = el('anomalyChart');
  const labels = state.anomalies.map(x => x.anomaly_type);
  const data = state.anomalies.map(x => Number(x.readings));
  if (state.charts.anomaly) state.charts.anomaly.destroy();
  state.charts.anomaly = new Chart(ctx, {
    type: 'bar',
    data: {
      labels,
      datasets: [{ label: 'Readings', data }]
    },
    options: {
      responsive: true, maintainAspectRatio: false, animation: false,
      plugins: { legend: { display: false } },
      scales: { y: { beginAtZero: true }, x: {ticks:{maxRotation:0}} }
    }
  });
}

function renderPressureChart() {
  const ctx = el('pressureChart');
  const labels = state.history.map(x => timeLabel(Date.parse(x.event_time)));
  const pressure = state.history.map(x => Number(x.pressure_bar));
  const loss = state.history.map(x => Number(x.loss_pct || 0));
  if (state.charts.pressure) state.charts.pressure.destroy();
  state.charts.pressure = new Chart(ctx, {
    type: 'line',
    data: {
      labels,
      datasets: [
        { label: 'Pressure (bar)', data: pressure, yAxisID: 'y', tension: 0.25 },
        { label: 'Loss %', data: loss, yAxisID: 'y1', tension: 0.25 }
      ]
    },
    options: {
      responsive: true, maintainAspectRatio: false, animation: false,
      interaction: { mode: 'index', intersect: false },
      scales: {
        y: { beginAtZero: true, title: { display: true, text: 'Pressure' } },
        x: {ticks:{maxTicksLimit:5,maxRotation:0}},
        y1: { beginAtZero: true, position: 'right', grid: { drawOnChartArea: false }, title: { display: true, text: 'Loss %' } }
      }
    }
  });
}

function timeLabel(ms) {return new Date(Number(ms)).toLocaleString('en-GB',{day:'2-digit',month:'short',hour:'2-digit',minute:'2-digit',hour12:false});}
function seriesWithGaps(rows,field) {
  const points=[];let prev=null;
  for(const r of [...rows].sort((a,b)=>Date.parse(a.minute)-Date.parse(b.minute))){const x=Date.parse(r.minute);if(!Number.isFinite(x))continue;
    if(prev!==null && x-prev>60000)points.push({x:prev+60000,y:null});
    points.push({x,y:r[field]==null?null:Number(r[field])});prev=x;}
  return points;
}
function renderReservoirChart() {
  const zones=networkModel.zones.map(z=>z.id),colors=['#176b87','#bd720c','#49734b'];
  for(const [id,field,title,max] of [['reservoirChart','reservoir','Level (%)',100],['demandChart','demand','Demand (L/s)',undefined]]){
    const datasets=zones.map((z,i)=>({label:z,data:seriesWithGaps(state.reservoir.filter(r=>r.zone_id===z),field),borderColor:colors[i],backgroundColor:colors[i],spanGaps:false,tension:0,pointRadius:2,borderWidth:2}));
    if(state.charts[id])state.charts[id].destroy();
    state.charts[id]=new Chart(el(id),{type:'line',data:{datasets},options:{responsive:true,maintainAspectRatio:false,animation:false,plugins:{tooltip:{callbacks:{title:items=>items.length?timeLabel(items[0].parsed.x):''}}},scales:{y:{beginAtZero:true,max,title:{display:true,text:title}},x:{type:'linear',ticks:{maxTicksLimit:5,callback:timeLabel,maxRotation:0}}}}});
  }
  const host=el('reservoirLevels');host.replaceChildren();
  for(const z of zones){
    const r=state.reservoir.filter(x=>x.zone_id===z).sort((a,b)=>Date.parse(b.minute)-Date.parse(a.minute))[0];
    const card=document.createElement('div');card.className='tank-summary';
    const raw=r?.reservoir, level=raw==null?null:Math.max(0,Math.min(100,Number(raw)));
    const tank=document.createElement('div');tank.className='tank-vessel';tank.setAttribute('role','img');tank.setAttribute('aria-label',level===null?'No reading':`Reservoir ${level}%`);
    const water=document.createElement('div');water.className='tank-water';water.style.height=(level??0)+'%';if(level!==null&&level<25)water.classList.add('low');tank.append(water);
    const info=document.createElement('div');info.className='tank-info';
    for(const [tag,cls,value] of [['strong','tank-zone',z],['strong','tank-value',level===null?'No data':formatNumber(level,1)+'%'],['span','tank-demand',r?'Demand: '+formatNumber(r.demand,1)+' L/s':'No demand reading'],['span','tank-time',r?'Recorded: '+formatDate(r.minute):'No readings in period']]){const node=document.createElement(tag);node.className=cls;node.textContent=value;info.append(node);}
    card.append(tank,info);host.append(card);
  }
}

function networkReference() {
  return state.networkMode === 'snapshot' ? Date.parse(state.overview?.last_reading || '') : Date.now();
}
function fresh(row, field, maxAge = 90000) {
  const age = networkReference() - Date.parse(row?.[field] || '');
  return state.networkAvailable && Number.isFinite(age) && age >= -30000 && age <= maxAge;
}
function networkPipe(row) {
  if (!fresh(row, 'event_time')) return {color:'#64748b', label:'No recent data', flow:false};
  const flow = Number(row.inflow_lps) > 0 || Number(row.outflow_lps) > 0;
  const sev = severityClass(row);
  if (sev === 'critical') return {color:'#ef4444', label:row.anomaly_type, flow};
  if (sev === 'warning') return {color:'#f59e0b', label:row.anomaly_type, flow};
  return flow ? {color:'#1698e5',label:'Flowing',flow} : {color:'#64748b',label:'No flow',flow};
}
function networkJunction(a,b,metric) {
  if (!fresh(a,'event_time') || !fresh(b,'event_time')) return {color:'#64748b',label:'No recent data',alert:false};
  if (Math.abs(Date.parse(a.event_time)-Date.parse(b.event_time)) > 2000) return {color:'#64748b',label:'Readings not synchronized',alert:false};
  const up=Number(a.outflow_lps), down=Number(b.inflow_lps), gap=up-down;
  // Latest paired sensor readings give an immediate indication; Spark windows confirm persistence separately.
  const instant=up>0 && gap>=0.1*up;
  const confirmed=instant && fresh(metric,'window_end',120000) && metric.persistent_gap_detected === true;
  return {color:confirmed?'#ef4444':instant?'#f59e0b':up>0&&down>0?'#1698e5':'#64748b',label:confirmed?'Persistent gap':instant?'Possible gap':up>0&&down>0?'Flowing':'No flow',alert:instant,gap};
}
function renderNetwork() {
  const svg=el('networkSvg');
  const rows=Object.fromEntries(state.pipes.map(p=>[p.pipe_id,p]));
  const metrics=Object.fromEntries(state.connections.map(c=>[`${c.upstream_pipe}->${c.downstream_pipe}`,c]));
  let markup='';
  networkModel.zones.forEach((zone,z)=>{
    const y=12+z*146, mid=y+70;
    const first=rows[zone.pipes[0]];
    const level=fresh(first,'event_time') && Number.isFinite(Number(first.reservoir_level_pct))?Math.max(0,Math.min(100,Number(first.reservoir_level_pct))):null;
    markup+=`<rect x="10" y="${y}" width="1020" height="136" rx="12" fill="#0b1522" stroke="#526579"/><text x="28" y="${y+24}" font-size="16" font-weight="700" fill="#f1f5f9">${zone.id}</text>`;
    markup+=`<rect x="28" y="${mid-24}" width="54" height="48" rx="5" fill="#263548" stroke="#7894ae"/>`;
    if(level!==null) markup+=`<rect x="32" y="${mid+20-40*level/100}" width="46" height="${40*level/100}" fill="#1698e5"/><text x="55" y="${mid+39}" text-anchor="middle" font-size="11" fill="#e2e8f0">${Math.round(level)}%</text>`;
    else markup+=`<text x="55" y="${mid+39}" text-anchor="middle" font-size="11" fill="#cbd5e1">No data</text>`;
    const firstState=networkPipe(first);
    markup+=`<path d="M82 ${mid} H136" stroke="${firstState.flow?'#1698e5':'#64748b'}" stroke-width="8"/>`;
    zone.pipes.forEach((id,i)=>{
      const x=136+i*220,row=rows[id],st=networkPipe(row);
      markup+=`<g data-pipe="${id}" tabindex="0" role="button" aria-label="${id}"><title>${id}: ${st.label}</title><rect x="${x}" y="${mid-18}" width="154" height="36" rx="8" fill="${st.color}"/><text x="${x+77}" y="${mid+5}" text-anchor="middle" font-size="15" font-weight="700" fill="white">${id}</text></g>`;
      markup+=`<text x="${x+77}" y="${mid+34}" text-anchor="middle" font-size="11" fill="#e2e8f0">${fresh(row,'event_time')?formatNumber(row.pressure_bar,2)+' bar':st.label}</text>`;
      if(i<3){
        const next=zone.pipes[i+1], j=networkJunction(row,rows[next],metrics[`${id}->${next}`]), cx=x+187;
        markup+=`<path d="M${x+154} ${mid} H${x+220}" stroke="${j.color}" stroke-width="8"/><path d="M${cx-5} ${mid-6} l8 6 -8 6" fill="none" stroke="#e2e8f0" stroke-width="2"/>`;
        if(j.alert) markup+=`<circle cx="${cx}" cy="${mid}" r="12" fill="none" stroke="${j.color}" stroke-width="3"/><path d="M${cx} ${mid+12} v25" stroke="${j.color}" stroke-width="2"/><text x="${cx}" y="${mid+51}" text-anchor="middle" font-size="11" font-weight="700" fill="${j.color}">${j.label} · ${formatNumber(j.gap,1)} L/s</text>`;
      }
    });
  });
  svg.setAttribute('viewBox','0 0 1040 452'); svg.innerHTML=markup;
  el('networkStatus').textContent=!state.networkAvailable?'API unavailable — network status unknown':state.networkMode==='snapshot'?'Latest recorded snapshot: '+formatDate(state.overview?.last_reading):'Live mode · readings older than 90 seconds shown in gray';
}


async function loadAll() {
  const [health, overview, pipes, anomalies, alerts, connections, historicalConnections] = await Promise.all([
    fetchJson('/api/health'),
    fetchJson('/api/overview'),
    fetchJson('/api/pipes'),
    fetchJson('/api/anomalies'),
    fetchJson('/api/alerts?limit=500'),
    fetchJson('/api/connections'),
    fetchJson('/api/connection-alerts')
  ]);

  state.overview = overview;
  state.pipes = pipes;
  state.anomalies = anomalies;
  state.alerts = alerts;
  state.connections = connections;
  state.historicalConnections = historicalConnections;
  state.networkAvailable = true;

  el('healthText').textContent = health.status === 'healthy' ? 'System healthy' : 'System unavailable';

  renderOverview();
  renderPipeSelect();
  renderPipeTable();
  renderConnections();
  renderAlerts();
  renderAnomalyChart();
  renderNetwork();

  await loadHistory();
  await loadReservoir();
}

async function loadHistory() {
  state.history = await fetchJson(`/api/history?pipe_id=${encodeURIComponent(state.selectedPipe)}&limit=60`);
  renderPressureChart();
}

async function loadReservoir() {
  state.reservoir = await fetchJson(`/api/reservoir?minutes=${state.selectedMinutes}`);
  renderReservoirChart();
}

function bindEvents() {
  el('networkMode').addEventListener('change', e=>{state.networkMode=e.target.value;renderNetwork();});
  const selectPipe=e=>{const g=e.target.closest('[data-pipe]');if(g){state.selectedPipe=g.dataset.pipe;el('pipeSelect').value=state.selectedPipe;loadHistory().catch(console.error);}};
  el('networkSvg').addEventListener('click',selectPipe);
  el('networkSvg').addEventListener('keydown',e=>{if(e.key==='Enter'||e.key===' '){e.preventDefault();selectPipe(e);}});
  el('pipeSelect').addEventListener('change', async (e) => {
    state.selectedPipe = e.target.value;
    await loadHistory();
  });
  el('rangeSelect').addEventListener('change', async (e) => {
    state.selectedMinutes = Number(e.target.value);
    await loadReservoir();
  });
}

async function init() {
  bindEvents();
  try {
    await loadAll();
  } catch (err) {
    console.error(err);
    el('healthText').textContent = 'Error loading dashboard';
    state.networkAvailable=false;renderNetwork();
  }
  setInterval(async () => {
    try { await loadAll(); } catch (err) { console.error(err); state.networkAvailable=false;renderNetwork();el('healthText').textContent='API unavailable'; }
  }, 10000);
}

window.addEventListener('DOMContentLoaded', init);
