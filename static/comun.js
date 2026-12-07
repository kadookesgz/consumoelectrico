// Utilidades compartidas por las páginas del monitor.
const $ = id => document.getElementById(id);
const f = (v, n = 3) => v == null || isNaN(v) ? '—' : Number(v).toLocaleString('es-ES', {minimumFractionDigits: 0, maximumFractionDigits: n});
// Número con decimales fijos (para columnas de tablas y precios).
const fx = (v, n = 2) => v == null || isNaN(v) ? '—' : Number(v).toLocaleString('es-ES', {minimumFractionDigits: n, maximumFractionDigits: n});
const eur = v => v == null ? '—' : fx(v, 2) + ' €';
const esc = s => String(s ?? '').replace(/[&<>"']/g, c => ({'&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;'}[c]));
const iso = d => d.getFullYear() + '-' + String(d.getMonth() + 1).padStart(2, '0') + '-' + String(d.getDate()).padStart(2, '0');
const power = w => w == null ? '—' : (Math.abs(w) >= 1000 ? f(w / 1000, 2) + ' kW' : f(w, 0) + ' W');
function ago(s) {
  if (s == null) return 'nunca';
  s = Math.max(0, Math.round(s));
  if (s < 60) return 'hace ' + s + ' s';
  if (s < 3600) return 'hace ' + Math.floor(s / 60) + ' min';
  if (s < 86400) return 'hace ' + Math.floor(s / 3600) + ' h ' + Math.floor(s % 3600 / 60) + ' min';
  return 'hace ' + Math.floor(s / 86400) + ' d';
}
// Colores fijos por equipo (posición en Ajustes → Equipos), validados para daltonismo sobre el fondo oscuro.
const PALETTE = ['#338ced', '#e76624', '#00a888', '#d28e05', '#e24d8b', '#0aac23', '#9887ef', '#eb6263'];
const REST_COLOR = '#5b6b84';
const seriesColor = s => s.rest ? REST_COLOR : PALETTE[s.slot % PALETTE.length];
const INK = '#edf4ff', INK2 = '#9aabc4', GRID = '#25334b', SURFACE = '#121d30';
if (window.Chart) {
  Chart.defaults.color = INK2;
  Chart.defaults.font.family = 'system-ui, Arial';
  Chart.defaults.plugins.legend.labels.color = INK;
  Chart.defaults.plugins.legend.labels.boxWidth = 12;
  Chart.defaults.plugins.legend.labels.boxHeight = 12;
}
const baseOpts = (yTitle) => ({
  responsive: true, maintainAspectRatio: false, animation: false,
  interaction: {mode: 'index', intersect: false},
  plugins: {legend: {position: 'top', align: 'start'}, tooltip: {}},
  scales: {
    x: {stacked: false, ticks: {color: INK2, maxTicksLimit: 16, autoSkip: true}, grid: {display: false}},
    y: {beginAtZero: true, ticks: {color: INK2}, grid: {color: GRID}, title: {display: !!yTitle, text: yTitle || '', color: INK2}}
  }
});
// Barras apiladas por equipo. El tooltip muestra cada equipo y el total.
function stackedChart(canvas, unit = 'kWh') {
  const o = baseOpts(unit);
  o.scales.x.stacked = true; o.scales.y.stacked = true;
  o.plugins.tooltip.callbacks = {
    label: c => ' ' + c.dataset.label + ': ' + f(c.parsed.y, 3) + ' ' + unit,
    footer: items => 'Total: ' + f(items.reduce((s, i) => s + (i.parsed.y || 0), 0), 3) + ' ' + unit
  };
  o.plugins.tooltip.filter = i => i.parsed.y > 0;
  return new Chart(canvas, {type: 'bar', data: {labels: [], datasets: []}, options: o});
}
function setStacked(chart, labels, series) {
  chart.data.labels = labels;
  const same = chart.data.datasets.length === series.length && series.every((s, i) => chart.data.datasets[i].key === s.zone);
  if (same) { series.forEach((s, i) => { chart.data.datasets[i].data = s.data; chart.data.datasets[i].label = s.name; }); chart.update(); return; }
  chart.data.datasets = series.map(s => ({key: s.zone, label: s.name, data: s.data, backgroundColor: seriesColor(s),
    borderColor: SURFACE, borderWidth: {top: 2}, borderSkipped: 'bottom', maxBarThickness: 46}));
  chart.update();
}
function lineChart(canvas, unit, color) {
  const o = baseOpts(unit);
  o.plugins.legend.display = false;
  o.plugins.tooltip.callbacks = {label: c => ' ' + f(c.parsed.y, 3) + ' ' + unit};
  return new Chart(canvas, {type: 'line', data: {labels: [], datasets: [{label: unit, data: [], borderColor: color,
    backgroundColor: color + '22', fill: true, borderWidth: 2, pointRadius: 0, pointHoverRadius: 4, tension: .2, spanGaps: true}]}, options: o});
}
function setLine(chart, labels, data) {
  chart.data.labels = labels; chart.data.datasets[0].data = data; chart.update();
}
function vsPrev(now, prev, label = 'periodo anterior') {
  if (now == null || prev == null || !prev) return '';
  const p = (now - prev) / prev * 100;
  return '<span class="' + (p > 0 ? 'delta-up' : 'delta-down') + '">' + (p > 0 ? '▲ +' : '▼ ') + f(p, 1) + ' %</span> vs ' + label;
}
