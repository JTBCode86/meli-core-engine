const historyStatus = document.getElementById('history-status');
const chartGroups = [
  { chart: 'checkout-chart', legend: 'checkout-legend', series: [{ key: 'checkout', label: 'Aceitos', color: '#2563c4' }] },
  { chart: 'payments-chart', legend: 'payments-legend', series: [
    { key: 'approved', label: 'Aprovados', color: '#16864a' },
    { key: 'declined', label: 'Recusados', color: '#c43d50' }
  ] },
  { chart: 'outbox-chart', legend: 'outbox-legend', series: [{ key: 'pending', label: 'Pendentes', color: '#a96700' }] }
];
const svgNamespace = 'http://www.w3.org/2000/svg';

function svgElement(name, attributes, text) {
  const element = document.createElementNS(svgNamespace, name);
  for (const [key, value] of Object.entries(attributes)) element.setAttribute(key, value);
  if (text !== undefined) element.textContent = text;
  return element;
}

function drawChart(group, series, end) {
  const chart = document.getElementById(group.chart);
  const legend = document.getElementById(group.legend);
  chart.replaceChildren();
  legend.replaceChildren();
  chart.setAttribute('viewBox', '0 0 400 180');
  chart.setAttribute('preserveAspectRatio', 'none');
  const available = group.series.map(item => ({ ...item, points: series[item.key] || [] }));
  const maximum = Math.max(1, ...available.flatMap(item => item.points.map(point => point[1])));
  const top = 12, bottom = 150, left = 44, right = 390;
  for (let i = 0; i <= 2; i++) {
    const y = top + (bottom - top) * i / 2;
    chart.append(svgElement('line', { x1: left, y1: y, x2: right, y2: y }));
    chart.append(svgElement('text', { x: left - 6, y: y + 4, 'text-anchor': 'end' }, (maximum * (1 - i / 2)).toFixed(1)));
  }
  chart.append(svgElement('text', { x: left, y: 174 }, '-60 min'));
  chart.append(svgElement('text', { x: right, y: 174, 'text-anchor': 'end' }, 'agora'));
  available.forEach(item => {
    const label = document.createElement('span');
    label.style.setProperty('--series-color', item.color);
    const last = item.points.at(-1);
    const age = last ? Math.floor((end - last[0]) / 60) : 0;
    label.textContent = item.label + ': ' + (last
      ? last[1].toFixed(2) + (age > 1 ? ' (há ' + age + ' min)' : '')
      : 'sem dados');
    legend.append(label);
    let segment = [];
    const flush = () => {
      if (segment.length === 1) {
        const [cx, cy] = segment[0].split(',');
        chart.append(svgElement('circle', { cx, cy, r: 3, fill: item.color }));
      } else if (segment.length > 1) {
        chart.append(svgElement('polyline', { points: segment.join(' '), stroke: item.color }));
      }
      segment = [];
    };
    item.points.forEach((point, index) => {
      if (index && point[0] - item.points[index - 1][0] > 90) flush();
      const x = left + (point[0] - (end - 3600)) / 3600 * (right - left);
      const y = bottom - point[1] / maximum * (bottom - top);
      segment.push(x.toFixed(2) + ',' + y.toFixed(2));
    });
    flush();
  });
}

let historyLoading = false;
async function refreshHistory() {
  if (historyLoading) return;
  historyLoading = true;
  try {
    const response = await fetch('/api/v1/observability/history', { cache: 'no-store' });
    if (!response.ok) throw new Error('HTTP ' + response.status);
    const history = await response.json();
    if (!history || !Number.isFinite(history.end) || !Array.isArray(history.series)) throw new Error('resposta inválida');
    const end = history.end;
    const series = {};
    for (const item of history.series) {
      const key = item?.metric?.series;
      if (!chartGroups.some(group => group.series.some(entry => entry.key === key)) || !Array.isArray(item.values)) continue;
      series[key] = item.values.filter(value => Array.isArray(value) && value.length === 2
          && typeof value[0] === 'number' && typeof value[1] === 'string' && value[1].trim() !== '')
        .map(value => [value[0], Number(value[1])])
        .filter(point => Number.isFinite(point[0]) && Number.isFinite(point[1]) && point[1] >= 0 && point[0] >= end - 3600 && point[0] <= end)
        .sort((a, b) => a[0] - b[0]);
    }
    chartGroups.forEach(group => drawChart(group, series, end));
    historyStatus.className = 'chart-message';
    historyStatus.textContent = Object.values(series).some(points => points.length)
      ? 'Histórico atualizado em ' + new Date().toLocaleTimeString() + '.'
      : 'Ainda não há amostras para este período.';
  } catch (error) {
    chartGroups.forEach(group => {
      document.getElementById(group.chart).replaceChildren();
      document.getElementById(group.legend).replaceChildren();
    });
    historyStatus.className = 'chart-message error';
    historyStatus.textContent = 'Histórico indisponível: ' + error.message + '. Verifique o Prometheus.';
  } finally {
    historyLoading = false;
  }
}

refreshHistory();
setInterval(refreshHistory, 60000);
