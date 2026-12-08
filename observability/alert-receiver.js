'use strict';

const http = require('node:http');

const server = http.createServer((request, response) => {
  if (request.method !== 'POST' || request.url !== '/alerts') {
    response.writeHead(404).end();
    return;
  }
  let body = '';
  let bytes = 0;
  let tooLarge = false;
  request.setEncoding('utf8');
  request.on('data', chunk => {
    if (tooLarge) return;
    body += chunk;
    bytes += Buffer.byteLength(chunk, 'utf8');
    if (bytes > 1024 * 1024) {
      tooLarge = true;
      body = '';
      console.error('Alert notification exceeds 1 MiB');
      response.writeHead(413).end();
    }
  });
  request.on('error', error => console.error('Alert notification failed:', error.message));
  request.on('end', () => {
    if (tooLarge) return;
    let payload;
    try {
      payload = JSON.parse(body);
    } catch (error) {
      console.error('Invalid alert notification:', error.message);
      response.writeHead(400).end();
      return;
    }
    if (!payload || !Array.isArray(payload.alerts) || !payload.alerts.every(alert =>
      alert && typeof alert.status === 'string' && alert.labels && typeof alert.labels.alertname === 'string')) {
      console.error('Invalid alert notification: missing alerts, status or alert name');
      response.writeHead(400).end();
      return;
    }
    for (const alert of payload.alerts) {
      console.log('Alert:', JSON.stringify({
        name: alert.labels?.alertname,
        status: alert.status,
        job: alert.labels?.job,
        instance: alert.labels?.instance,
      }));
    }
    response.writeHead(200).end();
  });
});

if (require.main === module) server.listen(8080, '0.0.0.0');
module.exports = server;
