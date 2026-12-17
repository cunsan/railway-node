const http = require('http');
const net = require('net');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 8080;
const UUID = process.env.UUID || '3b2e4b7e-5448-4493-89cc-a65d8e4f0a1f';
// Two public hosts, filled after first deploy (comma separated: host|remark)
const NODES = (process.env.NODES || '').split(',').map(s => s.trim()).filter(Boolean);

function uuidBytes(u) {
  return u.replace(/-/g, '').match(/../g).map(h => parseInt(h, 16));
}
const UUID_BYTES = uuidBytes(UUID);

function subBody(req) {
  let nodes = NODES;
  if (!nodes.length) {
    const host = req.headers.host;
    nodes = [`${host}|${process.env.REGION_NAME || 'Railway节点'}`];
  }
  const links = nodes.map(entry => {
    const [host, remark] = entry.split('|');
    return `vless://${UUID}@${host}:443?encryption=none&security=tls&type=ws&host=${host}&sni=${host}&path=%2Fws#${encodeURIComponent(remark || host)}`;
  });
  return Buffer.from(links.join('\n')).toString('base64');
}

const server = http.createServer((req, res) => {
  if (req.url === '/') {
    res.writeHead(200, { 'Content-Type': 'text/plain' });
    res.end('ok');
  } else if (req.url === '/sub') {
    res.writeHead(200, { 'Content-Type': 'text/plain' });
    res.end(subBody(req));
  } else {
    res.writeHead(404, { 'Content-Type': 'text/plain' });
    res.end('not found');
  }
});

const wss = new WebSocketServer({ noServer: true });

server.on('upgrade', (req, socket, head) => {
  if (req.url !== '/ws') { socket.destroy(); return; }
  wss.handleUpgrade(req, socket, head, ws => wss.emit('connection', ws, req));
});

wss.on('connection', ws => {
  let remote = null;
  let headerDone = false;
  let buffer = Buffer.alloc(0);

  ws.on('message', data => {
    try {
      if (headerDone) {
        if (remote && !remote.destroyed) remote.write(data);
        return;
      }
      buffer = Buffer.concat([buffer, data]);
      if (buffer.length < 24) return;
      for (let i = 0; i < 16; i++) {
        if (buffer[1 + i] !== UUID_BYTES[i]) { ws.close(); return; }
      }
      const addonLen = buffer[17];
      const cmd = buffer[18 + addonLen];
      if (cmd !== 1) { ws.close(); return; }
      const portOff = 19 + addonLen;
      const port = buffer.readUInt16BE(portOff);
      const addrType = buffer[portOff + 2];
      let off = portOff + 3;
      let host = '';
      if (addrType === 1) {
        if (buffer.length < off + 4) return;
        host = [...buffer.slice(off, off + 4)].join('.');
        off += 4;
      } else if (addrType === 2) {
        if (buffer.length < off + 1) return;
        const len = buffer[off];
        if (buffer.length < off + 1 + len) return;
        host = buffer.slice(off + 1, off + 1 + len).toString();
        off += 1 + len;
      } else if (addrType === 3) {
        if (buffer.length < off + 16) return;
        const parts = [];
        for (let i = 0; i < 16; i += 2) parts.push(buffer.readUInt16BE(off + i).toString(16));
        host = parts.join(':');
        off += 16;
      } else { ws.close(); return; }

      const payload = buffer.slice(off);
      headerDone = true;
      buffer = Buffer.alloc(0);

      remote = net.connect(port, host, () => {
        ws.send(Buffer.from([0, 0]));
        if (payload.length) remote.write(payload);
      });
      remote.on('data', chunk => { if (ws.readyState === 1) ws.send(chunk); });
      remote.on('error', () => { try { ws.close(); } catch {} });
      remote.on('close', () => { try { ws.close(); } catch {} });
    } catch {
      try { ws.close(); } catch {}
    }
  });

  ws.on('close', () => { if (remote) remote.destroy(); });
  ws.on('error', () => { if (remote) remote.destroy(); });
});

server.listen(PORT, () => console.log(`listening on ${PORT}`));
