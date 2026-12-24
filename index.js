"use strict";

// Dependency-free VLESS-over-WebSocket server (RFC 6455 subset).
// Used for image-backed PaaS deploys where only a stock Node image is available.

const http = require("http");
const net = require("net");
const crypto = require("crypto");

const PORT = Number(process.env.PORT || 3000);
const UUID = (process.env.UUID || "").trim().toLowerCase();
const WS_PATH = process.env.WS_PATH || "/ws";

if (!/^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/.test(UUID)) {
  console.error("UUID environment variable must be a valid UUID");
  process.exit(1);
}
const uuidBytes = Buffer.from(UUID.replaceAll("-", ""), "hex");

const server = http.createServer((req, res) => {
  if (req.url === "/healthz") {
    res.writeHead(200, { "content-type": "text/plain; charset=utf-8" });
    res.end("ok\n");
    return;
  }
  res.writeHead(200, { "content-type": "text/html; charset=utf-8" });
  res.end("<!doctype html><title>Notes</title><h1>Notes</h1><p>Personal notes service.</p>");
});

function encodeFrame(opcode, payload) {
  const len = payload.length;
  let header;
  if (len < 126) {
    header = Buffer.from([0x80 | opcode, len]);
  } else if (len < 65536) {
    header = Buffer.alloc(4);
    header[0] = 0x80 | opcode;
    header[1] = 126;
    header.writeUInt16BE(len, 2);
  } else {
    header = Buffer.alloc(10);
    header[0] = 0x80 | opcode;
    header[1] = 127;
    header.writeBigUInt64BE(BigInt(len), 2);
  }
  return Buffer.concat([header, payload]);
}

class WsConnection {
  constructor(socket) {
    this.socket = socket;
    this.buffer = Buffer.alloc(0);
    this.fragments = [];
    this.fragmentOpcode = null;
    this.onMessage = null;
    this.onClose = null;
    this.closed = false;
    socket.on("data", (d) => this.feed(d));
    socket.on("close", () => this.emitClose());
    socket.on("error", () => this.emitClose());
  }
  emitClose() {
    if (this.closed) return;
    this.closed = true;
    if (this.onClose) this.onClose();
  }
  send(payload) {
    if (!this.closed && !this.socket.destroyed) {
      this.socket.write(encodeFrame(2, payload));
    }
  }
  close() {
    if (this.closed) return;
    try { this.socket.write(encodeFrame(8, Buffer.alloc(0))); } catch {}
    this.socket.destroy();
    this.emitClose();
  }
  feed(data) {
    this.buffer = Buffer.concat([this.buffer, data]);
    for (;;) {
      const frame = this.tryParseFrame();
      if (!frame) return;
      const { fin, opcode, payload } = frame;
      if (opcode === 8) { this.close(); return; }
      if (opcode === 9) { // ping -> pong
        if (!this.socket.destroyed) this.socket.write(encodeFrame(10, payload));
        continue;
      }
      if (opcode === 10) continue; // pong
      if (opcode === 1 || opcode === 2) {
        if (fin) {
          if (this.onMessage) this.onMessage(payload);
        } else {
          this.fragmentOpcode = opcode;
          this.fragments = [payload];
        }
      } else if (opcode === 0) {
        this.fragments.push(payload);
        if (fin) {
          const full = Buffer.concat(this.fragments);
          this.fragments = [];
          this.fragmentOpcode = null;
          if (this.onMessage) this.onMessage(full);
        }
      }
    }
  }
  tryParseFrame() {
    const buf = this.buffer;
    if (buf.length < 2) return null;
    const fin = (buf[0] & 0x80) !== 0;
    const opcode = buf[0] & 0x0f;
    const masked = (buf[1] & 0x80) !== 0;
    let len = buf[1] & 0x7f;
    let offset = 2;
    if (len === 126) {
      if (buf.length < offset + 2) return null;
      len = buf.readUInt16BE(offset);
      offset += 2;
    } else if (len === 127) {
      if (buf.length < offset + 8) return null;
      const big = buf.readBigUInt64BE(offset);
      if (big > 64n * 1024n * 1024n) { this.close(); return null; }
      len = Number(big);
      offset += 8;
    }
    let maskKey = null;
    if (masked) {
      if (buf.length < offset + 4) return null;
      maskKey = buf.subarray(offset, offset + 4);
      offset += 4;
    }
    if (buf.length < offset + len) return null;
    let payload = buf.subarray(offset, offset + len);
    if (maskKey) {
      payload = Buffer.from(payload);
      for (let i = 0; i < payload.length; i++) payload[i] ^= maskKey[i % 4];
    } else {
      payload = Buffer.from(payload);
    }
    this.buffer = buf.subarray(offset + len);
    return { fin, opcode, payload };
  }
}

function parseVlessHeader(buf) {
  if (buf.length < 24) return null;
  const version = buf[0];
  if (!buf.subarray(1, 17).equals(uuidBytes)) return { error: "uuid" };
  const addonLen = buf[17];
  let offset = 18 + addonLen;
  if (buf.length < offset + 4) return null;
  const command = buf[offset++];
  if (command !== 1) return { error: "command" };
  const port = buf.readUInt16BE(offset);
  offset += 2;
  const addrType = buf[offset++];
  let host;
  if (addrType === 1) {
    if (buf.length < offset + 4) return null;
    host = [...buf.subarray(offset, offset + 4)].join(".");
    offset += 4;
  } else if (addrType === 2) {
    if (buf.length < offset + 1) return null;
    const len = buf[offset++];
    if (buf.length < offset + len) return null;
    host = buf.subarray(offset, offset + len).toString("utf8");
    offset += len;
  } else if (addrType === 3) {
    if (buf.length < offset + 16) return null;
    const parts = [];
    for (let i = 0; i < 16; i += 2) parts.push(buf.readUInt16BE(offset + i).toString(16));
    host = parts.join(":");
    offset += 16;
  } else {
    return { error: "addrType" };
  }
  return { version, host, port, headerLen: offset };
}

server.on("upgrade", (req, socket) => {
  let pathname;
  try {
    pathname = new URL(req.url, "http://localhost").pathname;
  } catch {
    socket.destroy();
    return;
  }
  const key = req.headers["sec-websocket-key"];
  if (pathname !== WS_PATH || !key) {
    socket.destroy();
    return;
  }
  const accept = crypto
    .createHash("sha1")
    .update(key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11")
    .digest("base64");
  socket.write(
    "HTTP/1.1 101 Switching Protocols\r\n" +
    "Upgrade: websocket\r\n" +
    "Connection: Upgrade\r\n" +
    `Sec-WebSocket-Accept: ${accept}\r\n\r\n`
  );
  socket.setNoDelay(true);
  const ws = new WsConnection(socket);

  let remote = null;
  let headerBuf = Buffer.alloc(0);
  let established = false;

  ws.onMessage = (chunk) => {
    if (established) {
      if (remote && !remote.destroyed) remote.write(chunk);
      return;
    }
    headerBuf = Buffer.concat([headerBuf, chunk]);
    const parsed = parseVlessHeader(headerBuf);
    if (!parsed) {
      if (headerBuf.length > 4096) ws.close();
      return;
    }
    if (parsed.error) { ws.close(); return; }
    established = true;
    const rest = headerBuf.subarray(parsed.headerLen);
    headerBuf = Buffer.alloc(0);
    remote = net.connect({ host: parsed.host, port: parsed.port }, () => {
      ws.send(Buffer.from([parsed.version, 0]));
      if (rest.length) remote.write(rest);
    });
    remote.setNoDelay(true);
    remote.on("data", (d) => ws.send(d));
    remote.on("error", () => ws.close());
    remote.on("close", () => ws.close());
  };
  ws.onClose = () => {
    if (remote) remote.destroy();
  };
});

server.listen(PORT, () => {
  console.log(`listening on ${PORT}`);
});
