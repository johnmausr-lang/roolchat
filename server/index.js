const http = require('http');
const WebSocket = require('ws');

const PORT = process.env.PORT || 8080;

const server = http.createServer((req, res) => {
  if (req.url === '/health') {
    res.writeHead(200, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({ status: 'ok', online: wss.clients.size, waiting: waitingQueue.length }));
    return;
  }
  res.writeHead(200, { 'Content-Type': 'text/plain' });
  res.end('RoolChat Signaling Server is running');
});

const wss = new WebSocket.Server({ server });

// Очередь ожидания: массив объектов { ws, tags }
let waitingQueue = [];
// Активные пары: Map<ws, partnerWs>
const partners = new Map();

function broadcastStats() {
  const payload = JSON.stringify({
    type: 'stats',
    online: wss.clients.size,
    waiting: waitingQueue.length
  });
  for (const client of wss.clients) {
    if (client.readyState === WebSocket.OPEN) {
      client.send(payload);
    }
  }
}

function removeFromQueue(ws) {
  waitingQueue = waitingQueue.filter(item => item.ws !== ws);
}

function disconnectPartner(ws, notifyPartner = true) {
  const partner = partners.get(ws);
  if (partner) {
    partners.delete(ws);
    partners.delete(partner);
    if (notifyPartner && partner.readyState === WebSocket.OPEN) {
      partner.send(JSON.stringify({ type: 'partner_left' }));
    }
  }
}

function findMatch(user) {
  removeFromQueue(user.ws);
  disconnectPartner(user.ws, true);

  // Сначала ищем совпадение по тегам, если у пользователя есть теги
  let matchIndex = -1;
  if (user.tags && user.tags.length > 0) {
    matchIndex = waitingQueue.findIndex(candidate =>
      candidate.ws !== user.ws &&
      candidate.ws.readyState === WebSocket.OPEN &&
      candidate.tags.some(t => user.tags.includes(t))
    );
  }

  // Если по тегам никого нет — берём первого свободного из очереди
  if (matchIndex === -1) {
    matchIndex = waitingQueue.findIndex(candidate =>
      candidate.ws !== user.ws &&
      candidate.ws.readyState === WebSocket.OPEN
    );
  }

  if (matchIndex !== -1) {
    const [matched] = waitingQueue.splice(matchIndex, 1);
    partners.set(user.ws, matched.ws);
    partners.set(matched.ws, user.ws);

    const commonTags = user.tags.filter(t => matched.tags.includes(t));

    // Инициатором WebRTC Offer назначаем того, кто нашёл пару вторым
    user.ws.send(JSON.stringify({
      type: 'matched',
      initiator: true,
      commonTags
    }));
    matched.ws.send(JSON.stringify({
      type: 'matched',
      initiator: false,
      commonTags
    }));
  } else {
    waitingQueue.push(user);
    user.ws.send(JSON.stringify({ type: 'waiting' }));
  }

  broadcastStats();
}

wss.on('connection', (ws) => {
  ws.isAlive = true;
  ws.on('pong', () => { ws.isAlive = true; });

  broadcastStats();

  ws.on('message', (raw) => {
    let data;
    try {
      data = JSON.parse(raw);
    } catch {
      return;
    }

    switch (data.type) {
      case 'find':
        findMatch({ ws, tags: Array.isArray(data.tags) ? data.tags : [] });
        break;

      case 'stop':
        removeFromQueue(ws);
        disconnectPartner(ws, true);
        broadcastStats();
        break;

      // Пересылка WebRTC сигналов (offer, answer, candidate) и текстового чата напрямую собеседнику
      case 'offer':
      case 'answer':
      case 'candidate':
      case 'chat':
      case 'typing': {
        const partner = partners.get(ws);
        if (partner && partner.readyState === WebSocket.OPEN) {
          partner.send(JSON.stringify(data));
        }
        break;
      }
    }
  });

  ws.on('close', () => {
    removeFromQueue(ws);
    disconnectPartner(ws, true);
    broadcastStats();
  });
});

// Проверка мёртвых соединений каждые 25 секунд
setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.isAlive) {
      ws.terminate();
      continue;
    }
    ws.isAlive = false;
    ws.ping();
  }
}, 25000);

server.listen(PORT, () => {
  console.log(`Signaling server running on port ${PORT}`);
});
