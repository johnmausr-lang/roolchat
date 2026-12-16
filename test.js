const assert = require('assert'); const WebSocket = require('ws'); const { server } = require('./index');
server.listen(0, async () => {
  const port = server.address().port, url = `ws://localhost:${port}/ws`;
  const mk = () => new Promise(r => { const w = new WebSocket(url); w.q = []; w.on('message', m => { const d = JSON.parse(m); w.q.push(d); w.emit('d', d); }); w.on('open', () => r(w)); });
  const wait = (w, t) => new Promise(r => { const f = w.q.find(x => x.type === t); if (f) return r(f); const h = d => d.type === t && (w.off('d', h), r(d)); w.on('d', h); });
  const a = await mk(), b = await mk(), c = await mk();
  assert.equal((await wait(a, 'hello')).type, 'hello');
  a.send(JSON.stringify({ type: 'find', tags: ['it'] })); b.send(JSON.stringify({ type: 'find', tags: ['it', 'кино'] }));
  const [ma, mb] = await Promise.all([wait(a, 'matched'), wait(b, 'matched')]);
  assert.equal(ma.pid, mb.pid); assert.notEqual(ma.initiator, mb.initiator); assert.deepEqual(ma.common, ['it']);
  a.send(JSON.stringify({ type: 'offer', sdp: { x: 1 }, pid: ma.pid })); assert.deepEqual((await wait(b, 'offer')).sdp, { x: 1 });
  a.send(JSON.stringify({ type: 'chat', text: 'привет', pid: 'stale' })); // чужой pid — должно отбросить
  a.send(JSON.stringify({ type: 'chat', text: 'привет', pid: ma.pid })); assert.equal((await wait(b, 'chat')).text, 'привет');
  assert.equal(b.q.filter(x => x.type === 'chat').length, 1);
  a.send(JSON.stringify({ type: 'find', tags: [] })); await wait(b, 'partner_left');
  console.log('ALL TESTS PASSED'); process.exit(0);
});
