// Copies newly visited places from the message broker into places.txt. Run by .github/workflows/save.yml.
import mqtt from 'mqtt';
import {existsSync, readFileSync, writeFileSync} from 'node:fs';

const ROOM = process.env.ROOM ?? 'live-map-7c1e5b0a4f/';  // same as in index.html
const FILE = 'places.txt';
const MAX = 200_000;  // ponytail: flood limit of about 4 MB; use a real database beyond this

const saved = new Set(existsSync(FILE) ? readFileSync(FILE, 'utf8').split('\n').filter(Boolean) : []);
const before = saved.size;
const onBroker = new Set();

const valid = key => /^-?\d{1,2}\.\d{4},-?\d{1,3}\.\d{4}$/.test(key)
  && Math.abs(key.split(',')[0]) <= 90 && Math.abs(key.split(',')[1]) <= 180;

const client = await mqtt.connectAsync('wss://broker.hivemq.com:8884/mqtt', {connectTimeout: 15_000}, false);
client.on('message', (topic, payload) => {
  const key = topic.slice(ROOM.length + 6);
  if (payload.length && valid(key)) onBroker.add(key);
});
await client.subscribeAsync(ROOM + 'place/+', {qos: 1});
await new Promise(r => setTimeout(r, 10_000));

for (const key of onBroker) {
  // Already committed by an earlier run, so the broker copy is no longer needed.
  if (saved.has(key)) await client.publishAsync(ROOM + 'place/' + key, '', {qos: 1, retain: true});
  else if (saved.size < MAX) saved.add(key);
}
await client.endAsync();

if (saved.size > before) writeFileSync(FILE, [...saved].join('\n') + '\n');
console.log(`${saved.size - before} new, ${saved.size} total`);
