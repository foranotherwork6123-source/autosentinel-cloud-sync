const mqtt = require('mqtt');
const http = require('http');

// EXACT PROJECT FIREBASE URL
const FIREBASE_BASE = 'https://firebasedatabase.app';
const TOPIC_TELEMETRY = 'autosentinel/indore_car_01/telemetry';

let lastSavedLat = null;
let lastSavedLng = null;

// 1. Render Health Check Server
http.createServer((req, res) => {
  res.writeHead(200, { 'Content-Type': 'text/plain' });
  res.end('Auto Sentinel 24/7 Cloud Sync Active');
}).listen(process.env.PORT || 3000, () => {
  console.log('Health server listening on port', process.env.PORT || 3000);
});

// 2. Modern Fetch-Based Firebase Sync (Logs exact HTTP status)
async function sendToFirebase(path, method, payloadObj) {
  try {
    const res = await fetch(`${FIREBASE_BASE}${path}`, {
      method: method,
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(payloadObj)
    });
    if (!res.ok) {
      const errText = await res.text();
      console.error(`Firebase ${method} ${path} FAILED (${res.status}):`, errText);
    }
  } catch (err) {
    console.error(`Firebase ${method} Network Error:`, err.message);
  }
}

// 3. Connect to EMQX Broker 24/7
const client = mqtt.connect('mqtt://broker.emqx.io:1883', {
  clientId: 'AutoSentinel_Render_Bridge_' + Math.random().toString(16).slice(2, 8),
  reconnectPeriod: 3000
});

client.on('connect', () => {
  console.log('Connected to EMQX Broker (broker.emqx.io:1883)');
  client.subscribe(TOPIC_TELEMETRY, (err) => {
    if (!err) console.log('Subscribed to:', TOPIC_TELEMETRY);
  });
});

client.on('message', async (topic, message) => {
  try {
    const data = JSON.parse(message.toString());
    const now = Date.now();
    const enriched = { ...data, timestamp: now };

    // A. Live Telemetry hamesha update karein (PUT)
    await sendToFirebase('/telemetry.json', 'PUT', enriched);

    // B. Trip History mein point save karein jab move ho ya pehla point ho
    const moved =
      lastSavedLat === null ||
      Math.abs(data.lat - lastSavedLat) > 0.00005 ||
      Math.abs(data.lng - lastSavedLng) > 0.00005 ||
      data.crashAlert === true;

    if (moved) {
      lastSavedLat = data.lat;
      lastSavedLng = data.lng;
      const istDate = new Date(now + 5.5 * 3600 * 1000).toISOString().split('T')[0];
      await sendToFirebase(`/tripHistory/${istDate}.json`, 'POST', enriched);
      console.log(`[FIREBASE TRIP SAVED ${istDate}] timestamp=${now}`);
    } else {
      console.log(`[FIREBASE LIVE UPDATED] timestamp=${now}`);
    }
  } catch (err) {
    console.error('Payload Parse Error:', err.message);
  }
});
