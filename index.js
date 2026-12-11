const mqtt = require('mqtt');
const https = require('https');
const http = require('http');

const FIREBASE_HOST = 'auto-sentinel-32782-default-rtdb.asia-southeast1.firebasedatabase.app';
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

// 2. Firebase HTTPS Helper
function sendToFirebase(path, method, jsonPayload) {
  const options = {
    hostname: FIREBASE_HOST,
    port: 443,
    path: path,
    method: method,
    headers: {
      'Content-Type': 'application/json',
      'Content-Length': Buffer.byteLength(jsonPayload)
    }
  };

  const req = https.request(options, (res) => {
    res.resume();
  });

  req.on('error', (err) => {
    console.error(`Firebase ${method} Error:`, err.message);
  });

  req.write(jsonPayload);
  req.end();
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

client.on('message', (topic, message) => {
  try {
    const data = JSON.parse(message.toString());
    const now = Date.now();
    const enriched = JSON.stringify({ ...data, timestamp: now });

    // A. Live Telemetry hamesha update karein (PUT)
    sendToFirebase('/telemetry.json', 'PUT', enriched);

    // B. Trip History mein tabhi point save karein jab gaadi move ho ya pehla point ho
    const moved =
      lastSavedLat === null ||
      Math.abs(data.lat - lastSavedLat) > 0.00005 ||
      Math.abs(data.lng - lastSavedLng) > 0.00005 ||
      data.crashAlert === true;

    if (moved) {
      lastSavedLat = data.lat;
      lastSavedLng = data.lng;
      // IST Date (YYYY-MM-DD) ke hisaab se trip history group karein
      const istDate = new Date(now + 5.5 * 3600 * 1000).toISOString().split('T')[0];
      sendToFirebase(`/tripHistory/${istDate}.json`, 'POST', enriched);
      console.log(`[TRIP SAVED ${istDate}]`, enriched);
    } else {
      console.log('[LIVE UPDATED - STATIONARY]', enriched);
    }
  } catch (err) {
    console.error('Payload Parse Error:', err.message);
  }
});
