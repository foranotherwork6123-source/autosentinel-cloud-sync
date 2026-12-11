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

// 2. Reliable HTTPS Helper (Node built-in https module)
function sendToFirebase(path, method, payloadObj) {
  return new Promise((resolve) => {
    const body = JSON.stringify(payloadObj);
    const options = {
      hostname: FIREBASE_HOST,
      port: 443,
      path: path,
      method: method,
      headers: {
        'Content-Type': 'application/json',
        'Content-Length': Buffer.byteLength(body)
      }
    };

    const req = https.request(options, (res) => {
      let respData = '';
      res.on('data', (chunk) => { respData += chunk; });
      res.on('end', () => {
        if (res.statusCode < 200 || res.statusCode >= 300) {
          console.error(`Firebase ${method} ${path} HTTP ${res.statusCode}:`, respData);
        }
        resolve(res.statusCode);
      });
    });

    req.on('error', (err) => {
      console.error(`Firebase ${method} Error:`, err.message);
      resolve(0);
    });

    req.write(body);
    req.end();
  });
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

    // A. Live Telemetry update karein (PUT)
    const status = await sendToFirebase('/telemetry.json', 'PUT', enriched);

    // B. Trip History mein point save karein jab move ho ya pehla point ho
    const moved =
      lastSavedLat === null ||
      Math.abs(data.lat - lastSavedLat) > 0.00005 ||
      Math.abs(data.lng - lastSavedLng) > 0.00005 ||
      data.crashAlert === true;

    if (moved && status === 200) {
      lastSavedLat = data.lat;
      lastSavedLng = data.lng;
      const istDate = new Date(now + 5.5 * 3600 * 1000).toISOString().split('T')[0];
      await sendToFirebase(`/tripHistory/${istDate}.json`, 'POST', enriched);
      console.log(`[FIREBASE TRIP SAVED ${istDate}] timestamp=${now}`);
    } else if (status === 200) {
      console.log(`[FIREBASE LIVE OK] timestamp=${now}`);
    }
  } catch (err) {
    console.error('Payload Parse Error:', err.message);
  }
});
