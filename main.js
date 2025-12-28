require('dotenv').config();

const { InfluxDB, Point } = require('@influxdata/influxdb-client');
const mqtt = require('mqtt');

// ==================== Configuration ====================
const MQTT_BROKER = 'wss://mqtt.hydeng.cn:443';
const MQTT_OPTIONS = {
  clientId: 'influx_lora_listener_' + Math.random().toString(16).substr(2, 8),
  username: 'gateway1',
  password: 'wands3657',
  reconnectPeriod: 3000,
  rejectUnauthorized: false
};

const INFLUX_URL = 'http://192.168.31.108:8086';
const INFLUX_TOKEN = process.env.INFLUXDB_TOKEN || 'your-token-here';
const INFLUX_ORG = 'wands';
const INFLUX_BUCKET = 'Campus_LoRaWAN';

// InfluxDB client
const influxDB = new InfluxDB({ url: INFLUX_URL, token: INFLUX_TOKEN });
const writeApi = influxDB.getWriteApi(INFLUX_ORG, INFLUX_BUCKET, 'ns');

// Enable batching and auto-flush every 5 seconds or 100 points
writeApi.useDefaultTags({ source: 'lora_mqtt' });

// ==================== MQTT Connection ====================
const mqttClient = mqtt.connect(MQTT_BROKER, MQTT_OPTIONS);

mqttClient.on('connect', () => {
  console.log('[MQTT] Connected to broker');
  
  // Subscribe to upinfo topic (and optionally default for join messages)
  mqttClient.subscribe('/hkustlorawan/upinfo', (err) => {
    if (!err) console.log('[MQTT] Subscribed to /hkustlorawan/upinfo');
  });
  
  mqttClient.subscribe('/hkustlorawan', (err) => {
    if (!err) console.log('[MQTT] Subscribed to /hkustlorawan (fallback)');
  });
});

mqttClient.on('error', (err) => {
  console.error('[MQTT] Connection error:', err.message);
});

mqttClient.on('close', () => {
  console.log('[MQTT] Connection closed');
});

// ==================== Message Processing ====================
mqttClient.on('message', (topic, message) => {
  const logLine = message.toString().trim();

  // Parse: 2025-12-28T12:13:30.397Z Received: {...}
  const match = logLine.match(/^(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z) Received: (\{.*\}$)/);

  if (!match) {
    console.log('[SKIP] Malformed line:', logLine.substring(0, 100));
    return;
  }

  const timestampStr = match[1];
  const jsonStr = match[2];

  let msg;
  try {
    msg = JSON.parse(jsonStr);
  } catch (e) {
    console.error('[JSON ERROR] Parse failed:', e.message);
    return;
  }

  // Focus on upinfo messages (you can add 'updf' later if needed)
  if (msg.msgtype !== 'upinfo') {
    return;
  }

  const timestamp = new Date(timestampStr);

  if (!Array.isArray(msg.upinfo) || msg.upinfo.length === 0) {
    console.log('[WARN] No upinfo array or empty for DevEUI:', msg.DevEui);
    return;
  }

  msg.upinfo.forEach((gateway, index) => {
    const point = new Point('lora_uplink')
      .tag('DevEUI', msg.DevEui || 'unknown')
      .tag('FPort', String(msg.FPort || -1))
      .tag('gateway_index', String(index))
      .tag('region', msg.region || 'AS923')
      .tag('dClass', msg.dClass || 'unknown')
      .tag('msgtype', 'upinfo')
      .intField('DR', msg.DR ?? -1)
      .intField('FCntUp', msg.FCntUp ?? -1)
      .floatField('freq_MHz', (msg.Freq || 0) / 1_000_000)
      .timestamp(timestamp);

    // Only add SNR and RSSI if they exist and are numbers
    if (typeof gateway.snr === 'number') {
      point.floatField('snr', gateway.snr);
    }
    if (typeof gateway.rssi === 'number') {
      point.intField('rssi', gateway.rssi);
    }

    writeApi.writePoint(point);
    console.log(`[Influx] Wrote upinfo point for ${msg.DevEui} (gw${index}) @ ${timestamp.toISOString()}`);
  });
});

// ==================== Graceful Shutdown ====================
process.on('SIGINT', () => {
  console.log('\nShutting down...');
  mqttClient.end();
  writeApi
    .close()
    .then(() => {
      console.log('[Influx] Flush complete. Goodbye!');
      process.exit(0);
    })
    .catch((err) => {
      console.error('[Influx] Error during flush:', err);
      process.exit(1);
    });
});

// Flush every 10 seconds if needed
setInterval(() => {
  writeApi.flush().catch(console.error);
}, 10000);

console.log('🚀 LoRa MQTT → InfluxDB Listener Started');
console.log(`   Bucket: ${INFLUX_BUCKET}`);
console.log(`   Topics: /hkustlorawan/upinfo + fallback`);