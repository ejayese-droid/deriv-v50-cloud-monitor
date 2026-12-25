
const WebSocket = require("ws");
const { Pool } = require("pg");

const APP_ID = process.env.DERIV_APP_ID;
const DATABASE_URL = process.env.DATABASE_URL;
const THRESHOLD_POINTS = Number(
  process.env.ALERT_THRESHOLD_POINTS || 3000
);

const SYMBOL = "R_50";
const TIMEZONE = "Europe/London";
const WS_URL = `wss://ws.derivws.com/websockets/v3?app_id=${APP_ID}`;

if (!APP_ID || !DATABASE_URL) {
  console.error("Missing DERIV_APP_ID or DATABASE_URL.");
  process.exit(1);
}

if (!Number.isFinite(THRESHOLD_POINTS) || THRESHOLD_POINTS <= 0) {
  console.error("ALERT_THRESHOLD_POINTS must be a positive number.");
  process.exit(1);
}

const pool = new Pool({
  connectionString: DATABASE_URL,
  ssl: { rejectUnauthorized: false }
});

let socket;
let reconnectTimer;
let shuttingDown = false;

function getUKDateKey() {
  const parts = new Intl.DateTimeFormat("en-CA", {
    timeZone: TIMEZONE,
    year: "numeric",
    month: "2-digit",
    day: "2-digit"
  }).formatToParts(new Date());

  const values = {};
  for (const part of parts) {
    values[part.type] = part.value;
  }

  return `${values.year}-${values.month}-${values.day}`;
}

async function prepareDatabase() {
  await pool.query(`
    CREATE TABLE IF NOT EXISTS daily_ranges (
      day_key DATE PRIMARY KEY,
      timezone TEXT NOT NULL DEFAULT 'Europe/London',
      high NUMERIC NOT NULL,
      low NUMERIC NOT NULL,
      last_price NUMERIC NOT NULL,
      range_points NUMERIC NOT NULL DEFAULT 0,
      alert_sent BOOLEAN NOT NULL DEFAULT FALSE,
      updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
  `);

  console.log("PostgreSQL daily_ranges table is ready.");
}

async function saveTick(price) {
  const dayKey = getUKDateKey();

  const result = await pool.query(
    `
    INSERT INTO daily_ranges (
      day_key, timezone, high, low, last_price, range_points
    )
    VALUES ($1, $2, $3, $3, $3, 0)
    ON CONFLICT (day_key)
    DO UPDATE SET
      high = GREATEST(daily_ranges.high, EXCLUDED.last_price),
      low = LEAST(daily_ranges.low, EXCLUDED.last_price),
      last_price = EXCLUDED.last_price,
      range_points = (
        GREATEST(daily_ranges.high, EXCLUDED.last_price)
        - LEAST(daily_ranges.low, EXCLUDED.last_price)
      ) * 1000,
      updated_at = NOW()
    RETURNING day_key, high, low, last_price,
              range_points, alert_sent
    `,
    [dayKey, TIMEZONE, price]
  );

  const record = result.rows[0];
  const rangePoints = Number(record.range_points);

  console.log(
    `[${record.day_key}] Price: ${record.last_price} | ` +
    `High: ${record.high} | Low: ${record.low} | ` +
    `Range: ${rangePoints.toFixed(0)} points`
  );

  if (rangePoints >= THRESHOLD_POINTS && !record.alert_sent) {
    const alert = await pool.query(
      `
      UPDATE daily_ranges
      SET alert_sent = TRUE
      WHERE day_key = $1 AND alert_sent = FALSE
      RETURNING day_key
      `,
      [dayKey]
    );

    if (alert.rowCount > 0) {
      console.log(
        `RANGE ALERT: ${rangePoints.toFixed(0)} points reached.`
      );
    }
  }
}

function connectToDeriv() {
  if (shuttingDown) return;

  console.log("Connecting to Deriv V50...");

  socket = new WebSocket(WS_URL);

  socket.on("open", () => {
    console.log("Connected to Deriv. Subscribing to V50 ticks.");

    socket.send(JSON.stringify({
      ticks: SYMBOL,
      subscribe: 1
    }));
  });

  socket.on("message", async (raw) => {
    try {
      const message = JSON.parse(raw.toString());

      if (message.error) {
        console.error("Deriv API error:", message.error.message);
        return;
      }

      if (message.tick && message.tick.quote !== undefined) {
        const price = Number(message.tick.quote);

        if (!Number.isFinite(price)) return;

        await saveTick(price);
      }
    } catch (error) {
      console.error("Tick processing error:", error.message);
    }
  });

  socket.on("error", (error) => {
    console.error("WebSocket error:", error.message);
  });

  socket.on("close", () => {
    console.log("Deriv connection closed.");

    if (!shuttingDown) {
      clearTimeout(reconnectTimer);
      reconnectTimer = setTimeout(connectToDeriv, 5000);
    }
  });
}

async function start() {
  await prepareDatabase();

  console.log("Deriv V50 Cloud Monitor starting.");
  console.log(`Timezone: ${TIMEZONE}`);
  console.log(`Daily alert threshold: ${THRESHOLD_POINTS} points`);

  connectToDeriv();
}

async function shutdown() {
  shuttingDown = true;
  clearTimeout(reconnectTimer);

  if (socket) socket.close();

  await pool.end();
  process.exit(0);
}

process.on("SIGTERM", shutdown);
process.on("SIGINT", shutdown);

start().catch((error) => {
  console.error("Startup failed:", error);
  process.exit(1);
});
