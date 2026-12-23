const express = require("express");
const mysql = require("mysql2/promise");
const cors = require("cors");
const crypto = require("crypto");
const path = require("path");
const { mountMarketplaceChat, createMysqlStore } = require("./marketplaceChat");
// Load the backend env file first. dotenv does not overwrite values that are
// already present, so a hosting provider's environment variables still take
// precedence, while local backend/.env values are not accidentally shadowed
// by the frontend/root .env file.
require("dotenv").config({ path: path.resolve(__dirname, ".env") });
require("dotenv").config({ path: path.resolve(__dirname, "..", ".env") });
require("dotenv").config();

const app = express();
const PORT = process.env.PORT || 5000;
const REQUIRE_DATABASE = process.env.REQUIRE_DATABASE !== "false";
const RAZORPAY_KEY_ID = String(process.env.RAZORPAY_KEY_ID || "").trim();
const RAZORPAY_KEY_SECRET = String(process.env.RAZORPAY_KEY_SECRET || "").trim();
const RAZORPAY_WEBHOOK_SECRET = String(process.env.RAZORPAY_WEBHOOK_SECRET || "").trim();
const DUE_MONITOR_ENABLED = process.env.DUE_MONITOR_ENABLED !== "false";
const DUE_MONITOR_INTERVAL_HOURS = Math.max(1, Number(process.env.DUE_MONITOR_INTERVAL_HOURS || 24));
const DUE_MONITOR_WINDOW_DAYS = Math.max(1, Number(process.env.DUE_MONITOR_WINDOW_DAYS || 30));
const CALLER_ASSIGNMENT_MODE = process.env.CALLER_ASSIGNMENT_MODE || "permanent-client";

// Lightweight in-process realtime bus. Every successful write request bumps
// the sequence and wakes all connected clients waiting on /api/realtime. The
// clients then fetch the authoritative scoped data from the database, so no
// stale local snapshot is pushed between devices.
let realtimeSequence = 0;
const realtimeWaiters = new Set();

function notifyRealtime(type = "data") {
  realtimeSequence += 1;
  const event = { sequence: realtimeSequence, type, at: new Date().toISOString() };
  for (const waiter of [...realtimeWaiters]) {
    realtimeWaiters.delete(waiter);
    clearTimeout(waiter.timer);
    waiter.resolve(event);
  }
}

function waitForRealtime(since) {
  if (realtimeSequence > since) {
    return Promise.resolve({ sequence: realtimeSequence, type: "data", at: new Date().toISOString() });
  }
  return new Promise((resolve) => {
    const waiter = { resolve, timer: null };
    waiter.timer = setTimeout(() => {
      realtimeWaiters.delete(waiter);
      resolve(null);
    }, 25000);
    realtimeWaiters.add(waiter);
  });
}
const databaseUrl = process.env.DATABASE_URL || process.env.MYSQL_URL || "";
const databaseConfig = databaseUrl ? new URL(databaseUrl) : null;
const dbSettings = {
  host: databaseConfig?.hostname || process.env.DB_HOST || "localhost",
  port: Number(databaseConfig?.port || process.env.DB_PORT || 3306),
  user: databaseConfig ? decodeURIComponent(databaseConfig.username) : (process.env.DB_USER || "transportsoft"),
  database: databaseConfig ? databaseConfig.pathname.replace(/^\//, "") : (process.env.DB_NAME || "transportsoft"),
  ssl: process.env.DB_SSL === "true" ? { rejectUnauthorized: false } : undefined
};
let lastDbError = "";
let schemaReady = false;
let schemaPromise = null;
let clientsEmailReady = false;
let clientsEmailPromise = null;
let usersMobileReady = false;
let usersMobilePromise = null;
let clientImportsReady = false;
let clientImportsPromise = null;
let documentsReady = false;
let documentsPromise = null;
let verificationItemsReady = false;
let verificationItemsPromise = null;
let saleClosingsReady = false;
let saleClosingsPromise = null;
let marketplaceInterestsReady = false;
let marketplaceInterestsPromise = null;
let marketplaceThreadsReady = false;
let marketplaceThreadsPromise = null;
let whatsappMessagesReady = false;
let whatsappMessagesPromise = null;
const defaultWhatsAppTemplates = [
  {
    id: "payment-reminder",
    name: "Payment reminder",
    body: "Hello {{customer}}, Kuber Finance reminder: {{vehicle}} has {{type}} due on {{dueDate}}. Amount {{amount}}. Please upload payment/renewal proof.",
    active: true
  },
  {
    id: "document-follow-up",
    name: "Document follow-up",
    body: "Hello {{customer}}, please share the pending {{type}} proof for {{vehicle}} so we can update your account.",
    active: true
  },
  {
    id: "promise-follow-up",
    name: "Promise follow-up",
    body: "Hello {{customer}}, following up on your {{type}} payment for {{vehicle}}. Please reply with an update.",
    active: true
  }
];
let whatsappTemplatesStore = null;
const defaultReminderSettings = {
  enabled: DUE_MONITOR_ENABLED,
  intervalHours: DUE_MONITOR_INTERVAL_HOURS,
  windowDays: DUE_MONITOR_WINDOW_DAYS,
  emiWindowDays: 7,
  pucWindowDays: 30,
  insuranceWindowDays: 30,
  fitnessWindowDays: 30,
  permitWindowDays: 30,
  nationalPermitWindowDays: 30
};
let reminderSettingsStore = { ...defaultReminderSettings };
let dueMonitorTimer = null;
let dueMonitorStartupTimer = null;
let lastDueMonitorResult = {
  ok: false,
  mode: "pending",
  source: "startup",
  checkedAt: null,
  created: 0,
  updated: 0,
  scanned: 0,
  windowDays: DUE_MONITOR_WINDOW_DAYS,
  error: ""
};
let lastCallerAssignmentResult = {
  ok: false,
  mode: CALLER_ASSIGNMENT_MODE,
  source: "startup",
  checkedAt: null,
  assigned: 0,
  skipped: 0,
  callers: 0,
  error: ""
};
const SESSION_TTL_MS = Math.max(15 * 60 * 1000, Number(process.env.SESSION_TTL_HOURS || 24) * 60 * 60 * 1000);
// Signed sessions remain valid after a process restart and across load-balanced
// backend instances. Set SESSION_SECRET to one stable production secret.
const SESSION_SECRET = process.env.SESSION_SECRET || process.env.DB_PASSWORD || "kuber-finance-session-secret";

// The web console and mobile app send Authorization + JSON headers, which
// triggers a browser OPTIONS preflight. Reflect the requesting app origin and
// answer OPTIONS before authentication middleware gets involved.
const corsOptions = {
  origin: true,
  methods: ["GET", "HEAD", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"],
  allowedHeaders: ["Content-Type", "Authorization", "Cache-Control"],
  optionsSuccessStatus: 204
};
app.use(cors(corsOptions));
app.options("*", cors(corsOptions));
app.use(express.json({
  limit: "25mb",
  verify: (req, res, buffer) => {
    if (String(req.originalUrl || "").split("?")[0].endsWith("/api/razorpay/webhook")) {
      req.rawBody = Buffer.from(buffer);
    }
  }
}));

app.get("/privacy-policy", (req, res) => {
  res.sendFile(path.join(__dirname, "privacy-policy.html"));
});

app.get("/", (req, res) => {
  res.json({
    status: "ok",
    service: "Kuber Finance API",
    health: "/api/health"
  });
});

// ─── Database connection pool ─────────────────────────────
const pool = mysql.createPool({
  host: dbSettings.host,
  port: dbSettings.port,
  user: dbSettings.user,
  password: databaseConfig ? decodeURIComponent(databaseConfig.password) : (process.env.DB_PASSWORD || ""),
  database: dbSettings.database,
  waitForConnections: true,
  // DATE columns are calendar dates, not instants. JSON serialization of a
  // local-midnight Date otherwise moves Indian dates to the previous UTC day.
  dateStrings: ["DATE"],
  connectionLimit: Number(process.env.DB_CONNECTION_LIMIT || 10),
  queueLimit: 0,
  ssl: dbSettings.ssl
});

// ─── In-memory fallback (used when MySQL is not running) ──
// Admin account is always available; customers created in the
// app are stored here when MySQL is unavailable.
let dbAvailable = true;
const memoryUsers = [
  {
    id: "u-admin",
    name: "Admin",
    role: "Admin",
    email: "admin@kuber.local",
    password_hash: "admin123"
  }
];
const memoryClients = [];
const memoryVehicles = [];
const memoryDues = [];
const memoryListings = [];
const memoryCallerActivities = [];
const memoryAuditLogs = [];
const memoryImportRows = [];
const memoryClientImports = [];
const memoryDocuments = [];
const memoryVerificationItems = [];
const memorySaleClosings = [];
const memoryMarketplaceInterests = [];
const memoryMarketplaceThreads = [];
const memoryWhatsAppLogs = [];
const memorySubscriptionPlans = [];
const memorySubscriptionSubscribers = [];
let memorySubscriptionPayment = { paymentLink: "", qrCodeUrl: "" };
const memorySubscriptionPayments = new Set();
const memorySubscriptionPaymentLinks = [];
const defaultRolePermissions = [
  ["View all clients", "Yes", "No", "Assigned only", "No"],
  ["View own fleet", "Yes", "Yes", "Assigned only", "Yes"],
  ["Import Excel", "Yes", "No", "No", "No"],
  ["Edit closing principal", "Yes", "No", "No", "No"],
  ["Mark EMI paid", "Yes", "Own fleet", "No", "Own fleet"],
  ["Verify payment", "Yes", "No", "No", "No"],
  ["Call / WhatsApp", "Optional", "No", "Yes", "No"],
  ["Create sale listing", "Yes", "Yes", "No", "Yes"],
  ["Approve listing", "Yes", "No", "No", "No"],
  ["Owner chat", "Reports only", "Yes", "No", "Yes"]
];
let rolePermissionsStore = null;

function sanitizeReminderSettings(input = {}) {
  const enabled = typeof input.enabled === "boolean"
    ? input.enabled
    : String(input.enabled ?? "true").toLowerCase() !== "false";
  const intervalHours = Math.min(168, Math.max(1, Math.round(Number(input.intervalHours ?? defaultReminderSettings.intervalHours) || defaultReminderSettings.intervalHours)));
  const windowDays = Math.min(180, Math.max(1, Math.round(Number(input.windowDays ?? defaultReminderSettings.windowDays) || defaultReminderSettings.windowDays)));
  const days = (key) => Math.min(180, Math.max(1, Math.round(Number(input[key] ?? defaultReminderSettings[key]) || defaultReminderSettings[key])));
  return {
    enabled,
    intervalHours,
    windowDays,
    emiWindowDays: days("emiWindowDays"),
    pucWindowDays: days("pucWindowDays"),
    insuranceWindowDays: days("insuranceWindowDays"),
    fitnessWindowDays: days("fitnessWindowDays"),
    permitWindowDays: days("permitWindowDays"),
    nationalPermitWindowDays: days("nationalPermitWindowDays")
  };
}

function currentReminderSettings() {
  return reminderSettingsStore;
}

async function upsertSetting(settingKey, settingValue) {
  const [columns] = await pool.query(
    `SELECT COLUMN_NAME
     FROM INFORMATION_SCHEMA.COLUMNS
     WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'settings'`
  );
  const available = new Set(columns.map((row) => String(row.COLUMN_NAME).toLowerCase()));
  const insertColumns = ["setting_key", "setting_value"];
  const values = [settingKey, settingValue];
  // Some older deployments added a required slug column to settings.
  // Preserve compatibility without requiring a destructive table change.
  if (available.has("slug")) {
    insertColumns.push("slug");
    values.push(settingKey);
  }
  const updateSql = available.has("setting_key")
    ? " ON DUPLICATE KEY UPDATE setting_value = VALUES(setting_value)"
    : "";
  await pool.query(
    `INSERT INTO settings (${insertColumns.join(", ")}) VALUES (${insertColumns.map(() => "?").join(", ")})${updateSql}`,
    values
  );
}

async function loadReminderSettingsFromDatabase() {
  try {
    const [rows] = await pool.query("SELECT setting_value FROM settings WHERE setting_key = 'reminder_settings' LIMIT 1");
    if (rows.length && rows[0].setting_value) {
      try {
        reminderSettingsStore = sanitizeReminderSettings(JSON.parse(rows[0].setting_value));
        return reminderSettingsStore;
      } catch { /* use defaults when the stored value is invalid */ }
    }
    await upsertSetting("reminder_settings", JSON.stringify(reminderSettingsStore));
  } catch { /* settings are optional while the database is unavailable */ }
  return reminderSettingsStore;
}

function starterRecordsForClient(client) {
  const suffix = String(client.id).replace(/[^a-z0-9]/gi, "").slice(-6) || Date.now();
  const truckId = `v-${suffix}-truck`;
  const trailerId = `v-${suffix}-trailer`;
  return {
    vehicles: [
    {
      id: truckId,
      client_id: client.id,
      type: "Truck",
      reg_no: "GJ01AB1234",
      make: "Tata",
      model: "Prima",
      year: 2021,
      km: 68400,
      principal: 384000,
      overdue: 28000,
      penalty: 2500,
      foreclosure: 15000,
      insurance_expiry: "2026-09-15",
      permit_expiry: "2026-10-20",
      status: "Active"
    },
    {
      id: trailerId,
      client_id: client.id,
      type: "Trailer",
      reg_no: "GJ01TR5678",
      make: "DICV",
      model: "Flatbed",
      year: 2020,
      km: 52200,
      principal: 610000,
      overdue: 0,
      penalty: 0,
      foreclosure: 18000,
      insurance_expiry: "2026-11-05",
      permit_expiry: "2026-12-12",
      status: "Listed"
    }
    ],
    dues: [
    {
      id: `d-${suffix}-emi`,
      client_id: client.id,
      vehicle_id: truckId,
      type: "EMI",
      amount: 28000,
      due_date: "2026-08-25",
      status: "Due",
      caller_id: null,
      priority: "High"
    },
    {
      id: `d-${suffix}-insurance`,
      client_id: client.id,
      vehicle_id: truckId,
      type: "Insurance",
      amount: 42000,
      due_date: "2026-09-15",
      status: "Due",
      caller_id: null,
      priority: "Medium"
    }
    ],
    listings: [{
    id: `m-${suffix}-listing`,
    vehicle_id: trailerId,
    title: "2020 DICV Flatbed Trailer",
    price: 950000,
    location: client.city || "Ahmedabad",
    status: "Active",
    condition_note: "Good",
    photos: []
    }]
  };
}

function createMemoryFleetForClient(client) {
  if (!client || memoryVehicles.some((vehicle) => vehicle.client_id === client.id)) return;
  const records = starterRecordsForClient(client);
  memoryVehicles.push(...records.vehicles);
  memoryDues.push(...records.dues);
  memoryListings.push(...records.listings);
}

function upsertMemoryItem(collection, item) {
  if (!item?.id) return;
  const index = collection.findIndex((entry) => entry.id === item.id);
  if (index >= 0) {
    collection[index] = { ...collection[index], ...item };
  } else {
    collection.push(item);
  }
}

function normalizeClient(row) {
  return {
    id: String(row.id || `c-${Date.now()}`),
    name: String(row.name || "Customer"),
    city: row.city || "",
    phone: row.phone || "",
    caller_id: row.callerId || row.caller_id || null,
    email: String(row.email || row.loginEmail || "").trim().toLowerCase()
  };
}

function toMysqlDate(value) {
  const text = String(value || "").trim();
  const validDate = (year, month, day) => {
    const date = new Date(Number(year), Number(month) - 1, Number(day));
    return date.getFullYear() === Number(year) &&
      date.getMonth() === Number(month) - 1 &&
      date.getDate() === Number(day);
  };
  const buildDate = (year, month, day) => {
    if (!validDate(year, month, day)) return null;
    return `${year}-${String(month).padStart(2, "0")}-${String(day).padStart(2, "0")}`;
  };
  if (!text || text === "-") return null;
  const isoMatch = text.match(/^(\d{4})-(\d{1,2})-(\d{1,2})$/);
  if (isoMatch) {
    const [, year, month, day] = isoMatch;
    return buildDate(year, month, day);
  }
  const localMatch = text.match(/^(\d{1,2})[./-](\d{1,2})[./-](\d{2,4})$/);
  if (localMatch) {
    const [, day, month, rawYear] = localMatch;
    const year = rawYear.length === 2 ? `20${rawYear}` : rawYear;
    return buildDate(year, month, day);
  }
  const namedMonthMatch = text.match(/^(\d{1,2})[-\s]([A-Za-z]{3,})[-\s](\d{2,4})$/);
  if (namedMonthMatch) {
    const [, day, monthName, rawYear] = namedMonthMatch;
    const monthIndex = ["jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec"].indexOf(monthName.slice(0, 3).toLowerCase());
    if (monthIndex >= 0) {
      const year = rawYear.length === 2 ? `20${rawYear}` : rawYear;
      return buildDate(year, monthIndex + 1, day);
    }
  }
  return null;
}

function normalizeVehicle(row) {
  const parseJsonArray = (value) => {
    if (Array.isArray(value)) return value;
    if (typeof value !== "string" || !value.trim()) return [];
    try {
      const parsed = JSON.parse(value);
      return Array.isArray(parsed) ? parsed : [];
    } catch (error) {
      return [];
    }
  };
  return {
    id: String(row.id || `v-${Date.now()}`),
    client_id: row.clientId || row.client_id || "",
    type: row.type || "Truck",
    reg_no: row.regNo || row.reg_no || "",
    make: row.make || "",
    model: row.model || "",
    year: Number(row.year || 0),
    km: Number(row.km || 0),
    principal: Number(row.closingPrincipal ?? row.closing_principal ?? row.principal ?? 0),
    overdue: Number(row.overdue || 0),
    penalty: Number(row.penalty || 0),
    foreclosure: Number(row.foreclosure || 0),
    loan_id: String(row.loanId || row.loan_id || "").trim(),
    loan_account: String(row.loanAccount || row.loan_account || "").trim(),
    financier: String(row.financier || "").trim(),
    loan_amount: Number(row.loanAmount || row.loan_amount || 0),
    emi_amount: Number(row.emiAmount || row.emi_amount || 0),
    interest_rate: Number(row.interestRate || row.interest_rate || 0),
    tenure: Number(row.tenure || 0),
    paid_emi: Number(row.paidEmi || row.paid_emi || 0),
    emi_start: toMysqlDate(row.emiStart || row.emi_start),
    emi_end: toMysqlDate(row.emiEnd || row.emi_end),
    emi_schedule_json: JSON.stringify(parseJsonArray(row.emiSchedule || row.emi_schedule_json)),
    emi_history_json: JSON.stringify(parseJsonArray(row.emiHistory || row.emi_history_json)),
    insurance_company: String(row.insuranceCompany || row.insurance_company || "").trim(),
    insurance_policy_no: String(row.insurancePolicyNo || row.insurance_policy_no || "").trim(),
    insurance_start: toMysqlDate(row.insuranceStart || row.insurance_start),
    insurance_history_json: JSON.stringify(parseJsonArray(row.insuranceHistory || row.insurance_history_json)),
    permit_no: String(row.permitNo || row.permit_no || "").trim(),
    permit_issue: toMysqlDate(row.permitIssue || row.permit_issue),
    permit_type: String(row.permitType || row.permit_type || "").trim(),
    national_permit_expiry: toMysqlDate(row.nationalPermitExpiry || row.national_permit_expiry),
    puc_no: String(row.pucNo || row.puc_no || "").trim(),
    puc_expiry: toMysqlDate(row.pucExpiry || row.puc_expiry),
    fitness_expiry: toMysqlDate(row.fitnessExpiry || row.fitness_expiry),
    compliance_history_json: JSON.stringify(parseJsonArray(row.complianceHistory || row.compliance_history_json)),
    combination_id: String(row.combinationId || row.combination_id || "").trim(),
    insurance_expiry: toMysqlDate(row.insuranceExpiry || row.insurance_expiry),
    permit_expiry: toMysqlDate(row.permitExpiry || row.permit_expiry),
    status: row.status || "Active",
    sold_date: toMysqlDate(row.soldDate || row.sold_date)
  };
}

function normalizeDue(row) {
  return {
    id: String(row.id || `d-${Date.now()}`),
    client_id: row.clientId || row.client_id || "",
    vehicle_id: row.vehicleId || row.vehicle_id || null,
    type: row.type || "EMI",
    amount: Number(row.amount || 0),
    due_date: toMysqlDate(row.dueDate || row.due_date),
    status: row.status || "Due",
    caller_id: row.callerId || row.caller_id || null,
    priority: row.priority || "Medium"
  };
}

function normalizeListingPhoto(value, index) {
  if (!value) return null;
  if (typeof value === "string") {
    const dataUrl = value.startsWith("data:") || value.startsWith("file:") || value.startsWith("content:") || value.startsWith("blob:") || value.startsWith("http")
      ? value
      : `data:image/jpeg;base64,${value}`;
    return {
      id: `lp-${index}-${Buffer.from(value).toString("base64url").slice(0, 12)}`,
      fileName: `vehicle-photo-${index + 1}.jpg`,
      mimeType: "image/jpeg",
      size: 0,
      dataUrl,
      uploadedAt: new Date().toISOString()
    };
  }
  if (typeof value !== "object") return null;
  const mimeType = String(value.mimeType || value.mime_type || "image/jpeg");
  const source = value.dataUrl || value.data_url || value.uri || value.url || value.base64 || "";
  if (!source) return null;
  const dataUrl = String(source).startsWith("data:") || String(source).startsWith("file:") || String(source).startsWith("content:") || String(source).startsWith("blob:") || String(source).startsWith("http")
    ? String(source)
    : `data:${mimeType};base64,${source}`;
  return {
    id: String(value.id || `lp-${index}-${Date.now()}`),
    fileName: String(value.fileName || value.file_name || `vehicle-photo-${index + 1}.jpg`),
    mimeType,
    size: Number(value.size || value.size_bytes || 0),
    dataUrl,
    uploadedAt: value.uploadedAt || value.uploaded_at || new Date().toISOString()
  };
}

function normalizeListing(row) {
  let photos = row.photos || row.photos_json || [];
  if (typeof photos === "string") {
    try {
      photos = JSON.parse(photos || "[]");
    } catch (error) {
      photos = [];
    }
  }
  return {
    id: String(row.id || `m-${Date.now()}`),
    vehicle_id: row.vehicleId || row.vehicle_id || "",
    title: row.title || "",
    is_owner: Boolean(row.isOwner ?? row.is_owner),
    registration_no: row.registrationNo || row.registration_no || row.registration || row.reg_no || "",
    vehicle_type: row.vehicleType || row.vehicle_type || row.asset_type || "",
    vehicle_make: row.vehicleMake || row.vehicle_make || "",
    vehicle_model: row.vehicleModel || row.vehicle_model || "",
    price: Number(row.price || 0),
    location: row.location || "",
    status: row.status || "Submitted",
    condition_note: row.condition || row.condition_note || "Good",
    photos: Array.isArray(photos) ? photos.map(normalizeListingPhoto).filter(Boolean) : [],
    createdAt: row.createdAt || row.created_at || ""
  };
}

function isPublicMarketplaceListing(listing, vehicle, closing) {
  return !["sold", "rejected", "disabled", "changes required"].includes(String(listing.status || "").trim().toLowerCase())
    && String(vehicle?.status || "").toLowerCase() !== "sold"
    && String(closing?.status || "").toLowerCase() !== "sold";
}

function normalizeClientImport(row) {
  return {
    id: String(row.id || `ci-${Date.now()}`),
    client_id: row.clientId || row.client_id || "",
    file_name: row.fileName || row.file_name || "Customer import",
    imported_at: row.importedAt || row.imported_at || new Date().toISOString(),
    rows: Array.isArray(row.rows) ? row.rows : []
  };
}

function normalizeDocument(row) {
  return {
    id: String(row.id || `doc-${Date.now()}`),
    client_id: row.clientId || row.client_id || "",
    vehicle_id: row.vehicleId || row.vehicle_id || "",
    task_id: row.taskId || row.task_id || "",
    type: row.type || "Other",
    file_name: row.fileName || row.file_name || "document",
    mime_type: row.mimeType || row.mime_type || "application/octet-stream",
    size_bytes: Number(row.size || row.size_bytes || 0),
    data_url: row.dataUrl || row.data_url || "",
    uploaded_by: row.uploadedBy || row.uploaded_by || "",
    uploaded_at: row.uploadedAt || row.uploaded_at || new Date().toLocaleString("en-IN"),
    note: row.note || ""
  };
}

function normalizeVerificationItem(row) {
  const parsePairs = (value) => {
    if (Array.isArray(value)) return value.filter((pair) => Array.isArray(pair) && pair.length >= 2).map((pair) => [String(pair[0]), String(pair[1])]);
    if (typeof value !== "string" || !value.trim()) return [];
    try {
      return parsePairs(JSON.parse(value));
    } catch (error) {
      return [];
    }
  };
  return {
    id: String(row.id || `vf-${Date.now()}`),
    task_id: String(row.taskId || row.task_id || ""),
    submitted_by: String(row.submittedBy || row.submitted_by || ""),
    submitted_at: row.submittedAt || row.submitted_at || new Date().toLocaleString("en-IN"),
    proof_type: String(row.proofType || row.proof_type || "Proof"),
    details: parsePairs(row.details),
    audit: parsePairs(row.audit)
  };
}

function serializeVerificationItem(row) {
  return {
    id: row.id,
    taskId: row.task_id,
    submittedBy: row.submitted_by,
    submittedAt: row.submitted_at,
    proofType: row.proof_type,
    details: Array.isArray(row.details) ? row.details : [],
    audit: Array.isArray(row.audit) ? row.audit : []
  };
}

function normalizeSaleClosingFile(value) {
  if (!value || typeof value !== "object") return null;
  return {
    fileName: String(value.fileName || value.file_name || "document"),
    mimeType: String(value.mimeType || value.mime_type || "application/octet-stream"),
    size: Number(value.size || value.size_bytes || 0),
    dataUrl: String(value.dataUrl || value.data_url || ""),
    uploadedAt: value.uploadedAt || value.uploaded_at || new Date().toLocaleString("en-IN")
  };
}

function normalizeSaleClosing(row) {
  const status = ["Estimated", "Bank Confirmed", "Sold"].includes(row.status) ? row.status : "Estimated";
  return {
    id: String(row.id || `sc-${Date.now()}`),
    listing_id: String(row.listingId || row.listing_id || ""),
    vehicle_id: String(row.vehicleId || row.vehicle_id || ""),
    client_id: String(row.clientId || row.client_id || ""),
    estimated_amount: Number(row.estimatedAmount || row.estimated_amount || 0),
    bank_confirmed_amount: Number(row.bankConfirmedAmount || row.bank_confirmed_amount || 0),
    foreclosure_statement: normalizeSaleClosingFile(row.foreclosureStatement || row.foreclosure_statement),
    bank_noc: normalizeSaleClosingFile(row.bankNoc || row.bank_noc),
    ownership_transfer: normalizeSaleClosingFile(row.ownershipTransfer || row.ownership_transfer),
    sold_date: row.soldDate || row.sold_date || "",
    buyer_name: String(row.buyerName || row.buyer_name || "").trim(),
    sold_type: String(row.soldType || row.sold_type || "").trim(),
    status,
    updated_at: row.updatedAt || row.updated_at || new Date().toISOString()
  };
}

function serializeSaleClosing(row) {
  return {
    id: row.id,
    listingId: row.listing_id,
    vehicleId: row.vehicle_id,
    clientId: row.client_id,
    estimatedAmount: Number(row.estimated_amount || 0),
    bankConfirmedAmount: Number(row.bank_confirmed_amount || 0),
    foreclosureStatement: row.foreclosure_statement || null,
    bankNoc: row.bank_noc || null,
    ownershipTransfer: row.ownership_transfer || null,
    soldDate: row.sold_date || "",
    buyerName: row.buyer_name || "",
    soldType: row.sold_type || "",
    status: row.status || "Estimated",
    updatedAt: row.updated_at || ""
  };
}

function marketplaceInterestInitialMessage(row) {
  const createdAt = row.createdAt || row.created_at || new Date().toISOString();
  const name = String(row.name || "Customer").trim();
  const phone = String(row.phone || row.number || "").trim();
  const email = String(row.email || "").trim();
  const address = String(row.address || "").trim();
  const message = String(row.message || "").trim();
  return {
    id: `m-${String(row.id || Date.now())}`,
    kind: "interest-request",
    senderId: String(row.requesterClientId || row.requester_client_id || ""),
    senderRole: "Customer",
    senderName: name,
    text: `Name: ${name}\nNumber: ${phone}\nEmail: ${email}\nAddress: ${address}\nMessage: ${message}`,
    sentAt: createdAt
  };
}

function marketplaceMoney(value) {
  const amount = Number(value || 0);
  return `INR ${Number.isFinite(amount) ? new Intl.NumberFormat("en-IN", { maximumFractionDigits: 0 }).format(amount) : "0"}`;
}

function marketplaceFinanceStatus(vehicle) {
  const tenure = Number(vehicle?.tenure || 0);
  const paidEmi = Number(vehicle?.paid_emi || 0);
  if (tenure > 0 && paidEmi >= tenure) return "Closed";
  if (Number(vehicle?.loan_amount || 0) > 0 || Number(vehicle?.emi_amount || 0) > 0 || Number(vehicle?.principal || 0) > 0) return "Financed";
  return "Not financed";
}

function normalizeMarketplaceApprovalMessage(text) {
  let lines = String(text || "").split(/\r?\n/);
  lines = lines.filter((line) => {
    const trimmed = line.trim();
    if (/^Trailer (PUC|insurance|permit|fitness)/i.test(trimmed)) return false;
    return !/^(PUC|Insurance|Permit|Fitness)[^:]*:\s*-\s*$/i.test(trimmed);
  });
  const addStatus = (statusLabel, paidPattern, tenurePattern, afterPattern) => {
    if (lines.some((line) => line.toLowerCase().startsWith(statusLabel.toLowerCase()))) return;
    const paidLine = lines.find((line) => paidPattern.test(line));
    const tenureLine = lines.find((line) => tenurePattern.test(line));
    const paid = Number(paidLine?.match(/(\d+)\s*$/)?.[1] || 0);
    const tenure = Number(tenureLine?.match(/(\d+)\s*$/)?.[1] || 0);
    if (!paidLine || !tenureLine) return;
    const status = tenure > 0 && paid >= tenure ? "Closed" : "Financed";
    const afterIndex = lines.findIndex((line) => afterPattern.test(line));
    if (afterIndex >= 0) lines.splice(afterIndex + 1, 0, `${statusLabel}: ${status}`);
  };
  addStatus("EMI status", /^EMI paid:/i, /^Total tenure:/i, /^Registration:/i);
  addStatus("Trailer EMI status", /^Trailer EMI paid:/i, /^Trailer total tenure:/i, /^Trailer model:/i);
  return lines.join("\n");
}

function marketplaceVehicleDetailsMessage(listing, vehicle, trailer = null) {
  const paidEmi = Number(vehicle.paid_emi || 0);
  const tenure = Number(vehicle.tenure || 0);
  const remainingEmi = Math.max(tenure - paidEmi, 0);
  const addIfPresent = (lines, label, item) => {
    if (item !== null && item !== undefined && String(item).trim() !== "") lines.push(`${label}: ${item}`);
  };
  const lines = [
    "ADMIN APPROVED VEHICLE DETAILS",
    `Vehicle: ${listing?.title || vehicle?.model || vehicle?.reg_no || "-"}`,
    `Registration: ${vehicle?.reg_no || "-"}`,
    `EMI status: ${marketplaceFinanceStatus(vehicle)}`,
    ...(listing?.location ? [`Location: ${listing.location}`] : []),
    `Loan amount: ${marketplaceMoney(vehicle?.loan_amount)}`,
    `Closing principal: ${marketplaceMoney(vehicle?.principal)}`,
    `EMI amount: ${marketplaceMoney(vehicle?.emi_amount)}`,
    `EMI paid: ${paidEmi}`,
    `EMI remaining: ${remainingEmi}`,
    `Total tenure: ${tenure || "-"}`
  ];
  addIfPresent(lines, "PUC number", vehicle?.puc_no);
  addIfPresent(lines, "PUC expiry", vehicle?.puc_expiry);
  addIfPresent(lines, "Insurance company", vehicle?.insurance_company);
  addIfPresent(lines, "Insurance policy number", vehicle?.insurance_policy_no);
  addIfPresent(lines, "Insurance expiry", vehicle?.insurance_expiry);
  addIfPresent(lines, "Permit number", vehicle?.permit_no);
  addIfPresent(lines, "Permit expiry", vehicle?.permit_expiry || vehicle?.national_permit_expiry);
  addIfPresent(lines, "Fitness expiry", vehicle?.fitness_expiry);
  if (trailer) {
    const trailerPaidEmi = Number(trailer.paid_emi || 0);
    const trailerTenure = Number(trailer.tenure || 0);
    lines.push(
      "",
      "LINKED TRAILER DETAILS",
      `Trailer registration: ${trailer.reg_no || "-"}`,
      `Trailer make: ${trailer.make || "-"}`,
      `Trailer model: ${trailer.model || "-"}`,
      `Trailer EMI status: ${marketplaceFinanceStatus(trailer)}`,
      `Trailer loan amount: ${marketplaceMoney(trailer.loan_amount)}`,
      `Trailer closing principal: ${marketplaceMoney(trailer.principal)}`,
      `Trailer EMI amount: ${marketplaceMoney(trailer.emi_amount)}`,
      `Trailer EMI paid: ${trailerPaidEmi}`,
      `Trailer EMI remaining: ${Math.max(trailerTenure - trailerPaidEmi, 0)}`,
      `Trailer total tenure: ${trailerTenure || "-"}`
    );
  }
  return lines.join("\n");
}

function normalizeMarketplaceInterest(row) {
  let messages = row.messages || row.messages_json || [];
  if (typeof messages === "string") {
    try {
      messages = JSON.parse(messages || "[]");
    } catch {
      messages = [];
    }
  }
  if (!messages.length && row.name) messages = [marketplaceInterestInitialMessage(row)];
  return {
    id: String(row.id || `mi-${Date.now()}`),
    listing_id: String(row.listingId || row.listing_id || ""),
    vehicle_id: String(row.vehicleId || row.vehicle_id || ""),
    requester_client_id: String(row.requesterClientId || row.requester_client_id || row.clientId || row.client_id || ""),
    name: String(row.name || "").trim(),
    phone: String(row.phone || row.number || "").trim(),
    email: String(row.email || "").trim(),
    address: String(row.address || "").trim(),
    message: String(row.message || "").trim(),
    messages: Array.isArray(messages) ? messages : [],
    details_shared_at: row.detailsSharedAt || row.details_shared_at || "",
    created_at: row.createdAt || row.created_at || new Date().toISOString()
  };
}

function serializeMarketplaceInterest(row) {
  let messages = row.messages || row.messages_json || [];
  if (typeof messages === "string") {
    try {
      messages = JSON.parse(messages || "[]");
    } catch {
      messages = [];
    }
  }
  if (!Array.isArray(messages) || !messages.length) messages = row.name ? [marketplaceInterestInitialMessage(row)] : [];
  messages = messages.map((message) => /^ADMIN APPROVED VEHICLE DETAILS\b/i.test(String(message?.text || "").trim())
    ? { ...message, kind: "vehicle-details", text: normalizeMarketplaceApprovalMessage(message.text) }
    : message);
  return {
    id: row.id,
    listingId: row.listing_id,
    vehicleId: row.vehicle_id,
    requesterClientId: row.requester_client_id || "",
    name: row.name || "",
    phone: row.phone || "",
    email: row.email || "",
    address: row.address || "",
    message: row.message || "",
    messages,
    approvedAt: row.details_shared_at || "",
    listingTitle: row.listing_title || "",
    listingLocation: row.listing_location || "",
    registration: row.registration || "",
    createdAt: row.created_at || ""
  };
}

function serializeDocument(row) {
  return {
    id: row.id,
    clientId: row.client_id,
    vehicleId: row.vehicle_id,
    taskId: row.task_id,
    type: row.type,
    fileName: row.file_name,
    mimeType: row.mime_type,
    size: Number(row.size_bytes || 0),
    dataUrl: row.data_url,
    uploadedBy: row.uploaded_by,
    uploadedAt: row.uploaded_at,
    note: row.note || ""
  };
}

function normalizeMarketplaceThread(row) {
  let messages = row.messages || row.messages_json || [];
  if (typeof messages === "string") {
    try {
      messages = JSON.parse(messages || "[]");
    } catch (error) {
      messages = [];
    }
  }
  const now = new Date().toLocaleString("en-IN");
  return {
    id: String(row.id || `mt-${Date.now()}`),
    listing_id: row.listingId || row.listing_id || "",
    buyer_client_id: row.buyerClientId || row.buyer_client_id || "",
    seller_client_id: row.sellerClientId || row.seller_client_id || "",
    status: row.status || "Interested",
    messages: Array.isArray(messages) ? messages : [],
    reported: Boolean(row.reported),
    blocked: Boolean(row.blocked),
    updated_at: row.updatedAt || row.updated_at || now
  };
}

function normalizeWhatsAppTemplate(row) {
  return {
    id: String(row.id || `wa-template-${Date.now()}`).trim(),
    name: String(row.name || "Untitled template").trim().slice(0, 120),
    body: String(row.body || "").trim().slice(0, 4000),
    active: row.active !== false
  };
}

function normalizeWhatsAppMessage(row) {
  const now = new Date().toISOString();
  const allowedStatuses = new Set(["Prepared", "Opened", "Sent", "Delivered", "Failed"]);
  const status = allowedStatuses.has(String(row.status)) ? String(row.status) : "Prepared";
  return {
    id: String(row.id || `wa-${Date.now()}`),
    task_id: String(row.taskId || row.task_id || "").trim(),
    client_id: String(row.clientId || row.client_id || "").trim(),
    caller_id: String(row.callerId || row.caller_id || "").trim(),
    template_id: String(row.templateId || row.template_id || "").trim(),
    phone: String(row.phone || "").trim().slice(0, 32),
    body: String(row.body || "").trim().slice(0, 4000),
    status,
    created_at: row.createdAt || row.created_at || now,
    updated_at: row.updatedAt || row.updated_at || now
  };
}

function serializeWhatsAppMessage(row) {
  return {
    id: row.id,
    taskId: row.task_id,
    clientId: row.client_id,
    callerId: row.caller_id || "",
    templateId: row.template_id || "",
    phone: row.phone || "",
    body: row.body || "",
    status: row.status || "Prepared",
    createdAt: row.created_at,
    updatedAt: row.updated_at
  };
}

function serializeMarketplaceThread(row) {
  return {
    id: row.id,
    listingId: row.listing_id,
    buyerClientId: row.buyer_client_id,
    sellerClientId: row.seller_client_id,
    status: row.status || "Interested",
    messages: Array.isArray(row.messages) ? row.messages : [],
    reported: Boolean(row.reported),
    blocked: Boolean(row.blocked),
    updatedAt: row.updated_at
  };
}

function normalizeCallerActivity(row) {
  return {
    id: String(row.id || `ca-${Date.now()}`),
    task_id: row.taskId || row.task_id || "",
    caller_id: row.callerId || row.caller_id || null,
    outcome: row.outcome || "",
    notes: row.notes || "",
    expected_amount: row.expectedAmount || row.expected_amount || "",
    next_follow_up: row.nextFollowUp || row.next_follow_up || "",
    channel: row.channel || "Call",
    occurred_at: row.at || row.occurred_at || new Date().toLocaleString("en-IN")
  };
}

function normalizeAuditLog(row) {
  return {
    id: String(row.id || `a-${Date.now()}`),
    module: row.module || "",
    action: row.action || "",
    record: row.record || "",
    old_value: row.oldValue || row.old_value || "",
    new_value: row.newValue || row.new_value || "",
    remark: row.remark || "",
    event_at: row.at || row.event_at || new Date().toLocaleString("en-IN")
  };
}

function buildBackendNextCycleDueTask(task, vehicle) {
  if (!task || !vehicle || task.status !== "Closed") return null;
  const currentDate = parseDueDate(task.due_date);
  if (!currentDate) return null;
  let nextDate = null;
  let amount = Number(task.amount || 0);
  if (task.type === "EMI") {
    let schedule = vehicle.emi_schedule_json || [];
    if (typeof schedule === "string") {
      try { schedule = JSON.parse(schedule || "[]"); } catch { schedule = []; }
    }
    const nextSchedule = (Array.isArray(schedule) ? schedule : [])
      .filter((entry) => entry.status !== "Paid")
      .map((entry) => ({ entry, date: parseDueDate(entry.dueDate) }))
      .filter(({ date }) => date && date > currentDate)
      .sort((left, right) => left.date - right.date)[0];
    nextDate = nextSchedule?.date || new Date(currentDate.getFullYear(), currentDate.getMonth() + 1, currentDate.getDate());
    amount = Number(nextSchedule?.entry?.amount || vehicle.emi_amount || task.amount || 0);
    if (!nextSchedule && vehicle.tenure && Number(vehicle.paid_emi || 0) >= Number(vehicle.tenure)) return null;
  } else if (["Insurance", "Permit", "Fitness", "PUC", "Tax"].includes(task.type)) {
    nextDate = new Date(currentDate.getFullYear() + 1, currentDate.getMonth(), currentDate.getDate());
  }
  if (!nextDate || Number.isNaN(nextDate.getTime())) return null;
  const dueDate = formatDateOnly(nextDate);
  const days = daysUntil(nextDate);
  const priority = days <= 7 ? "High" : days <= 15 ? "Medium" : "Low";
  const vehicleKey = String(vehicle.id).replace(/[^a-z0-9]/gi, "");
  return {
    id: `auto-${task.type.toLowerCase()}-${vehicleKey}-${dueDate}`,
    client_id: task.client_id,
    vehicle_id: task.vehicle_id,
    type: task.type,
    amount,
    due_date: dueDate,
    status: "Due",
    caller_id: task.caller_id || null,
    priority
  };
}

function appendApprovedNextCycleTasks(dueTasks, vehicles, auditLogs) {
  const approvedIds = new Set(auditLogs
    .filter((log) => log.module === "Verification" && log.action === "Approved")
    .map((log) => log.record));
  const vehiclesById = new Map(vehicles.map((vehicle) => [vehicle.id, vehicle]));
  const existingKeys = new Set(dueTasks.map((task) => `${task.vehicle_id}:${task.type}:${task.due_date}`));
  const generated = [];
  for (const task of dueTasks) {
    if (!approvedIds.has(task.id)) continue;
    const nextTask = buildBackendNextCycleDueTask(task, vehiclesById.get(task.vehicle_id));
    const key = nextTask && `${nextTask.vehicle_id}:${nextTask.type}:${nextTask.due_date}`;
    if (nextTask && !existingKeys.has(key)) {
      generated.push(nextTask);
      existingKeys.add(key);
    }
  }
  return [...dueTasks, ...generated];
}

function normalizeImportRow(row) {
  return {
    row_no: Number(row.row || row.row_no || 0),
    reg_no: row.regNo || row.reg_no || "",
    asset_type: row.assetType || row.asset_type || "",
    client_name: row.clientName || row.client || row.client_name || "",
    loan_account: row.loanAccount || row.loan_account || "",
    lender: row.lender || "",
    status: row.status || "",
    issue: row.issue || ""
  };
}

function replaceMemoryCollection(collection, rows) {
  collection.splice(0, collection.length, ...rows);
}

function parseDueDate(value) {
  if (!value) return null;
  if (value instanceof Date) {
    const date = new Date(value.getTime());
    if (Number.isNaN(date.getTime())) return null;
    date.setHours(0, 0, 0, 0);
    return date;
  }
  // Existing imported records can contain Indian dates such as 15-09-2021.
  // Normalize all supported date formats before comparing with today's date.
  const normalized = toMysqlDate(value);
  const date = normalized ? new Date(`${normalized}T00:00:00`) : new Date(String(value));
  if (Number.isNaN(date.getTime())) return null;
  date.setHours(0, 0, 0, 0);
  return date;
}

function formatDateOnly(date) {
  const parsed = parseDueDate(date);
  if (!parsed) return "";
  const year = parsed.getFullYear();
  const month = String(parsed.getMonth() + 1).padStart(2, "0");
  const day = String(parsed.getDate()).padStart(2, "0");
  return `${year}-${month}-${day}`;
}

function daysUntil(date, today = new Date()) {
  const start = parseDueDate(today);
  const end = parseDueDate(date);
  if (!start || !end) return null;
  return Math.round((end.getTime() - start.getTime()) / 86400000);
}

function dueStatusForDays(days) {
  return days < 0 ? "Overdue" : "Due";
}

function duePriorityForDays(days) {
  if (days < 0 || days <= 7) return "High";
  if (days <= 15) return "Medium";
  return "Low";
}

function autoDueId(vehicleId, type, date) {
  return `auto-${String(type).toLowerCase()}-${String(vehicleId).replace(/[^a-z0-9]/gi, "")}-${formatDateOnly(parseDueDate(date))}`;
}

function dueTaskKey(task) {
  const date = formatDateOnly(parseDueDate(task?.due_date ?? task?.dueDate));
  return `${task?.vehicle_id ?? task?.vehicleId ?? ""}:${task?.type ?? "EMI"}:${date || task?.id || ""}`;
}

function dueTaskScore(task) {
  let score = 0;
  if (["Closed", "Proof Pending", "Verification Pending"].includes(task?.status)) score += 100;
  if (String(task?.id ?? "").startsWith("auto-")) score += 10;
  if (Number(task?.amount ?? 0) > 0) score += 1;
  return score;
}

function deduplicateDueTasks(tasks) {
  const byKey = new Map();
  for (const task of tasks ?? []) {
    const key = dueTaskKey(task);
    if (!key || key.endsWith(":") || key.endsWith(":EMI:")) {
      byKey.set(`${key}:${task?.id ?? Math.random()}`, task);
      continue;
    }
    const existing = byKey.get(key);
    if (!existing) {
      byKey.set(key, task);
      continue;
    }
    const winner = dueTaskScore(task) > dueTaskScore(existing) ? task : existing;
    const fallback = winner === task ? existing : task;
    byKey.set(key, { ...fallback, ...winner });
  }
  return [...byKey.values()];
}

function buildDueCandidate({ clientId, vehicleId, type, date, callerId = null, amount = 0, windowKey = "" }) {
  const parsedDate = parseDueDate(date);
  if (!clientId || !vehicleId || !type || !parsedDate) return null;
  const days = daysUntil(parsedDate);
  const settings = currentReminderSettings();
  const windowDays = Number(settings[windowKey] ?? settings.windowDays) || settings.windowDays;
  if (days === null || days > windowDays) return null;
  return {
    id: autoDueId(vehicleId, type, parsedDate),
    client_id: clientId,
    vehicle_id: vehicleId,
    type,
    amount: Number(amount || 0),
    due_date: formatDateOnly(parsedDate),
    status: dueStatusForDays(days),
    caller_id: callerId || null,
    priority: duePriorityForDays(days)
  };
}

function importRowDueCandidates(row, vehicle, client) {
  const clientId = vehicle?.client_id || client?.id;
  const vehicleId = vehicle?.id;
  let schedule = row?.emiSchedule || row?.emi_schedule;
  if (typeof schedule === "string") {
    try { schedule = JSON.parse(schedule || "[]"); } catch { schedule = []; }
  }
  const scheduleDueCandidates = (Array.isArray(schedule) ? schedule : [])
    .filter((entry) => entry?.status !== "Paid" && entry?.dueDate)
    .map((entry) => buildDueCandidate({
      clientId,
      vehicleId,
      type: "EMI",
      date: entry.dueDate,
      callerId: client?.caller_id,
      amount: Number(entry.amount || entry.installmentAmount || 0),
      windowKey: "emiWindowDays"
    }))
    .filter(Boolean);
  const emiCandidates = scheduleDueCandidates.length > 0
    ? scheduleDueCandidates
    : [buildDueCandidate({
        clientId,
        vehicleId,
        type: "EMI",
        date: row.emiEnd || row.emiStart,
        callerId: client?.caller_id,
        amount: Number(String(row.emiAmount || "").replace(/\D/g, "")) || 0,
        windowKey: "emiWindowDays"
      })].filter(Boolean);
  return [
    buildDueCandidate({ clientId, vehicleId, type: "Insurance", date: row.policyEnd, callerId: client?.caller_id, windowKey: "insuranceWindowDays" }),
    buildDueCandidate({ clientId, vehicleId, type: "Permit", date: row.permitExpired, callerId: client?.caller_id, windowKey: "permitWindowDays" }),
    buildDueCandidate({ clientId, vehicleId, type: "Permit", date: row.nationalPermitExpired, callerId: client?.caller_id, windowKey: "nationalPermitWindowDays" }),
    buildDueCandidate({ clientId, vehicleId, type: "Fitness", date: row.fitnessExpired, callerId: client?.caller_id, windowKey: "fitnessWindowDays" }),
    buildDueCandidate({ clientId, vehicleId, type: "PUC", date: row.pucExpired, callerId: client?.caller_id, windowKey: "pucWindowDays" }),
    ...emiCandidates
  ].filter(Boolean);
}

async function validUserIdSet(conn, rows, key = "caller_id") {
  const ids = [...new Set(rows.map((row) => row[key]).filter(Boolean))];
  if (ids.length === 0) return new Set();
  const [users] = await conn.query("SELECT id FROM users WHERE id IN (?)", [ids]);
  return new Set(users.map((user) => user.id));
}

function nullInvalidUserIds(rows, validIds, key = "caller_id") {
  return rows.map((row) => ({
    ...row,
    [key]: row[key] && validIds.has(row[key]) ? row[key] : null
  }));
}

async function deleteMissingRows(conn, table, ids) {
  if (ids.length > 0) {
    await conn.query(`DELETE FROM ${table} WHERE id NOT IN (?)`, [ids]);
  } else {
    await conn.query(`DELETE FROM ${table}`);
  }
}

async function runMemoryDueDateMonitoring(source = "manual") {
  const checkedAt = new Date().toISOString();
  let scanned = 0;
  let created = 0;
  let updated = 0;
  const clientsById = new Map(memoryClients.map((client) => [client.id, client]));
  const vehiclesByReg = new Map(memoryVehicles.map((vehicle) => [String(vehicle.reg_no || "").replace(/\W/g, "").toLowerCase(), vehicle]));
  const existingIds = new Set(memoryDues.map((task) => task.id));
  const existingKeys = new Set(memoryDues.map(dueTaskKey));
  const candidates = [];

  for (const vehicle of memoryVehicles) {
    const client = clientsById.get(vehicle.client_id);
    candidates.push(buildDueCandidate({ clientId: vehicle.client_id, vehicleId: vehicle.id, type: "Insurance", date: vehicle.insurance_expiry, callerId: client?.caller_id, windowKey: "insuranceWindowDays" }));
    candidates.push(buildDueCandidate({ clientId: vehicle.client_id, vehicleId: vehicle.id, type: "Permit", date: vehicle.permit_expiry, callerId: client?.caller_id, windowKey: "permitWindowDays" }));
    candidates.push(buildDueCandidate({ clientId: vehicle.client_id, vehicleId: vehicle.id, type: "Permit", date: vehicle.national_permit_expiry, callerId: client?.caller_id, windowKey: "nationalPermitWindowDays" }));
    candidates.push(buildDueCandidate({ clientId: vehicle.client_id, vehicleId: vehicle.id, type: "PUC", date: vehicle.puc_expiry, callerId: client?.caller_id, windowKey: "pucWindowDays" }));
    candidates.push(buildDueCandidate({ clientId: vehicle.client_id, vehicleId: vehicle.id, type: "Fitness", date: vehicle.fitness_expiry, callerId: client?.caller_id, windowKey: "fitnessWindowDays" }));
    scanned += 5;
  }

  for (const item of memoryClientImports) {
    const client = clientsById.get(item.client_id);
    const rows = Array.isArray(item.rows) ? item.rows : [];
    for (const row of rows) {
      const vehicle = vehiclesByReg.get(String(row.regNo || "").replace(/\W/g, "").toLowerCase());
      candidates.push(...importRowDueCandidates(row, vehicle, client));
      scanned += 5;
    }
  }

  for (const candidate of candidates.filter(Boolean)) {
    const key = dueTaskKey(candidate);
    if (existingIds.has(candidate.id) || existingKeys.has(key)) continue;
    memoryDues.push(candidate);
    existingIds.add(candidate.id);
    existingKeys.add(key);
    created += 1;
  }

  replaceMemoryCollection(memoryDues, deduplicateDueTasks(memoryDues));
  const today = parseDueDate(new Date());
  const autoPaidByVehicle = new Map();
  for (const task of memoryDues) {
    if (task.type !== "EMI" || ["Closed", "Proof Pending", "Verification Pending", "Auto Paid", "Paid"].includes(task.status)) continue;
    const dueDate = parseDueDate(task.due_date);
    if (!today || !dueDate || dueDate > today) continue;
    task.status = "Auto Paid";
    task.priority = "Low";
    autoPaidByVehicle.set(task.vehicle_id, (autoPaidByVehicle.get(task.vehicle_id) || 0) + 1);
    updated += 1;
  }
  for (const [vehicleId, autoPaidCount] of autoPaidByVehicle) {
    const vehicle = memoryVehicles.find((item) => item.id === vehicleId);
    if (!vehicle) continue;
    let schedule = vehicle.emi_schedule_json || [];
    if (typeof schedule === "string") {
      try { schedule = JSON.parse(schedule || "[]"); } catch { schedule = []; }
    }
    let schedulePaidCount = 0;
    if (Array.isArray(schedule)) {
      schedule = schedule.map((entry) => {
        const entryDate = parseDueDate(entry?.dueDate);
        if (!entryDate || entryDate > today || entry.status === "Paid") return entry;
        schedulePaidCount += 1;
        return { ...entry, status: "Paid", autoPaid: true, paidAt: entry.paidAt || formatDateOnly(entryDate) };
      });
    }
    vehicle.emi_schedule_json = JSON.stringify(schedule);
    vehicle.paid_emi = Math.min(Number(vehicle.tenure || 0) || 360, Math.max(Number(vehicle.paid_emi || 0) + autoPaidCount, schedulePaidCount));
  }

  for (const task of memoryDues) {
    if (["Closed", "Proof Pending", "Verification Pending", "Auto Paid", "Paid"].includes(task.status)) continue;
    const days = daysUntil(task.due_date);
    if (days === null) continue;
    const nextStatus = dueStatusForDays(days);
    const nextPriority = duePriorityForDays(days);
    if (task.status !== nextStatus || task.priority !== nextPriority) {
      task.status = nextStatus;
      task.priority = nextPriority;
      updated += 1;
    }
  }

  lastDueMonitorResult = { ok: true, mode: "memory", source, checkedAt, created, updated, scanned, windowDays: currentReminderSettings().windowDays, error: "" };
  return lastDueMonitorResult;
}

async function runMysqlDueDateMonitoring(source = "manual") {
  const checkedAt = new Date().toISOString();
  await ensureClientsEmailColumn();
  await ensureClientImportsTable();
  const [vehicles] = await pool.query(
    `SELECT v.*, c.caller_id
     FROM vehicles v
     LEFT JOIN clients c ON c.id = v.client_id`
  );
  const [imports] = await pool.query("SELECT * FROM client_imports");
  const [existingDueRows] = await pool.query("SELECT id, client_id, vehicle_id, type, amount, due_date, status, caller_id, priority FROM due_tasks");
  const existingIds = new Set(existingDueRows.map((task) => task.id));
  const existingKeys = new Set(existingDueRows.map(dueTaskKey));
  const vehiclesByReg = new Map(vehicles.map((vehicle) => [String(vehicle.reg_no || "").replace(/\W/g, "").toLowerCase(), vehicle]));
  const clientsById = new Map(vehicles.map((vehicle) => [vehicle.client_id, { id: vehicle.client_id, caller_id: vehicle.caller_id }]));
  const candidates = [];
  let scanned = 0;
  let created = 0;
  let updated = 0;

  for (const vehicle of vehicles) {
    candidates.push(buildDueCandidate({ clientId: vehicle.client_id, vehicleId: vehicle.id, type: "Insurance", date: vehicle.insurance_expiry, callerId: vehicle.caller_id, windowKey: "insuranceWindowDays" }));
    candidates.push(buildDueCandidate({ clientId: vehicle.client_id, vehicleId: vehicle.id, type: "Permit", date: vehicle.permit_expiry, callerId: vehicle.caller_id, windowKey: "permitWindowDays" }));
    candidates.push(buildDueCandidate({ clientId: vehicle.client_id, vehicleId: vehicle.id, type: "Permit", date: vehicle.national_permit_expiry, callerId: vehicle.caller_id, windowKey: "nationalPermitWindowDays" }));
    candidates.push(buildDueCandidate({ clientId: vehicle.client_id, vehicleId: vehicle.id, type: "PUC", date: vehicle.puc_expiry, callerId: vehicle.caller_id, windowKey: "pucWindowDays" }));
    candidates.push(buildDueCandidate({ clientId: vehicle.client_id, vehicleId: vehicle.id, type: "Fitness", date: vehicle.fitness_expiry, callerId: vehicle.caller_id, windowKey: "fitnessWindowDays" }));
    scanned += 5;
  }

  for (const item of imports) {
    let rows = item.rows_json || [];
    if (typeof rows === "string") {
      try {
        rows = JSON.parse(rows || "[]");
      } catch (error) {
        rows = [];
      }
    }
    for (const row of Array.isArray(rows) ? rows : []) {
      const vehicle = vehiclesByReg.get(String(row.regNo || "").replace(/\W/g, "").toLowerCase());
      candidates.push(...importRowDueCandidates(row, vehicle, clientsById.get(item.client_id)));
      scanned += 5;
    }
  }

  for (const candidate of candidates.filter(Boolean)) {
    const key = dueTaskKey(candidate);
    if (existingIds.has(candidate.id) || existingKeys.has(key)) continue;
    await pool.query(
      `INSERT INTO due_tasks (id, client_id, vehicle_id, type, amount, due_date, status, caller_id, priority)
       VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
      [candidate.id, candidate.client_id, candidate.vehicle_id, candidate.type, candidate.amount, candidate.due_date, candidate.status, candidate.caller_id, candidate.priority]
    );
    existingIds.add(candidate.id);
    existingKeys.add(key);
    created += 1;
  }

  // Automatically count EMI installments once their due date arrives. Keep
  // the task as `Auto Paid` (instead of Closed) so the customer can still
  // upload payment proof and Admin can verify it later.
  const today = parseDueDate(new Date());
  const allDueRows = deduplicateDueTasks([...existingDueRows, ...candidates.filter(Boolean)]);
  const vehiclesById = new Map(vehicles.map((vehicle) => [vehicle.id, vehicle]));
  const autoPaidByVehicle = new Map();
  for (const task of allDueRows) {
    if (task.type !== "EMI" || ["Closed", "Proof Pending", "Verification Pending", "Auto Paid", "Paid"].includes(task.status)) continue;
    const dueDate = parseDueDate(task.due_date);
    if (!today || !dueDate || dueDate > today) continue;
    await pool.query("UPDATE due_tasks SET status = 'Auto Paid', priority = 'Low' WHERE id = ? AND status IN ('Due', 'Overdue')", [task.id]);
    const vehicle = vehiclesById.get(task.vehicle_id);
    if (vehicle) autoPaidByVehicle.set(vehicle.id, (autoPaidByVehicle.get(vehicle.id) || 0) + 1);
    updated += 1;
  }
  for (const [vehicleId, autoPaidCount] of autoPaidByVehicle) {
    const vehicle = vehiclesById.get(vehicleId);
    if (!vehicle) continue;
    let schedule = vehicle.emi_schedule_json || [];
    if (typeof schedule === "string") {
      try { schedule = JSON.parse(schedule || "[]"); } catch { schedule = []; }
    }
    let history = vehicle.emi_history_json || [];
    if (typeof history === "string") {
      try { history = JSON.parse(history || "[]"); } catch { history = []; }
    }
    let schedulePaidCount = 0;
    if (Array.isArray(schedule)) {
      schedule = schedule.map((entry) => {
        const entryDate = parseDueDate(entry?.dueDate);
        if (!entryDate || entryDate > today || entry.status === "Paid") return entry;
        schedulePaidCount += 1;
        const installment = Number(entry.installment || schedulePaidCount);
        if (!history.some((item) => Number(item.installment) === installment)) {
          history.push({ installment, amount: Number(entry.amount || vehicle.emi_amount || 0), paidOn: formatDateOnly(entryDate), reference: `AUTO-EMI-${String(installment).padStart(3, "0")}`, status: "Auto Paid" });
        }
        return { ...entry, status: "Paid", autoPaid: true, paidAt: entry.paidAt || formatDateOnly(entryDate) };
      });
    }
    const currentPaid = Number(vehicle.paid_emi || 0);
    const maxPaid = Number(vehicle.tenure || 0) || 360;
    const nextPaid = Math.min(maxPaid, Math.max(currentPaid + autoPaidCount, schedulePaidCount));
    await pool.query(
      "UPDATE vehicles SET paid_emi = ?, emi_schedule_json = ?, emi_history_json = ? WHERE id = ?",
      [nextPaid, JSON.stringify(schedule), JSON.stringify(history), vehicleId]
    );
  }

  for (const task of existingDueRows) {
    if (["Closed", "Proof Pending", "Verification Pending", "Auto Paid", "Paid"].includes(task.status)) continue;
    const days = daysUntil(task.due_date);
    if (days === null) continue;
    const nextStatus = dueStatusForDays(days);
    const nextPriority = duePriorityForDays(days);
    if (task.status !== nextStatus || task.priority !== nextPriority) {
      await pool.query("UPDATE due_tasks SET status = ?, priority = ? WHERE id = ?", [nextStatus, nextPriority, task.id]);
      updated += 1;
    }
  }

  lastDueMonitorResult = { ok: true, mode: "mysql", source, checkedAt, created, updated, scanned, windowDays: currentReminderSettings().windowDays, error: "" };
  return lastDueMonitorResult;
}

async function runDueDateMonitoring(source = "manual") {
  await pingDb();
  try {
    const result = dbAvailable
      ? await runMysqlDueDateMonitoring(source)
      : await runMemoryDueDateMonitoring(source);
    console.log(`[due-monitor] ${source}: created=${result.created}, updated=${result.updated}, scanned=${result.scanned}`);
    const assignment = await runCallerAssignment("due-monitor", CALLER_ASSIGNMENT_MODE);
    if (Number(result.created || 0) > 0 || Number(result.updated || 0) > 0 || Number(assignment?.assigned || 0) > 0) {
      notifyRealtime("due-monitor");
    }
    return result;
  } catch (error) {
    lastDueMonitorResult = { ...lastDueMonitorResult, ok: false, source, checkedAt: new Date().toISOString(), error: error?.message || String(error) };
    console.error("[due-monitor] failed:", lastDueMonitorResult.error);
    throw error;
  }
}

function isAssignableDue(task) {
  return task && !task.caller_id && !["Closed", "Proof Pending", "Verification Pending"].includes(task.status);
}

function hashString(value) {
  return String(value || "").split("").reduce((sum, char) => sum + char.charCodeAt(0), 0);
}

function chooseCallerForTask(task, client, callers, loadByCaller, mode) {
  if (!callers.length) return null;
  const validPermanent = client?.caller_id && callers.some((caller) => caller.id === client.caller_id);
  if (mode === "permanent-client" && validPermanent) return client.caller_id;
  if (mode === "location-wise") {
    return callers[hashString(client?.city || client?.name || task.client_id) % callers.length].id;
  }
  if (mode === "category-wise") {
    return callers[hashString(task.type) % callers.length].id;
  }
  const sorted = [...callers].sort((first, second) => {
    const loadDiff = (loadByCaller.get(first.id) || 0) - (loadByCaller.get(second.id) || 0);
    return loadDiff || String(first.id).localeCompare(String(second.id));
  });
  return sorted[0].id;
}

function normalizeAssignmentMode(mode) {
  return ["permanent-client", "round-robin", "location-wise", "category-wise"].includes(mode)
    ? mode
    : CALLER_ASSIGNMENT_MODE;
}

async function runMemoryCallerAssignment(source = "manual", requestedMode = CALLER_ASSIGNMENT_MODE) {
  const checkedAt = new Date().toISOString();
  const mode = normalizeAssignmentMode(requestedMode);
  const callers = memoryUsers.filter((user) => user.role === "Caller");
  const loadByCaller = new Map(callers.map((caller) => [caller.id, memoryDues.filter((task) => task.caller_id === caller.id && task.status !== "Closed").length]));
  let assigned = 0;
  let skipped = 0;

  for (const task of memoryDues) {
    if (!isAssignableDue(task)) {
      skipped += 1;
      continue;
    }
    const client = memoryClients.find((item) => item.id === task.client_id);
    const callerId = chooseCallerForTask(task, client, callers, loadByCaller, mode);
    if (!callerId) {
      skipped += 1;
      continue;
    }
    task.caller_id = callerId;
    if (mode === "permanent-client" && client && !client.caller_id) client.caller_id = callerId;
    loadByCaller.set(callerId, (loadByCaller.get(callerId) || 0) + 1);
    assigned += 1;
  }

  lastCallerAssignmentResult = { ok: true, mode, source, checkedAt, assigned, skipped, callers: callers.length, error: "" };
  return lastCallerAssignmentResult;
}

async function runMysqlCallerAssignment(source = "manual", requestedMode = CALLER_ASSIGNMENT_MODE) {
  const checkedAt = new Date().toISOString();
  const mode = normalizeAssignmentMode(requestedMode);
  const [callers] = await pool.query("SELECT id, name FROM users WHERE role = 'Caller' ORDER BY id");
  const [tasks] = await pool.query("SELECT * FROM due_tasks ORDER BY due_date IS NULL, due_date, created_at");
  const [clients] = await pool.query("SELECT * FROM clients");
  const clientsById = new Map(clients.map((client) => [client.id, client]));
  const loadByCaller = new Map(callers.map((caller) => [caller.id, tasks.filter((task) => task.caller_id === caller.id && task.status !== "Closed").length]));
  let assigned = 0;
  let skipped = 0;

  for (const task of tasks) {
    if (!isAssignableDue(task)) {
      skipped += 1;
      continue;
    }
    const client = clientsById.get(task.client_id);
    const callerId = chooseCallerForTask(task, client, callers, loadByCaller, mode);
    if (!callerId) {
      skipped += 1;
      continue;
    }
    await pool.query("UPDATE due_tasks SET caller_id = ? WHERE id = ?", [callerId, task.id]);
    if (mode === "permanent-client" && client && !client.caller_id) {
      await pool.query("UPDATE clients SET caller_id = ? WHERE id = ?", [callerId, client.id]);
      client.caller_id = callerId;
    }
    loadByCaller.set(callerId, (loadByCaller.get(callerId) || 0) + 1);
    assigned += 1;
  }

  lastCallerAssignmentResult = { ok: true, mode, source, checkedAt, assigned, skipped, callers: callers.length, error: "" };
  return lastCallerAssignmentResult;
}

async function runCallerAssignment(source = "manual", requestedMode = CALLER_ASSIGNMENT_MODE) {
  await pingDb();
  try {
    const result = dbAvailable
      ? await runMysqlCallerAssignment(source, requestedMode)
      : await runMemoryCallerAssignment(source, requestedMode);
    console.log(`[caller-assignment] ${source}: mode=${result.mode}, assigned=${result.assigned}, skipped=${result.skipped}, callers=${result.callers}`);
    return result;
  } catch (error) {
    lastCallerAssignmentResult = { ...lastCallerAssignmentResult, ok: false, source, checkedAt: new Date().toISOString(), error: error?.message || String(error) };
    console.error("[caller-assignment] failed:", lastCallerAssignmentResult.error);
    throw error;
  }
}

async function ensureCustomerUserForClient(client, conn = null) {
  if (!client?.email) return;
  const commonPassword = await getCommonPassword();
  const userId = client.id?.startsWith("c-") ? `u-${client.id.slice(2)}` : `u-${Date.now()}`;
  if (!dbAvailable) {
    const existing = memoryUsers.find((user) => user.email === client.email);
    if (existing) {
      existing.name = client.name;
      existing.role = existing.role || "Customer";
      return;
    }
    memoryUsers.push({
      id: userId,
      name: client.name,
      role: "Customer",
      email: client.email,
      password_hash: commonPassword
    });
    return;
  }
  const query = conn ? conn.query.bind(conn) : pool.query.bind(pool);
  await query(
    `INSERT INTO users (id, name, role, email, password_hash)
     VALUES (?, ?, 'Customer', ?, ?)
     ON DUPLICATE KEY UPDATE
       name = VALUES(name),
       role = VALUES(role),
       email = VALUES(email)`,
    [userId, client.name, client.email, commonPassword]
  );
}

async function pingDb() {
  try {
    await pool.query("SELECT 1");
    dbAvailable = true;
    await ensureSchemaReady();
    lastDbError = "";
  } catch (error) {
    dbAvailable = false;
    lastDbError = error?.message || String(error);
  }
}
pingDb();

async function ensureSchemaReady() {
  if (schemaReady) return;
  if (!schemaPromise) {
    schemaPromise = ensureCoreTables()
      .then(() => {
        schemaReady = true;
      })
      .finally(() => {
        schemaPromise = null;
      });
  }
  await schemaPromise;
}

async function ensureCoreTables() {
  await pool.query(
    `CREATE TABLE IF NOT EXISTS users (
      id VARCHAR(32) PRIMARY KEY,
      name VARCHAR(120) NOT NULL,
      role ENUM('Admin','Owner','Caller','Customer') NOT NULL DEFAULT 'Owner',
      email VARCHAR(160),
      password_hash VARCHAR(255),
      created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    )`
  );
  await pool.query(
    `CREATE TABLE IF NOT EXISTS clients (
      id VARCHAR(32) PRIMARY KEY,
      name VARCHAR(160) NOT NULL,
      email VARCHAR(160),
      city VARCHAR(80),
      phone VARCHAR(24),
      caller_id VARCHAR(32),
      created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    )`
  );
  await pool.query(
    `CREATE TABLE IF NOT EXISTS vehicles (
      id VARCHAR(48) PRIMARY KEY,
      client_id VARCHAR(32) NOT NULL,
      type VARCHAR(24) DEFAULT 'Truck',
      reg_no VARCHAR(24),
      make VARCHAR(48),
      model VARCHAR(64),
      year INT,
      km INT DEFAULT 0,
      principal DECIMAL(14,2) DEFAULT 0,
      overdue DECIMAL(12,2) DEFAULT 0,
      penalty DECIMAL(12,2) DEFAULT 0,
      foreclosure DECIMAL(12,2) DEFAULT 0,
      insurance_expiry DATE,
      permit_expiry DATE,
      status VARCHAR(32) DEFAULT 'Active',
      created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
      FOREIGN KEY (client_id) REFERENCES clients(id) ON DELETE CASCADE
    )`
  );
  await ensureVehicleFinanceColumns();
  await pool.query(
    `CREATE TABLE IF NOT EXISTS due_tasks (
      id VARCHAR(48) PRIMARY KEY,
      client_id VARCHAR(32) NOT NULL,
      vehicle_id VARCHAR(48),
      type VARCHAR(32) DEFAULT 'EMI',
      amount DECIMAL(12,2) DEFAULT 0,
      due_date DATE,
      status VARCHAR(32) DEFAULT 'Due',
      caller_id VARCHAR(32),
      priority VARCHAR(16) DEFAULT 'Medium',
      created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
      FOREIGN KEY (client_id) REFERENCES clients(id) ON DELETE CASCADE,
      FOREIGN KEY (vehicle_id) REFERENCES vehicles(id) ON DELETE SET NULL
    )`
  );
  await pool.query(
    `CREATE TABLE IF NOT EXISTS listings (
      id VARCHAR(48) PRIMARY KEY,
      vehicle_id VARCHAR(48) NOT NULL,
      title VARCHAR(200),
      price DECIMAL(14,2) DEFAULT 0,
      location VARCHAR(80),
      status VARCHAR(32) DEFAULT 'Submitted',
      condition_note VARCHAR(64) DEFAULT 'Good',
      photos_json JSON,
      created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
      FOREIGN KEY (vehicle_id) REFERENCES vehicles(id) ON DELETE CASCADE
    )`
  );
  try {
    await pool.query("ALTER TABLE listings ADD COLUMN photos_json JSON NULL AFTER condition_note");
  } catch (error) {
    const message = String(error?.message || "").toLowerCase();
    if (!message.includes("duplicate column")) throw error;
  }
  await pool.query(
    `CREATE TABLE IF NOT EXISTS caller_activities (
      id VARCHAR(48) PRIMARY KEY,
      task_id VARCHAR(48) NOT NULL,
      caller_id VARCHAR(32),
      outcome VARCHAR(80),
      notes TEXT,
      expected_amount VARCHAR(80),
      next_follow_up VARCHAR(64),
      channel VARCHAR(32) DEFAULT 'Call',
      occurred_at VARCHAR(64),
      FOREIGN KEY (task_id) REFERENCES due_tasks(id) ON DELETE CASCADE
    )`
  );
  await pool.query(
    `CREATE TABLE IF NOT EXISTS audit_logs (
      id VARCHAR(48) PRIMARY KEY,
      module VARCHAR(48),
      action VARCHAR(64),
      record VARCHAR(120),
      old_value VARCHAR(255),
      new_value VARCHAR(255),
      remark TEXT,
      event_at VARCHAR(64)
    )`
  );
  await pool.query(
    `CREATE TABLE IF NOT EXISTS import_rows (
      id INT AUTO_INCREMENT PRIMARY KEY,
      row_no INT,
      reg_no VARCHAR(24),
      asset_type VARCHAR(24),
      client_name VARCHAR(160),
      loan_account VARCHAR(64),
      lender VARCHAR(80),
      status VARCHAR(32),
      issue VARCHAR(255)
    )`
  );
  await pool.query(
    `CREATE TABLE IF NOT EXISTS settings (
      setting_key VARCHAR(120) PRIMARY KEY,
      setting_value TEXT,
      updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
    )`
  );
  await ensureSubscriptionTables();
  await ensureClientsEmailColumn();
  await ensureUsersMobileColumn();
  await ensureClientImportsTable();
  await ensureDocumentsTable();
  await ensureVerificationItemsTable();
  await ensureSaleClosingsTable();
  await ensureMarketplaceThreadsTable();
  await ensureWhatsAppMessagesTable();
  await loadReminderSettingsFromDatabase();
  await ensureAdminUser();
}

async function ensureSubscriptionTables() {
  await pool.query(
    `CREATE TABLE IF NOT EXISTS subscription_plans (
      id VARCHAR(64) PRIMARY KEY,
      name VARCHAR(160) NOT NULL,
      price DECIMAL(14,2) DEFAULT 0,
      billing_cycle VARCHAR(32) DEFAULT 'Monthly',
      included_vehicles INT DEFAULT 0,
      extra_vehicle_price DECIMAL(14,2) DEFAULT 0,
      pricing_tiers_json LONGTEXT,
      description TEXT,
      features_json LONGTEXT,
      created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
      updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
    )`
  );
  await ensureSubscriptionPlanColumns();
  await pool.query(
    `CREATE TABLE IF NOT EXISTS subscription_subscribers (
      id VARCHAR(64) PRIMARY KEY,
      customer_id VARCHAR(32) NOT NULL,
      plan_id VARCHAR(64) NOT NULL,
      start_date DATE NOT NULL,
      end_date DATE NOT NULL,
      created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
      updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
      INDEX idx_subscription_subscribers_customer (customer_id),
      INDEX idx_subscription_subscribers_plan (plan_id),
      FOREIGN KEY (customer_id) REFERENCES clients(id) ON DELETE CASCADE
    )`
  );
  await pool.query(
    `CREATE TABLE IF NOT EXISTS subscription_payments (
      payment_id VARCHAR(64) PRIMARY KEY,
      order_id VARCHAR(64) NOT NULL,
      customer_id VARCHAR(32) NOT NULL,
      plan_id VARCHAR(64) NOT NULL,
      status VARCHAR(24) NOT NULL DEFAULT 'processed',
      source VARCHAR(24) NOT NULL DEFAULT 'checkout',
      payload_json LONGTEXT,
      created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
      INDEX idx_subscription_payments_order (order_id),
      INDEX idx_subscription_payments_customer (customer_id)
    )`
  );
  await pool.query(
    `CREATE TABLE IF NOT EXISTS subscription_payment_links (
      payment_link_id VARCHAR(64) PRIMARY KEY,
      customer_id VARCHAR(32) NOT NULL,
      plan_id VARCHAR(64) NOT NULL,
      amount INT NOT NULL,
      status VARCHAR(24) NOT NULL DEFAULT 'created',
      short_url VARCHAR(255),
      payload_json LONGTEXT,
      created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
      updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
      INDEX idx_subscription_payment_links_customer (customer_id),
      INDEX idx_subscription_payment_links_status (status)
    )`
  );
}

async function ensureSubscriptionPlanColumns() {
  const [rows] = await pool.query(
    `SELECT COLUMN_NAME
     FROM INFORMATION_SCHEMA.COLUMNS
     WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'subscription_plans'`
  );
  const existingColumns = new Set(rows.map((row) => String(row.COLUMN_NAME).toLowerCase()));
  const planColumns = [
    ["included_vehicles", "INT DEFAULT 0"],
    ["extra_vehicle_price", "DECIMAL(14,2) DEFAULT 0"],
    ["pricing_tiers_json", "LONGTEXT NULL"],
    ["description", "TEXT NULL"],
    ["features_json", "LONGTEXT NULL"]
  ];
  for (const [name, definition] of planColumns) {
    if (existingColumns.has(name)) continue;
    try {
      await pool.query(`ALTER TABLE subscription_plans ADD COLUMN ${name} ${definition}`);
      existingColumns.add(name);
    } catch (error) {
      // Some managed MySQL users can read/write rows but cannot ALTER tables.
      // Keep the API alive; write routes below use the columns that exist.
      console.warn(`[subscription-schema] Could not add ${name}: ${error?.message || error}`);
    }
  }
  return existingColumns;
}

async function ensureVehicleFinanceColumns(conn = null) {
  const query = conn ? conn.query.bind(conn) : pool.query.bind(pool);
  const columns = [
    ["loan_id", "VARCHAR(80) NULL"],
    ["loan_account", "VARCHAR(80) NULL"],
    ["financier", "VARCHAR(120) NULL"],
    ["loan_amount", "DECIMAL(14,2) DEFAULT 0"],
    ["emi_amount", "DECIMAL(14,2) DEFAULT 0"],
    ["interest_rate", "DECIMAL(8,4) DEFAULT 0"],
    ["tenure", "INT DEFAULT 0"],
    ["paid_emi", "INT DEFAULT 0"],
    ["emi_start", "DATE NULL"],
    ["emi_end", "DATE NULL"],
    ["emi_schedule_json", "LONGTEXT NULL"],
    ["emi_history_json", "LONGTEXT NULL"],
    ["insurance_company", "VARCHAR(160) NULL"],
    ["insurance_policy_no", "VARCHAR(100) NULL"],
    ["insurance_start", "DATE NULL"],
    ["insurance_history_json", "LONGTEXT NULL"],
    ["permit_no", "VARCHAR(100) NULL"],
    ["permit_issue", "DATE NULL"],
    ["permit_type", "VARCHAR(120) NULL"],
    ["national_permit_expiry", "DATE NULL"],
    ["puc_no", "VARCHAR(100) NULL"],
    ["puc_expiry", "DATE NULL"],
    ["fitness_expiry", "DATE NULL"],
    ["compliance_history_json", "LONGTEXT NULL"],
    ["combination_id", "VARCHAR(80) NULL"],
    ["sold_date", "DATE NULL"]
  ];
  for (const [name, definition] of columns) {
    try {
      await query(`ALTER TABLE vehicles ADD COLUMN ${name} ${definition}`);
    } catch (error) {
      const message = String(error?.message || "").toLowerCase();
      if (!message.includes("duplicate column")) throw error;
    }
  }
}

async function ensureUsersMobileColumn(conn = null) {
  if (!dbAvailable) return;
  if (usersMobileReady) return;
  if (!conn && usersMobilePromise) return usersMobilePromise;
  if (!conn) {
    usersMobilePromise = ensureUsersMobileColumn(pool)
      .finally(() => {
        usersMobilePromise = null;
      });
    return usersMobilePromise;
  }
  const query = conn ? conn.query.bind(conn) : pool.query.bind(pool);
  try {
    await query("ALTER TABLE users ADD COLUMN mobile VARCHAR(24) NULL AFTER email");
    usersMobileReady = true;
  } catch (error) {
    const message = String(error?.message || "").toLowerCase();
    if (!message.includes("duplicate column")) throw error;
    usersMobileReady = true;
    // Existing deployments may have mobile as NOT NULL without default; relax it.
    try {
      await query("ALTER TABLE users MODIFY mobile VARCHAR(24) NULL");
    } catch (modifyError) {
      const modifyMessage = String(modifyError?.message || "").toLowerCase();
      if (!modifyMessage.includes("unknown column") && !modifyMessage.includes("duplicate column")) throw modifyError;
    }
  }
}

async function ensureAdminUser() {
  const adminEmail = String(process.env.ADMIN_EMAIL || "admin@kuber.local").trim().toLowerCase();
  const adminPassword = String(process.env.ADMIN_PASSWORD || "admin123");
  await pool.query(
    `INSERT INTO users (id, name, role, email, password_hash)
     VALUES ('u-admin', 'Admin', 'Admin', ?, ?)
     ON DUPLICATE KEY UPDATE id = id`,
    [adminEmail, adminPassword]
  );
}

async function ensureClientImportsTable(conn = null) {
  if (!dbAvailable) return;
  if (clientImportsReady) return;
  if (!conn && clientImportsPromise) return clientImportsPromise;
  if (!conn) {
    clientImportsPromise = ensureClientImportsTable(pool)
      .finally(() => {
        clientImportsPromise = null;
      });
    return clientImportsPromise;
  }
  const query = conn ? conn.query.bind(conn) : pool.query.bind(pool);
  await query(
    `CREATE TABLE IF NOT EXISTS client_imports (
      id VARCHAR(64) PRIMARY KEY,
      client_id VARCHAR(32) NOT NULL,
      file_name VARCHAR(255),
      imported_at VARCHAR(64),
      rows_json JSON,
      created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
      FOREIGN KEY (client_id) REFERENCES clients(id) ON DELETE CASCADE
    )`
  );
  const columns = [
    ["file_name", "ALTER TABLE client_imports ADD COLUMN file_name VARCHAR(255) NULL AFTER client_id"],
    ["imported_at", "ALTER TABLE client_imports ADD COLUMN imported_at VARCHAR(64) NULL AFTER file_name"],
    ["rows_json", "ALTER TABLE client_imports ADD COLUMN rows_json JSON NULL AFTER imported_at"]
  ];
  for (const [name, statement] of columns) {
    try {
      await query(statement);
    } catch (error) {
      const message = String(error?.message || "").toLowerCase();
      if (!message.includes("duplicate column")) throw error;
    }
  }
  // Older databases used a much shorter primary-key column here. Manual
  // entries use generated IDs, so widen the existing column as part of the
  // normal schema check instead of failing the whole sync transaction.
  await query("ALTER TABLE client_imports MODIFY COLUMN id VARCHAR(64) NOT NULL");
  clientImportsReady = true;
}

async function ensureDocumentsTable(conn = null) {
  if (!dbAvailable) return;
  if (documentsReady) return;
  if (!conn && documentsPromise) return documentsPromise;
  if (!conn) {
    documentsPromise = ensureDocumentsTable(pool)
      .finally(() => {
        documentsPromise = null;
      });
    return documentsPromise;
  }
  const query = conn ? conn.query.bind(conn) : pool.query.bind(pool);
  await query(
    `CREATE TABLE IF NOT EXISTS documents (
      id VARCHAR(64) PRIMARY KEY,
      client_id VARCHAR(32),
      vehicle_id VARCHAR(48),
      task_id VARCHAR(48),
      type VARCHAR(64),
      file_name VARCHAR(255),
      mime_type VARCHAR(120),
      size_bytes INT DEFAULT 0,
      data_url LONGTEXT,
      uploaded_by VARCHAR(120),
      uploaded_at VARCHAR(64),
      note TEXT,
      created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
      INDEX idx_documents_client (client_id),
      INDEX idx_documents_vehicle (vehicle_id),
      INDEX idx_documents_task (task_id)
    )`
  );
  documentsReady = true;
}

async function ensureVerificationItemsTable(conn = null) {
  if (!dbAvailable) return;
  if (verificationItemsReady) return;
  if (!conn && verificationItemsPromise) return verificationItemsPromise;
  if (!conn) {
    verificationItemsPromise = ensureVerificationItemsTable(pool)
      .finally(() => {
        verificationItemsPromise = null;
      });
    return verificationItemsPromise;
  }
  const query = conn ? conn.query.bind(conn) : pool.query.bind(pool);
  await query(
    `CREATE TABLE IF NOT EXISTS verification_items (
      id VARCHAR(64) PRIMARY KEY,
      task_id VARCHAR(48) NOT NULL,
      submitted_by VARCHAR(120),
      submitted_at VARCHAR(64),
      proof_type VARCHAR(64),
      details_json JSON,
      audit_json JSON,
      created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
      INDEX idx_verification_items_task (task_id),
      FOREIGN KEY (task_id) REFERENCES due_tasks(id) ON DELETE CASCADE
    )`
  );
  // Older deployments used `details` and `audit`; keep them readable while migrating
  // to the explicit JSON column names used by the current API.
  const [existingColumns] = await query("SHOW COLUMNS FROM verification_items");
  const columnNames = new Set(existingColumns.map((column) => column.Field));
  const migrations = [
    ["details_json", "ALTER TABLE verification_items ADD COLUMN details_json JSON NULL"],
    ["audit_json", "ALTER TABLE verification_items ADD COLUMN audit_json JSON NULL"]
  ];
  for (const [name, statement] of migrations) {
    if (columnNames.has(name)) continue;
    await query(statement);
    columnNames.add(name);
  }
  if (columnNames.has("details")) {
    await query("UPDATE verification_items SET details_json = details WHERE details_json IS NULL AND details IS NOT NULL");
  }
  if (columnNames.has("audit")) {
    await query("UPDATE verification_items SET audit_json = audit WHERE audit_json IS NULL AND audit IS NOT NULL");
  }
  verificationItemsReady = true;
}

async function ensureSaleClosingsTable(conn = null) {
  if (!dbAvailable) return;
  if (saleClosingsReady) return;
  if (!conn && saleClosingsPromise) return saleClosingsPromise;
  if (!conn) {
    saleClosingsPromise = ensureSaleClosingsTable(pool)
      .finally(() => {
        saleClosingsPromise = null;
      });
    return saleClosingsPromise;
  }
  const query = conn ? conn.query.bind(conn) : pool.query.bind(pool);
  await query(
    `CREATE TABLE IF NOT EXISTS sale_closings (
      id VARCHAR(64) PRIMARY KEY,
      listing_id VARCHAR(48) NOT NULL,
      vehicle_id VARCHAR(48) NOT NULL,
      client_id VARCHAR(32) NOT NULL,
      estimated_amount DECIMAL(14,2) DEFAULT 0,
      bank_confirmed_amount DECIMAL(14,2) DEFAULT 0,
      foreclosure_json JSON,
      bank_noc_json JSON,
      ownership_transfer_json JSON,
      sold_date DATE NULL,
      buyer_name VARCHAR(255) DEFAULT '',
      sold_type VARCHAR(64) DEFAULT '',
      status VARCHAR(32) DEFAULT 'Estimated',
      updated_at VARCHAR(64),
      created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
      INDEX idx_sale_closings_listing (listing_id),
      INDEX idx_sale_closings_client (client_id),
      FOREIGN KEY (listing_id) REFERENCES listings(id) ON DELETE CASCADE,
      FOREIGN KEY (vehicle_id) REFERENCES vehicles(id) ON DELETE CASCADE
    )`
  );
  const [columns] = await query("SHOW COLUMNS FROM sale_closings");
  const columnNames = new Set(columns.map((column) => column.Field));
  if (!columnNames.has("buyer_name")) await query("ALTER TABLE sale_closings ADD COLUMN buyer_name VARCHAR(255) DEFAULT ''");
  if (!columnNames.has("sold_type")) await query("ALTER TABLE sale_closings ADD COLUMN sold_type VARCHAR(64) DEFAULT ''");
  saleClosingsReady = true;
}

async function ensureMarketplaceInterestsTable(conn = null) {
  if (!dbAvailable) return;
  if (marketplaceInterestsReady) return;
  if (!conn && marketplaceInterestsPromise) return marketplaceInterestsPromise;
  if (!conn) {
    marketplaceInterestsPromise = ensureMarketplaceInterestsTable(pool)
      .finally(() => {
        marketplaceInterestsPromise = null;
      });
    return marketplaceInterestsPromise;
  }
  const query = conn.query.bind(conn);
  await query(
    `CREATE TABLE IF NOT EXISTS marketplace_interest_requests (
      id VARCHAR(64) PRIMARY KEY,
      listing_id VARCHAR(48) NOT NULL,
      vehicle_id VARCHAR(48) NOT NULL,
      requester_client_id VARCHAR(32) DEFAULT '',
      name VARCHAR(160) NOT NULL,
      phone VARCHAR(64) NOT NULL,
      email VARCHAR(190) NOT NULL,
      address TEXT NOT NULL,
      message TEXT NOT NULL,
      messages_json JSON,
      details_shared_at VARCHAR(64),
      created_at VARCHAR(64),
      INDEX idx_marketplace_interest_listing (listing_id),
      INDEX idx_marketplace_interest_client (requester_client_id),
      FOREIGN KEY (listing_id) REFERENCES listings(id) ON DELETE CASCADE,
      FOREIGN KEY (vehicle_id) REFERENCES vehicles(id) ON DELETE CASCADE
    )`
  );
  const [columns] = await query("SHOW COLUMNS FROM marketplace_interest_requests");
  const columnNames = new Set(columns.map((column) => column.Field));
  if (!columnNames.has("messages_json")) await query("ALTER TABLE marketplace_interest_requests ADD COLUMN messages_json JSON NULL");
  if (!columnNames.has("details_shared_at")) await query("ALTER TABLE marketplace_interest_requests ADD COLUMN details_shared_at VARCHAR(64) NULL");
  marketplaceInterestsReady = true;
}

async function ensureMarketplaceThreadsTable(conn = null) {
  if (!dbAvailable) return;
  if (marketplaceThreadsReady) return;
  if (!conn && marketplaceThreadsPromise) return marketplaceThreadsPromise;
  if (!conn) {
    marketplaceThreadsPromise = ensureMarketplaceThreadsTable(pool)
      .finally(() => {
        marketplaceThreadsPromise = null;
      });
    return marketplaceThreadsPromise;
  }
  const query = conn ? conn.query.bind(conn) : pool.query.bind(pool);
  await query(
    `CREATE TABLE IF NOT EXISTS marketplace_threads (
      id VARCHAR(64) PRIMARY KEY,
      listing_id VARCHAR(48) NOT NULL,
      buyer_client_id VARCHAR(32),
      seller_client_id VARCHAR(32),
      status VARCHAR(32) DEFAULT 'Interested',
      messages_json JSON,
      reported TINYINT(1) DEFAULT 0,
      blocked TINYINT(1) DEFAULT 0,
      updated_at VARCHAR(64),
      created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
      INDEX idx_marketplace_threads_listing (listing_id),
      INDEX idx_marketplace_threads_buyer (buyer_client_id),
      INDEX idx_marketplace_threads_seller (seller_client_id),
      FOREIGN KEY (listing_id) REFERENCES listings(id) ON DELETE CASCADE
    )`
  );
  marketplaceThreadsReady = true;
}

async function ensureWhatsAppMessagesTable(conn = null) {
  if (!dbAvailable) return;
  if (whatsappMessagesReady) return;
  if (!conn && whatsappMessagesPromise) return whatsappMessagesPromise;
  if (!conn) {
    whatsappMessagesPromise = ensureWhatsAppMessagesTable(pool)
      .finally(() => {
        whatsappMessagesPromise = null;
      });
    return whatsappMessagesPromise;
  }
  const query = conn ? conn.query.bind(conn) : pool.query.bind(pool);
  await query(
    `CREATE TABLE IF NOT EXISTS whatsapp_messages (
      id VARCHAR(64) PRIMARY KEY,
      task_id VARCHAR(48) NOT NULL,
      client_id VARCHAR(32) NOT NULL,
      caller_id VARCHAR(32),
      template_id VARCHAR(64),
      phone VARCHAR(32),
      body TEXT,
      status VARCHAR(24) DEFAULT 'Prepared',
      created_at VARCHAR(64),
      updated_at VARCHAR(64),
      INDEX idx_whatsapp_messages_task (task_id),
      INDEX idx_whatsapp_messages_client (client_id),
      INDEX idx_whatsapp_messages_status (status)
    )`
  );
  whatsappMessagesReady = true;
}

async function ensureClientsEmailColumn(conn = null) {
  if (!dbAvailable) return;
  if (clientsEmailReady) return;
  if (!conn && clientsEmailPromise) return clientsEmailPromise;
  if (!conn) {
    clientsEmailPromise = ensureClientsEmailColumn(pool)
      .finally(() => {
        clientsEmailPromise = null;
      });
    return clientsEmailPromise;
  }
  const query = conn ? conn.query.bind(conn) : pool.query.bind(pool);
  try {
    await query("ALTER TABLE clients ADD COLUMN email VARCHAR(160) AFTER name");
    clientsEmailReady = true;
  } catch (error) {
    const message = String(error?.message || "").toLowerCase();
    if (!message.includes("duplicate column")) throw error;
    clientsEmailReady = true;
  }
}

// Helper to handle async route errors
const asyncHandler = (fn) => (req, res, next) =>
  Promise.resolve(fn(req, res, next)).catch(next);

function issueSession(user, clientId = null) {
  const payload = {
    userId: user.id,
    name: user.name,
    role: user.role,
    email: user.email,
    clientId,
    expiresAt: Date.now() + SESSION_TTL_MS
  };
  const encoded = Buffer.from(JSON.stringify(payload)).toString("base64url");
  const signature = crypto.createHmac("sha256", SESSION_SECRET).update(encoded).digest("base64url");
  return `${encoded}.${signature}`;
}

function readBearerToken(req) {
  const header = String(req.headers.authorization || "");
  return header.startsWith("Bearer ") ? header.slice(7).trim() : "";
}

function authenticateRequest(req, res, next) {
  const token = readBearerToken(req);
  const [encoded, signature] = token.split(".");
  let session = null;
  if (encoded && signature) {
    const expectedSignature = crypto.createHmac("sha256", SESSION_SECRET).update(encoded).digest("base64url");
    const providedBuffer = Buffer.from(signature);
    const expectedBuffer = Buffer.from(expectedSignature);
    if (providedBuffer.length === expectedBuffer.length && crypto.timingSafeEqual(providedBuffer, expectedBuffer)) {
      try {
        session = JSON.parse(Buffer.from(encoded, "base64url").toString("utf8"));
      } catch {
        session = null;
      }
    }
  }
  if (!session || !session.userId || session.expiresAt <= Date.now()) {
    return res.status(401).json({ error: "Authentication required. Please log in again." });
  }
  req.auth = { ...session, token };
  next();
}

function isAdminRequest(req) {
  return req.auth?.role === "Admin";
}

function isCustomerRequest(req) {
  return ["Owner", "Customer"].includes(req.auth?.role);
}

function denyUnlessAdmin(req, res) {
  if (isAdminRequest(req)) return false;
  res.status(403).json({ error: "Admin permission required." });
  return true;
}

function safeVehicleForRole(row, req) {
  if (isAdminRequest(req)) return row;
  const safe = { ...row };
  delete safe.loan_account;
  delete safe.loanAccount;
  return safe;
}

function memoryClientIdsForRequest(req) {
  if (isAdminRequest(req)) return null;
  if (isCustomerRequest(req)) {
    const expectedClientId = String(req.auth.userId || "").startsWith("u-")
      ? `c-${String(req.auth.userId).slice(2)}`
      : "";
    const email = String(req.auth.email || "").trim().toLowerCase();
    const name = String(req.auth.name || "").trim().toLowerCase();
    return new Set(memoryClients
      .filter((client) =>
        (req.auth.clientId && client.id === req.auth.clientId)
        || (expectedClientId && client.id === expectedClientId)
        || (email && String(client.email || "").trim().toLowerCase() === email)
        || (name && String(client.name || "").trim().toLowerCase() === name)
      )
      .map((client) => client.id));
  }
  return new Set(memoryClients
    .filter((client) => client.caller_id === req.auth.userId || memoryDues.some((task) => task.client_id === client.id && task.caller_id === req.auth.userId))
    .map((client) => client.id));
}

async function mysqlClientIdsForRequest(req) {
  if (isAdminRequest(req)) return null;
  if (isCustomerRequest(req)) {
    const expectedClientId = String(req.auth.userId || "").startsWith("u-")
      ? `c-${String(req.auth.userId).slice(2)}`
      : "";
    const email = String(req.auth.email || "").trim().toLowerCase();
    const name = String(req.auth.name || "").trim().toLowerCase();
    const candidates = [req.auth.clientId, expectedClientId].filter(Boolean);
    const identityClauses = ["LOWER(TRIM(email)) = ?", "LOWER(TRIM(name)) = LOWER(TRIM(?))"];
    const params = [email, name];
    if (candidates.length) {
      identityClauses.unshift(`id IN (${candidates.map(() => "?").join(",")})`);
      params.unshift(...candidates);
    }
    const [rows] = await pool.query(`SELECT id FROM clients WHERE ${identityClauses.join(" OR ")}`, params);
    return rows.map((row) => row.id);
  }
  const [rows] = await pool.query(
    `SELECT id FROM clients
     WHERE caller_id = ?
        OR EXISTS (SELECT 1 FROM due_tasks d WHERE d.client_id = clients.id AND d.caller_id = ?)`,
    [req.auth.userId, req.auth.userId]
  );
  return rows.map((row) => row.id);
}

function sqlScope(ids, column) {
  if (!ids.length) return { clause: "1 = 0", params: [] };
  return { clause: `${column} IN (${ids.map(() => "?").join(",")})`, params: ids };
}

async function canAccessClientId(req, clientId) {
  if (isAdminRequest(req)) return true;
  if (isCustomerRequest(req)) {
    const allowed = dbAvailable ? await mysqlClientIdsForRequest(req) : [...memoryClientIdsForRequest(req)];
    return Boolean(clientId && allowed.includes(clientId));
  }
  if (!dbAvailable) return memoryClientIdsForRequest(req).has(clientId);
  const [rows] = await pool.query(
    `SELECT id FROM clients
     WHERE id = ? AND (caller_id = ? OR EXISTS (SELECT 1 FROM due_tasks d WHERE d.client_id = clients.id AND d.caller_id = ?))
     LIMIT 1`,
    [clientId, req.auth.userId, req.auth.userId]
  );
  return rows.length > 0;
}

async function syncScopedData(req, payload) {
  await pingDb();
  if (isCustomerRequest(req)) {
    // Do not rely only on auth.clientId. Older customer sessions may not carry
    // clientId, while the same authenticated email/name still resolves to the
    // correct client through mysqlClientIdsForRequest(). Without this fallback,
    // a customer listing was accepted with 200 OK but never inserted because
    // ownVehicleIds was empty.
    const allowed = new Set(dbAvailable ? await mysqlClientIdsForRequest(req) : [...memoryClientIdsForRequest(req)]);
    const ownDocuments = (payload.documents || []).filter((item) => allowed.has(item.client_id));
    const ownSaleClosings = (payload.saleClosings || []).filter((item) => allowed.has(item.client_id));
    const ownThreads = (payload.marketplaceThreads || []).filter((item) => allowed.has(item.buyer_client_id) || allowed.has(item.seller_client_id));
    const ownVerificationItems = payload.verificationItems || [];
    if (!dbAvailable) {
      const ownVehicleIds = new Set(memoryVehicles.filter((vehicle) => allowed.has(vehicle.client_id)).map((vehicle) => vehicle.id));
      for (const vehicle of payload.vehicles || []) {
        if (ownVehicleIds.has(vehicle.id)) {
          const current = memoryVehicles.find((item) => item.id === vehicle.id);
          if (current) {
            current.status = vehicle.status;
            current.sold_date = vehicle.sold_date || null;
          }
        }
      }
      const ownTaskIds = new Set(memoryDues.filter((task) => allowed.has(task.client_id)).map((task) => task.id));
      for (const task of payload.dueTasks || []) {
        const current = memoryDues.find((item) => item.id === task.id && ownTaskIds.has(item.id));
        if (current && task.status === "Proof Pending") current.status = "Proof Pending";
      }
      const ownListings = (payload.listings || []).filter((item) => ownVehicleIds.has(item.vehicle_id));
      for (const listing of ownListings) {
        const current = memoryListings.find((item) => item.id === listing.id);
        // Listing publication and sale completion are separate actions.
        // Do not infer a sale from the linked vehicle status: a customer can
        // publish a listing while the vehicle is still owned/active.
        const protectedStatus = req.auth.role === "Customer"
          ? (listing.status === "Sold"
            ? "Sold"
            : current?.status === "Disabled"
              ? "Disabled"
              : current?.status === "Reserved"
                ? "Reserved"
                : "Active")
          : ["Active", "Reserved", "Sold"].includes(current?.status) ? current.status : "Submitted";
        upsertMemoryItem(memoryListings, { ...listing, status: protectedStatus });
      }
      const verifiedItems = ownVerificationItems.filter((item) => ownTaskIds.has(item.task_id));
      for (let index = memoryVerificationItems.length - 1; index >= 0; index -= 1) {
        if (ownTaskIds.has(memoryVerificationItems[index].task_id)) memoryVerificationItems.splice(index, 1);
      }
      memoryVerificationItems.push(...verifiedItems);
      for (let index = memoryDocuments.length - 1; index >= 0; index -= 1) {
        if (allowed.has(memoryDocuments[index].client_id)) memoryDocuments.splice(index, 1);
      }
      memoryDocuments.push(...ownDocuments);
      for (let index = memorySaleClosings.length - 1; index >= 0; index -= 1) {
        if (allowed.has(memorySaleClosings[index].client_id)) memorySaleClosings.splice(index, 1);
      }
      memorySaleClosings.push(...ownSaleClosings);

      return { dueTasks: (payload.dueTasks || []).filter((task) => ownTaskIds.has(task.id) && task.status === "Proof Pending").length, listings: ownListings.length, documents: ownDocuments.length, verificationItems: verifiedItems.length, saleClosings: ownSaleClosings.length, marketplaceThreads: ownThreads.length };
    }
    const conn = await pool.getConnection();
    try {
      await conn.beginTransaction();
      await ensureDocumentsTable(conn);
      await ensureVerificationItemsTable(conn);
      await ensureMarketplaceThreadsTable(conn);
      const clientScope = sqlScope([...allowed], "client_id");
      const [vehicleRows] = await conn.query(`SELECT id FROM vehicles WHERE ${clientScope.clause}`, clientScope.params);
      const ownVehicleIds = new Set(vehicleRows.map((row) => row.id));
      for (const vehicle of payload.vehicles || []) {
        if (ownVehicleIds.has(vehicle.id) && ["Active", "Listed", "Sold"].includes(vehicle.status)) {
          await conn.query(`UPDATE vehicles SET status = ?, sold_date = ? WHERE id = ? AND ${clientScope.clause}`, [vehicle.status, vehicle.sold_date || null, vehicle.id, ...clientScope.params]);
        }
      }
      const ownListings = (payload.listings || []).filter((item) => ownVehicleIds.has(item.vehicle_id));
      for (const task of payload.dueTasks || []) {
        if (task.status === "Proof Pending") {
          await conn.query(`UPDATE due_tasks SET status = 'Proof Pending' WHERE id = ? AND ${clientScope.clause}`, [task.id, ...clientScope.params]);
        }
      }
      for (const listing of ownListings) {
        const listingStatusUpdate = req.auth.role === "Customer"
          ? "CASE WHEN VALUES(status) = 'Sold' THEN 'Sold' WHEN listings.status IN ('Disabled', 'Rejected') THEN listings.status WHEN listings.status = 'Reserved' THEN 'Reserved' ELSE 'Active' END"
          : "CASE WHEN VALUES(status) = 'Sold' THEN 'Sold' WHEN listings.status IN ('Active', 'Reserved', 'Sold') THEN listings.status ELSE 'Submitted' END";
        await conn.query(
          `INSERT INTO listings
            (id, vehicle_id, title, price, location, status, condition_note, photos_json)
           VALUES (?, ?, ?, ?, ?, ?, ?, ?)
           ON DUPLICATE KEY UPDATE
             vehicle_id = VALUES(vehicle_id),
             title = VALUES(title),
             price = VALUES(price),
             location = VALUES(location),
             condition_note = VALUES(condition_note),
             photos_json = VALUES(photos_json),
             status = ${listingStatusUpdate}`,
          [listing.id, listing.vehicle_id, listing.title, listing.price, listing.location, listing.status, listing.condition_note, JSON.stringify(listing.photos)]
        );
      }
      const [taskRows] = await conn.query(`SELECT id FROM due_tasks WHERE ${clientScope.clause}`, clientScope.params);
      const ownTaskIds = new Set(taskRows.map((row) => row.id));
      const verifiedItems = ownVerificationItems.filter((item) => ownTaskIds.has(item.task_id));
      for (const item of verifiedItems) {
        await conn.query(
          `REPLACE INTO verification_items
            (id, task_id, submitted_by, submitted_at, proof_type, details_json, audit_json)
           VALUES (?, ?, ?, ?, ?, ?, ?)`,
          [item.id, item.task_id, item.submitted_by, item.submitted_at, item.proof_type, JSON.stringify(item.details), JSON.stringify(item.audit)]
        );
      }
      const verificationTaskIds = verifiedItems.map((item) => item.task_id);
      await conn.query(`DELETE v FROM verification_items v JOIN due_tasks d ON d.id = v.task_id WHERE ${clientScope.clause.replace("client_id", "d.client_id")}${verificationTaskIds.length ? ` AND v.task_id NOT IN (${verificationTaskIds.map(() => "?").join(",")})` : ""}`, [...clientScope.params, ...verificationTaskIds]);
      for (const document of ownDocuments) {
        await conn.query(
          `REPLACE INTO documents
            (id, client_id, vehicle_id, task_id, type, file_name, mime_type, size_bytes, data_url, uploaded_by, uploaded_at, note)
           VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
          [document.id, document.client_id, document.vehicle_id, document.task_id, document.type, document.file_name, document.mime_type, document.size_bytes, document.data_url, document.uploaded_by, document.uploaded_at, document.note]
        );
      }
      const documentIds = ownDocuments.map((item) => item.id);
      await conn.query(`DELETE FROM documents WHERE ${clientScope.clause}${documentIds.length ? ` AND id NOT IN (${documentIds.map(() => "?").join(",")})` : ""}`, [...clientScope.params, ...documentIds]);
      for (const closing of ownSaleClosings) {
        // A customer can mark a vehicle sold without having an active
        // marketplace listing. Create a hidden sold listing as the parent
        // before inserting the sale closing child row.
        if (!closing.listing_id || !ownVehicleIds.has(closing.vehicle_id)) continue;
        const [closingListingRows] = await conn.query(
          "SELECT id FROM listings WHERE id = ? LIMIT 1",
          [closing.listing_id]
        );
        if (!closingListingRows.length) {
          const [closingVehicleRows] = await conn.query(
            "SELECT reg_no, make, model, year FROM vehicles WHERE id = ? LIMIT 1",
            [closing.vehicle_id]
          );
          const closingVehicle = closingVehicleRows[0];
          if (closingVehicle) {
            const title = [closingVehicle.year, closingVehicle.make, closingVehicle.model]
              .filter(Boolean)
              .join(" ") || closingVehicle.reg_no || `Sold vehicle ${closing.vehicle_id}`;
            await conn.query(
              `INSERT INTO listings
                (id, vehicle_id, title, price, location, status, condition_note, photos_json)
               VALUES (?, ?, ?, ?, ?, 'Sold', 'Good', '[]')`,
              [closing.listing_id, closing.vehicle_id, title, Number(closing.estimated_amount || 0), "Customer app"]
            );
          }
        }
        await conn.query(
          `REPLACE INTO sale_closings
            (id, listing_id, vehicle_id, client_id, estimated_amount, bank_confirmed_amount, foreclosure_json, bank_noc_json, ownership_transfer_json, sold_date, buyer_name, sold_type, status, updated_at)
           VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
          [closing.id, closing.listing_id, closing.vehicle_id, closing.client_id, closing.estimated_amount, closing.bank_confirmed_amount, JSON.stringify(closing.foreclosure_statement), JSON.stringify(closing.bank_noc), JSON.stringify(closing.ownership_transfer), closing.sold_date || null, closing.buyer_name || "", closing.sold_type || "", closing.status, closing.updated_at]
        );
      }
      const threadIds = []; // General customer sync must not replace or delete chat history.
      await conn.commit();
      return { dueTasks: (payload.dueTasks || []).filter((task) => ownTaskIds.has(task.id) && task.status === "Proof Pending").length, listings: ownListings.length, documents: documentIds.length, verificationItems: verifiedItems.length, saleClosings: ownSaleClosings.length, marketplaceThreads: threadIds.length };
    } catch (error) {
      await conn.rollback();
      throw error;
    } finally {
      conn.release();
    }
  }

  const ownActivities = (payload.callerActivities || []).filter((item) => item.caller_id === req.auth.userId);
  if (!dbAvailable) {
    const assignedTaskIds = new Set(memoryDues.filter((task) => task.caller_id === req.auth.userId).map((task) => task.id));
    for (const task of payload.dueTasks || []) {
      const current = memoryDues.find((item) => item.id === task.id && assignedTaskIds.has(item.id));
      if (current) {
        current.status = task.status;
        current.priority = task.priority;
      }
    }
    for (const activity of ownActivities) {
      if (assignedTaskIds.has(activity.task_id)) upsertMemoryItem(memoryCallerActivities, activity);
    }
    return { callerActivities: ownActivities.length };
  }
  const conn = await pool.getConnection();
  try {
    await conn.beginTransaction();
    for (const task of payload.dueTasks || []) {
      await conn.query("UPDATE due_tasks SET status = ?, priority = ? WHERE id = ? AND caller_id = ?", [task.status, task.priority, task.id, req.auth.userId]);
    }
    for (const activity of ownActivities) {
      await conn.query(
        `INSERT INTO caller_activities
          (id, task_id, caller_id, outcome, notes, expected_amount, next_follow_up, channel, occurred_at)
         SELECT ?, d.id, ?, ?, ?, ?, ?, ?, ? FROM due_tasks d WHERE d.id = ? AND d.caller_id = ?
         ON DUPLICATE KEY UPDATE outcome = VALUES(outcome), notes = VALUES(notes), expected_amount = VALUES(expected_amount), next_follow_up = VALUES(next_follow_up), channel = VALUES(channel), occurred_at = VALUES(occurred_at)`,
        [activity.id, req.auth.userId, activity.outcome, activity.notes, activity.expected_amount, activity.next_follow_up, activity.channel, activity.occurred_at, activity.task_id, req.auth.userId]
      );
    }
    await conn.commit();
    return { callerActivities: ownActivities.length };
  } catch (error) {
    await conn.rollback();
    throw error;
  } finally {
    conn.release();
  }
}

app.use("/api", asyncHandler(async (req, res, next) => {
  if (req.path === "/health" || req.path === "/login" || req.path === "/razorpay/webhook") return next();
  authenticateRequest(req, res, next);
}));

app.use("/api", asyncHandler(async (req, res, next) => {
  if (req.path === "/health" || req.path === "/login" || req.path === "/realtime") return next();
  await pingDb();
  if (REQUIRE_DATABASE && !dbAvailable) {
    return res.status(503).json({
      error: "Database connection is not available.",
      message: "Configure DB_HOST, DB_PORT, DB_USER, DB_PASSWORD and DB_NAME in backend/.env.",
      config: {
        host: dbSettings.host,
        port: dbSettings.port,
        user: dbSettings.user,
        database: dbSettings.database,
        ssl: process.env.DB_SSL === "true"
      },
      detail: lastDbError
    });
  }
  next();
}));

// Broadcast only after the write response succeeds. This covers every
// create/update/delete endpoint, including marketplace approvals and chat
// messages, without having to maintain a separate notification call in each
// route.
app.use("/api", (req, res, next) => {
  const isWrite = ["POST", "PUT", "PATCH", "DELETE"].includes(req.method);
  if (isWrite && !["/health", "/login", "/realtime"].includes(req.path)) {
    res.once("finish", () => {
      if (res.statusCode >= 200 && res.statusCode < 300) notifyRealtime(req.path);
    });
  }
  next();
});

app.get("/api/realtime", asyncHandler(async (req, res) => {
  const requestedSequence = Number(req.query.since);
  const since = Number.isFinite(requestedSequence) && requestedSequence >= 0 ? requestedSequence : 0;
  const event = await waitForRealtime(since);
  res.set("Cache-Control", "no-store");
  if (!event) return res.status(204).end();
  res.json(event);
}));

// Health check
app.get("/api/health", asyncHandler(async (req, res) => {
  await pingDb();
  if (!dbAvailable) {
    return res.json({
      status: REQUIRE_DATABASE ? "error" : "ok",
      mode: REQUIRE_DATABASE ? "mysql_unavailable" : "memory",
      dbTime: null,
      message: REQUIRE_DATABASE
        ? "MySQL is required but not reachable. Set the deployed database host and credentials."
        : "MySQL not reachable; using built-in storage.",
      config: {
        host: dbSettings.host,
        port: dbSettings.port,
        user: dbSettings.user,
        database: dbSettings.database,
        ssl: process.env.DB_SSL === "true"
      },
      razorpay: razorpayHealth(),
      detail: lastDbError
    });
  }
  const now = await pool.query("SELECT NOW() AS now");
  res.json({
    status: "ok",
    mode: "mysql",
    dbTime: now[0][0].now,
    razorpay: razorpayHealth(),
    dueMonitor: lastDueMonitorResult,
    callerAssignment: lastCallerAssignmentResult
  });
}));

app.get("/api/due-monitor/status", asyncHandler(async (req, res) => {
  if (denyUnlessAdmin(req, res)) return;
  const reminderSettings = currentReminderSettings();
  res.json({
    ...reminderSettings,
    reminderSettings,
    lastRun: lastDueMonitorResult
  });
}));

app.post("/api/due-monitor/run", asyncHandler(async (req, res) => {
  if (denyUnlessAdmin(req, res)) return;
  const result = await runDueDateMonitoring("manual");
  res.json(result);
}));

app.get("/api/caller-assignment/status", asyncHandler(async (req, res) => {
  if (denyUnlessAdmin(req, res)) return;
  res.json({
    defaultMode: CALLER_ASSIGNMENT_MODE,
    modes: ["permanent-client", "round-robin", "location-wise", "category-wise"],
    lastRun: lastCallerAssignmentResult
  });
}));

app.post("/api/caller-assignment/run", asyncHandler(async (req, res) => {
  if (denyUnlessAdmin(req, res)) return;
  const mode = normalizeAssignmentMode(req.body?.mode || CALLER_ASSIGNMENT_MODE);
  const result = await runCallerAssignment("manual", mode);
  res.json(result);
}));

app.post("/api/caller-assignment/tasks/:id", asyncHandler(async (req, res) => {
  if (denyUnlessAdmin(req, res)) return;
  const taskId = String(req.params.id || "").trim();
  const callerId = String(req.body?.callerId ?? "").trim();
  if (!taskId) return res.status(400).json({ error: "task id is required." });
  await pingDb();
  if (!dbAvailable) {
    const task = memoryDues.find((item) => item.id === taskId);
    if (!task) return res.status(404).json({ error: "Due task not found." });
    if (callerId && !memoryUsers.some((user) => user.id === callerId && user.role === "Caller")) {
      return res.status(404).json({ error: "Caller not found." });
    }
    task.caller_id = callerId || null;
    return res.json({ ok: true, mode: "memory", taskId, callerId });
  }
  if (callerId) {
    const [callers] = await pool.query("SELECT id FROM users WHERE id = ? AND role = 'Caller'", [callerId]);
    if (!callers.length) return res.status(404).json({ error: "Caller not found." });
  }
  const [result] = await pool.query("UPDATE due_tasks SET caller_id = ? WHERE id = ?", [callerId || null, taskId]);
  if (!result.affectedRows) return res.status(404).json({ error: "Due task not found." });
  res.json({ ok: true, mode: "mysql", taskId, callerId });
}));

function findUserByEmail(email) {
  return memoryUsers.find((u) => u.email === String(email || "").trim().toLowerCase());
}

function customerNameFromEmail(email) {
  const local = String(email || "customer").split("@")[0] || "customer";
  return local
    .replace(/[._-]+/g, " ")
    .replace(/\b\w/g, (letter) => letter.toUpperCase())
    .trim() || "Customer";
}

function normalizeName(value) {
  return String(value || "")
    .trim()
    .toLowerCase()
    .replace(/\s+/g, " ");
}

function findMemoryClientForCustomer(email, name) {
  const lowerEmail = String(email || "").trim().toLowerCase();
  const emailName = normalizeName(customerNameFromEmail(email));
  const userName = normalizeName(name);
  return memoryClients.find((client) => {
    if (lowerEmail && String(client.email || "").trim().toLowerCase() === lowerEmail) return true;
    const clientName = normalizeName(client.name);
    return clientName && (clientName === emailName || clientName === userName);
  });
}

function createMemoryCustomerAccount(email, password) {
  const lowerEmail = String(email).trim().toLowerCase();
  const name = customerNameFromEmail(lowerEmail);
  const matchedClient = findMemoryClientForCustomer(lowerEmail, name);
  const id = matchedClient?.id?.startsWith("c-")
    ? `u-${matchedClient.id.slice(2)}`
    : `u-${Date.now()}`;
  const user = { id, name, role: "Customer", email: lowerEmail, password_hash: String(password) };
  const client = matchedClient ?? { id: `c-${id.slice(2)}`, name, email: lowerEmail, city: "", phone: "", caller_id: null, password: String(password) };
  memoryUsers.push(user);
  if (!matchedClient) {
    memoryClients.push(client);
  }
  return { user, client };
}

// Supports the scrypt salt:hash format used by seed.sql while remaining
// compatible with the temporary plaintext passwords created by this build.
function verifyPassword(password, storedValue) {
  const stored = String(storedValue || "");
  if (!stored) return false;
  const parts = stored.split(":");
  if (parts.length === 2 && /^[0-9a-f]+$/i.test(parts[0]) && /^[0-9a-f]+$/i.test(parts[1])) {
    try {
      const calculated = crypto.scryptSync(String(password), parts[0], parts[1].length / 2).toString("hex");
      const a = Buffer.from(calculated, "hex");
      const b = Buffer.from(parts[1], "hex");
      return a.length === b.length && crypto.timingSafeEqual(a, b);
    } catch {
      return false;
    }
  }
  return stored === String(password);
}

let commonPasswordStore = "";
let commonCustomerPassword = process.env.COMMON_CUSTOMER_PASSWORD || "Kuber@123";

// ─── Common customer password (admin sets this) ───────────
app.get("/api/common-password", asyncHandler(async (req, res) => {
  if (denyUnlessAdmin(req, res)) return;
  await getCommonPassword();
  res.json({ configured: Boolean(commonPasswordStore), value: commonPasswordStore || "" });
}));

app.get("/api/settings", asyncHandler(async (req, res) => {
  if (denyUnlessAdmin(req, res)) return;
  const value = await getCommonPassword();
  const rolePermissions = await getRolePermissions();
  res.json({ commonCustomerPassword: value, rolePermissions, reminderSettings: currentReminderSettings() });
}));

app.get("/api/reminder-settings", asyncHandler(async (req, res) => {
  if (denyUnlessAdmin(req, res)) return;
  await pingDb();
  res.json(currentReminderSettings());
}));

// Alert windows are safe to expose to authenticated customer apps because
// they contain timing rules only, never admin credentials or permissions.
app.get("/api/reminder-settings/public", asyncHandler(async (req, res) => {
  await loadReminderSettingsFromDatabase();
  res.json(currentReminderSettings());
}));

app.put("/api/reminder-settings", asyncHandler(async (req, res) => {
  if (denyUnlessAdmin(req, res)) return;
  const nextSettings = sanitizeReminderSettings(req.body || {});
  reminderSettingsStore = nextSettings;
  if (dbAvailable) {
    try {
      await upsertSetting("reminder_settings", JSON.stringify(nextSettings));
    } catch { /* keep runtime settings when the optional settings table is unavailable */ }
  }
  startDueDateMonitor();
  res.json({ ok: true, reminderSettings: currentReminderSettings() });
}));

app.get("/api/common-password-value", asyncHandler(async (req, res) => {
  if (denyUnlessAdmin(req, res)) return;
  const value = await getCommonPassword();
  res.json({ value });
}));

async function getCommonPassword() {
  if (commonPasswordStore) return commonPasswordStore;
  if (dbAvailable) {
    try {
      const [rows] = await pool.query("SELECT setting_value FROM settings WHERE setting_key = 'common_customer_password' LIMIT 1");
      if (rows.length && rows[0].setting_value) {
        commonPasswordStore = rows[0].setting_value;
        return commonPasswordStore;
      }
    } catch { /* ignore */ }
  }
  return commonCustomerPassword;
}

app.put("/api/common-password", asyncHandler(async (req, res) => {
  if (denyUnlessAdmin(req, res)) return;
  const { password } = req.body;
  if (!password || String(password).trim().length < 1) {
    return res.status(400).json({ error: "Password required." });
  }
  // Store in a settings store. In-memory and in DB settings table.
  commonPasswordStore = String(password).trim();
  commonCustomerPassword = commonPasswordStore;
  if (dbAvailable) {
    try { await upsertSetting("common_customer_password", commonPasswordStore); } catch { /* table may not exist */ }
  }
  res.json({ ok: true, commonPassword: commonPasswordStore });
}));

// ─── Users ────────────────────────────────────────────────
async function getRolePermissions() {
  if (rolePermissionsStore) return rolePermissionsStore;
  if (dbAvailable) {
    try {
      const [rows] = await pool.query("SELECT setting_value FROM settings WHERE setting_key = 'role_permissions' LIMIT 1");
      if (rows.length && rows[0].setting_value) {
        const parsed = JSON.parse(rows[0].setting_value);
        if (Array.isArray(parsed)) {
          rolePermissionsStore = parsed;
          return rolePermissionsStore;
        }
      }
    } catch { /* ignore invalid or missing settings */ }
  }
  rolePermissionsStore = defaultRolePermissions;
  return rolePermissionsStore;
}

app.get("/api/permissions", asyncHandler(async (req, res) => {
  if (denyUnlessAdmin(req, res)) return;
  const rolePermissions = await getRolePermissions();
  res.json({ rolePermissions });
}));

app.put("/api/permissions", asyncHandler(async (req, res) => {
  if (denyUnlessAdmin(req, res)) return;
  const incoming = Array.isArray(req.body?.rolePermissions) ? req.body.rolePermissions : [];
  const allowedValues = new Set(["Yes", "No", "Assigned only", "Own fleet", "Optional", "Reports only"]);
  const sanitized = incoming
    .filter((row) => Array.isArray(row) && row.length >= 5)
    .map((row) => [
      String(row[0] || "").trim(),
      ...row.slice(1, 5).map((value) => allowedValues.has(String(value)) ? String(value) : "No")
    ])
    .filter((row) => row[0]);

  if (!sanitized.length) {
    return res.status(400).json({ error: "Permission rows are required." });
  }

  rolePermissionsStore = sanitized;
  if (dbAvailable) {
    try {
      await upsertSetting("role_permissions", JSON.stringify(rolePermissionsStore));
    } catch { /* table may not exist */ }
  }
  res.json({ ok: true, rolePermissions: rolePermissionsStore });
}));

app.get("/api/users", asyncHandler(async (req, res) => {
  await pingDb();
  if (!dbAvailable) {
    return res.json(isAdminRequest(req) ? memoryUsers : memoryUsers.filter((user) => user.id === req.auth.userId));
  }
  const [rows] = await pool.query(isAdminRequest(req) ? "SELECT * FROM users" : "SELECT * FROM users WHERE id = ?", isAdminRequest(req) ? [] : [req.auth.userId]);
  res.json(rows);
}));

app.post("/api/users", asyncHandler(async (req, res) => {
  if (denyUnlessAdmin(req, res)) return;
  const { name, email, password: clientPassword } = req.body;
  const requestedRole = String(req.body?.role || "Customer");
  const userRole = ["Customer", "Owner", "Caller"].includes(requestedRole) ? requestedRole : "Customer";
  const commonPassword = await getCommonPassword();
  const password = clientPassword || commonPassword;
  if (!name || !email || !password) {
    return res.status(400).json({ error: "Name, email and password are required." });
  }
  const lowerEmail = String(email).trim().toLowerCase();
  const id = `u-${Date.now().toString(36)}`;
  let clientId = `c-${id.slice(2)}`;

  await pingDb();
  if (!dbAvailable) {
    if (memoryUsers.some((u) => u.email === lowerEmail)) {
      return res.status(400).json({ error: "Email already exists." });
    }
    memoryUsers.push({ id, name, role: userRole, email: lowerEmail, password_hash: password });
    if (userRole !== "Caller") {
      const existingClient = memoryClients.find((client) =>
        String(client.email || "").trim().toLowerCase() === lowerEmail
        || String(client.name || "").trim().toLowerCase() === name.trim().toLowerCase()
      );
      if (existingClient) {
        clientId = existingClient.id;
        existingClient.email = lowerEmail;
      } else {
        memoryClients.push({ id: clientId, name, email: lowerEmail, city: "", phone: "", caller_id: null, password });
      }
    }
    return res.status(201).json({ id, name, email: lowerEmail, role: userRole, clientId: userRole === "Caller" ? null : clientId, mode: "memory" });
  }

  await ensureClientsEmailColumn();
  const conn = await pool.getConnection();
  try {
    await conn.beginTransaction();
    await conn.query(
      "INSERT INTO users (id, name, role, email, password_hash) VALUES (?, ?, ?, ?, ?)",
      [id, name, userRole, lowerEmail, password]
    );
    if (userRole !== "Caller") {
      const [existingClients] = await conn.query(
        `SELECT id FROM clients
         WHERE LOWER(TRIM(email)) = ? OR LOWER(TRIM(name)) = LOWER(TRIM(?))
         ORDER BY CASE WHEN LOWER(TRIM(email)) = ? THEN 0 ELSE 1 END, created_at DESC
         LIMIT 1`,
        [lowerEmail, name, lowerEmail]
      );
      if (existingClients.length) {
        clientId = existingClients[0].id;
        await conn.query("UPDATE clients SET email = ? WHERE id = ?", [lowerEmail, clientId]);
      } else {
        await conn.query(
          "INSERT INTO clients (id, name, email, city, phone, caller_id) VALUES (?, ?, ?, '', '', NULL)",
          [clientId, name, lowerEmail]
        );
      }
    }
    await conn.commit();
  } catch (err) {
    await conn.rollback();
    throw err;
  } finally {
    conn.release();
  }
  res.status(201).json({ id, name, email: lowerEmail, role: userRole, clientId: userRole === "Caller" ? null : clientId, mode: "mysql" });
}));

// Delete a client, its customer account and every dependent record.
app.delete("/api/clients/:id", asyncHandler(async (req, res) => {
  if (denyUnlessAdmin(req, res)) return;
  const clientId = String(req.params.id || "").trim();
  if (!clientId) return res.status(400).json({ error: "Client id is required." });
  await pingDb();

  if (!dbAvailable) {
    const clientIndex = memoryClients.findIndex((client) => client.id === clientId);
    if (clientIndex === -1) return res.status(404).json({ error: "Client not found." });
    const client = memoryClients[clientIndex];
    const vehicleIds = new Set(memoryVehicles.filter((vehicle) => vehicle.client_id === clientId).map((vehicle) => vehicle.id));
    const taskIds = new Set(memoryDues.filter((task) => task.client_id === clientId).map((task) => task.id));
    const accountIds = new Set(memoryUsers
      .filter((user) => ["Customer", "Owner"].includes(user.role)
        && ((clientId.startsWith("c-") && user.id === `u-${clientId.slice(2)}`) || user.email === client.email))
      .map((user) => user.id));
    for (let index = memoryCallerActivities.length - 1; index >= 0; index -= 1) {
      if (taskIds.has(memoryCallerActivities[index].task_id)) memoryCallerActivities.splice(index, 1);
    }
    for (let index = memoryVerificationItems.length - 1; index >= 0; index -= 1) {
      if (taskIds.has(memoryVerificationItems[index].task_id)) memoryVerificationItems.splice(index, 1);
    }
    for (let index = memoryClientImports.length - 1; index >= 0; index -= 1) {
      if (memoryClientImports[index].client_id === clientId) memoryClientImports.splice(index, 1);
    }
    for (let index = memoryDocuments.length - 1; index >= 0; index -= 1) {
      if (memoryDocuments[index].client_id === clientId) memoryDocuments.splice(index, 1);
    }
    for (let index = memorySaleClosings.length - 1; index >= 0; index -= 1) {
      if (memorySaleClosings[index].client_id === clientId) memorySaleClosings.splice(index, 1);
    }
    for (let index = memoryMarketplaceThreads.length - 1; index >= 0; index -= 1) {
      const thread = memoryMarketplaceThreads[index];
      if (thread.buyer_client_id === clientId || thread.seller_client_id === clientId) memoryMarketplaceThreads.splice(index, 1);
    }
    for (let index = memoryListings.length - 1; index >= 0; index -= 1) {
      if (vehicleIds.has(memoryListings[index].vehicle_id)) memoryListings.splice(index, 1);
    }
    for (let index = memoryDues.length - 1; index >= 0; index -= 1) {
      if (taskIds.has(memoryDues[index].id)) memoryDues.splice(index, 1);
    }
    for (let index = memoryVehicles.length - 1; index >= 0; index -= 1) {
      if (vehicleIds.has(memoryVehicles[index].id)) memoryVehicles.splice(index, 1);
    }
    memoryClients.splice(clientIndex, 1);
    for (let index = memoryUsers.length - 1; index >= 0; index -= 1) {
      if (accountIds.has(memoryUsers[index].id)) memoryUsers.splice(index, 1);
    }
    return res.json({ ok: true, id: clientId, mode: "memory" });
  }

  const [clientRows] = await pool.query("SELECT id, email FROM clients WHERE id = ?", [clientId]);
  if (!clientRows.length) return res.status(404).json({ error: "Client not found." });
  const client = clientRows[0];
  const accountId = clientId.startsWith("c-u-")
    ? clientId.slice(2)
    : clientId.startsWith("c-")
      ? `u-${clientId.slice(2)}`
      : clientId.startsWith("u-") ? clientId : "";
  const conn = await pool.getConnection();
  try {
    await conn.beginTransaction();
    await ensureClientImportsTable(conn);
    await ensureDocumentsTable(conn);
    await ensureVerificationItemsTable(conn);
    await ensureSaleClosingsTable(conn);
    await ensureMarketplaceThreadsTable(conn);
    const [accountRows] = await conn.query(
      "SELECT id FROM users WHERE role IN ('Customer', 'Owner') AND (id = ? OR (? <> '' AND email = ?))",
      [accountId, client.email || "", client.email || ""]
    );
    await conn.query("DELETE FROM caller_activities WHERE task_id IN (SELECT id FROM due_tasks WHERE client_id = ?)", [clientId]);
    await conn.query("DELETE FROM verification_items WHERE task_id IN (SELECT id FROM due_tasks WHERE client_id = ?)", [clientId]);
    await conn.query("DELETE FROM client_imports WHERE client_id = ?", [clientId]);
    await conn.query("DELETE FROM documents WHERE client_id = ?", [clientId]);
    await conn.query("DELETE FROM marketplace_threads WHERE buyer_client_id = ? OR seller_client_id = ?", [clientId, clientId]);
    await conn.query("DELETE FROM sale_closings WHERE client_id = ?", [clientId]);
    await conn.query("DELETE FROM listings WHERE vehicle_id IN (SELECT id FROM vehicles WHERE client_id = ?)", [clientId]);
    await conn.query("DELETE FROM due_tasks WHERE client_id = ?", [clientId]);
    await conn.query("DELETE FROM vehicles WHERE client_id = ?", [clientId]);
    await conn.query("DELETE FROM clients WHERE id = ?", [clientId]);
    for (const account of accountRows) {
      await conn.query("DELETE FROM users WHERE id = ?", [account.id]);
    }
    await conn.commit();
  } catch (error) {
    await conn.rollback();
    throw error;
  } finally {
    conn.release();
  }
  res.json({ ok: true, id: clientId, mode: "mysql" });
}));

// Update the authenticated admin's profile details.
app.put("/api/users/:id", asyncHandler(async (req, res) => {
  if (denyUnlessAdmin(req, res)) return;
  const id = String(req.params.id || "").trim();
  if (id !== String(req.auth.userId || "")) {
    return res.status(403).json({ error: "You can only update your own admin profile." });
  }
  const name = String(req.body?.name || "").trim();
  const email = String(req.body?.email || "").trim().toLowerCase();
  const mobile = String(req.body?.mobile || "").trim();
  if (!name || !email) {
    return res.status(400).json({ error: "Admin name and email are required." });
  }

  await pingDb();
  if (!dbAvailable) {
    const user = memoryUsers.find((item) => item.id === id && item.role === "Admin");
    if (!user) return res.status(404).json({ error: "Admin account not found." });
    if (memoryUsers.some((item) => item.id !== id && item.email === email)) {
      return res.status(400).json({ error: "Email already exists." });
    }
    user.name = name;
    user.email = email;
    user.mobile = mobile;
    return res.json({ ok: true, user: { id: user.id, name: user.name, role: user.role, email: user.email, mobile: user.mobile }, mode: "memory" });
  }

  await ensureUsersMobileColumn();
  const [adminRows] = await pool.query("SELECT id, role FROM users WHERE id = ?", [id]);
  if (!adminRows.length || adminRows[0].role !== "Admin") {
    return res.status(404).json({ error: "Admin account not found." });
  }
  const [duplicateRows] = await pool.query(
    "SELECT id FROM users WHERE LOWER(TRIM(email)) = ? AND id <> ? LIMIT 1",
    [email, id]
  );
  if (duplicateRows.length) return res.status(400).json({ error: "Email already exists." });
  await pool.query("UPDATE users SET name = ?, email = ?, mobile = ? WHERE id = ?", [name, email, mobile || null, id]);
  res.json({ ok: true, user: { id, name, role: "Admin", email, mobile }, mode: "mysql" });
}));

// Delete a customer account + client
app.delete("/api/users/:id", asyncHandler(async (req, res) => {
  if (denyUnlessAdmin(req, res)) return;
  const { id } = req.params;
  await pingDb();
  if (!dbAvailable) {
    const index = memoryUsers.findIndex((u) => u.id === id);
    if (index === -1) return res.status(404).json({ error: "User not found" });
    const user = memoryUsers[index];
    if (user.role !== "Caller" && user.role !== "Customer") return res.status(400).json({ error: "Only caller or customer accounts can be deleted here." });
    memoryUsers.splice(index, 1);
    const clientId = `c-${user.id.slice(2)}`;
    const clientIndex = memoryClients.findIndex((c) => c.id === clientId);
    if (clientIndex >= 0) memoryClients.splice(clientIndex, 1);
    const vehicleIds = new Set(memoryVehicles.filter((vehicle) => vehicle.client_id === clientId).map((vehicle) => vehicle.id));
    for (let i = memoryVehicles.length - 1; i >= 0; i -= 1) {
      if (memoryVehicles[i].client_id === clientId) memoryVehicles.splice(i, 1);
    }
    for (let i = memoryDues.length - 1; i >= 0; i -= 1) {
      if (memoryDues[i].client_id === clientId) memoryDues.splice(i, 1);
    }
    for (const task of memoryDues) {
      if (task.caller_id === id) task.caller_id = null;
    }
    for (const clientRecord of memoryClients) {
      if (clientRecord.caller_id === id) clientRecord.caller_id = null;
    }
    for (let i = memoryListings.length - 1; i >= 0; i -= 1) {
      if (vehicleIds.has(memoryListings[i].vehicle_id)) memoryListings.splice(i, 1);
    }
    return res.json({ ok: true, id, mode: "memory" });
  }
  const [userRows] = await pool.query("SELECT id, role FROM users WHERE id = ?", [id]);
  if (!userRows.length) return res.status(404).json({ error: "User not found" });
  if (!["Caller", "Customer"].includes(userRows[0].role)) return res.status(400).json({ error: "Only caller or customer accounts can be deleted here." });
  const conn = await pool.getConnection();
  try {
    await conn.beginTransaction();
    await conn.query("UPDATE due_tasks SET caller_id = NULL WHERE caller_id = ?", [id]);
    await conn.query("UPDATE clients SET caller_id = NULL WHERE caller_id = ?", [id]);
    if (userRows[0].role === "Customer") {
      const clientId = `c-${id.slice(2)}`;
      // Older databases may have client_imports without ON DELETE CASCADE.
      // Remove that child data explicitly before deleting the client row.
      await conn.query("DELETE FROM client_imports WHERE client_id = ?", [clientId]);
      await conn.query("DELETE FROM clients WHERE id = ?", [clientId]);
    }
    await conn.query("DELETE FROM users WHERE id = ?", [id]);
    await conn.commit();
  } catch (error) {
    await conn.rollback();
    throw error;
  } finally {
    conn.release();
  }
  res.json({ ok: true, id, mode: "mysql" });
}));

// Login: verify credentials against the users table
app.post("/api/login", asyncHandler(async (req, res) => {
  const { email, password } = req.body;
  if (!email || !password) {
    return res.status(400).json({ error: "Email and password are required." });
  }
  const lowerEmail = String(email).trim().toLowerCase();
  const commonPassword = await getCommonPassword();

  await pingDb();
  if (!dbAvailable) {
    let user = memoryUsers.find((u) => u.email === lowerEmail);
    if (!user) {
      if (password === commonPassword) {
        const created = createMemoryCustomerAccount(lowerEmail, commonPassword);
        return res.json({
          id: created.user.id,
          name: created.user.name,
          role: created.user.role,
          email: created.user.email,
          clientId: created.client.id,
          token: issueSession(created.user, created.client.id),
          needsPasswordChange: true,
          mode: "memory"
        });
      }
      return res.status(401).json({ error: "Invalid email or password." });
    }
    const usingCommon = password === commonPassword;
    const usingOwn = verifyPassword(password, user.password_hash);
    if (!usingCommon && !usingOwn) {
      return res.status(401).json({ error: "Invalid email or password." });
    }
    const client = memoryClients.find((c) => c.id === `c-${user.id.slice(2)}`)
      ?? findMemoryClientForCustomer(user.email, user.name);
    return res.json({
      id: user.id,
      name: user.name,
      role: user.role,
      email: user.email,
      clientId: client ? client.id : null,
      token: issueSession(user, client ? client.id : null),
      needsPasswordChange: usingCommon && user.role !== "Admin",
      mode: "memory"
    });
  }
  await ensureClientsEmailColumn();

  // Resolve the user and client separately. A multi-condition JOIN can select
  // an unrelated client when names are duplicated, producing an empty portal.
  const [rows] = await pool.query(
    `SELECT * FROM users
     WHERE LOWER(TRIM(email)) = ?
     ORDER BY CASE WHEN id = 'u-admin' THEN 0 ELSE 1 END, created_at DESC
     LIMIT 1`,
    [lowerEmail]
  );
  if (!rows.length) {
    return res.status(401).json({ error: "Invalid email or password." });
  }
  const user = rows[0];
  const usingCommon = password === commonPassword;
  const usingOwn = verifyPassword(password, user.password_hash);
  if (!usingCommon && !usingOwn) {
    return res.status(401).json({ error: "Invalid email or password." });
  }
  let clientId = null;
  if (String(user.role).toLowerCase() !== "admin") {
    const expectedClientId = String(user.id).startsWith("u-")
      ? `c-${String(user.id).slice(2)}`
      : "";
    const [clientRows] = await pool.query(
      `SELECT id,
          (EXISTS (SELECT 1 FROM vehicles v WHERE v.client_id = clients.id)
           OR EXISTS (SELECT 1 FROM due_tasks d WHERE d.client_id = clients.id)) AS has_records
       FROM clients
       WHERE id = ?
          OR LOWER(TRIM(email)) = ?
          OR LOWER(TRIM(name)) = LOWER(TRIM(?))
       ORDER BY CASE
         WHEN LOWER(TRIM(email)) = ? AND has_records THEN 0
         WHEN id = ? AND has_records THEN 1
         WHEN LOWER(TRIM(name)) = LOWER(TRIM(?)) AND has_records THEN 2
         WHEN LOWER(TRIM(email)) = ? THEN 3
         WHEN id = ? THEN 4
         ELSE 5
       END, created_at DESC
       LIMIT 1`,
      [expectedClientId, lowerEmail, user.name, lowerEmail, expectedClientId, user.name, lowerEmail, expectedClientId]
    );
    clientId = clientRows[0]?.id || null;
  }
  res.json({
    id: user.id,
    name: user.name,
    role: user.role,
    email: user.email,
    clientId,
    token: issueSession(user, clientId),
    needsPasswordChange: usingCommon && user.role !== "Admin",
    mode: "mysql"
  });
}));

// Change customer's own password
app.post("/api/change-password", asyncHandler(async (req, res) => {
  const { id, currentPassword, newPassword } = req.body;
  if (!req.auth || req.auth.userId !== String(id || "")) {
    return res.status(403).json({ error: "You can only change your own password." });
  }
  if (!id || !newPassword || String(newPassword).length < 4) {
    return res.status(400).json({ error: "New password must be at least 4 characters." });
  }
  const lowerId = String(id);
  await pingDb();
  if (!dbAvailable) {
    const user = memoryUsers.find((u) => u.id === lowerId);
    if (!user) return res.status(404).json({ error: "User not found" });
    if (!currentPassword || (!verifyPassword(currentPassword, user.password_hash) && currentPassword !== commonPassword)) {
      return res.status(401).json({ error: "Current password is incorrect." });
    }
    user.password_hash = String(newPassword);
    return res.json({ ok: true, mode: "memory" });
  }
  const [userRows] = await pool.query("SELECT role, password_hash FROM users WHERE id = ?", [lowerId]);
  if (!userRows.length) return res.status(404).json({ error: "User not found" });
  if (!currentPassword || (!verifyPassword(currentPassword, userRows[0].password_hash) && currentPassword !== commonPassword)) {
    return res.status(401).json({ error: "Current password is incorrect." });
  }
  await pool.query("UPDATE users SET password_hash = ? WHERE id = ?", [String(newPassword), lowerId]);
  res.json({ ok: true, mode: "mysql" });
}));

// ─── Clients ──────────────────────────────────────────────
function parseSubscriptionJson(value, fallback) {
  if (!value) return fallback;
  if (typeof value !== "string") return value;
  try {
    const parsed = JSON.parse(value);
    return parsed ?? fallback;
  } catch {
    return fallback;
  }
}

function subscriptionPlanResponse(row) {
  return {
    id: row.id,
    slug: row.slug || row.id,
    name: row.name,
    price: Number(row.price || 0),
    billingCycle: row.billing_cycle || "Monthly",
    includedVehicles: Number(row.included_vehicles || 0),
    extraVehiclePrice: Number(row.extra_vehicle_price || 0),
    pricingTiers: parseSubscriptionJson(row.pricing_tiers_json, []),
    description: row.description || "",
    features: parseSubscriptionJson(row.features_json, []),
    createdAt: row.created_at
  };
}

function subscriptionSubscriberResponse(row) {
  return {
    id: row.id,
    customerId: row.customer_id,
    planId: row.plan_id,
    startDate: row.start_date,
    endDate: row.end_date,
    createdAt: row.created_at
  };
}

function normalizeSubscriptionPlan(input = {}) {
  const id = String(input.id || "").trim();
  const name = String(input.name || "").trim();
  if (!id || !name) return null;
  return {
    id,
    slug: String(input.slug || id).trim(),
    name,
    price: Math.max(0, Number(input.price || 0)),
    billingCycle: String(input.billingCycle || "Monthly"),
    includedVehicles: Math.max(0, Number(input.includedVehicles || 0)),
    extraVehiclePrice: Math.max(0, Number(input.extraVehiclePrice || 0)),
    pricingTiers: Array.isArray(input.pricingTiers) ? input.pricingTiers : [],
    description: String(input.description || ""),
    features: Array.isArray(input.features) ? input.features.map((item) => String(item)).filter(Boolean) : []
  };
}

function normalizeSubscriptionDate(value) {
  const date = String(value || "").trim();
  return /^\d{4}-\d{2}-\d{2}$/.test(date) ? date : "";
}

function subscriptionToday() {
  return new Intl.DateTimeFormat("en-CA", {
    timeZone: "Asia/Kolkata",
    year: "numeric",
    month: "2-digit",
    day: "2-digit"
  }).format(new Date());
}

function addSubscriptionDays(dateValue, days) {
  const date = new Date(`${dateValue}T00:00:00Z`);
  if (Number.isNaN(date.getTime())) return "";
  date.setUTCDate(date.getUTCDate() + days);
  return date.toISOString().slice(0, 10);
}

function subscriptionEndDateForCycleServer(startDate, billingCycle) {
  const start = new Date(`${startDate}T00:00:00Z`);
  if (Number.isNaN(start.getTime())) return "";
  const normalizedCycle = String(billingCycle || "Monthly").trim().toLowerCase();
  const cycleMonths = normalizedCycle === "quarterly" || normalizedCycle === "quarter"
    ? 3
    : normalizedCycle === "yearly" || normalizedCycle === "year" || normalizedCycle === "annual" || normalizedCycle === "annually"
      ? 12
      : normalizedCycle === "one-time" || normalizedCycle === "one time" || normalizedCycle === "onetime"
        ? 0
        : 1;
  if (!cycleMonths) return startDate;
  const target = new Date(Date.UTC(start.getUTCFullYear(), start.getUTCMonth() + cycleMonths, 1));
  const lastTargetDay = new Date(Date.UTC(target.getUTCFullYear(), target.getUTCMonth() + 1, 0)).getUTCDate();
  target.setUTCDate(Math.min(start.getUTCDate(), lastTargetDay) - 1);
  return target.toISOString().slice(0, 10);
}

function subscriptionPlanBreakdownServer(plan, vehicleCount) {
  const count = Math.max(0, Math.floor(Number(vehicleCount) || 0));
  const tiers = parseSubscriptionJson(plan?.pricing_tiers_json ?? plan?.pricingTiers, []);
  const tier = tiers.find((item) => count >= Number(item?.min || 0) && (item?.max === null || item?.max === undefined || count <= Number(item.max)));
  if (tier) return { vehicleCount: count, total: count * Math.max(0, Number(tier.rate || 0)) };
  const includedVehicles = Math.max(0, Number(plan?.included_vehicles ?? plan?.includedVehicles ?? 0));
  const extraVehicles = Math.max(0, count - includedVehicles);
  const total = Math.max(0, Number(plan?.price || 0)) + extraVehicles * Math.max(0, Number(plan?.extra_vehicle_price ?? plan?.extraVehiclePrice ?? 0));
  return { vehicleCount: count, total };
}

function razorpayConfigured() {
  return /^rzp_(test|live)_[A-Za-z0-9]+$/.test(RAZORPAY_KEY_ID)
    && RAZORPAY_KEY_SECRET.length >= 10
    && !/^your[_-]?razorpay/i.test(RAZORPAY_KEY_SECRET);
}

function razorpayHealth() {
  return {
    configured: razorpayConfigured(),
    webhookConfigured: Boolean(RAZORPAY_WEBHOOK_SECRET)
  };
}

async function razorpayRequest(endpoint, options = {}) {
  if (!razorpayConfigured()) throw new Error("Razorpay test keys are not configured on the backend.");
  const response = await fetch(`https://api.razorpay.com/v1${endpoint}`, {
    ...options,
    headers: {
      Authorization: `Basic ${Buffer.from(`${RAZORPAY_KEY_ID}:${RAZORPAY_KEY_SECRET}`).toString("base64")}`,
      "Content-Type": "application/json",
      ...(options.headers || {})
    }
  });
  const result = await response.json().catch(() => ({}));
  if (!response.ok) throw new Error(result?.error?.description || result?.error?.reason || "Razorpay request failed.");
  return result;
}

function safeSignatureEqual(left, right) {
  const leftBuffer = Buffer.from(String(left || ""));
  const rightBuffer = Buffer.from(String(right || ""));
  return leftBuffer.length > 0 && leftBuffer.length === rightBuffer.length && crypto.timingSafeEqual(leftBuffer, rightBuffer);
}

function razorpayCheckoutSignature(orderId, paymentId) {
  return crypto.createHmac("sha256", RAZORPAY_KEY_SECRET).update(`${orderId}|${paymentId}`).digest("hex");
}

function razorpayWebhookSignature(rawBody) {
  return crypto.createHmac("sha256", RAZORPAY_WEBHOOK_SECRET).update(rawBody).digest("hex");
}

async function subscriptionCustomerContext(req) {
  const clientIds = dbAvailable ? await mysqlClientIdsForRequest(req) : [...memoryClientIdsForRequest(req)];
  return { clientIds, customerId: clientIds[0] || "" };
}

async function subscriptionPlanForCheckout(planId) {
  if (!dbAvailable) return memorySubscriptionPlans.find((item) => item.id === planId) || null;
  const [rows] = await pool.query("SELECT * FROM subscription_plans WHERE id = ? LIMIT 1", [planId]);
  return rows[0] || null;
}

async function customerVehicleCountForSubscription(clientIds) {
  if (!clientIds.length) return 0;
  if (!dbAvailable) return memoryVehicles.filter((item) => clientIds.includes(item.client_id) && item.status !== "Sold").length;
  const placeholders = clientIds.map(() => "?").join(",");
  const [rows] = await pool.query(`SELECT COUNT(*) AS vehicle_count FROM vehicles WHERE client_id IN (${placeholders}) AND status <> 'Sold'`, clientIds);
  return Number(rows[0]?.vehicle_count || 0);
}

async function subscriptionCustomerForPaymentLink(customerId) {
  if (!dbAvailable) {
    return memoryClients.find((client) => String(client.id) === String(customerId)) || null;
  }
  const [rows] = await pool.query(
    "SELECT id, name, email, phone FROM clients WHERE id = ? LIMIT 1",
    [customerId]
  );
  return rows[0] || null;
}

async function activeSubscriptionEndDateForCustomer(customerId) {
  const id = String(customerId || "").trim();
  if (!id) return "";
  const today = subscriptionToday();
  if (!dbAvailable) {
    const current = memorySubscriptionSubscribers
      .filter((item) => String(item.customerId || item.customer_id) === id)
      .sort((first, second) => String(second.endDate || "").localeCompare(String(first.endDate || "")))[0];
    const endDate = normalizeSubscriptionDate(current?.endDate || current?.end_date);
    return endDate && endDate >= today ? endDate : "";
  }
  const [rows] = await pool.query(
    "SELECT end_date FROM subscription_subscribers WHERE customer_id = ? ORDER BY end_date DESC, created_at DESC LIMIT 1",
    [id]
  );
  const endDate = normalizeSubscriptionDate(rows[0]?.end_date);
  return endDate && endDate >= today ? endDate : "";
}

async function rememberSubscriptionPaymentLink(paymentLink) {
  const record = {
    paymentLinkId: String(paymentLink.id || "").trim(),
    customerId: String(paymentLink.customerId || "").trim(),
    planId: String(paymentLink.planId || "").trim(),
    amount: Number(paymentLink.amount || 0),
    status: String(paymentLink.status || "created").trim(),
    shortUrl: String(paymentLink.shortUrl || "").trim(),
    payload: paymentLink.payload || {}
  };
  if (!record.paymentLinkId || !record.customerId || !record.planId) return;
  if (!dbAvailable) {
    const index = memorySubscriptionPaymentLinks.findIndex((item) => item.paymentLinkId === record.paymentLinkId);
    if (index >= 0) memorySubscriptionPaymentLinks[index] = { ...memorySubscriptionPaymentLinks[index], ...record };
    else memorySubscriptionPaymentLinks.unshift(record);
    return;
  }
  await pool.query(
    `INSERT INTO subscription_payment_links
      (payment_link_id, customer_id, plan_id, amount, status, short_url, payload_json)
     VALUES (?, ?, ?, ?, ?, ?, ?)
     ON DUPLICATE KEY UPDATE status = VALUES(status), short_url = VALUES(short_url), payload_json = VALUES(payload_json)`,
    [record.paymentLinkId, record.customerId, record.planId, record.amount, record.status, record.shortUrl, JSON.stringify(record.payload)]
  );
}

async function markSubscriptionPaymentLinkPaid(paymentLinkId, payload) {
  const id = String(paymentLinkId || "").trim();
  if (!id) return;
  if (!dbAvailable) {
    const item = memorySubscriptionPaymentLinks.find((entry) => entry.paymentLinkId === id);
    if (item) {
      item.status = "paid";
      item.payload = payload || item.payload;
    }
    return;
  }
  await pool.query(
    "UPDATE subscription_payment_links SET status = 'paid', payload_json = ? WHERE payment_link_id = ?",
    [JSON.stringify(payload || {}), id]
  );
}

async function reusableSubscriptionPaymentLink(customerId, planId, amount) {
  const customerKey = String(customerId || "").trim();
  const planKey = String(planId || "").trim();
  const expectedAmount = Number(amount || 0);
  if (!customerKey || !planKey || expectedAmount <= 0) return null;

  let records = [];
  if (!dbAvailable) {
    records = memorySubscriptionPaymentLinks
      .filter((item) => item.customerId === customerKey && item.planId === planKey && ["created", "partially_paid"].includes(String(item.status).toLowerCase()))
      .slice(0, 5);
  } else {
    const [rows] = await pool.query(
      `SELECT payment_link_id, customer_id, plan_id, amount, status, short_url
       FROM subscription_payment_links
       WHERE customer_id = ? AND plan_id = ? AND status IN ('created', 'partially_paid')
       ORDER BY created_at DESC LIMIT 5`,
      [customerKey, planKey]
    );
    records = rows;
  }

  for (const record of records) {
    const paymentLinkId = String(record.paymentLinkId || record.payment_link_id || "").trim();
    if (!paymentLinkId) continue;
    let paymentLink;
    try {
      paymentLink = await razorpayRequest(`/payment_links/${encodeURIComponent(paymentLinkId)}`);
    } catch (error) {
      console.warn("Existing Razorpay Payment Link check failed", error.message || error);
      continue;
    }
    const remoteStatus = String(paymentLink.status || "").toLowerCase();
    if (remoteStatus === "paid" || Number(paymentLink.amount_paid || 0) >= Number(paymentLink.amount || record.amount || 0)) continue;
    if (!["created", "partially_paid"].includes(remoteStatus)) continue;
    if (Number(paymentLink.amount || record.amount || 0) !== expectedAmount) continue;
    const shortUrl = String(paymentLink.short_url || record.short_url || "").trim();
    if (!shortUrl) continue;
    return {
      id: paymentLink.id || paymentLinkId,
      shortUrl,
      amount: Number(paymentLink.amount || record.amount || 0),
      currency: paymentLink.currency || "INR"
    };
  }
  return null;
}

async function syncPaidPaymentLinksForCustomer(customerId) {
  if (!razorpayConfigured()) return null;
  const id = String(customerId || "").trim();
  if (!id) return null;
  let records = [];
  if (!dbAvailable) {
    records = memorySubscriptionPaymentLinks.filter((item) => item.customerId === id && !["paid", "cancelled", "expired"].includes(item.status)).slice(0, 10);
  } else {
    const [rows] = await pool.query(
      `SELECT payment_link_id, customer_id, plan_id, amount, status, payload_json
       FROM subscription_payment_links
       WHERE customer_id = ? AND status NOT IN ('paid', 'cancelled', 'expired')
       ORDER BY created_at DESC LIMIT 10`,
      [id]
    );
    records = rows;
  }
  for (const record of records) {
    const paymentLinkId = String(record.paymentLinkId || record.payment_link_id || "").trim();
    if (!paymentLinkId) continue;
    const paymentLink = await razorpayRequest(`/payment_links/${encodeURIComponent(paymentLinkId)}`);
    const isPaid = String(paymentLink.status || "").toLowerCase() === "paid"
      || Number(paymentLink.amount_paid || 0) >= Number(paymentLink.amount || record.amount || 0);
    if (!isPaid) continue;
    const paymentId = String(paymentLink.payments?.[0]?.payment_id || paymentLink.payment_id || "").trim();
    if (!paymentId) continue;
    const result = await activateSubscriptionFromPayment({
      paymentId,
      orderId: String(paymentLink.order_id || paymentLinkId),
      customerId: id,
      planId: String(record.planId || record.plan_id || paymentLink.notes?.planId || "").trim(),
      source: "payment_link_poll",
      payload: paymentLink
    });
    await markSubscriptionPaymentLinkPaid(paymentLinkId, paymentLink);
    return result;
  }
  return null;
}

async function activateSubscriptionFromPayment({ paymentId, orderId, customerId, planId, source, payload }) {
  const today = subscriptionToday();
  const plan = await subscriptionPlanForCheckout(planId);
  if (!plan) throw new Error("Subscription plan not found.");
  const billingCycle = plan.billing_cycle || plan.billingCycle || "Monthly";

  if (!dbAvailable) {
    if (memorySubscriptionPayments.has(paymentId)) return { alreadyProcessed: true };
    memorySubscriptionPayments.add(paymentId);
    const current = memorySubscriptionSubscribers.find((item) => item.customerId === customerId);
    const startDate = current?.endDate && current.endDate >= today ? addSubscriptionDays(current.endDate, 1) : today;
    const endDate = subscriptionEndDateForCycleServer(startDate, billingCycle);
    const next = { id: current?.id || `subscription-${Date.now()}`, customerId, planId, startDate, endDate, createdAt: current?.createdAt || new Date().toISOString() };
    const index = memorySubscriptionSubscribers.findIndex((item) => item.id === next.id);
    if (index >= 0) memorySubscriptionSubscribers[index] = next;
    else memorySubscriptionSubscribers.unshift(next);
    return { alreadyProcessed: false, subscription: next };
  }

  const connection = await pool.getConnection();
  try {
    await connection.beginTransaction();
    const [paymentInsert] = await connection.query(
      `INSERT IGNORE INTO subscription_payments (payment_id, order_id, customer_id, plan_id, status, source, payload_json)
       VALUES (?, ?, ?, ?, 'processed', ?, ?)`,
      [paymentId, orderId, customerId, planId, source || "checkout", JSON.stringify(payload || {})]
    );
    if (!paymentInsert.affectedRows) {
      await connection.commit();
      return { alreadyProcessed: true };
    }
    const [subscriberRows] = await connection.query(
      "SELECT * FROM subscription_subscribers WHERE customer_id = ? ORDER BY end_date DESC, created_at DESC LIMIT 1",
      [customerId]
    );
    const current = subscriberRows[0];
    const startDate = current?.end_date && current.end_date >= today ? addSubscriptionDays(current.end_date, 1) : today;
    const endDate = subscriptionEndDateForCycleServer(startDate, billingCycle);
    const subscriberId = current?.id || `subscription-${Date.now()}-${crypto.randomBytes(3).toString("hex")}`;
    await connection.query(
      `INSERT INTO subscription_subscribers (id, customer_id, plan_id, start_date, end_date)
       VALUES (?, ?, ?, ?, ?)
       ON DUPLICATE KEY UPDATE customer_id = VALUES(customer_id), plan_id = VALUES(plan_id), start_date = VALUES(start_date), end_date = VALUES(end_date)`,
      [subscriberId, customerId, planId, startDate, endDate]
    );
    await connection.commit();
    return { alreadyProcessed: false, subscription: { id: subscriberId, customerId, planId, startDate, endDate } };
  } catch (error) {
    await connection.rollback();
    throw error;
  } finally {
    connection.release();
  }
}

// Subscription workspace records are admin-only and persisted in MySQL.
app.get("/api/subscriptions", asyncHandler(async (req, res) => {
  if (denyUnlessAdmin(req, res)) return;
  await pingDb();
  if (!dbAvailable) {
    return res.json({ plans: memorySubscriptionPlans, subscribers: memorySubscriptionSubscribers, paymentDetails: memorySubscriptionPayment, mode: "memory" });
  }
  const planColumns = await ensureSubscriptionPlanColumns();
  const planOrderColumn = planColumns.has("created_at") ? "created_at" : "id";
  const [planRows] = await pool.query(`SELECT * FROM subscription_plans ORDER BY ${planOrderColumn}, id`);
  const [subscriberRows] = await pool.query("SELECT * FROM subscription_subscribers ORDER BY created_at DESC");
  const [settingRows] = await pool.query("SELECT setting_value FROM settings WHERE setting_key = 'subscription_payment' LIMIT 1");
  const paymentDetails = settingRows.length ? parseSubscriptionJson(settingRows[0].setting_value, {}) : {};
  res.json({
    plans: planRows.map(subscriptionPlanResponse),
    subscribers: subscriberRows.map(subscriptionSubscriberResponse),
    paymentDetails: { paymentLink: paymentDetails.paymentLink || "", qrCodeUrl: paymentDetails.qrCodeUrl || "" },
    mode: "mysql"
  });
}));

// Customers only need their own subscription status.
app.get("/api/subscriptions/me", asyncHandler(async (req, res) => {
  if (!isCustomerRequest(req)) return res.status(403).json({ error: "Customer permission required." });
  await pingDb();
  if (!dbAvailable) {
    const allowedClientIds = memoryClientIdsForRequest(req);
    const subscriber = memorySubscriptionSubscribers
      .filter((item) => allowedClientIds.has(item.customerId))
      .sort((first, second) => String(second.endDate || "").localeCompare(String(first.endDate || "")))[0] || null;
    const plan = subscriber ? memorySubscriptionPlans.find((item) => item.id === subscriber.planId) || null : null;
    return res.json({
      subscription: subscriber,
      plan,
      paymentDetails: memorySubscriptionPayment,
      mode: "memory"
    });
  }

  const clientIds = await mysqlClientIdsForRequest(req);
  let subscription = null;
  let plan = null;
  if (clientIds.length) {
    try {
      await syncPaidPaymentLinksForCustomer(clientIds[0]);
    } catch (error) {
      console.warn("Paid Razorpay Payment Link sync failed", error.message || error);
    }
    const placeholders = clientIds.map(() => "?").join(",");
    const [rows] = await pool.query(
      `SELECT s.*, p.id AS plan_id_value, p.name AS plan_name, p.price,
          p.billing_cycle, p.included_vehicles, p.extra_vehicle_price,
          p.pricing_tiers_json, p.description, p.features_json, p.created_at AS plan_created_at
       FROM subscription_subscribers s
       LEFT JOIN subscription_plans p ON p.id = s.plan_id
       WHERE s.customer_id IN (${placeholders})
       ORDER BY s.end_date DESC, s.created_at DESC
       LIMIT 1`,
      clientIds
    );
    if (rows.length) {
      subscription = subscriptionSubscriberResponse(rows[0]);
      plan = rows[0].plan_id_value ? subscriptionPlanResponse({
        id: rows[0].plan_id_value,
        slug: rows[0].plan_id_value,
        name: rows[0].plan_name,
        price: rows[0].price,
        billing_cycle: rows[0].billing_cycle,
        included_vehicles: rows[0].included_vehicles,
        extra_vehicle_price: rows[0].extra_vehicle_price,
        pricing_tiers_json: rows[0].pricing_tiers_json,
        description: rows[0].description,
        features_json: rows[0].features_json,
        created_at: rows[0].plan_created_at
      }) : null;
    }
  }

  const [settingRows] = await pool.query("SELECT setting_value FROM settings WHERE setting_key = 'subscription_payment' LIMIT 1");
  const paymentDetails = settingRows.length ? parseSubscriptionJson(settingRows[0].setting_value, {}) : {};
  res.json({
    subscription,
    plan,
    paymentDetails: { paymentLink: paymentDetails.paymentLink || "", qrCodeUrl: paymentDetails.qrCodeUrl || "" },
    mode: "mysql"
  });
}));

// Create a trusted Razorpay order for the signed-in customer. The amount is
// calculated from the server-side plan and vehicle count, never from the UI.
app.post("/api/subscriptions/checkout", asyncHandler(async (req, res) => {
  if (!isCustomerRequest(req)) return res.status(403).json({ error: "Customer permission required." });
  if (!razorpayConfigured()) return res.status(503).json({ error: "Razorpay test keys are not configured on the backend." });
  const planId = String(req.body?.planId || "").trim();
  if (!planId) return res.status(400).json({ error: "Subscription plan is required." });
  const { clientIds, customerId } = await subscriptionCustomerContext(req);
  if (!customerId) return res.status(400).json({ error: "Customer account could not be resolved." });
  const plan = await subscriptionPlanForCheckout(planId);
  if (!plan) return res.status(404).json({ error: "Subscription plan not found." });
  const vehicleCount = await customerVehicleCountForSubscription(clientIds);
  const breakdown = subscriptionPlanBreakdownServer(plan, vehicleCount);
  const amount = Math.round(Number(breakdown.total || 0) * 100);
  if (amount <= 0) return res.status(400).json({ error: "This subscription plan has no payable amount." });
  const receipt = `sub_${Date.now()}_${crypto.randomBytes(4).toString("hex")}`;
  const order = await razorpayRequest("/orders", {
    method: "POST",
    body: JSON.stringify({
      amount,
      currency: "INR",
      receipt,
      notes: { customerId, planId, vehicleCount: String(vehicleCount) }
    })
  });
  res.json({
    keyId: RAZORPAY_KEY_ID,
    orderId: order.id,
    amount: order.amount,
    currency: order.currency,
    planId,
    planName: plan.name,
    vehicleCount,
    receipt
  });
}));

// Create a customer-specific Razorpay Payment Link for admin WhatsApp sharing.
// The app customer and plan IDs are stored in Razorpay notes so the paid-link
// webhook can renew the correct subscription automatically.
app.post("/api/subscriptions/payment-link", asyncHandler(async (req, res) => {
  if (denyUnlessAdmin(req, res)) return;
  if (!razorpayConfigured()) return res.status(503).json({ error: "Razorpay test keys are not configured on the backend." });
  const customerId = String(req.body?.customerId || "").trim();
  let planId = String(req.body?.planId || "").trim();
  if (!customerId) return res.status(400).json({ error: "Customer is required." });
  await pingDb();
  const activeEndDate = await activeSubscriptionEndDateForCustomer(customerId);
  if (activeEndDate) {
    return res.status(409).json({ error: `Customer already has an active plan until ${activeEndDate}. Plan can be changed after expiry.` });
  }
  const customer = await subscriptionCustomerForPaymentLink(customerId);
  if (!customer) return res.status(404).json({ error: "Customer not found." });
  if (!planId) {
    if (dbAvailable) {
      const [rows] = await pool.query(
        "SELECT plan_id FROM subscription_subscribers WHERE customer_id = ? ORDER BY end_date DESC, created_at DESC LIMIT 1",
        [customerId]
      );
      planId = String(rows[0]?.plan_id || "").trim();
    } else {
      planId = String(memorySubscriptionSubscribers.find((item) => item.customerId === customerId)?.planId || "").trim();
    }
  }
  if (!planId) return res.status(400).json({ error: "Customer subscription plan is required." });
  const plan = await subscriptionPlanForCheckout(planId);
  if (!plan) return res.status(404).json({ error: "Subscription plan not found." });
  const vehicleCount = await customerVehicleCountForSubscription([customerId]);
  const breakdown = subscriptionPlanBreakdownServer(plan, vehicleCount);
  const amount = Math.round(Number(breakdown.total || 0) * 100);
  if (amount <= 0) return res.status(400).json({ error: "This subscription plan has no payable amount." });
  const existingPaymentLink = await reusableSubscriptionPaymentLink(customerId, planId, amount);
  if (existingPaymentLink) {
    return res.json({
      ok: true,
      paymentLinkId: existingPaymentLink.id,
      shortUrl: existingPaymentLink.shortUrl,
      amount: existingPaymentLink.amount,
      currency: existingPaymentLink.currency,
      customerId,
      planId,
      reused: true
    });
  }
  const phoneDigits = String(customer.phone || "").replace(/\D/g, "");
  const contact = phoneDigits.length === 10 ? `+91${phoneDigits}` : phoneDigits ? `+${phoneDigits}` : "";
  const email = String(customer.email || "").trim();
  const paymentLink = await razorpayRequest("/payment_links", {
    method: "POST",
    body: JSON.stringify({
      amount,
      currency: "INR",
      accept_partial: false,
      reference_id: `sub-${customerId}-${Date.now()}`.slice(0, 40),
      description: `${plan.name} subscription renewal`,
      customer: {
        name: String(customer.name || "Customer").trim(),
        ...(contact ? { contact } : {}),
        ...(email ? { email } : {})
      },
      notify: { sms: false, email: false },
      reminder_enable: false,
      notes: { customerId, planId, vehicleCount: String(vehicleCount) }
    })
  });
  await rememberSubscriptionPaymentLink({
    id: paymentLink.id,
    customerId,
    planId,
    amount: paymentLink.amount,
    status: paymentLink.status,
    shortUrl: paymentLink.short_url,
    payload: paymentLink
  });
  res.json({
    ok: true,
    paymentLinkId: paymentLink.id,
    shortUrl: paymentLink.short_url,
    amount: paymentLink.amount,
    currency: paymentLink.currency,
    customerId,
    planId
  });
}));

// Immediate Checkout callback verification. The webhook remains the durable
// fallback for cases where the customer closes the browser after paying.
app.post("/api/subscriptions/verify-payment", asyncHandler(async (req, res) => {
  if (!isCustomerRequest(req)) return res.status(403).json({ error: "Customer permission required." });
  if (!razorpayConfigured()) return res.status(503).json({ error: "Razorpay test keys are not configured on the backend." });
  const paymentId = String(req.body?.razorpay_payment_id || "").trim();
  const orderId = String(req.body?.razorpay_order_id || "").trim();
  const signature = String(req.body?.razorpay_signature || "").trim();
  const planId = String(req.body?.planId || "").trim();
  if (!paymentId || !orderId || !signature || !planId) return res.status(400).json({ error: "Razorpay payment response is incomplete." });
  if (!safeSignatureEqual(razorpayCheckoutSignature(orderId, paymentId), signature)) return res.status(400).json({ error: "Razorpay payment signature is invalid." });
  const { clientIds, customerId } = await subscriptionCustomerContext(req);
  const order = await razorpayRequest(`/orders/${encodeURIComponent(orderId)}`);
  if (String(order?.notes?.customerId || "") !== String(customerId) || String(order?.notes?.planId || "") !== planId) {
    return res.status(403).json({ error: "Razorpay order does not belong to this customer or plan." });
  }
  if (order.status !== "paid") return res.status(400).json({ error: "Razorpay order is not marked paid yet." });
  const payment = await razorpayRequest(`/payments/${encodeURIComponent(paymentId)}`);
  if (!["captured", "authorized"].includes(String(payment.status || "").toLowerCase())) return res.status(400).json({ error: "Razorpay payment is not successful yet." });
  const result = await activateSubscriptionFromPayment({ paymentId, orderId, customerId, planId, source: "checkout", payload: { orderId, paymentId, clientIds } });
  res.json({ ok: true, alreadyProcessed: result.alreadyProcessed, subscription: result.subscription || null });
}));

// Razorpay calls this endpoint without our bearer token. Validate the raw
// request body before trusting any payment state from the webhook.
app.post("/api/razorpay/webhook", asyncHandler(async (req, res) => {
  if (!RAZORPAY_WEBHOOK_SECRET) return res.status(503).json({ error: "RAZORPAY_WEBHOOK_SECRET is not configured on the backend." });
  const rawBody = req.rawBody;
  const signature = String(req.headers["x-razorpay-signature"] || "").trim();
  if (!rawBody || !safeSignatureEqual(razorpayWebhookSignature(rawBody), signature)) return res.status(400).json({ error: "Invalid Razorpay webhook signature." });
  const event = String(req.body?.event || "");
  if (!["order.paid", "payment.captured", "payment_link.paid"].includes(event)) return res.json({ ok: true, ignored: event });
  const paymentEntity = req.body?.payload?.payment?.entity || {};
  const orderEntity = req.body?.payload?.order?.entity || {};
  const paymentLinkEntity = req.body?.payload?.payment_link?.entity || {};
  const paymentId = String(paymentEntity.id || "").trim();
  const paymentLinkId = String(paymentLinkEntity.id || "").trim();
  let resolvedPaymentLink = paymentLinkEntity;
  if (event === "payment_link.paid" && paymentLinkId && (!paymentId || !resolvedPaymentLink.notes?.customerId || !resolvedPaymentLink.notes?.planId)) {
    resolvedPaymentLink = await razorpayRequest(`/payment_links/${encodeURIComponent(paymentLinkId)}`);
  }
  const resolvedPaymentId = paymentId || String(resolvedPaymentLink.payments?.[0]?.payment_id || resolvedPaymentLink.payment_id || "").trim();
  const orderId = String(orderEntity.id || paymentEntity.order_id || resolvedPaymentLink.order_id || paymentLinkId).trim();
  if (!resolvedPaymentId || !orderId) return res.json({ ok: true, ignored: "missing payment or order id" });
  const order = event === "payment_link.paid"
    ? resolvedPaymentLink
    : event === "order.paid" && orderEntity.id
      ? orderEntity
      : await razorpayRequest(`/orders/${encodeURIComponent(orderId)}`);
  const customerId = String(order?.notes?.customerId || "").trim();
  const planId = String(order?.notes?.planId || "").trim();
  if (!customerId || !planId) return res.json({ ok: true, ignored: "missing subscription notes" });
  const result = await activateSubscriptionFromPayment({ paymentId: resolvedPaymentId, orderId, customerId, planId, source: event === "payment_link.paid" ? "payment_link" : "webhook", payload: req.body });
  if (event === "payment_link.paid") await markSubscriptionPaymentLinkPaid(paymentLinkId, req.body);
  res.json({ ok: true, alreadyProcessed: result.alreadyProcessed });
}));

app.post("/api/subscription-plans", asyncHandler(async (req, res) => {
  if (denyUnlessAdmin(req, res)) return;
  await pingDb();
  if (!dbAvailable) {
    const plan = normalizeSubscriptionPlan(req.body);
    if (!plan) return res.status(400).json({ error: "Plan name and id are required." });
    const index = memorySubscriptionPlans.findIndex((item) => item.id === plan.id);
    if (index >= 0) memorySubscriptionPlans[index] = plan;
    else memorySubscriptionPlans.push(plan);
    return res.status(201).json(plan);
  }
  const planColumns = await ensureSubscriptionPlanColumns();
  const plan = normalizeSubscriptionPlan(req.body);
  if (!plan) return res.status(400).json({ error: "Plan name and id are required." });
  const planValues = [
    ["id", plan.id],
    ["slug", plan.slug],
    ["name", plan.name],
    ["price", plan.price],
    ["billing_cycle", plan.billingCycle],
    ["included_vehicles", plan.includedVehicles],
    ["extra_vehicle_price", plan.extraVehiclePrice],
    ["pricing_tiers_json", JSON.stringify(plan.pricingTiers)],
    ["description", plan.description],
    ["features_json", JSON.stringify(plan.features)]
  ].filter(([column]) => planColumns.has(column));
  const insertColumns = planValues.map(([column]) => column);
  const updateColumns = insertColumns.filter((column) => column !== "id");
  const updateSql = updateColumns.length
    ? ` ON DUPLICATE KEY UPDATE ${updateColumns.map((column) => `${column} = VALUES(${column})`).join(", ")}`
    : "";
  await pool.query(
    `INSERT INTO subscription_plans (${insertColumns.join(", ")}) VALUES (${insertColumns.map(() => "?").join(", ")})${updateSql}`,
    planValues.map(([, value]) => value)
  );
  const [rows] = await pool.query("SELECT * FROM subscription_plans WHERE id = ?", [plan.id]);
  res.status(201).json(subscriptionPlanResponse(rows[0]));
}));

app.delete("/api/subscription-plans/:id", asyncHandler(async (req, res) => {
  if (denyUnlessAdmin(req, res)) return;
  await pingDb();
  if (!dbAvailable) {
    const index = memorySubscriptionPlans.findIndex((item) => item.id === req.params.id);
    if (index >= 0) memorySubscriptionPlans.splice(index, 1);
    return res.json({ ok: true, id: req.params.id, mode: "memory" });
  }
  await ensureSubscriptionPlanColumns();
  await pool.query("DELETE FROM subscription_plans WHERE id = ?", [req.params.id]);
  res.json({ ok: true, id: req.params.id, mode: "mysql" });
}));

app.post("/api/subscription-subscribers", asyncHandler(async (req, res) => {
  if (denyUnlessAdmin(req, res)) return;
  const id = String(req.body?.id || "").trim();
  const customerId = String(req.body?.customerId || "").trim();
  const planId = String(req.body?.planId || "").trim();
  const startDate = normalizeSubscriptionDate(req.body?.startDate);
  const endDate = normalizeSubscriptionDate(req.body?.endDate);
  if (!id || !customerId || !planId || !startDate || !endDate) return res.status(400).json({ error: "Subscriber, plan, start date and expiry date are required." });
  await pingDb();
  const activeEndDate = await activeSubscriptionEndDateForCustomer(customerId);
  if (activeEndDate) {
    return res.status(409).json({ error: `Customer already has an active plan until ${activeEndDate}. Plan can be changed after expiry.` });
  }
  if (!dbAvailable) {
    const item = { id, customerId, planId, startDate, endDate, createdAt: new Date().toISOString() };
    const index = memorySubscriptionSubscribers.findIndex((row) => row.id === id);
    if (index >= 0) memorySubscriptionSubscribers[index] = item;
    else memorySubscriptionSubscribers.unshift(item);
    return res.status(201).json(item);
  }
  const [customerRows] = await pool.query("SELECT id FROM clients WHERE id = ? LIMIT 1", [customerId]);
  if (!customerRows.length) return res.status(400).json({ error: "Customer not found." });
  const [planRows] = await pool.query("SELECT id FROM subscription_plans WHERE id = ? LIMIT 1", [planId]);
  if (!planRows.length) return res.status(400).json({ error: "Plan not found." });
  await pool.query(
    `INSERT INTO subscription_subscribers (id, customer_id, plan_id, start_date, end_date)
     VALUES (?, ?, ?, ?, ?)
     ON DUPLICATE KEY UPDATE customer_id = VALUES(customer_id), plan_id = VALUES(plan_id), start_date = VALUES(start_date), end_date = VALUES(end_date)`,
    [id, customerId, planId, startDate, endDate]
  );
  const [rows] = await pool.query("SELECT * FROM subscription_subscribers WHERE id = ?", [id]);
  res.status(201).json(subscriptionSubscriberResponse(rows[0]));
}));

app.delete("/api/subscription-subscribers/:id", asyncHandler(async (req, res) => {
  if (denyUnlessAdmin(req, res)) return;
  await pingDb();
  if (!dbAvailable) {
    const index = memorySubscriptionSubscribers.findIndex((item) => item.id === req.params.id);
    if (index >= 0) memorySubscriptionSubscribers.splice(index, 1);
    return res.json({ ok: true, id: req.params.id, mode: "memory" });
  }
  await pool.query("DELETE FROM subscription_subscribers WHERE id = ?", [req.params.id]);
  res.json({ ok: true, id: req.params.id, mode: "mysql" });
}));

app.put("/api/subscription-payment", asyncHandler(async (req, res) => {
  if (denyUnlessAdmin(req, res)) return;
  const paymentDetails = { paymentLink: String(req.body?.paymentLink || "").trim(), qrCodeUrl: String(req.body?.qrCodeUrl || "").trim() };
  await pingDb();
  if (!dbAvailable) {
    memorySubscriptionPayment = paymentDetails;
    return res.json({ ...paymentDetails, mode: "memory" });
  }
  await upsertSetting("subscription_payment", JSON.stringify(paymentDetails));
  res.json({ ...paymentDetails, mode: "mysql" });
}));

app.get("/api/clients", asyncHandler(async (req, res) => {
  await pingDb();
  if (!dbAvailable) {
    if (isAdminRequest(req)) {
      for (const user of memoryUsers.filter((item) => ["Customer", "Owner"].includes(item.role))) {
        const clientId = user.id.startsWith("u-") ? `c-${user.id.slice(2)}` : "";
        if (clientId && !memoryClients.some((client) => client.id === clientId)) {
          memoryClients.push({ id: clientId, name: user.name, email: user.email || "", city: "", phone: "", caller_id: null });
        }
      }
    }
    const allowed = memoryClientIdsForRequest(req);
    return res.json(allowed ? memoryClients.filter((client) => allowed.has(client.id)) : memoryClients);
  }
  await ensureClientsEmailColumn();
  if (isAdminRequest(req)) {
    const [accountRows] = await pool.query("SELECT id, name, email FROM users WHERE role IN ('Customer', 'Owner')");
    const [existingRows] = await pool.query("SELECT id FROM clients");
    const existingIds = new Set(existingRows.map((row) => row.id));
    for (const account of accountRows) {
      const clientId = account.id.startsWith("u-") ? `c-${account.id.slice(2)}` : "";
      if (!clientId || existingIds.has(clientId)) continue;
      await pool.query(
        "INSERT INTO clients (id, name, email, city, phone, caller_id) VALUES (?, ?, ?, '', '', NULL)",
        [clientId, account.name, account.email || ""]
      );
      existingIds.add(clientId);
    }
  }
  const allowed = await mysqlClientIdsForRequest(req);
  const scope = allowed ? sqlScope(allowed, "id") : null;
  const [rows] = await pool.query(`SELECT * FROM clients${scope ? ` WHERE ${scope.clause}` : ""}`, scope?.params || []);
  res.json(rows);
}));

app.get("/api/clients/:id", asyncHandler(async (req, res) => {
  await pingDb();
  if (!dbAvailable) {
    const row = memoryClients.find((c) => c.id === req.params.id);
    const allowed = memoryClientIdsForRequest(req);
    if (!row || (allowed && !allowed.has(row.id))) return res.status(404).json({ error: "Client not found" });
    return res.json(row);
  }
  await ensureClientsEmailColumn();
  const allowed = await mysqlClientIdsForRequest(req);
  const scope = allowed ? sqlScope(allowed, "id") : null;
  const [rows] = await pool.query(`SELECT * FROM clients WHERE id = ?${scope ? ` AND ${scope.clause}` : ""}`, [req.params.id, ...(scope?.params || [])]);
  if (!rows.length) return res.status(404).json({ error: "Client not found" });
  res.json(rows[0]);
}));

// ─── Vehicles ─────────────────────────────────────────────
app.get("/api/vehicles", asyncHandler(async (req, res) => {
  await pingDb();
  if (!dbAvailable) {
    const allowed = memoryClientIdsForRequest(req);
    const rows = allowed ? memoryVehicles.filter((vehicle) => allowed.has(vehicle.client_id)) : memoryVehicles;
    return res.json(rows.map((vehicle) => {
      const hasSaleClosing = memorySaleClosings.some((closing) => closing.vehicle_id === vehicle.id && closing.status === "Sold");
      const customerVehicle = isCustomerRequest(req) && vehicle.status === "Sold" && !hasSaleClosing
        ? { ...vehicle, status: "Listed", sold_date: null }
        : vehicle;
      return safeVehicleForRole(customerVehicle, req);
    }));
  }
  const allowed = await mysqlClientIdsForRequest(req);
  const scope = allowed ? sqlScope(allowed, "v.client_id") : null;
  if (isCustomerRequest(req)) await ensureSaleClosingsTable();
  const [rows] = await pool.query(
    `SELECT v.*, c.name AS client_name
            , EXISTS (SELECT 1 FROM sale_closings sc WHERE sc.vehicle_id = v.id AND sc.status = 'Sold') AS has_sold_closing
     FROM vehicles v
     LEFT JOIN clients c ON c.id = v.client_id`
     + (scope ? ` WHERE ${scope.clause}` : ""),
    scope?.params || []
  );
  res.json(rows.map((row) => {
    const customerVehicle = isCustomerRequest(req) && row.status === "Sold" && !Number(row.has_sold_closing)
      ? { ...row, status: "Listed", sold_date: null }
      : row;
    return safeVehicleForRole(customerVehicle, req);
  }));
}));

app.get("/api/vehicles/:id", asyncHandler(async (req, res) => {
  await pingDb();
  if (!dbAvailable) {
    const row = memoryVehicles.find((vehicle) => vehicle.id === req.params.id);
    const allowed = memoryClientIdsForRequest(req);
    if (!row || (allowed && !allowed.has(row.client_id))) return res.status(404).json({ error: "Vehicle not found" });
    return res.json(safeVehicleForRole(row, req));
  }
  const allowed = await mysqlClientIdsForRequest(req);
  const scope = allowed ? sqlScope(allowed, "v.client_id") : null;
  const [rows] = await pool.query(
    `SELECT v.*, c.name AS client_name
     FROM vehicles v
     LEFT JOIN clients c ON c.id = v.client_id
     WHERE v.id = ?${scope ? ` AND ${scope.clause}` : ""}`,
    [req.params.id, ...(scope?.params || [])]
  );
  if (!rows.length) return res.status(404).json({ error: "Vehicle not found" });
  res.json(safeVehicleForRole(rows[0], req));
}));

// ─── Due Tasks ───────────────────────────────────────────
app.get("/api/dues", asyncHandler(async (req, res) => {
  await pingDb();
  // Keep the customer dues view current even when the scheduled monitor has
  // not run since the last due date. This preserves date-based auto-payment
  // semantics while avoiding a stale Due/Overdue row on the next app open.
  try {
    await runDueDateMonitoring("dues-read");
  } catch (error) {
    console.error("[due-monitor] dues-read refresh failed:", error.message);
  }
  if (!dbAvailable) {
    const allowed = memoryClientIdsForRequest(req);
    if (isCustomerRequest(req)) {
    return res.json(deduplicateDueTasks(memoryDues.filter((task) => {
        if (!allowed.has(task.client_id)) return false;
        const vehicle = memoryVehicles.find((item) => item.id === task.vehicle_id);
        return String(vehicle?.status || "").toLowerCase() !== "sold";
      })));
    }
    return res.json(deduplicateDueTasks(allowed ? memoryDues.filter((task) => allowed.has(task.client_id)) : memoryDues));
  }
  const allowed = await mysqlClientIdsForRequest(req);
  if (isCustomerRequest(req)) {
    const scope = sqlScope(allowed, "d.client_id");
    const [rows] = await pool.query(
      "SELECT d.*, c.name AS client_name, v.reg_no AS vehicle_reg_no " +
      "FROM due_tasks d " +
      "LEFT JOIN clients c ON c.id = d.client_id " +
      "LEFT JOIN vehicles v ON v.id = d.vehicle_id " +
      "WHERE " + scope.clause + " AND (v.status IS NULL OR v.status <> 'Sold')",
      scope.params
    );
    return res.json(deduplicateDueTasks(rows));
  }
  const scope = allowed ? sqlScope(allowed, "d.client_id") : null;
  const [rows] = await pool.query(
    `SELECT d.*, c.name AS client_name, v.reg_no AS vehicle_reg_no
     FROM due_tasks d
     LEFT JOIN clients c ON c.id = d.client_id
     LEFT JOIN vehicles v ON v.id = d.vehicle_id` + (scope ? ` WHERE ${scope.clause}` : ""),
    scope?.params || []
  );
  res.json(deduplicateDueTasks(rows));
}));

// ─── Listings ────────────────────────────────────────────
app.get("/api/listings", asyncHandler(async (req, res) => {
  await pingDb();
  if (!dbAvailable) {
    const allowed = memoryClientIdsForRequest(req);
    if (req.auth.role === "Caller") return res.json([]);
    if (isCustomerRequest(req)) return res.json(memoryListings.filter((listing) => {
      const vehicle = memoryVehicles.find((item) => item.id === listing.vehicle_id);
      const hasSaleClosing = memorySaleClosings.some((item) => item.vehicle_id === listing.vehicle_id && item.status === "Sold");
      const effectiveVehicle = vehicle?.status === "Sold" && !hasSaleClosing ? { ...vehicle, status: "Listed" } : vehicle;
      const effectiveListing = String(listing.status || "").toLowerCase() === "sold" && !hasSaleClosing
        ? { ...listing, status: "Active" }
        : listing;
      const closing = memorySaleClosings.find((item) => item.listing_id === listing.id);
      return isPublicMarketplaceListing(effectiveListing, effectiveVehicle, closing);
    }).map((listing) => {
      const vehicle = memoryVehicles.find((item) => item.id === listing.vehicle_id);
      return normalizeListing({
        ...listing,
        is_owner: Boolean(vehicle && allowed.has(vehicle.client_id)),
        registration: vehicle?.reg_no || "",
        asset_type: vehicle?.type || "",
        vehicle_make: vehicle?.make || "",
        vehicle_model: vehicle?.model || ""
      });
    }));
    return res.json((allowed ? memoryListings.filter((listing) => {
      const vehicle = memoryVehicles.find((item) => item.id === listing.vehicle_id);
      return ["Active", "Reserved"].includes(listing.status) || (vehicle && allowed.has(vehicle.client_id));
    }) : memoryListings).map((listing) => {
      const vehicle = memoryVehicles.find((item) => item.id === listing.vehicle_id);
      return normalizeListing({
        ...listing,
        is_owner: Boolean(vehicle && allowed?.has(vehicle.client_id)),
        registration: vehicle?.reg_no || "",
        asset_type: vehicle?.type || "",
        vehicle_make: vehicle?.make || "",
        vehicle_model: vehicle?.model || ""
      });
    }));
  }
  const allowed = await mysqlClientIdsForRequest(req);
  if (req.auth.role === "Caller") return res.json([]);
  if (isCustomerRequest(req)) {
    await ensureSaleClosingsTable();
    const [rows] = await pool.query(
      "SELECT l.*, v.client_id AS listing_client_id, v.reg_no AS registration, v.type AS asset_type, v.make AS vehicle_make, v.model AS vehicle_model FROM listings l " +
      "JOIN vehicles v ON v.id = l.vehicle_id " +
      "WHERE (LOWER(TRIM(l.status)) NOT IN ('sold', 'rejected', 'disabled', 'changes required') " +
      "OR (LOWER(TRIM(l.status)) = 'sold' AND NOT EXISTS (SELECT 1 FROM sale_closings sc0 WHERE sc0.listing_id = l.id AND sc0.status = 'Sold'))) " +
      "AND (v.status IS NULL OR v.status <> 'Sold' OR NOT EXISTS (SELECT 1 FROM sale_closings sc1 WHERE sc1.vehicle_id = v.id AND sc1.status = 'Sold')) " +
      "AND NOT EXISTS (SELECT 1 FROM sale_closings sc WHERE sc.listing_id = l.id AND sc.status = 'Sold')"
    );
    return res.json(rows.map((row) => normalizeListing({ ...row, is_owner: allowed.includes(row.listing_client_id), status: String(row.status || "").toLowerCase() === "sold" ? "Active" : row.status })));
  }
  const scope = allowed ? sqlScope(allowed, "v.client_id") : null;
  const [rows] = await pool.query(
    `SELECT l.*, v.client_id AS listing_client_id, v.reg_no AS registration, v.type AS asset_type, v.make AS vehicle_make, v.model AS vehicle_model FROM listings l JOIN vehicles v ON v.id = l.vehicle_id
     ${scope ? `WHERE l.status IN ('Active', 'Reserved') OR ${scope.clause}` : ""}`,
    scope?.params || []
  );
  res.json(rows.map((row) => normalizeListing({ ...row, is_owner: Boolean(allowed?.includes(row.listing_client_id)) })));
}));

// ─── Caller Activities ──────────────────────────────────
app.post("/api/marketplace-interests", asyncHandler(async (req, res) => {
  if (!isCustomerRequest(req)) return res.status(403).json({ error: "Only customers can submit marketplace interest." });
  const listingId = String(req.body?.listingId || "").trim();
  const vehicleId = String(req.body?.vehicleId || "").trim();
  const name = String(req.body?.name || "").trim().slice(0, 160);
  const phone = String(req.body?.phone || "").trim().slice(0, 64);
  const email = String(req.body?.email || "").trim().slice(0, 190);
  const address = String(req.body?.address || "").trim().slice(0, 1000);
  const message = String(req.body?.message || "").trim().slice(0, 2000);
  if (!listingId || !vehicleId || !name || !phone || !email || !address || !message) {
    return res.status(400).json({ error: "Name, number, email, address and message are required." });
  }
  await pingDb();
  const id = `mi-${Date.now()}-${crypto.randomBytes(3).toString("hex")}`;
  const createdAt = new Date().toISOString();
  const memoryAllowed = isCustomerRequest(req) ? memoryClientIdsForRequest(req) : new Set();
  let clientId = String(req.auth.clientId || "");
  if (!clientId && !dbAvailable) clientId = [...memoryAllowed][0] || "";
  if (!clientId && dbAvailable) clientId = (await mysqlClientIdsForRequest(req))[0] || "";
  if (!clientId) clientId = `user:${String(req.auth.userId || "unknown")}`;
  const initialMessage = marketplaceInterestInitialMessage({ id, requesterClientId: clientId, name, phone, email, address, message, createdAt });
  if (!dbAvailable) {
    const listing = memoryListings.find((item) => item.id === listingId && item.vehicle_id === vehicleId);
    const vehicle = memoryVehicles.find((item) => item.id === vehicleId);
    if (!listing || !vehicle || String(listing.status).toLowerCase() === "sold" || String(vehicle.status).toLowerCase() === "sold") return res.status(404).json({ error: "This listing is no longer available." });
    if (memoryMarketplaceInterests.some((item) => item.listing_id === listingId && item.requester_client_id === clientId)) {
      return res.status(409).json({ error: "You have already applied for this vehicle." });
    }
    const row = normalizeMarketplaceInterest({ id, listingId, vehicleId, requesterClientId: clientId, name, phone, email, address, message, createdAt, messages: [initialMessage] });
    memoryMarketplaceInterests.unshift(row);
    return res.status(201).json(serializeMarketplaceInterest(row));
  }
  await ensureMarketplaceInterestsTable();
  const [rows] = await pool.query(
    `SELECT l.id, l.vehicle_id, l.status, v.status AS vehicle_status FROM listings l JOIN vehicles v ON v.id = l.vehicle_id WHERE l.id = ? AND v.id = ? LIMIT 1`,
    [listingId, vehicleId]
  );
  if (!rows.length || ["sold", "disabled", "rejected"].includes(String(rows[0].status || "").toLowerCase()) || String(rows[0].vehicle_status || "").toLowerCase() === "sold") {
    return res.status(404).json({ error: "This listing is no longer available." });
  }
  const [existingInterests] = await pool.query(
    "SELECT id FROM marketplace_interest_requests WHERE listing_id = ? AND requester_client_id = ? LIMIT 1",
    [listingId, clientId]
  );
  if (existingInterests.length) return res.status(409).json({ error: "You have already applied for this vehicle." });
  await pool.query(
    `INSERT INTO marketplace_interest_requests (id, listing_id, vehicle_id, requester_client_id, name, phone, email, address, message, messages_json, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
    [id, listingId, vehicleId, clientId, name, phone, email, address, message, JSON.stringify([initialMessage]), createdAt]
  );
  const [saved] = await pool.query("SELECT * FROM marketplace_interest_requests WHERE id = ?", [id]);
  res.status(201).json(serializeMarketplaceInterest(saved[0]));
}));

app.get("/api/marketplace-interests", asyncHandler(async (req, res) => {
  if (!isAdminRequest(req) && !isCustomerRequest(req)) return res.status(403).json({ error: "Only the interested customer or an admin can view this chat." });
  await pingDb();
  const allowedClientIds = isAdminRequest(req)
    ? null
    : (dbAvailable ? new Set(await mysqlClientIdsForRequest(req)) : memoryClientIdsForRequest(req));
  if (!dbAvailable) {
    return res.json(memoryMarketplaceInterests
      .filter((item) => !allowedClientIds || allowedClientIds.has(item.requester_client_id))
      .map(serializeMarketplaceInterest));
  }
  await ensureMarketplaceInterestsTable();
  const scope = allowedClientIds ? [...allowedClientIds] : [];
  if (allowedClientIds && scope.length === 0) return res.json([]);
  const [rows] = await pool.query(
    `SELECT i.*, l.title AS listing_title, l.location AS listing_location, v.reg_no AS registration
     FROM marketplace_interest_requests i
     LEFT JOIN listings l ON l.id = i.listing_id
     LEFT JOIN vehicles v ON v.id = i.vehicle_id
     ${allowedClientIds ? `WHERE i.requester_client_id IN (${scope.map(() => "?").join(",")})` : ""}
     ORDER BY i.created_at DESC`
    , allowedClientIds ? scope : []
  );
  res.json(rows.map(serializeMarketplaceInterest));
}));

app.post("/api/marketplace-interests/:id/messages", asyncHandler(async (req, res) => {
  if (!isAdminRequest(req) && !isCustomerRequest(req)) return res.status(403).json({ error: "Only the interested customer or an admin can chat here." });
  const interestId = String(req.params.id || "").trim();
  const text = String(req.body?.text || "").trim().slice(0, 4000);
  if (!interestId || !text) return res.status(400).json({ error: "A chat message is required." });
  await pingDb();
  const allowedClientIds = isAdminRequest(req)
    ? null
    : (dbAvailable ? new Set(await mysqlClientIdsForRequest(req)) : memoryClientIdsForRequest(req));
  const canAccess = (row) => Boolean(row && (!allowedClientIds || allowedClientIds.has(String(row.requester_client_id || row.requesterClientId || ""))));
  const now = new Date().toISOString();
  const message = {
    id: String(req.body?.messageId || `m-${Date.now()}-${crypto.randomBytes(2).toString("hex")}`),
    kind: "chat",
    senderId: String(req.auth.userId || ""),
    senderRole: String(req.auth.role || ""),
    senderName: isAdminRequest(req) ? "Admin" : String(req.auth.name || "Customer"),
    text,
    sentAt: now
  };
  if (!dbAvailable) {
    const row = memoryMarketplaceInterests.find((item) => item.id === interestId);
    if (!canAccess(row)) return res.status(404).json({ error: "Interest chat not found." });
    row.messages = [...(Array.isArray(row.messages) ? row.messages : []), message];
    row.created_at = now;
    return res.json(serializeMarketplaceInterest(row));
  }
  await ensureMarketplaceInterestsTable();
  const [rows] = await pool.query("SELECT * FROM marketplace_interest_requests WHERE id = ? LIMIT 1", [interestId]);
  const row = rows[0];
  if (!canAccess(row)) return res.status(404).json({ error: "Interest chat not found." });
  let messages = row.messages_json || [];
  if (typeof messages === "string") {
    try { messages = JSON.parse(messages || "[]"); } catch { messages = []; }
  }
  if (!Array.isArray(messages)) messages = [];
  if (!messages.length) messages.push(marketplaceInterestInitialMessage(row));
  messages.push(message);
  await pool.query("UPDATE marketplace_interest_requests SET messages_json = ?, created_at = ? WHERE id = ?", [JSON.stringify(messages), now, interestId]);
  const [saved] = await pool.query(
    `SELECT i.*, l.title AS listing_title, l.location AS listing_location, v.reg_no AS registration
     FROM marketplace_interest_requests i
     LEFT JOIN listings l ON l.id = i.listing_id
     LEFT JOIN vehicles v ON v.id = i.vehicle_id
     WHERE i.id = ? LIMIT 1`,
    [interestId]
  );
  res.json(serializeMarketplaceInterest(saved[0]));
}));

app.post("/api/marketplace-interests/:id/approve", asyncHandler(async (req, res) => {
  if (!isAdminRequest(req)) return res.status(403).json({ error: "Only an admin can approve and share vehicle details." });
  const interestId = String(req.params.id || "").trim();
  if (!interestId) return res.status(400).json({ error: "Interest request is required." });
  await pingDb();
  const now = new Date().toISOString();
  const approvalMessage = (listing, vehicle, trailer) => ({
    id: `m-${Date.now()}-${crypto.randomBytes(2).toString("hex")}`,
    kind: "vehicle-details",
    senderId: String(req.auth.userId || ""),
    senderRole: "Admin",
    senderName: "Admin",
    text: marketplaceVehicleDetailsMessage(listing, vehicle, trailer),
    sentAt: now
  });
  if (!dbAvailable) {
    const interest = memoryMarketplaceInterests.find((item) => item.id === interestId);
    const listing = interest ? memoryListings.find((item) => item.id === interest.listing_id) : null;
    const vehicle = interest ? memoryVehicles.find((item) => item.id === interest.vehicle_id) : null;
    if (!interest || !listing || !vehicle) return res.status(404).json({ error: "Interest request not found." });
    const baseRegistration = String(vehicle.reg_no || "").replace(/\s+body\b/i, "").trim().toLowerCase();
    const trailer = memoryVehicles.find((item) => item.id !== vehicle.id
      && String(item.type || "").toLowerCase() === "trailer"
      && item.client_id === vehicle.client_id
      && String(item.reg_no || "").replace(/\s+body\b/i, "").trim().toLowerCase() === baseRegistration);
    const messages = (Array.isArray(interest.messages) && interest.messages.length ? interest.messages : [marketplaceInterestInitialMessage(interest)])
      .filter((message) => !/^ADMIN APPROVED VEHICLE DETAILS\b/i.test(String(message?.text || "").trim()));
    interest.messages = [...messages, approvalMessage(listing, vehicle, trailer)];
    interest.details_shared_at = now;
    return res.json(serializeMarketplaceInterest(interest));
  }
  await ensureMarketplaceInterestsTable();
  const [rows] = await pool.query(
    `SELECT i.*, l.title AS listing_title, l.location AS listing_location,
            v.client_id AS vehicle_client_id, v.reg_no, v.model, v.loan_amount, v.principal, v.emi_amount, v.paid_emi, v.tenure,
            v.puc_no, v.puc_expiry, v.insurance_company, v.insurance_policy_no, v.insurance_expiry,
            v.permit_no, v.permit_expiry, v.national_permit_expiry, v.fitness_expiry
     FROM marketplace_interest_requests i
     LEFT JOIN listings l ON l.id = i.listing_id
     LEFT JOIN vehicles v ON v.id = i.vehicle_id
     WHERE i.id = ? LIMIT 1`,
    [interestId]
  );
  const interest = rows[0];
  if (!interest || !interest.id || !interest.vehicle_id) return res.status(404).json({ error: "Interest request not found." });
  const [trailerRows] = await pool.query(
    `SELECT * FROM vehicles
     WHERE client_id = ?
       AND UPPER(type) = 'TRAILER'
       AND REPLACE(UPPER(reg_no), ' BODY', '') = REPLACE(UPPER(?), ' BODY', '')
       AND id <> ?
     LIMIT 1`,
    [interest.vehicle_client_id, interest.reg_no, interest.vehicle_id]
  );
  const trailer = trailerRows[0] || null;
  let messages = interest.messages_json || [];
  if (typeof messages === "string") {
    try { messages = JSON.parse(messages || "[]"); } catch { messages = []; }
  }
  if (!Array.isArray(messages) || !messages.length) messages = [marketplaceInterestInitialMessage(interest)];
  messages = messages.filter((message) => !/^ADMIN APPROVED VEHICLE DETAILS\b/i.test(String(message?.text || "").trim()));
  messages.push(approvalMessage({ title: interest.listing_title, location: interest.listing_location }, interest, trailer));
  await pool.query("UPDATE marketplace_interest_requests SET messages_json = ?, details_shared_at = ? WHERE id = ?", [JSON.stringify(messages), now, interestId]);
  const [saved] = await pool.query(
    `SELECT i.*, l.title AS listing_title, l.location AS listing_location, v.reg_no AS registration
     FROM marketplace_interest_requests i
     LEFT JOIN listings l ON l.id = i.listing_id
     LEFT JOIN vehicles v ON v.id = i.vehicle_id
     WHERE i.id = ? LIMIT 1`,
    [interestId]
  );
  res.json(serializeMarketplaceInterest(saved[0]));
}));

app.delete("/api/listings/:id", asyncHandler(async (req, res) => {
  const adminRequest = isAdminRequest(req);
  if (!isCustomerRequest(req) && !adminRequest) return res.status(403).json({ error: "Only the listing owner or an admin can delete a listing." });
  await pingDb();
  const listingId = String(req.params.id || "").trim();
  const isListingMatch = (value) => String(value ?? "").trim() === listingId;
  const allowed = adminRequest ? null : new Set(dbAvailable ? await mysqlClientIdsForRequest(req) : [...memoryClientIdsForRequest(req)]);
  if (!dbAvailable) {
    const listing = memoryListings.find((item) => isListingMatch(item.id));
    const vehicle = listing ? memoryVehicles.find((item) => item.id === listing.vehicle_id) : null;
    if (!listing || !vehicle || (allowed && !allowed.has(vehicle.client_id))) return res.status(404).json({ error: "Listing not found or not owned by this account." });
    if (String(listing.status || "").toLowerCase() === "sold") return res.status(409).json({ error: "Sold listings cannot be deleted." });
    const index = memoryListings.findIndex((item) => isListingMatch(item.id));
    memoryListings.splice(index, 1);
    memorySaleClosings.splice(0, memorySaleClosings.length, ...memorySaleClosings.filter((item) => !isListingMatch(item.listing_id)));
    memoryMarketplaceInterests.splice(0, memoryMarketplaceInterests.length, ...memoryMarketplaceInterests.filter((item) => !isListingMatch(item.listing_id)));
    memoryMarketplaceThreads.splice(0, memoryMarketplaceThreads.length, ...memoryMarketplaceThreads.filter((item) => !isListingMatch(item.listing_id)));
    return res.json({ ok: true, id: listingId });
  }
  const scope = allowed ? sqlScope([...allowed], "v.client_id") : null;
  const [rows] = await pool.query(
    `SELECT l.id, l.vehicle_id, l.status FROM listings l JOIN vehicles v ON v.id = l.vehicle_id WHERE l.id = ? ${scope ? `AND ${scope.clause}` : ""} LIMIT 1`,
    [listingId, ...(scope?.params || [])]
  );
  if (!rows.length) return res.status(404).json({ error: "Listing not found or not owned by this account." });
  if (String(rows[0].status || "").toLowerCase() === "sold") return res.status(409).json({ error: "Sold listings cannot be deleted." });
  // Remove only conversations attached to this exact listing. Do this
  // explicitly instead of relying on a database cascade, because existing
  // installations may have an older/incomplete foreign-key definition.
  await ensureMarketplaceInterestsTable();
  await ensureMarketplaceThreadsTable();
  const conn = await pool.getConnection();
  try {
    await conn.beginTransaction();
    const [interestResult] = await conn.query("DELETE FROM marketplace_interest_requests WHERE listing_id = ?", [listingId]);
    const [threadResult] = await conn.query("DELETE FROM marketplace_threads WHERE listing_id = ?", [listingId]);
    await conn.query("DELETE FROM listings WHERE id = ?", [listingId]);
    await conn.query("UPDATE vehicles SET status = 'Active', sold_date = NULL WHERE id = ? AND status = 'Listed'", [rows[0].vehicle_id]);
    await conn.commit();
    res.json({
      ok: true,
      id: listingId,
      deletedMarketplaceChats: Number(interestResult.affectedRows || 0) + Number(threadResult.affectedRows || 0)
    });
  } catch (error) {
    await conn.rollback();
    throw error;
  } finally {
    conn.release();
  }
}));

app.get("/api/caller-activities", asyncHandler(async (req, res) => {
  await pingDb();
  if (!dbAvailable) {
    if (isAdminRequest(req)) return res.json(memoryCallerActivities);
    if (isCustomerRequest(req)) {
      const allowed = memoryClientIdsForRequest(req);
      const taskIds = new Set(memoryDues.filter((task) => allowed.has(task.client_id)).map((task) => task.id));
      return res.json(memoryCallerActivities.filter((activity) => taskIds.has(activity.task_id)));
    }
    return res.json(memoryCallerActivities.filter((activity) => activity.caller_id === req.auth.userId));
  }
  if (isCustomerRequest(req)) {
    const allowed = await mysqlClientIdsForRequest(req);
    const scope = sqlScope(allowed, "d.client_id");
    const [rows] = await pool.query(`SELECT a.* FROM caller_activities a JOIN due_tasks d ON d.id = a.task_id WHERE ${scope.clause}`, scope.params);
    return res.json(rows);
  }
  const [rows] = await pool.query(isAdminRequest(req)
    ? "SELECT * FROM caller_activities"
    : "SELECT * FROM caller_activities WHERE caller_id = ?", isAdminRequest(req) ? [] : [req.auth.userId]);
  res.json(rows);
}));

// ─── Audit Logs ─────────────────────────────────────────
app.get("/api/audit-logs", asyncHandler(async (req, res) => {
  await pingDb();
  if (!dbAvailable) {
    return res.json(isAdminRequest(req) ? memoryAuditLogs : []);
  }
  if (!isAdminRequest(req)) return res.json([]);
  const [rows] = await pool.query("SELECT * FROM audit_logs");
  res.json(rows);
}));

// ─── Import Rows ────────────────────────────────────────
app.get("/api/imports", asyncHandler(async (req, res) => {
  await pingDb();
  if (!dbAvailable) {
    return res.json(isAdminRequest(req) ? memoryImportRows : []);
  }
  if (!isAdminRequest(req)) return res.json([]);
  const [rows] = await pool.query("SELECT * FROM import_rows");
  res.json(rows);
}));

app.get("/api/client-imports", asyncHandler(async (req, res) => {
  await pingDb();
  if (!dbAvailable) {
    const allowed = memoryClientIdsForRequest(req);
    return res.json((allowed ? memoryClientImports.filter((item) => allowed.has(item.client_id)) : memoryClientImports).map((item) => ({
      id: item.id,
      clientId: item.client_id,
      fileName: item.file_name,
      importedAt: item.imported_at,
      rows: item.rows
    })));
  }
  await ensureClientImportsTable();
  const allowed = await mysqlClientIdsForRequest(req);
  const scope = allowed ? sqlScope(allowed, "client_id") : null;
  const [rows] = await pool.query(`SELECT * FROM client_imports${scope ? ` WHERE ${scope.clause}` : ""} ORDER BY created_at DESC`, scope?.params || []);
  res.json(rows.map((item) => ({
    id: item.id,
    clientId: item.client_id,
    fileName: item.file_name,
    importedAt: item.imported_at,
    rows: typeof item.rows_json === "string" ? JSON.parse(item.rows_json || "[]") : (item.rows_json || [])
  })));
}));

app.get("/api/documents", asyncHandler(async (req, res) => {
  await pingDb();
  if (!dbAvailable) {
    const allowed = memoryClientIdsForRequest(req);
    return res.json((allowed ? memoryDocuments.filter((document) => allowed.has(document.client_id)) : memoryDocuments).map(serializeDocument));
  }
  await ensureDocumentsTable();
  const allowed = await mysqlClientIdsForRequest(req);
  const scope = allowed ? sqlScope(allowed, "client_id") : null;
  const [rows] = await pool.query(`SELECT * FROM documents${scope ? ` WHERE ${scope.clause}` : ""} ORDER BY created_at DESC`, scope?.params || []);
  res.json(rows.map(serializeDocument));
}));

app.get("/api/verification-items", asyncHandler(async (req, res) => {
  await pingDb();
  if (!dbAvailable) {
    if (isAdminRequest(req)) return res.json(memoryVerificationItems.map(serializeVerificationItem));
    const allowed = memoryClientIdsForRequest(req);
    const taskIds = new Set(memoryDues.filter((task) => allowed.has(task.client_id)).map((task) => task.id));
    return res.json(memoryVerificationItems.filter((item) => taskIds.has(item.task_id)).map(serializeVerificationItem));
  }
  await ensureVerificationItemsTable();
  if (isAdminRequest(req)) {
    const [rows] = await pool.query("SELECT * FROM verification_items ORDER BY created_at DESC");
    return res.json(rows.map((row) => serializeVerificationItem({
      ...row,
      details: typeof row.details_json === "string" ? JSON.parse(row.details_json || "[]") : (row.details_json || []),
      audit: typeof row.audit_json === "string" ? JSON.parse(row.audit_json || "[]") : (row.audit_json || [])
    })));
  }
  const allowed = await mysqlClientIdsForRequest(req);
  const scope = sqlScope(allowed, "d.client_id");
  const [rows] = await pool.query(
    `SELECT v.* FROM verification_items v JOIN due_tasks d ON d.id = v.task_id WHERE ${scope.clause} ORDER BY v.created_at DESC`,
    scope.params
  );
  res.json(rows.map((row) => serializeVerificationItem({
    ...row,
    details: typeof row.details_json === "string" ? JSON.parse(row.details_json || "[]") : (row.details_json || []),
    audit: typeof row.audit_json === "string" ? JSON.parse(row.audit_json || "[]") : (row.audit_json || [])
  })));
}));

app.get("/api/sale-closings", asyncHandler(async (req, res) => {
  await pingDb();
  const decode = (row) => ({
    ...row,
    foreclosure_statement: typeof row.foreclosure_json === "string" ? JSON.parse(row.foreclosure_json || "null") : (row.foreclosure_json || null),
    bank_noc: typeof row.bank_noc_json === "string" ? JSON.parse(row.bank_noc_json || "null") : (row.bank_noc_json || null),
    ownership_transfer: typeof row.ownership_transfer_json === "string" ? JSON.parse(row.ownership_transfer_json || "null") : (row.ownership_transfer_json || null)
  });
  if (!dbAvailable) {
    if (isAdminRequest(req)) return res.json(memorySaleClosings.map(serializeSaleClosing));
    if (isCustomerRequest(req)) return res.json(memorySaleClosings.filter((item) => item.client_id === req.auth.clientId).map(serializeSaleClosing));
    return res.json([]);
  }
  await ensureSaleClosingsTable();
  const scope = isAdminRequest(req) ? null : isCustomerRequest(req) ? { clause: "client_id = ?", params: [req.auth.clientId] } : { clause: "1 = 0", params: [] };
  const [rows] = await pool.query(`SELECT * FROM sale_closings${scope ? ` WHERE ${scope.clause}` : ""} ORDER BY updated_at DESC, created_at DESC`, scope?.params || []);
  res.json(rows.map((row) => serializeSaleClosing(decode(row))));
}));

app.post("/api/documents", asyncHandler(async (req, res) => {
  const document = normalizeDocument(req.body || {});
  if (!document.client_id || !document.vehicle_id || !document.task_id) {
    return res.status(400).json({ error: "clientId, vehicleId and taskId are required." });
  }
  if (!document.data_url) {
    return res.status(400).json({ error: "Document file content is required." });
  }
  await pingDb();
  if (!(await canAccessClientId(req, document.client_id))) {
    return res.status(403).json({ error: "You do not have access to this customer document." });
  }
  if (!dbAvailable) {
    upsertMemoryItem(memoryDocuments, document);
    return res.status(201).json(serializeDocument(document));
  }
  await ensureDocumentsTable();
  await pool.query(
    `REPLACE INTO documents
      (id, client_id, vehicle_id, task_id, type, file_name, mime_type, size_bytes, data_url, uploaded_by, uploaded_at, note)
     VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
    [
      document.id,
      document.client_id,
      document.vehicle_id,
      document.task_id,
      document.type,
      document.file_name,
      document.mime_type,
      document.size_bytes,
      document.data_url,
      document.uploaded_by,
      document.uploaded_at,
      document.note
    ]
  );
  res.status(201).json(serializeDocument(document));
}));

app.delete("/api/documents/:id", asyncHandler(async (req, res) => {
  const id = String(req.params.id || "").trim();
  if (!id) return res.status(400).json({ error: "Document id is required." });
  await pingDb();
  if (!dbAvailable) {
    const document = memoryDocuments.find((item) => item.id === id);
    if (!document) return res.status(404).json({ error: "Document not found." });
    if (!(await canAccessClientId(req, document.client_id))) return res.status(403).json({ error: "You do not have access to this document." });
    const index = memoryDocuments.findIndex((item) => item.id === id);
    if (index >= 0) memoryDocuments.splice(index, 1);
    return res.json({ ok: true, deleted: id });
  }
  await ensureDocumentsTable();
  const [rows] = await pool.query("SELECT client_id FROM documents WHERE id = ?", [id]);
  if (!rows.length) return res.status(404).json({ error: "Document not found." });
  if (!(await canAccessClientId(req, rows[0].client_id))) return res.status(403).json({ error: "You do not have access to this document." });
  await pool.query("DELETE FROM documents WHERE id = ?", [id]);
  res.json({ ok: true, deleted: id });
}));

async function getWhatsAppTemplates() {
  if (whatsappTemplatesStore) return whatsappTemplatesStore;
  if (dbAvailable) {
    try {
      const [rows] = await pool.query("SELECT setting_value FROM settings WHERE setting_key = 'whatsapp_templates' LIMIT 1");
      if (rows.length && rows[0].setting_value) {
        const parsed = JSON.parse(rows[0].setting_value);
        if (Array.isArray(parsed) && parsed.length) {
          whatsappTemplatesStore = parsed.map(normalizeWhatsAppTemplate).filter((item) => item.body);
          if (whatsappTemplatesStore.length) return whatsappTemplatesStore;
        }
      }
    } catch { /* use defaults when settings are not available */ }
  }
  whatsappTemplatesStore = defaultWhatsAppTemplates.map(normalizeWhatsAppTemplate);
  return whatsappTemplatesStore;
}

app.get("/api/whatsapp-templates", asyncHandler(async (req, res) => {
  await pingDb();
  res.json(await getWhatsAppTemplates());
}));

app.put("/api/whatsapp-templates", asyncHandler(async (req, res) => {
  if (denyUnlessAdmin(req, res)) return;
  const incoming = Array.isArray(req.body?.templates) ? req.body.templates : [];
  const templates = incoming
    .map(normalizeWhatsAppTemplate)
    .filter((item, index, list) => item.id && item.name && item.body && list.findIndex((candidate) => candidate.id === item.id) === index);
  if (!templates.length) return res.status(400).json({ error: "At least one WhatsApp template is required." });
  whatsappTemplatesStore = templates;
  await pingDb();
  if (dbAvailable) {
    await upsertSetting("whatsapp_templates", JSON.stringify(templates));
  }
  res.json({ ok: true, templates });
}));

app.get("/api/whatsapp-logs", asyncHandler(async (req, res) => {
  await pingDb();
  if (!dbAvailable) {
    const rows = isAdminRequest(req)
      ? memoryWhatsAppLogs
      : memoryWhatsAppLogs.filter((message) => isCustomerRequest(req)
        ? message.client_id === req.auth.clientId
        : message.caller_id === req.auth.userId);
    return res.json(rows.map(serializeWhatsAppMessage));
  }
  await ensureWhatsAppMessagesTable();
  const scope = isAdminRequest(req)
    ? null
    : isCustomerRequest(req)
      ? { clause: "client_id = ?", params: [req.auth.clientId] }
      : { clause: "caller_id = ?", params: [req.auth.userId] };
  const [rows] = await pool.query(`SELECT * FROM whatsapp_messages${scope ? ` WHERE ${scope.clause}` : ""} ORDER BY updated_at DESC, created_at DESC`, scope?.params || []);
  res.json(rows.map(serializeWhatsAppMessage));
}));

app.post("/api/whatsapp-logs", asyncHandler(async (req, res) => {
  if (req.auth.role === "Customer" || req.auth.role === "Owner") return res.status(403).json({ error: "Only Admin or Caller can log WhatsApp messages." });
  const message = normalizeWhatsAppMessage(req.body || {});
  if (!message.task_id || !message.client_id || !message.body) {
    return res.status(400).json({ error: "taskId, clientId and body are required." });
  }
  if (!isAdminRequest(req) && message.caller_id !== req.auth.userId) {
    return res.status(403).json({ error: "You can only log your own WhatsApp messages." });
  }
  if (!(await canAccessClientId(req, message.client_id))) {
    return res.status(403).json({ error: "You do not have access to this customer." });
  }
  await pingDb();
  if (!dbAvailable) {
    upsertMemoryItem(memoryWhatsAppLogs, message);
    return res.status(201).json(serializeWhatsAppMessage(message));
  }
  await ensureWhatsAppMessagesTable();
  await pool.query(
    `REPLACE INTO whatsapp_messages
      (id, task_id, client_id, caller_id, template_id, phone, body, status, created_at, updated_at)
     VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
    [message.id, message.task_id, message.client_id, message.caller_id, message.template_id, message.phone, message.body, message.status, message.created_at, message.updated_at]
  );
  res.status(201).json(serializeWhatsAppMessage(message));
}));

app.patch("/api/whatsapp-logs/:id", asyncHandler(async (req, res) => {
  const id = String(req.params.id || "").trim();
  const status = String(req.body?.status || "").trim();
  const allowedStatuses = new Set(["Prepared", "Opened", "Sent", "Delivered", "Failed"]);
  if (!id || !allowedStatuses.has(status)) return res.status(400).json({ error: "A valid WhatsApp status is required." });
  const updatedAt = new Date().toISOString();
  await pingDb();
  if (!dbAvailable) {
    const message = memoryWhatsAppLogs.find((item) => item.id === id);
    if (!message) return res.status(404).json({ error: "WhatsApp message not found." });
    if (!isAdminRequest(req) && message.caller_id !== req.auth.userId) return res.status(403).json({ error: "You do not have access to this WhatsApp message." });
    message.status = status;
    message.updated_at = updatedAt;
    return res.json(serializeWhatsAppMessage(message));
  }
  await ensureWhatsAppMessagesTable();
  const scope = isAdminRequest(req) ? "" : " AND caller_id = ?";
  const params = isAdminRequest(req) ? [status, updatedAt, id] : [status, updatedAt, id, req.auth.userId];
  const [result] = await pool.query(`UPDATE whatsapp_messages SET status = ?, updated_at = ? WHERE id = ?${scope}`, params);
  if (!result.affectedRows) return res.status(404).json({ error: "WhatsApp message not found." });
  const [rows] = await pool.query("SELECT * FROM whatsapp_messages WHERE id = ?", [id]);
  res.json(serializeWhatsAppMessage(rows[0]));
}));

app.get("/api/marketplace-threads", asyncHandler(async (req, res) => {
  await pingDb();
  if (!dbAvailable) {
    const allowed = memoryClientIdsForRequest(req);
    const rows = req.auth.role === "Caller" ? [] : (allowed
      ? memoryMarketplaceThreads.filter((thread) => allowed.has(thread.buyer_client_id) || allowed.has(thread.seller_client_id))
      : memoryMarketplaceThreads);
    return res.json(rows.map(serializeMarketplaceThread));
  }
  await ensureMarketplaceThreadsTable();
  if (req.auth.role === "Caller") return res.json([]);
  const allowed = await mysqlClientIdsForRequest(req);
  const scope = allowed ? sqlScope(allowed, "buyer_client_id") : null;
  const sellerScope = allowed ? sqlScope(allowed, "seller_client_id") : null;
  const params = allowed ? [...allowed, ...allowed] : [];
  const clause = allowed ? `( ${scope.clause} OR ${sellerScope.clause} )` : "";
  const [rows] = await pool.query(`SELECT * FROM marketplace_threads${clause ? ` WHERE ${clause}` : ""} ORDER BY updated_at DESC`, params);
  res.json(rows.map((row) => serializeMarketplaceThread(normalizeMarketplaceThread(row))));
}));

// Chat changes use authenticated request/message endpoints, never client snapshots.
mountMarketplaceChat(app, createMysqlStore(pool, ensureMarketplaceThreadsTable));

app.post("/api/marketplace-threads", (req, res) => {
  res.status(410).json({ error: "Please update the app and use Marketplace chat requests." });
});

app.post("/api/sync", asyncHandler(async (req, res) => {
  const clients = Array.isArray(req.body?.clients) ? req.body.clients.map(normalizeClient).filter((row) => row.id && row.name) : [];
  const vehicles = Array.isArray(req.body?.vehicles) ? req.body.vehicles.map(normalizeVehicle).filter((row) => row.id && row.client_id) : [];
  const incomingDueTasks = deduplicateDueTasks(Array.isArray(req.body?.dueTasks) ? req.body.dueTasks.map(normalizeDue).filter((row) => row.id && row.client_id) : []);
  const listings = Array.isArray(req.body?.listings) ? req.body.listings.map(normalizeListing).filter((row) => row.id && row.vehicle_id) : [];
  const callerActivities = Array.isArray(req.body?.callerActivities) ? req.body.callerActivities.map(normalizeCallerActivity).filter((row) => row.id && row.task_id) : [];
  const auditLogs = Array.isArray(req.body?.auditLogs) ? req.body.auditLogs.map(normalizeAuditLog).filter((row) => row.id) : [];
  const importRows = Array.isArray(req.body?.importRows) ? req.body.importRows.map(normalizeImportRow) : [];
  const clientImports = Array.isArray(req.body?.clientImports) ? req.body.clientImports.map(normalizeClientImport).filter((row) => row.id && row.client_id) : [];
  const documents = Array.isArray(req.body?.documents) ? req.body.documents.map(normalizeDocument).filter((row) => row.id && row.client_id && row.vehicle_id && row.task_id) : null;
  const verificationItems = Array.isArray(req.body?.verificationItems) ? req.body.verificationItems.map(normalizeVerificationItem).filter((row) => row.id && row.task_id) : null;
  const saleClosings = Array.isArray(req.body?.saleClosings) ? req.body.saleClosings.map(normalizeSaleClosing).filter((row) => row.id && row.listing_id && row.vehicle_id && row.client_id) : null;
  const marketplaceThreads = null; // Live conversations are owned by the chat endpoints.
  if (!isAdminRequest(req)) {
    const scoped = await syncScopedData(req, { vehicles, incomingDueTasks, listings, callerActivities, documents, verificationItems, saleClosings, marketplaceThreads });
    return res.json({ ok: true, mode: dbAvailable ? "mysql-scoped" : "memory-scoped", synced: scoped });
  }
  const dueTasks = deduplicateDueTasks(appendApprovedNextCycleTasks(incomingDueTasks, vehicles, auditLogs));

  await pingDb();
  if (!dbAvailable) {
    replaceMemoryCollection(memoryClients, clients);
    replaceMemoryCollection(memoryVehicles, vehicles);
    replaceMemoryCollection(memoryDues, dueTasks);
    replaceMemoryCollection(memoryListings, listings);
    replaceMemoryCollection(memoryCallerActivities, callerActivities);
    replaceMemoryCollection(memoryAuditLogs, auditLogs);
    replaceMemoryCollection(memoryImportRows, importRows);
    replaceMemoryCollection(memoryClientImports, clientImports);
    if (documents) replaceMemoryCollection(memoryDocuments, documents);
    if (verificationItems) replaceMemoryCollection(memoryVerificationItems, verificationItems);
    if (saleClosings) replaceMemoryCollection(memorySaleClosings, saleClosings);
    if (marketplaceThreads) replaceMemoryCollection(memoryMarketplaceThreads, marketplaceThreads);
    for (const client of clients) {
      await ensureCustomerUserForClient(client);
    }
    return res.json({
      ok: true,
      mode: "memory",
      synced: { clients: clients.length, vehicles: vehicles.length, dueTasks: dueTasks.length, listings: listings.length, callerActivities: callerActivities.length, auditLogs: auditLogs.length, importRows: importRows.length, clientImports: clientImports.length, documents: documents?.length ?? memoryDocuments.length, verificationItems: verificationItems?.length ?? memoryVerificationItems.length, saleClosings: saleClosings?.length ?? memorySaleClosings.length, marketplaceThreads: marketplaceThreads?.length ?? memoryMarketplaceThreads.length }
    });
  }

  await ensureClientsEmailColumn();
  const conn = await pool.getConnection();
  try {
    await conn.beginTransaction();
    await ensureClientImportsTable(conn);
    await ensureDocumentsTable(conn);
    await ensureVerificationItemsTable(conn);
    await ensureSaleClosingsTable(conn);
    await ensureMarketplaceThreadsTable(conn);
    const clientCallerIds = await validUserIdSet(conn, clients);
    const dueCallerIds = await validUserIdSet(conn, dueTasks);
    const activityCallerIds = await validUserIdSet(conn, callerActivities);
    const safeClients = nullInvalidUserIds(clients, clientCallerIds);
    const safeDueTasks = nullInvalidUserIds(dueTasks, dueCallerIds);
    const safeCallerActivities = nullInvalidUserIds(callerActivities, activityCallerIds);

    for (const client of safeClients) {
      await conn.query(
        `INSERT INTO clients (id, name, email, city, phone, caller_id)
         VALUES (?, ?, ?, ?, ?, ?)
         ON DUPLICATE KEY UPDATE
           name = VALUES(name),
           email = VALUES(email),
           city = VALUES(city),
           phone = VALUES(phone),
           caller_id = VALUES(caller_id)`,
        [client.id, client.name, client.email, client.city, client.phone, client.caller_id]
      );
      await ensureCustomerUserForClient(client, conn);
    }
    for (const vehicle of vehicles) {
      await conn.query(
        `REPLACE INTO vehicles
         (id, client_id, type, reg_no, make, model, year, km, principal, overdue, penalty, foreclosure, loan_id, loan_account, financier, loan_amount, emi_amount, interest_rate, tenure, paid_emi, emi_start, emi_end, emi_schedule_json, emi_history_json, insurance_company, insurance_policy_no, insurance_start, insurance_history_json, permit_no, permit_issue, permit_type, national_permit_expiry, puc_no, puc_expiry, fitness_expiry, compliance_history_json, combination_id, insurance_expiry, permit_expiry, status, sold_date)
         VALUES (
           ?, ?, ?, ?, ?, ?, ?, ?, ?, ?,
           ?, ?, ?, ?, ?, ?, ?, ?, ?, ?,
           ?, ?, ?, ?, ?, ?, ?, ?, ?, ?,
           ?, ?, ?, ?, ?, ?, ?, ?, ?, ?
           , ?
         )`,
        [
          vehicle.id,
          vehicle.client_id,
          vehicle.type,
          vehicle.reg_no,
          vehicle.make,
          vehicle.model,
          vehicle.year,
          vehicle.km,
          vehicle.principal,
          vehicle.overdue,
          vehicle.penalty,
          vehicle.foreclosure,
          vehicle.loan_id,
          vehicle.loan_account,
          vehicle.financier,
          vehicle.loan_amount,
          vehicle.emi_amount,
          vehicle.interest_rate,
          vehicle.tenure,
          vehicle.paid_emi,
          vehicle.emi_start,
          vehicle.emi_end,
          vehicle.emi_schedule_json,
          vehicle.emi_history_json,
          vehicle.insurance_company,
          vehicle.insurance_policy_no,
          vehicle.insurance_start,
          vehicle.insurance_history_json,
          vehicle.permit_no,
          vehicle.permit_issue,
          vehicle.permit_type,
          vehicle.national_permit_expiry,
          vehicle.puc_no,
          vehicle.puc_expiry,
          vehicle.fitness_expiry,
          vehicle.compliance_history_json,
          vehicle.combination_id,
          vehicle.insurance_expiry,
          vehicle.permit_expiry,
          vehicle.status,
          vehicle.sold_date
        ]
      );
    }
    for (const due of safeDueTasks) {
      await conn.query(
        `REPLACE INTO due_tasks
          (id, client_id, vehicle_id, type, amount, due_date, status, caller_id, priority)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
        [due.id, due.client_id, due.vehicle_id, due.type, due.amount, due.due_date, due.status, due.caller_id, due.priority]
      );
    }
    for (const listing of listings) {
      await conn.query(
        `INSERT INTO listings
          (id, vehicle_id, title, price, location, status, condition_note, photos_json)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?)
         ON DUPLICATE KEY UPDATE
           vehicle_id = VALUES(vehicle_id),
           title = VALUES(title),
           price = VALUES(price),
           location = VALUES(location),
           status = VALUES(status),
           condition_note = VALUES(condition_note),
           photos_json = VALUES(photos_json)`,
        [listing.id, listing.vehicle_id, listing.title, listing.price, listing.location, listing.status, listing.condition_note, JSON.stringify(listing.photos)]
      );
    }
    for (const item of clientImports) {
      await conn.query(
        `REPLACE INTO client_imports (id, client_id, file_name, imported_at, rows_json)
         VALUES (?, ?, ?, ?, ?)`,
        [item.id, item.client_id, item.file_name, item.imported_at, JSON.stringify(item.rows)]
      );
    }
    if (documents) {
      for (const document of documents) {
        await conn.query(
          `REPLACE INTO documents
            (id, client_id, vehicle_id, task_id, type, file_name, mime_type, size_bytes, data_url, uploaded_by, uploaded_at, note)
           VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
          [
            document.id,
            document.client_id,
            document.vehicle_id,
            document.task_id,
            document.type,
            document.file_name,
            document.mime_type,
            document.size_bytes,
            document.data_url,
            document.uploaded_by,
            document.uploaded_at,
            document.note
          ]
        );
      }
    }
    if (verificationItems) {
      for (const item of verificationItems) {
        await conn.query(
          `REPLACE INTO verification_items
            (id, task_id, submitted_by, submitted_at, proof_type, details_json, audit_json)
           VALUES (?, ?, ?, ?, ?, ?, ?)`,
          [item.id, item.task_id, item.submitted_by, item.submitted_at, item.proof_type, JSON.stringify(item.details), JSON.stringify(item.audit)]
        );
      }
    }
    if (saleClosings) {
      for (const closing of saleClosings) {
        await conn.query(
          `REPLACE INTO sale_closings
            (id, listing_id, vehicle_id, client_id, estimated_amount, bank_confirmed_amount, foreclosure_json, bank_noc_json, ownership_transfer_json, sold_date, buyer_name, sold_type, status, updated_at)
           VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
          [closing.id, closing.listing_id, closing.vehicle_id, closing.client_id, closing.estimated_amount, closing.bank_confirmed_amount, JSON.stringify(closing.foreclosure_statement), JSON.stringify(closing.bank_noc), JSON.stringify(closing.ownership_transfer), closing.sold_date || null, closing.buyer_name || "", closing.sold_type || "", closing.status, closing.updated_at]
        );
      }
    }
    if (marketplaceThreads) {
      for (const thread of marketplaceThreads) {
        await conn.query(
          `INSERT INTO marketplace_threads
            (id, listing_id, buyer_client_id, seller_client_id, status, messages_json, reported, blocked, updated_at)
           VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
           ON DUPLICATE KEY UPDATE
             listing_id = VALUES(listing_id),
             buyer_client_id = VALUES(buyer_client_id),
             seller_client_id = VALUES(seller_client_id),
             status = VALUES(status),
             messages_json = VALUES(messages_json),
             reported = VALUES(reported),
             blocked = VALUES(blocked),
             updated_at = VALUES(updated_at)`,
          [
            thread.id,
            thread.listing_id,
            thread.buyer_client_id,
            thread.seller_client_id,
            thread.status,
            JSON.stringify(thread.messages),
            thread.reported ? 1 : 0,
            thread.blocked ? 1 : 0,
            thread.updated_at
          ]
        );
      }
    }
    for (const activity of safeCallerActivities) {
      await conn.query(
        `INSERT INTO caller_activities
          (id, task_id, caller_id, outcome, notes, expected_amount, next_follow_up, channel, occurred_at)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
         ON DUPLICATE KEY UPDATE
           task_id = VALUES(task_id),
           caller_id = VALUES(caller_id),
           outcome = VALUES(outcome),
           notes = VALUES(notes),
           expected_amount = VALUES(expected_amount),
           next_follow_up = VALUES(next_follow_up),
           channel = VALUES(channel),
           occurred_at = VALUES(occurred_at)`,
        [activity.id, activity.task_id, activity.caller_id, activity.outcome, activity.notes, activity.expected_amount, activity.next_follow_up, activity.channel, activity.occurred_at]
      );
    }
    for (const log of auditLogs) {
      await conn.query(
        `INSERT INTO audit_logs
          (id, module, action, record, old_value, new_value, remark, event_at)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?)
         ON DUPLICATE KEY UPDATE
           module = VALUES(module),
           action = VALUES(action),
           record = VALUES(record),
           old_value = VALUES(old_value),
           new_value = VALUES(new_value),
           remark = VALUES(remark),
           event_at = VALUES(event_at)`,
        [log.id, log.module, log.action, log.record, log.old_value, log.new_value, log.remark, log.event_at]
      );
    }
    await conn.query("DELETE FROM import_rows");
    for (const row of importRows) {
      await conn.query(
        `INSERT INTO import_rows
          (row_no, reg_no, asset_type, client_name, loan_account, lender, status, issue)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
        [row.row_no, row.reg_no, row.asset_type, row.client_name, row.loan_account, row.lender, row.status, row.issue]
      );
    }
    await deleteMissingRows(conn, "caller_activities", callerActivities.map((item) => item.id));
    await deleteMissingRows(conn, "audit_logs", auditLogs.map((item) => item.id));
    await deleteMissingRows(conn, "client_imports", clientImports.map((item) => item.id));
    if (marketplaceThreads) await deleteMissingRows(conn, "marketplace_threads", marketplaceThreads.map((item) => item.id));
    if (verificationItems) await deleteMissingRows(conn, "verification_items", verificationItems.map((item) => item.id));
    if (saleClosings) await deleteMissingRows(conn, "sale_closings", saleClosings.map((item) => item.id));
    await deleteMissingRows(conn, "listings", listings.map((item) => item.id));
    await deleteMissingRows(conn, "due_tasks", dueTasks.map((item) => item.id));
    await deleteMissingRows(conn, "vehicles", vehicles.map((item) => item.id));
    await deleteMissingRows(conn, "clients", clients.map((item) => item.id));
    await conn.commit();
    res.json({
      ok: true,
      mode: "mysql",
      synced: { clients: clients.length, vehicles: vehicles.length, dueTasks: dueTasks.length, listings: listings.length, callerActivities: callerActivities.length, auditLogs: auditLogs.length, importRows: importRows.length, clientImports: clientImports.length, documents: documents?.length ?? 0, verificationItems: verificationItems?.length ?? 0, saleClosings: saleClosings?.length ?? 0, marketplaceThreads: marketplaceThreads?.length ?? 0 }
    });
  } catch (err) {
    await conn.rollback();
    throw err;
  } finally {
    conn.release();
  }
}));

// Error handler
app.use((err, req, res, next) => {
  console.error(err);
  res.status(500).json({ error: err.message });
});

function startDueDateMonitor() {
  const settings = currentReminderSettings();
  if (dueMonitorStartupTimer) {
    clearTimeout(dueMonitorStartupTimer);
    dueMonitorStartupTimer = null;
  }
  if (dueMonitorTimer) {
    clearInterval(dueMonitorTimer);
    dueMonitorTimer = null;
  }
  if (!settings.enabled) {
    console.log("[due-monitor] disabled by reminder settings");
    return;
  }
  const intervalMs = settings.intervalHours * 60 * 60 * 1000;
  dueMonitorStartupTimer = setTimeout(() => {
    dueMonitorStartupTimer = null;
    runDueDateMonitoring("startup").catch(() => {});
  }, 3000);
  dueMonitorTimer = setInterval(() => {
    runDueDateMonitoring("scheduled").catch(() => {});
  }, intervalMs);
  console.log(`[due-monitor] scheduled every ${settings.intervalHours} hour(s), window=${settings.windowDays} day(s)`);
}

app.listen(PORT, () => {
  console.log(`TransportSoft API running on http://localhost:${PORT}`);
  console.log(`  Database: ${dbAvailable ? "MySQL connected" : "MySQL not reachable — using built-in storage"}`);
  console.log(`  Admin login: admin@kuber.local / admin123`);
  startDueDateMonitor();
});
