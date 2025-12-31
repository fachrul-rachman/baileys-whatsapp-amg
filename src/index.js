// src/index.js
import 'dotenv/config';
import express from 'express';
import qrcode from 'qrcode-terminal';
import pino from 'pino';

import {
  default as makeWASocket,
  DisconnectReason,
  fetchLatestBaileysVersion,
  useMultiFileAuthState,
  downloadMediaMessage,
  isJidGroup,
} from '@whiskeysockets/baileys';

/**
 * =========================================================
 * ENV
 * =========================================================
 */
const WEBHOOK_URL = process.env.WEBHOOK_URL?.trim();
const PORT = Number(process.env.PORT || 3000);
const DEFAULT_COUNTRY_CODE = String(process.env.DEFAULT_COUNTRY_CODE || '62').replace(/\D/g, '') || '62';
const MAX_MEDIA_MB = Number(process.env.MAX_MEDIA_MB || 8);
const WEBHOOK_TIMEOUT_MS = Number(process.env.WEBHOOK_TIMEOUT_MS || 15000);

if (!WEBHOOK_URL) {
  console.error('ERROR: WEBHOOK_URL belum diisi di .env');
  process.exit(1);
}

/**
 * =========================================================
 * GLOBALS
 * =========================================================
 */
let sock = null;

// supaya tidak proses chat lama saat baru connect
let BOT_STARTED_AT = Math.floor(Date.now() / 1000);

// dedupe agar tidak spam double event
const seenMsgIds = new Map(); // id -> expiryMs
const SEEN_TTL_MS = 10 * 60 * 1000; // 10 menit
function rememberMsgId(id) {
  if (!id) return false;
  const now = Date.now();
  // cleanup ringan
  if (seenMsgIds.size > 2000) {
    for (const [k, exp] of seenMsgIds) {
      if (exp <= now) seenMsgIds.delete(k);
    }
  }
  if (seenMsgIds.has(id)) return true; // sudah pernah
  seenMsgIds.set(id, now + SEEN_TTL_MS);
  return false;
}

/**
 * =========================================================
 * HELPERS
 * =========================================================
 */
function sleep(ms) {
  return new Promise((r) => setTimeout(r, ms));
}

function normalizePhoneNumber(input) {
  if (!input) return null;

  let s = String(input).trim();

  // buang prefix URL (kadang orang kirim "wa.me/...")
  s = s.replace(/^https?:\/\/wa\.me\//i, '');

  // kalau jid seperti "62xxx@s.whatsapp.net"
  if (s.includes('@')) s = s.split('@')[0];

  // simpan '+' kalau ada lalu bersihkan
  s = s.replace(/[^\d+]/g, '');
  if (s.startsWith('+')) s = s.slice(1);

  // 0062... -> 62...
  if (s.startsWith('00')) s = s.slice(2);

  // 0xxx -> 62xxx
  if (s.startsWith('0')) s = DEFAULT_COUNTRY_CODE + s.slice(1);

  // sudah diawali kode negara default
  if (s.startsWith(DEFAULT_COUNTRY_CODE)) return s;

  // angka lokal tanpa 0 (mis 812xxxx) -> 62 + angka
  if (/^\d+$/.test(s) && s.length >= 8 && s.length <= 13) return DEFAULT_COUNTRY_CODE + s;

  // fallback kalau angka panjang
  if (/^\d+$/.test(s) && s.length >= 8) return s;

  return null;
}

function toIndividualJidFromPhone(phoneNumber) {
  const n = normalizePhoneNumber(phoneNumber);
  if (!n) return null;
  return `${n}@s.whatsapp.net`;
}

function pickMessageText(msg) {
  const m = msg?.message;
  if (!m) return '';

  if (m.conversation) return m.conversation;
  if (m.extendedTextMessage?.text) return m.extendedTextMessage.text;

  const caption =
    m.imageMessage?.caption ||
    m.videoMessage?.caption ||
    m.documentMessage?.caption ||
    m.audioMessage?.caption;

  if (caption) return caption;

  if (m.buttonsResponseMessage?.selectedDisplayText) return m.buttonsResponseMessage.selectedDisplayText;
  if (m.listResponseMessage?.title) return m.listResponseMessage.title;

  return '';
}

function getMediaMetas(msg) {
  const m = msg?.message;
  if (!m) return [];

  const metas = [];
  if (m.imageMessage) metas.push({ kind: 'imageMessage', content: m.imageMessage });
  if (m.videoMessage) metas.push({ kind: 'videoMessage', content: m.videoMessage });
  if (m.documentMessage) metas.push({ kind: 'documentMessage', content: m.documentMessage });
  if (m.audioMessage) metas.push({ kind: 'audioMessage', content: m.audioMessage });
  return metas;
}

function bytesToMB(bytes) {
  if (!bytes || Number.isNaN(Number(bytes))) return null;
  return Number(bytes) / (1024 * 1024);
}

function isNonChatJid(remoteJid) {
  // Abaikan status/broadcast/system/newsletter supaya n8n tidak spam
  if (!remoteJid) return true;
  if (remoteJid === 'status@broadcast') return true;
  if (remoteJid.endsWith('@broadcast')) return true;
  if (remoteJid.endsWith('@newsletter')) return true;
  if (remoteJid.endsWith('@lid')) return true; // internal linked identity
  return false;
}

async function postWebhookWithRetry(url, payload, { timeoutMs = 15000, retries = 3 } = {}) {
  let lastErr = null;

  for (let attempt = 1; attempt <= retries; attempt++) {
    const controller = new AbortController();
    const t = setTimeout(() => controller.abort(), timeoutMs);

    try {
      const res = await fetch(url, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify(payload),
        signal: controller.signal,
      });

      const contentType = res.headers.get('content-type') || '';
      const bodyText = await res.text().catch(() => '');

      clearTimeout(t);

      if (!res.ok) {
        throw new Error(`Webhook HTTP ${res.status}: ${bodyText?.slice(0, 500) || '(no body)'}`);
      }

      if (!bodyText) return null;

      // parse JSON jika mungkin
      if (contentType.includes('application/json')) {
        try {
          return JSON.parse(bodyText);
        } catch {
          return { output: bodyText };
        }
      }

      return { output: bodyText };
    } catch (e) {
      clearTimeout(t);
      lastErr = e;
      if (attempt < retries) await sleep(400 * attempt);
    }
  }

  throw lastErr;
}

function extractReplyText(webhookResponse) {
  // dukung banyak bentuk agar robust
  if (!webhookResponse) return null;

  if (typeof webhookResponse === 'string') return webhookResponse;

  if (typeof webhookResponse === 'object') {
    if (typeof webhookResponse.output === 'string') return webhookResponse.output;
    if (typeof webhookResponse.reply === 'string') return webhookResponse.reply;
    if (typeof webhookResponse.text === 'string') return webhookResponse.text;

    if (webhookResponse.data && typeof webhookResponse.data.output === 'string') return webhookResponse.data.output;
    if (webhookResponse.result && typeof webhookResponse.result.output === 'string') return webhookResponse.result.output;
  }

  return null;
}

async function sendTypingAndReply(jid, text) {
  // typing indicator
  await sock.sendPresenceUpdate('composing', jid).catch(() => {});
  await sleep(650);
  await sock.sendMessage(jid, { text });
  await sock.sendPresenceUpdate('paused', jid).catch(() => {});
}

/**
 * =========================================================
 * WHATSAPP (BAILEYS)
 * =========================================================
 */
async function startWhatsApp() {
  const { state, saveCreds } = await useMultiFileAuthState('auth_info');
  const { version } = await fetchLatestBaileysVersion();

  sock = makeWASocket({
    version,
    auth: state,
    logger: pino({ level: 'silent' }), // matikan log spam Baileys
    printQRInTerminal: false,
    markOnlineOnConnect: true,
    generateHighQualityLinkPreview: true,
    syncFullHistory: false,
  });

  sock.ev.on('creds.update', saveCreds);

  sock.ev.on('connection.update', (update) => {
    const { connection, lastDisconnect, qr } = update;

    if (qr) {
      console.log('\nScan QR ini pakai WhatsApp (Linked devices):');
      qrcode.generate(qr, { small: true });
    }

    if (connection === 'open') {
      BOT_STARTED_AT = Math.floor(Date.now() / 1000);
      console.log('WhatsApp connected.');
    }

    if (connection === 'close') {
      const reasonCode = lastDisconnect?.error?.output?.statusCode;
      const shouldReconnect = reasonCode !== DisconnectReason.loggedOut;

      console.log('WhatsApp disconnected.', { reasonCode, shouldReconnect });

      if (shouldReconnect) {
        startWhatsApp().catch((e) => console.error('Reconnect error:', e));
      } else {
        console.log('Logged out. Hapus folder auth_info lalu jalankan lagi untuk scan QR ulang.');
      }
    }
  });

  sock.ev.on('messages.upsert', async (upsert) => {
    try {
      if (upsert.type !== 'notify') return;

      for (const msg of upsert.messages || []) {
        if (!msg || !msg.key) continue;

        // hindari loop
        if (msg.key.fromMe) continue;

        const remoteJid = msg.key.remoteJid;
        if (!remoteJid) continue;

        // abaikan group
        if (isJidGroup(remoteJid) || remoteJid.endsWith('@g.us')) continue;

        // abaikan status/broadcast/newsletter/system
        if (isNonChatJid(remoteJid)) continue;

        // dedupe
        const msgId = msg.key.id || null;
        if (rememberMsgId(msgId)) continue;

        // abaikan chat lama
        const ts = msg.messageTimestamp ? Number(msg.messageTimestamp) : null;
        if (ts && ts < BOT_STARTED_AT) continue;

        // identitas pengirim
        const phoneNumber = normalizePhoneNumber(remoteJid);
        const name = msg.pushName || msg?.verifiedBizName || null;

        // kalau phoneNumber null, skip (harusnya tidak terjadi untuk chat pribadi)
        if (!phoneNumber) continue;

        // teks
        const messageText = pickMessageText(msg);

        // media
        const metas = getMediaMetas(msg);
        const hasMedia = metas.length > 0;

        let binary = null;
        let mediaInfo = null;

        if (hasMedia) {
          binary = [];
          mediaInfo = [];

          for (const meta of metas) {
            const content = meta.content;
            const fileLength = content?.fileLength ? Number(content.fileLength) : null;
            const sizeMb = fileLength ? bytesToMB(fileLength) : null;

            const mimetype = content?.mimetype || null;
            const fileName = content?.fileName || null;

            if (sizeMb !== null && sizeMb > MAX_MEDIA_MB) {
              mediaInfo.push({
                skipped: true,
                reason: `Media > ${MAX_MEDIA_MB}MB`,
                mimetype,
                fileName,
                sizeMb,
              });
              continue;
            }

            try {
              const buffer = await downloadMediaMessage(
                msg,
                'buffer',
                {},
                {
                  logger: undefined,
                  reuploadRequest: sock.updateMediaMessage,
                }
              );

              const b64 = Buffer.from(buffer).toString('base64');

              binary.push({
                mimetype,
                fileName,
                dataBase64: b64,
              });

              mediaInfo.push({
                skipped: false,
                mimetype,
                fileName,
                sizeMb,
              });
            } catch (e) {
              mediaInfo.push({
                skipped: true,
                reason: `Download failed: ${e?.message || String(e)}`,
                mimetype,
                fileName,
                sizeMb,
              });
            }
          }

          if (binary.length === 0) binary = null;
        }

        // payload ke webhook
        const payload = {
          name,
          phoneNumber,
          message: messageText,
          hasMedia,
          binary, // null atau array
          meta: {
            fromJid: remoteJid,
            messageId: msgId,
            timestamp: ts,
            mediaInfo,
          },
        };

        // kirim ke n8n, ambil output, balas
        let webhookResp = null;
        try {
          webhookResp = await postWebhookWithRetry(WEBHOOK_URL, payload, {
            timeoutMs: WEBHOOK_TIMEOUT_MS,
            retries: 3,
          });
        } catch (e) {
          // webhook down => jangan crash, silent
          console.error('Webhook error:', e?.message || e);
          continue;
        }

        const replyText = extractReplyText(webhookResp);
        if (!replyText || !String(replyText).trim()) continue;

        await sendTypingAndReply(remoteJid, String(replyText));
      }
    } catch (e) {
      console.error('messages.upsert error:', e?.message || e);
    }
  });
}

/**
 * =========================================================
 * HTTP SERVER (EXPRESS)
 * =========================================================
 */
const app = express();
app.use(express.json({ limit: '25mb' }));

app.get('/health', (_req, res) => {
  res.json({ ok: true });
});

app.post('/send-to-customer', async (req, res) => {
  try {
    if (!sock) return res.status(503).json({ ok: false, error: 'WhatsApp belum siap' });

    const { phoneNumber, message, mediaBase64, mimetype, fileName } = req.body || {};
    const jid = toIndividualJidFromPhone(phoneNumber);
    if (!jid) return res.status(400).json({ ok: false, error: 'phoneNumber tidak valid' });

    const text = typeof message === 'string' ? message : '';
    const hasText = text.trim().length > 0;

    await sock.sendPresenceUpdate('composing', jid).catch(() => {});
    await sleep(500);

    if (mediaBase64) {
      const buf = Buffer.from(String(mediaBase64), 'base64');
      const mt = mimetype || 'application/octet-stream';

      if (mt.startsWith('image/')) {
        await sock.sendMessage(jid, { image: buf, caption: hasText ? text : undefined });
      } else if (mt.startsWith('video/')) {
        await sock.sendMessage(jid, { video: buf, caption: hasText ? text : undefined });
      } else if (mt.startsWith('audio/')) {
        await sock.sendMessage(jid, { audio: buf, mimetype: mt });
        if (hasText) await sock.sendMessage(jid, { text });
      } else {
        await sock.sendMessage(jid, {
          document: buf,
          mimetype: mt,
          fileName: fileName || 'file',
          caption: hasText ? text : undefined,
        });
      }
    } else {
      if (!hasText) return res.status(400).json({ ok: false, error: 'message kosong dan tidak ada media' });
      await sock.sendMessage(jid, { text });
    }

    await sock.sendPresenceUpdate('paused', jid).catch(() => {});
    res.json({ ok: true });
  } catch (e) {
    console.error('/send-to-customer error:', e?.message || e);
    res.status(500).json({ ok: false, error: e?.message || String(e) });
  }
});

app.post('/send-to-team', async (req, res) => {
  try {
    if (!sock) return res.status(503).json({ ok: false, error: 'WhatsApp belum siap' });

    // Anda atur pemilihan team di n8n, jadi endpoint ini menerima target dari body
    const { phoneNumbers, phoneNumber, message, mediaBase64, mimetype, fileName } = req.body || {};
    const targets = Array.isArray(phoneNumbers) ? phoneNumbers : phoneNumber ? [phoneNumber] : [];

    if (!targets.length) return res.status(400).json({ ok: false, error: 'Masukkan phoneNumber atau phoneNumbers (array)' });

    const text = typeof message === 'string' ? message : '';
    const hasText = text.trim().length > 0;
    if (!hasText && !mediaBase64) return res.status(400).json({ ok: false, error: 'message kosong dan tidak ada media' });

    const results = [];

    for (const t of targets) {
      const jid = toIndividualJidFromPhone(t);
      if (!jid) {
        results.push({ phoneNumber: t, ok: false, error: 'phoneNumber tidak valid' });
        continue;
      }

      try {
        await sock.sendPresenceUpdate('composing', jid).catch(() => {});
        await sleep(450);

        if (mediaBase64) {
          const buf = Buffer.from(String(mediaBase64), 'base64');
          const mt = mimetype || 'application/octet-stream';

          if (mt.startsWith('image/')) {
            await sock.sendMessage(jid, { image: buf, caption: hasText ? text : undefined });
          } else if (mt.startsWith('video/')) {
            await sock.sendMessage(jid, { video: buf, caption: hasText ? text : undefined });
          } else if (mt.startsWith('audio/')) {
            await sock.sendMessage(jid, { audio: buf, mimetype: mt });
            if (hasText) await sock.sendMessage(jid, { text });
          } else {
            await sock.sendMessage(jid, {
              document: buf,
              mimetype: mt,
              fileName: fileName || 'file',
              caption: hasText ? text : undefined,
            });
          }
        } else {
          await sock.sendMessage(jid, { text });
        }

        await sock.sendPresenceUpdate('paused', jid).catch(() => {});
        results.push({ phoneNumber: normalizePhoneNumber(t), ok: true });
      } catch (e) {
        results.push({ phoneNumber: normalizePhoneNumber(t), ok: false, error: e?.message || String(e) });
      }
    }

    res.json({ ok: true, results });
  } catch (e) {
    console.error('/send-to-team error:', e?.message || e);
    res.status(500).json({ ok: false, error: e?.message || String(e) });
  }
});

/**
 * =========================================================
 * START
 * =========================================================
 */
app.listen(PORT, () => {
  console.log(`Server running on http://localhost:${PORT}`);
  console.log('Endpoints: GET /health, POST /send-to-customer, POST /send-to-team');
});

startWhatsApp().catch((e) => {
  console.error('Failed to start WhatsApp:', e?.message || e);
  process.exit(1);
});
