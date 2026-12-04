require('dotenv').config();
const express = require('express');
const cors = require('cors');
const { Pool } = require('pg');
const { default: makeWASocket, DisconnectReason, initAuthCreds, BufferJSON, proto, fetchLatestWaWebVersion, fetchLatestBaileysVersion, Browsers } = require('@whiskeysockets/baileys');
const pino = require('pino');
const QRCode = require('qrcode');

const app = express();
app.use(cors());
app.use(express.json());

const pool = new Pool({
    connectionString: process.env.DATABASE_URL,
    ssl: { rejectUnauthorized: false }
});

// Map to store active WhatsApp sessions in memory: accountId -> SessionObject
const sessions = new Map();

/**
 * Multi-tenant Postgres auth state for Baileys.
 * Prefixes all keys with `${accountId}:` so each teacher/account gets an isolated session.
 */
async function usePostgresAuthState(pool, accountId = 'default') {
    await pool.query(`
        CREATE TABLE IF NOT EXISTS "WhatsAppAuth" (
            id VARCHAR(255) PRIMARY KEY,
            data TEXT
        )
    `);

    const prefix = `${accountId}:`;
    const toDbKey = (id) => `${prefix}${id}`;

    const writeData = async (data, id) => {
        const str = JSON.stringify(data, BufferJSON.replacer);
        await pool.query(
            `INSERT INTO "WhatsAppAuth" (id, data) VALUES ($1, $2) ON CONFLICT (id) DO UPDATE SET data = EXCLUDED.data`,
            [toDbKey(id), str]
        );
    };

    const readData = async (id) => {
        const res = await pool.query(`SELECT data FROM "WhatsAppAuth" WHERE id = $1`, [toDbKey(id)]);
        if (res.rows.length > 0) {
            return JSON.parse(res.rows[0].data, BufferJSON.reviver);
        }
        return null;
    };

    const removeData = async (id) => {
        await pool.query(`DELETE FROM "WhatsAppAuth" WHERE id = $1`, [toDbKey(id)]);
    };

    let creds = await readData('creds');
    if (!creds) {
        creds = initAuthCreds();
        await writeData(creds, 'creds');
    }

    return {
        state: {
            creds,
            keys: {
                get: async (type, ids) => {
                    const data = {};
                    await Promise.all(
                        ids.map(async (id) => {
                            let value = await readData(`${type}-${id}`);
                            if (type === 'app-state-sync-key' && value) {
                                value = proto.Message.AppStateSyncKeyData.fromObject(value);
                            }
                            data[id] = value;
                        })
                    );
                    return data;
                },
                set: async (data) => {
                    const tasks = [];
                    for (const category in data) {
                        for (const id in data[category]) {
                            const value = data[category][id];
                            const key = `${category}-${id}`;
                            if (value) {
                                tasks.push(writeData(value, key));
                            } else {
                                tasks.push(removeData(key));
                            }
                        }
                    }
                    await Promise.all(tasks);
                }
            }
        },
        saveCreds: () => writeData(creds, 'creds')
    };
}

/**
 * Initializes or reconnects a WhatsApp session for a specific account.
 */
async function connectToWhatsApp(accountId = 'default') {
    if (!accountId) accountId = 'default';

    // If session already exists and is connected or currently connecting, avoid duplicate connection
    const existing = sessions.get(accountId);
    if (existing && (existing.connectionStatus === 'connected' || existing.isConnecting)) {
        return existing;
    }

    console.log(`[${accountId}] Initializing WhatsApp connection...`);
    
    const sessionObj = existing || {
        accountId,
        sock: null,
        connectionStatus: 'connecting',
        currentQR: null,
        phoneNumber: null,
        name: null,
        isConnecting: true
    };
    sessionObj.isConnecting = true;
    sessionObj.connectionStatus = 'connecting';
    sessions.set(accountId, sessionObj);

    try {
        const { state, saveCreds } = await usePostgresAuthState(pool, accountId);

        let version = [2, 3000, 1056685290];
        let versionSource = 'fallback';

        const waRes = await fetchLatestWaWebVersion({});
        if (waRes?.isLatest && Array.isArray(waRes.version)) {
            version = waRes.version;
            versionSource = 'wa-web';
        } else {
            console.warn(`[${accountId}] fetchLatestWaWebVersion failed (isLatest=${waRes?.isLatest}):`, waRes?.error?.message || waRes?.error);
            const bRes = await fetchLatestBaileysVersion();
            if (bRes?.isLatest && Array.isArray(bRes.version)) {
                version = bRes.version;
                versionSource = 'baileys-github';
            } else {
                console.warn(`[${accountId}] fetchLatestBaileysVersion failed, using fallback version:`, version);
            }
        }

        console.log(`[${accountId}] Connecting with WA version [${version.join(', ')}] (source: ${versionSource})`);

        const sock = makeWASocket({
            version,
            auth: state,
            printQRInTerminal: false,
            logger: pino({ level: 'silent' }),
            browser: Browsers.macOS('Chrome')
        });

        sessionObj.sock = sock;

        sock.ev.on('creds.update', saveCreds);

        sock.ev.on('connection.update', async (update) => {
            const { connection, lastDisconnect, qr } = update;

            if (qr) {
                console.log(`[${accountId}] QR Code generated.`);
                sessionObj.currentQR = await QRCode.toDataURL(qr);
                sessionObj.connectionStatus = 'qr';
                sessionObj.isConnecting = false;
            }

            if (connection === 'close') {
                sessionObj.isConnecting = false;
                const statusCode = (lastDisconnect?.error)?.output?.statusCode;
                const shouldReconnect = statusCode !== DisconnectReason.loggedOut;
                console.log(`[${accountId}] Connection closed (status: ${statusCode}). Reconnecting:`, shouldReconnect);

                if (shouldReconnect) {
                    sessionObj.connectionStatus = 'connecting';
                    sessionObj.currentQR = null;
                    setTimeout(() => connectToWhatsApp(accountId), 3000);
                } else {
                    console.log(`[${accountId}] Logged out. Wiping session...`);
                    await pool.query(`DELETE FROM "WhatsAppAuth" WHERE id LIKE $1`, [`${accountId}:%`]);
                    sessionObj.connectionStatus = 'disconnected';
                    sessionObj.currentQR = null;
                    sessionObj.phoneNumber = null;
                    sessionObj.sock = null;
                    sessions.delete(accountId);
                }
            } else if (connection === 'open') {
                console.log(`[${accountId}] WhatsApp connection opened successfully!`);
                sessionObj.connectionStatus = 'connected';
                sessionObj.isConnecting = false;
                sessionObj.currentQR = null;
                
                // Extract phone number of logged in account
                const userJid = sock.user?.id || '';
                sessionObj.phoneNumber = userJid ? userJid.split(':')[0] : null;
                sessionObj.name = sock.user?.name || null;
                console.log(`[${accountId}] Connected as: +${sessionObj.phoneNumber} (${sessionObj.name || 'User'})`);
            }
        });

        return sessionObj;
    } catch (err) {
        console.error(`[${accountId}] Error connecting to WhatsApp:`, err);
        sessionObj.connectionStatus = 'error';
        sessionObj.isConnecting = false;
        return sessionObj;
    }
}

/**
 * Background queue processor that routes pending messages to the sender's account session.
 */
let isProcessingQueue = false;
async function startQueueProcessor() {
    if (isProcessingQueue) return;
    isProcessingQueue = true;
    console.log('Queue processor started.');

    while (true) {
        try {
            // Find all currently connected accountIds
            const connectedAccountIds = [];
            for (const [accId, s] of sessions.entries()) {
                if (s.connectionStatus === 'connected' && s.sock) {
                    connectedAccountIds.push(accId);
                }
            }

            if (connectedAccountIds.length === 0) {
                // No accounts connected right now
                await new Promise(resolve => setTimeout(resolve, 5000));
                continue;
            }

            // Fetch 1 pending message that belongs to a currently connected account (or legacy messages where accountId IS NULL)
            const res = await pool.query(
                `SELECT id, phone, message, "accountId" 
                 FROM "WhatsAppQueue" 
                 WHERE status = 'PENDING' 
                   AND ("accountId" = ANY($1) OR "accountId" IS NULL) 
                 ORDER BY "createdAt" ASC 
                 LIMIT 1`,
                [connectedAccountIds]
            );

            if (res.rows.length > 0) {
                const msg = res.rows[0];
                
                // Route to the specific account's session
                const targetAccountId = (msg.accountId && sessions.has(msg.accountId))
                    ? msg.accountId
                    : connectedAccountIds[0];
                
                const session = sessions.get(targetAccountId);
                
                if (!session || !session.sock || session.connectionStatus !== 'connected') {
                    await new Promise(resolve => setTimeout(resolve, 2000));
                    continue;
                }

                console.log(`[${targetAccountId}] Sending message to ${msg.phone}...`);

                let formattedPhone = msg.phone.replace(/\D/g, '');
                if (formattedPhone.startsWith('03') && formattedPhone.length === 11) {
                    formattedPhone = '92' + formattedPhone.substring(1);
                } else if (formattedPhone.startsWith('3') && formattedPhone.length === 10) {
                    formattedPhone = '92' + formattedPhone;
                }

                const jid = `${formattedPhone}@s.whatsapp.net`;

                try {
                    const [result] = await session.sock.onWhatsApp(jid);
                    if (result && result.exists) {
                        await session.sock.sendMessage(jid, { text: msg.message });
                        await pool.query(
                            `UPDATE "WhatsAppQueue" SET status = 'SENT', "updatedAt" = NOW() WHERE id = $1`, 
                            [msg.id]
                        );
                        console.log(`[${targetAccountId}] Message sent successfully to ${msg.phone}`);
                    } else {
                        console.log(`[${targetAccountId}] Number ${msg.phone} is not registered on WhatsApp.`);
                        await pool.query(
                            `UPDATE "WhatsAppQueue" SET status = 'FAILED', "updatedAt" = NOW() WHERE id = $1`, 
                            [msg.id]
                        );
                    }
                } catch (err) {
                    console.error(`[${targetAccountId}] Failed to send to ${msg.phone}:`, err.message);
                    await pool.query(
                        `UPDATE "WhatsAppQueue" SET status = 'FAILED', "updatedAt" = NOW() WHERE id = $1`, 
                        [msg.id]
                    );
                }

                // Jitter delay between messages to avoid rate limits
                const delay = Math.floor(Math.random() * (5000 - 3000 + 1) + 3000);
                await new Promise(resolve => setTimeout(resolve, delay));
            } else {
                // No pending messages for connected accounts
                await new Promise(resolve => setTimeout(resolve, 5000));
            }
        } catch (dbError) {
            console.error('Queue Processor Database Error:', dbError.message);
            await new Promise(resolve => setTimeout(resolve, 5000));
        }
    }
}

/**
 * On boot, restore any previously connected account sessions from DB.
 */
async function restoreSavedSessions() {
    try {
        const res = await pool.query(`
            SELECT DISTINCT SPLIT_PART(id, ':', 1) as "accountId" 
            FROM "WhatsAppAuth" 
            WHERE id LIKE '%:creds'
        `);

        if (res.rows.length === 0) {
            // Check if there is an un-prefixed creds record from earlier version
            const legacyRes = await pool.query(`SELECT id FROM "WhatsAppAuth" WHERE id = 'creds'`);
            if (legacyRes.rows.length > 0) {
                console.log('Restoring legacy default session...');
                connectToWhatsApp('default');
            }
        } else {
            for (const row of res.rows) {
                const accountId = row.accountId;
                if (accountId) {
                    console.log(`Restoring saved session for account: ${accountId}`);
                    connectToWhatsApp(accountId);
                }
            }
        }
    } catch (err) {
        console.error('Error restoring saved sessions:', err);
    }
}

// Routes
app.get('/', (req, res) => {
    res.json({
        message: 'WhatsApp Multi-Account Microservice is running',
        activeSessions: Array.from(sessions.keys()).map(id => ({
            accountId: id,
            status: sessions.get(id).connectionStatus,
            phoneNumber: sessions.get(id).phoneNumber
        }))
    });
});

app.get('/api/status', async (req, res) => {
    const accountId = req.query.accountId ? String(req.query.accountId) : 'default';
    
    let session = sessions.get(accountId);
    if (!session) {
        session = await connectToWhatsApp(accountId);
    }

    res.json({
        accountId,
        status: session.connectionStatus,
        qr: session.currentQR,
        phoneNumber: session.phoneNumber,
        name: session.name
    });
});

app.post('/api/pair-code', async (req, res) => {
    const accountId = req.body?.accountId ? String(req.body.accountId) : 'default';
    const rawPhone = req.body?.phoneNumber ? String(req.body.phoneNumber) : '';

    let digits = rawPhone.replace(/\D/g, '');
    if (digits.startsWith('03') && digits.length === 11) {
        digits = '92' + digits.substring(1);
    } else if (digits.startsWith('3') && digits.length === 10) {
        digits = '92' + digits;
    }

    if (digits.length < 10 || digits.length > 15) {
        return res.status(400).json({ error: 'Please enter a valid WhatsApp phone number (e.g. 03001234567 or 923001234567).' });
    }

    try {
        let session = sessions.get(accountId);
        if (!session) {
            session = await connectToWhatsApp(accountId);
        }

        if (session.connectionStatus === 'connected') {
            return res.json({ alreadyConnected: true, phoneNumber: session.phoneNumber });
        }

        // Wait briefly if socket is still initializing
        let attempts = 0;
        while (!session.sock && attempts < 10) {
            await new Promise((r) => setTimeout(r, 300));
            attempts++;
        }

        if (!session.sock) {
            return res.status(503).json({ error: 'WhatsApp session is still initializing. Please try again in a moment.' });
        }

        const code = await session.sock.requestPairingCode(digits);
        const formattedCode = code && code.length === 8 ? `${code.slice(0, 4)}-${code.slice(4)}` : code;
        console.log(`[${accountId}] Pairing code generated for +${digits}`);
        return res.json({ success: true, code, formattedCode });
    } catch (err) {
        console.error(`[${accountId}] Pairing code error:`, err?.message || err);
        return res.status(500).json({ error: err?.message || 'Failed to generate pairing code. Try resetting session first.' });
    }
});

app.post('/api/logout', async (req, res) => {
    const accountId = req.body?.accountId || 'default';
    console.log(`Logout requested for account: ${accountId}`);

    const session = sessions.get(accountId);
    if (session && session.sock) {
        try {
            await session.sock.logout();
        } catch (err) {
            console.error(`Error logging out socket for ${accountId}:`, err);
        }
    }

    try {
        await pool.query(`DELETE FROM "WhatsAppAuth" WHERE id LIKE $1 OR id = $2`, [`${accountId}:%`, accountId]);
    } catch (e) {
        console.error(`Error deleting auth for ${accountId}:`, e);
    }

    if (session) {
        session.connectionStatus = 'disconnected';
        session.currentQR = null;
        session.phoneNumber = null;
        session.sock = null;
        sessions.delete(accountId);
    }

    res.json({ success: true, message: `Account ${accountId} logged out successfully` });
});

const PORT = process.env.PORT || 10000;
app.listen(PORT, '0.0.0.0', async () => {
    console.log(`WhatsApp Microservice listening on port ${PORT}`);
    await restoreSavedSessions();
    startQueueProcessor();
});
