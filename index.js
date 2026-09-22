require('dotenv').config();
const express = require('express');
const cors = require('cors');
const { Pool } = require('pg');
const { default: makeWASocket, DisconnectReason, initAuthCreds, BufferJSON, proto } = require('@whiskeysockets/baileys');
const pino = require('pino');
const QRCode = require('qrcode');

const app = express();
app.use(cors());
app.use(express.json());

const pool = new Pool({
    connectionString: process.env.DATABASE_URL,
    ssl: { rejectUnauthorized: false }
});

let currentQR = null;
let connectionStatus = 'connecting';
let sock = null;

async function usePostgresAuthState(pool) {
    await pool.query(`
        CREATE TABLE IF NOT EXISTS "WhatsAppAuth" (
            id VARCHAR(255) PRIMARY KEY,
            data TEXT
        )
    `);

    const writeData = async (data, id) => {
        const str = JSON.stringify(data, BufferJSON.replacer);
        await pool.query(
            `INSERT INTO "WhatsAppAuth" (id, data) VALUES ($1, $2) ON CONFLICT (id) DO UPDATE SET data = EXCLUDED.data`,
            [id, str]
        );
    };

    const readData = async (id) => {
        const res = await pool.query(`SELECT data FROM "WhatsAppAuth" WHERE id = $1`, [id]);
        if (res.rows.length > 0) {
            return JSON.parse(res.rows[0].data, BufferJSON.reviver);
        }
        return null;
    };

    const removeData = async (id) => {
        await pool.query(`DELETE FROM "WhatsAppAuth" WHERE id = $1`, [id]);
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

async function connectToWhatsApp() {
    console.log('Connecting to WhatsApp...');
    const { state, saveCreds } = await usePostgresAuthState(pool);

    sock = makeWASocket({
        auth: state,
        printQRInTerminal: true,
        logger: pino({ level: 'silent' }),
        browser: ['ResultMaker Sender', 'Chrome', '1.0.0']
    });

    sock.ev.on('creds.update', saveCreds);

    sock.ev.on('connection.update', async (update) => {
        const { connection, lastDisconnect, qr } = update;

        if (qr) {
            console.log('QR Code generated.');
            currentQR = await QRCode.toDataURL(qr);
            connectionStatus = 'qr';
        }

        if (connection === 'close') {
            const shouldReconnect = (lastDisconnect.error)?.output?.statusCode !== DisconnectReason.loggedOut;
            console.log('Connection closed. Reconnecting:', shouldReconnect);
            
            if (shouldReconnect) {
                setTimeout(connectToWhatsApp, 3000);
            } else {
                console.log('Logged out. Wiping session...');
                await pool.query(`DELETE FROM "WhatsAppAuth"`);
                connectionStatus = 'connecting';
                currentQR = null;
                connectToWhatsApp();
            }
        } else if (connection === 'open') {
            console.log('WhatsApp connection opened!');
            connectionStatus = 'connected';
            currentQR = null;
            startQueueProcessor();
        }
    });
}

let isProcessingQueue = false;
async function startQueueProcessor() {
    if (isProcessingQueue) return;
    isProcessingQueue = true;
    
    console.log('Queue processor started.');
    while (connectionStatus === 'connected') {
        try {
            const res = await pool.query(`SELECT id, phone, message FROM "WhatsAppQueue" WHERE status = 'PENDING' LIMIT 1`);
            
            if (res.rows.length > 0) {
                const msg = res.rows[0];
                console.log(`Sending message to ${msg.phone}...`);
                
                let formattedPhone = msg.phone.replace(/\D/g, '');
                if (formattedPhone.startsWith('03') && formattedPhone.length === 11) {
                    formattedPhone = '92' + formattedPhone.substring(1);
                } else if (formattedPhone.startsWith('3') && formattedPhone.length === 10) {
                    formattedPhone = '92' + formattedPhone;
                }
                
                const jid = `${formattedPhone}@s.whatsapp.net`;
                
                try {
                    const [result] = await sock.onWhatsApp(jid);
                    if (result && result.exists) {
                        await sock.sendMessage(jid, { text: msg.message });
                        await pool.query(`UPDATE "WhatsAppQueue" SET status = 'SENT', "updatedAt" = NOW() WHERE id = $1`, [msg.id]);
                        console.log(`Message sent to ${msg.phone}`);
                    } else {
                        console.log(`Number ${msg.phone} is not on WhatsApp.`);
                        await pool.query(`UPDATE "WhatsAppQueue" SET status = 'FAILED', "updatedAt" = NOW() WHERE id = $1`, [msg.id]);
                    }
                } catch (err) {
                    console.error(`Failed to send to ${msg.phone}:`, err.message);
                    await pool.query(`UPDATE "WhatsAppQueue" SET status = 'FAILED', "updatedAt" = NOW() WHERE id = $1`, [msg.id]);
                }
                
                const delay = Math.floor(Math.random() * (6000 - 3000 + 1) + 3000);
                await new Promise(resolve => setTimeout(resolve, delay));
            } else {
                await new Promise(resolve => setTimeout(resolve, 5000));
            }
        } catch (dbError) {
            console.error('Database Error:', dbError.message);
            await new Promise(resolve => setTimeout(resolve, 5000));
        }
    }
    isProcessingQueue = false;
}

app.get('/', (req, res) => {
    res.send('WhatsApp Microservice is running');
});

app.get('/api/status', (req, res) => {
    res.json({
        status: connectionStatus,
        qr: currentQR
    });
});

app.post('/api/logout', async (req, res) => {
    if (sock) {
        await sock.logout();
        res.json({ success: true, message: 'Logged out successfully' });
    } else {
        res.json({ success: false, message: 'No active connection' });
    }
});

const PORT = process.env.PORT || 10000;
app.listen(PORT, () => {
    console.log(`Server listening on port ${PORT}`);
    connectToWhatsApp();
});
