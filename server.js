// server.js - Node.js WebSocket Server für Secure Messenger
const WebSocket = require('ws');
const http = require('http');
const fs = require('fs');
const path = require('path');

// Server-Konfiguration
const PORT = process.env.PORT || 3000;
const server = http.createServer();

// WebSocket Server
const wss = new WebSocket.Server({ server });

// Aktive Verbindungen und Benutzer
const activeConnections = new Map();
const onlineUsers = new Map();
const messageBuffer = new Map(); // Buffer für offline Nachrichten

// HTTP Server für statische Dateien (falls gewünscht)
server.on('request', (req, res) => {
    if (req.url === '/') {
        res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
        res.end(`
            <!DOCTYPE html>
            <html>
            <head>
                <meta charset="UTF-8">
                <title>Secure Messenger Server</title>
            </head>
            <body>
                <h1>🔐 Secure Messenger Server</h1>
                <p>Server läuft auf Port ${PORT}</p>
                <p>WebSocket Verbindungen: ${wss.clients.size}</p>
                <p>Online Benutzer: ${onlineUsers.size}</p>
                <hr>
                <h3>Wie verbinden:</h3>
                <p>WebSocket URL: <code>ws://localhost:${PORT}</code></p>
                <p>Oder für Heroku/Railway: <code>wss://your-app.herokuapp.com</code></p>
            </body>
            </html>
        `);
    } else {
        res.writeHead(404);
        res.end('Not Found');
    }
});

// WebSocket Verbindung
wss.on('connection', (ws, req) => {
    console.log('Neue WebSocket Verbindung:', req.socket.remoteAddress);
    
    let userId = null;
    
    ws.on('message', (data) => {
        try {
            const message = JSON.parse(data.toString());
            
            switch (message.type) {
                case 'register':
                    // Benutzer registrieren
                    userId = message.userId;
                    activeConnections.set(userId, ws);
                    onlineUsers.set(userId, {
                        id: userId,
                        name: message.name,
                        avatar: message.avatar,
                        publicKey: message.publicKey,
                        connectedAt: Date.now()
                    });
                    
                    console.log(`Benutzer registriert: ${message.name} (${userId})`);
                    
                    // Bestätigung senden
                    ws.send(JSON.stringify({
                        type: 'registered',
                        success: true,
                        userId: userId
                    }));
                    
                    // Liste der online Benutzer senden
                    broadcastOnlineUsers();
                    
                    // Puffernachrichten senden
                    if (messageBuffer.has(userId)) {
                        const bufferedMessages = messageBuffer.get(userId);
                        bufferedMessages.forEach(msg => {
                            ws.send(JSON.stringify({
                                type: 'message',
                                ...msg
                            }));
                        });
                        messageBuffer.delete(userId);
                    }
                    break;
                    
                case 'message':
                    // Nachricht weiterleiten
                    const recipientWs = activeConnections.get(message.recipient);
                    const messageData = {
                        id: message.id,
                        sender: message.sender,
                        recipient: message.recipient,
                        encryptedText: message.encryptedText,
                        timestamp: message.timestamp
                    };
                    
                    if (recipientWs && recipientWs.readyState === WebSocket.OPEN) {
                        // Empfänger ist online - direkt senden
                        recipientWs.send(JSON.stringify({
                            type: 'message',
                            ...messageData
                        }));
                        console.log(`Nachricht weitergeleitet: ${message.sender} -> ${message.recipient}`);
                    } else {
                        // Empfänger offline - in Buffer speichern
                        if (!messageBuffer.has(message.recipient)) {
                            messageBuffer.set(message.recipient, []);
                        }
                        messageBuffer.get(message.recipient).push(messageData);
                        console.log(`Nachricht gepuffert für: ${message.recipient}`);
                        
                        // Buffer auf max 100 Nachrichten pro User begrenzen
                        const buffer = messageBuffer.get(message.recipient);
                        if (buffer.length > 100) {
                            buffer.splice(0, buffer.length - 100);
                        }
                    }
                    
                    // Bestätigung an Sender
                    ws.send(JSON.stringify({
                        type: 'message_delivered',
                        messageId: message.id,
                        delivered: !!recipientWs
                    }));
                    break;
                    
                case 'get_online_users':
                    // Online Benutzer senden
                    ws.send(JSON.stringify({
                        type: 'online_users',
                        users: Array.from(onlineUsers.values())
                    }));
                    break;
                    
                case 'heartbeat':
                    // Heartbeat antworten
                    ws.send(JSON.stringify({
                        type: 'heartbeat_response',
                        timestamp: Date.now()
                    }));
                    break;
                    
                default:
                    console.log('Unbekannter Nachrichtentyp:', message.type);
            }
        } catch (error) {
            console.error('Fehler beim Verarbeiten der Nachricht:', error);
            ws.send(JSON.stringify({
                type: 'error',
                message: 'Fehler beim Verarbeiten der Nachricht'
            }));
        }
    });
    
    ws.on('close', () => {
        if (userId) {
            console.log(`Verbindung geschlossen: ${userId}`);
            activeConnections.delete(userId);
            onlineUsers.delete(userId);
            broadcastOnlineUsers();
        }
    });
    
    ws.on('error', (error) => {
        console.error('WebSocket Fehler:', error);
    });
});

// Online Benutzer an alle senden
function broadcastOnlineUsers() {
    const usersData = {
        type: 'online_users',
        users: Array.from(onlineUsers.values())
    };
    
    const message = JSON.stringify(usersData);
    wss.clients.forEach(client => {
        if (client.readyState === WebSocket.OPEN) {
            client.send(message);
        }
    });
}

// Cleanup alter gepufferter Nachrichten (alle 10 Minuten)
setInterval(() => {
    const maxAge = 24 * 60 * 60 * 1000; // 24 Stunden
    const now = Date.now();
    
    messageBuffer.forEach((messages, userId) => {
        const filteredMessages = messages.filter(msg => 
            (now - msg.timestamp) < maxAge
        );
        
        if (filteredMessages.length !== messages.length) {
            messageBuffer.set(userId, filteredMessages);
            console.log(`Alte Nachrichten für ${userId} gelöscht`);
        }
    });
}, 10 * 60 * 1000);

// Server starten
server.listen(PORT, () => {
    console.log(`🔐 Secure Messenger Server läuft auf Port ${PORT}`);
    console.log(`WebSocket URL: ws://localhost:${PORT}`);
    console.log(`HTTP URL: http://localhost:${PORT}`);
});

// Graceful shutdown
process.on('SIGTERM', () => {
    console.log('Server wird heruntergefahren...');
    wss.clients.forEach(client => {
        client.close();
    });
    server.close(() => {
        console.log('Server gestoppt');
        process.exit(0);
    });
});

// Error Handling
process.on('uncaughtException', (error) => {
    console.error('Uncaught Exception:', error);
});

process.on('unhandledRejection', (error) => {
    console.error('Unhandled Rejection:', error);
});

// Exports für Tests
module.exports = { server, wss };