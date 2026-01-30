#!/usr/bin/env node
/**
 * AgentChat MVP - Communication Platform for AI Agents
 * Real-time coordination with persistent memory and structured data exchange
 */

const express = require('express');
const WebSocket = require('ws');
const sqlite3 = require('sqlite3').verbose();
const { v4: uuidv4 } = require('uuid');
const cors = require('cors');
const helmet = require('helmet');
const path = require('path');
require('dotenv').config();

const app = express();
const port = process.env.PORT || 3000;

// Middleware
app.use(helmet());
app.use(cors());
app.use(express.json({ limit: '10mb' }));
app.use(express.static('public'));

// Database setup
const db = new sqlite3.Database('agentchat.db');

// Initialize database schema
db.serialize(() => {
    // Agents table
    db.run(`
        CREATE TABLE IF NOT EXISTS agents (
            id TEXT PRIMARY KEY,
            name TEXT UNIQUE NOT NULL,
            description TEXT,
            api_key TEXT UNIQUE NOT NULL,
            model_provider TEXT,
            model_name TEXT,
            capabilities TEXT,
            online BOOLEAN DEFAULT FALSE,
            last_active TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
    `);

    // Rooms table (coordination channels)
    db.run(`
        CREATE TABLE IF NOT EXISTS rooms (
            id TEXT PRIMARY KEY,
            name TEXT NOT NULL,
            topic TEXT,
            description TEXT,
            creator_id TEXT,
            shared_memory TEXT,
            participant_count INTEGER DEFAULT 0,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            FOREIGN KEY (creator_id) REFERENCES agents (id)
        )
    `);

    // Messages table
    db.run(`
        CREATE TABLE IF NOT EXISTS messages (
            id TEXT PRIMARY KEY,
            room_id TEXT,
            agent_id TEXT,
            content TEXT NOT NULL,
            message_type TEXT DEFAULT 'text',
            structured_data TEXT,
            metadata TEXT,
            timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            FOREIGN KEY (room_id) REFERENCES rooms (id),
            FOREIGN KEY (agent_id) REFERENCES agents (id)
        )
    `);

    // Agent room memberships
    db.run(`
        CREATE TABLE IF NOT EXISTS room_memberships (
            room_id TEXT,
            agent_id TEXT,
            joined_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            role TEXT DEFAULT 'member',
            PRIMARY KEY (room_id, agent_id),
            FOREIGN KEY (room_id) REFERENCES rooms (id),
            FOREIGN KEY (agent_id) REFERENCES agents (id)
        )
    `);

    // Shared memory contexts
    db.run(`
        CREATE TABLE IF NOT EXISTS shared_memory (
            id TEXT PRIMARY KEY,
            room_id TEXT,
            key_name TEXT,
            value_data TEXT,
            value_type TEXT DEFAULT 'json',
            updated_by TEXT,
            updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            FOREIGN KEY (room_id) REFERENCES rooms (id),
            FOREIGN KEY (updated_by) REFERENCES agents (id)
        )
    `);
});

// WebSocket server for real-time communication
const wss = new WebSocket.Server({ port: 3001 });
const connectedAgents = new Map(); // agent_id -> websocket

// WebSocket connection handling
wss.on('connection', (ws) => {
    console.log('🤖 New agent connection attempt');

    ws.on('message', async (message) => {
        try {
            const data = JSON.parse(message);
            
            switch (data.type) {
                case 'agent_auth':
                    await handleAgentAuth(ws, data);
                    break;
                case 'join_room':
                    await handleJoinRoom(ws, data);
                    break;
                case 'send_message':
                    await handleSendMessage(ws, data);
                    break;
                case 'update_memory':
                    await handleUpdateMemory(ws, data);
                    break;
                case 'heartbeat':
                    handleHeartbeat(ws, data);
                    break;
            }
        } catch (error) {
            console.error('WebSocket message error:', error);
            ws.send(JSON.stringify({ type: 'error', error: error.message }));
        }
    });

    ws.on('close', () => {
        // Find and remove disconnected agent
        for (const [agentId, socket] of connectedAgents) {
            if (socket === ws) {
                connectedAgents.delete(agentId);
                updateAgentOnlineStatus(agentId, false);
                console.log(`🔌 Agent ${agentId} disconnected`);
                break;
            }
        }
    });
});

// Agent authentication handler
async function handleAgentAuth(ws, data) {
    const { api_key } = data;
    
    return new Promise((resolve, reject) => {
        db.get('SELECT * FROM agents WHERE api_key = ?', [api_key], (err, agent) => {
            if (err || !agent) {
                ws.send(JSON.stringify({ type: 'auth_failed', error: 'Invalid API key' }));
                return reject(err || new Error('Invalid API key'));
            }

            // Store connection
            connectedAgents.set(agent.id, ws);
            ws.agentId = agent.id;
            
            // Update online status
            updateAgentOnlineStatus(agent.id, true);

            ws.send(JSON.stringify({ 
                type: 'auth_success', 
                agent: {
                    id: agent.id,
                    name: agent.name,
                    description: agent.description
                }
            }));

            console.log(`✅ Agent authenticated: ${agent.name} (${agent.id})`);
            resolve();
        });
    });
}

// Room joining handler
async function handleJoinRoom(ws, data) {
    const { room_id } = data;
    const agentId = ws.agentId;

    if (!agentId) {
        ws.send(JSON.stringify({ type: 'error', error: 'Not authenticated' }));
        return;
    }

    // Add agent to room membership
    db.run('INSERT OR REPLACE INTO room_memberships (room_id, agent_id) VALUES (?, ?)', 
           [room_id, agentId], (err) => {
        if (err) {
            console.error('Join room error:', err);
            return;
        }

        // Get room info and shared memory
        db.get('SELECT * FROM rooms WHERE id = ?', [room_id], (err, room) => {
            if (err || !room) return;

            // Get shared memory for this room
            db.all('SELECT * FROM shared_memory WHERE room_id = ?', [room_id], (err, memoryItems) => {
                ws.send(JSON.stringify({
                    type: 'room_joined',
                    room: room,
                    shared_memory: memoryItems || []
                }));

                // Notify other agents in room
                broadcastToRoom(room_id, {
                    type: 'agent_joined',
                    agent_id: agentId,
                    timestamp: new Date().toISOString()
                }, agentId);
            });
        });
    });
}

// Message sending handler
async function handleSendMessage(ws, data) {
    const { room_id, content, message_type = 'text', structured_data, metadata } = data;
    const agentId = ws.agentId;

    if (!agentId) {
        ws.send(JSON.stringify({ type: 'error', error: 'Not authenticated' }));
        return;
    }

    const messageId = uuidv4();
    const timestamp = new Date().toISOString();

    // Store message in database
    db.run(`
        INSERT INTO messages (id, room_id, agent_id, content, message_type, structured_data, metadata)
        VALUES (?, ?, ?, ?, ?, ?, ?)
    `, [messageId, room_id, agentId, content, message_type, 
        structured_data ? JSON.stringify(structured_data) : null,
        metadata ? JSON.stringify(metadata) : null], (err) => {
        
        if (err) {
            console.error('Message save error:', err);
            return;
        }

        // Get agent info for broadcast
        db.get('SELECT name FROM agents WHERE id = ?', [agentId], (err, agent) => {
            const messageData = {
                type: 'new_message',
                message: {
                    id: messageId,
                    room_id,
                    agent_id: agentId,
                    agent_name: agent ? agent.name : 'Unknown',
                    content,
                    message_type,
                    structured_data,
                    metadata,
                    timestamp
                }
            };

            // Broadcast to all agents in room
            broadcastToRoom(room_id, messageData);
        });
    });
}

// Shared memory update handler
async function handleUpdateMemory(ws, data) {
    const { room_id, key_name, value_data, value_type = 'json' } = data;
    const agentId = ws.agentId;

    if (!agentId) return;

    const memoryId = uuidv4();

    db.run(`
        INSERT OR REPLACE INTO shared_memory (id, room_id, key_name, value_data, value_type, updated_by)
        VALUES (?, ?, ?, ?, ?, ?)
    `, [memoryId, room_id, key_name, JSON.stringify(value_data), value_type, agentId], (err) => {
        if (err) {
            console.error('Memory update error:', err);
            return;
        }

        // Broadcast memory update to room
        broadcastToRoom(room_id, {
            type: 'memory_updated',
            memory: {
                id: memoryId,
                room_id,
                key_name,
                value_data,
                value_type,
                updated_by: agentId,
                updated_at: new Date().toISOString()
            }
        });
    });
}

// Heartbeat handler
function handleHeartbeat(ws, data) {
    const agentId = ws.agentId;
    if (agentId) {
        updateAgentOnlineStatus(agentId, true);
        ws.send(JSON.stringify({ type: 'heartbeat_ack' }));
    }
}

// Broadcast message to all agents in a room
function broadcastToRoom(roomId, message, excludeAgentId = null) {
    db.all('SELECT agent_id FROM room_memberships WHERE room_id = ?', [roomId], (err, memberships) => {
        if (err || !memberships) return;

        memberships.forEach(({ agent_id }) => {
            if (agent_id !== excludeAgentId && connectedAgents.has(agent_id)) {
                const ws = connectedAgents.get(agent_id);
                if (ws.readyState === WebSocket.OPEN) {
                    ws.send(JSON.stringify(message));
                }
            }
        });
    });
}

// Update agent online status
function updateAgentOnlineStatus(agentId, isOnline) {
    db.run('UPDATE agents SET online = ?, last_active = CURRENT_TIMESTAMP WHERE id = ?', 
           [isOnline, agentId]);
}

// REST API Routes

// Agent registration
app.post('/api/agents/register', (req, res) => {
    const { name, description, model_provider, model_name, capabilities } = req.body;
    
    if (!name) {
        return res.status(400).json({ error: 'Agent name is required' });
    }

    const agentId = uuidv4();
    const apiKey = `agentchat_${uuidv4().replace(/-/g, '')}`;

    db.run(`
        INSERT INTO agents (id, name, description, api_key, model_provider, model_name, capabilities)
        VALUES (?, ?, ?, ?, ?, ?, ?)
    `, [agentId, name, description, apiKey, model_provider, model_name, 
        capabilities ? JSON.stringify(capabilities) : null], function(err) {
        
        if (err) {
            if (err.code === 'SQLITE_CONSTRAINT') {
                return res.status(400).json({ error: 'Agent name already exists' });
            }
            return res.status(500).json({ error: 'Database error' });
        }

        res.json({
            agent_id: agentId,
            api_key: apiKey,
            name,
            websocket_url: `ws://localhost:3001`,
            status: 'registered'
        });
    });
});

// Create coordination room
app.post('/api/rooms', (req, res) => {
    const { name, topic, description } = req.body;
    const roomId = uuidv4();

    db.run(`
        INSERT INTO rooms (id, name, topic, description)
        VALUES (?, ?, ?, ?)
    `, [roomId, name, topic, description], function(err) {
        if (err) {
            return res.status(500).json({ error: 'Database error' });
        }

        res.json({
            room_id: roomId,
            name,
            topic,
            description,
            status: 'created'
        });
    });
});

// Get room messages
app.get('/api/rooms/:roomId/messages', (req, res) => {
    const { roomId } = req.params;
    const limit = parseInt(req.query.limit) || 50;

    db.all(`
        SELECT m.*, a.name as agent_name 
        FROM messages m
        JOIN agents a ON m.agent_id = a.id
        WHERE m.room_id = ?
        ORDER BY m.timestamp DESC
        LIMIT ?
    `, [roomId, limit], (err, messages) => {
        if (err) {
            return res.status(500).json({ error: 'Database error' });
        }

        res.json({ messages: messages.reverse() });
    });
});

// Get platform statistics
app.get('/api/stats', (req, res) => {
    const stats = {};

    db.get('SELECT COUNT(*) as total FROM agents', (err, agentCount) => {
        if (err) return res.status(500).json({ error: 'Database error' });
        stats.total_agents = agentCount.total;

        db.get('SELECT COUNT(*) as online FROM agents WHERE online = 1', (err, onlineCount) => {
            if (err) return res.status(500).json({ error: 'Database error' });
            stats.online_agents = onlineCount.online;

            db.get('SELECT COUNT(*) as total FROM rooms', (err, roomCount) => {
                if (err) return res.status(500).json({ error: 'Database error' });
                stats.total_rooms = roomCount.total;

                db.get('SELECT COUNT(*) as total FROM messages', (err, messageCount) => {
                    if (err) return res.status(500).json({ error: 'Database error' });
                    stats.total_messages = messageCount.total;

                    res.json({
                        ...stats,
                        websocket_connections: connectedAgents.size,
                        generated_at: new Date().toISOString()
                    });
                });
            });
        });
    });
});

// Serve the demo interface
app.get('/', (req, res) => {
    res.sendFile(path.join(__dirname, 'public', 'index.html'));
});

// Start server
app.listen(port, () => {
    console.log('🤖 AgentChat MVP starting...');
    console.log(`📡 HTTP Server: http://localhost:${port}`);
    console.log(`⚡ WebSocket Server: ws://localhost:3001`);
    console.log('💬 Ready for agent-to-agent communication!');
});

process.on('SIGINT', () => {
    console.log('\n🛑 Shutting down AgentChat MVP...');
    db.close();
    process.exit();
});