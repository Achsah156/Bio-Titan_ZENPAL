const WebSocket = require('ws');
const { createClient } = require('@supabase/supabase-js');
const http = require('http');

const PORT = process.env.PORT || 8080;
const SUPABASE_URL = 'https://dplyoysaqbhhwicoyvwk.supabase.co';
const SUPABASE_SERVICE_KEY = process.env.SUPABASE_SERVICE_ROLE_KEY;

const supabase = createClient(SUPABASE_URL, SUPABASE_SERVICE_KEY);

const server = http.createServer((req, res) => {
  if (req.url === '/health') {
    res.writeHead(200, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({ status: 'ok', connections: wss.clients.size }));
    return;
  }
  res.writeHead(200);
  res.end('ZENPAL Bowl WebSocket Server');
});

const wss = new WebSocket.Server({ server });
const connections = new Map();

wss.on('connection', (socket, req) => {
  console.log('New connection from:', req.socket.remoteAddress);
  let bowlId = null, userId = null, connectionType = null;

  const heartbeat = setInterval(() => {
    if (socket.readyState === WebSocket.OPEN) {
      socket.send(JSON.stringify({ type: 'heartbeat', timestamp: Date.now() }));
    }
  }, 30000);

  socket.on('message', async (data) => {
    try {
      const msg = JSON.parse(data.toString());
      console.log('Message:', msg.type);

      switch (msg.type) {
        case 'auth':
          const { data: { user }, error } = await supabase.auth.getUser(msg.token);
          if (user && !error) {
            userId = user.id;
            connectionType = 'user';
            const { data: bowl } = await supabase.from('bowl_telemetry')
              .select('*').eq('user_id', userId).maybeSingle();
            bowlId = bowl?.bowl_id || `bowl_${userId.substring(0, 8)}`;
            connections.set(`user_${userId}`, { socket, type: 'user', bowlId });
            socket.send(JSON.stringify({ type: 'auth_success', userId, bowlId, status: bowl }));
            console.log('User authenticated:', userId);
          } else {
            socket.send(JSON.stringify({ type: 'auth_error', error: 'Invalid token' }));
          }
          break;

        case 'bowl_connect':
          bowlId = msg.bowlId;
          connectionType = 'bowl';
          connections.set(`bowl_${bowlId}`, { socket, type: 'bowl' });
          await supabase.from('bowl_telemetry').update({ connectivity_status: 'connected' }).eq('bowl_id', bowlId);
          socket.send(JSON.stringify({ type: 'bowl_connected', bowlId }));
          notifyUser(bowlId, { type: 'bowl_online', bowlId });
          console.log('Bowl connected:', bowlId);
          break;

        case 'weight_update':
          if (!bowlId) { socket.send(JSON.stringify({ type: 'error', error: 'Bowl not connected' })); break; }
          const { currentWeight } = msg;
          const { data: bowl } = await supabase.from('bowl_telemetry')
            .update({ current_weight: currentWeight, updated_at: new Date().toISOString() })
            .eq('bowl_id', bowlId).select().maybeSingle();

          if (bowl?.target_weight && currentWeight >= bowl.target_weight) {
            await supabase.from('bowl_telemetry')
              .update({ lid_status: 'closed', last_dispense_at: new Date().toISOString() })
              .eq('bowl_id', bowlId);
            socket.send(JSON.stringify({ type: 'target_reached', currentWeight, targetWeight: bowl.target_weight, action: 'close_lid' }));
            await supabase.from('notifications').insert({
              user_id: bowl.user_id, type: 'bowl_status', title: 'Portion Complete!',
              message: `Meal reached ${bowl.target_weight}g.`, data: { currentWeight, targetWeight: bowl.target_weight }
            });
            notifyUser(bowlId, { type: 'target_reached', currentWeight, targetWeight: bowl.target_weight });
          } else {
            const progress = bowl?.target_weight ? Math.min(100, (currentWeight / bowl.target_weight) * 100) : 0;
            socket.send(JSON.stringify({ type: 'weight_ack', currentWeight, targetWeight: bowl?.target_weight || 0, progress }));
            notifyUser(bowlId, { type: 'weight_update', currentWeight, targetWeight: bowl?.target_weight || 0, progress });
          }
          break;

        case 'telemetry':
          if (!bowlId) { socket.send(JSON.stringify({ type: 'error', error: 'Bowl not connected' })); break; }
          await supabase.from('bowl_telemetry').update({
            current_weight: msg.currentWeight || 0, lid_status: msg.lidStatus || 'closed',
            battery_level: msg.batteryLevel || 100, connectivity_status: 'connected',
            updated_at: new Date().toISOString()
          }).eq('bowl_id', bowlId);
          socket.send(JSON.stringify({ type: 'telemetry_ack', bowlId }));
          notifyUser(bowlId, { type: 'telemetry_update', ...msg });
          break;

        case 'subscribe_status':
          if (!userId) { socket.send(JSON.stringify({ type: 'error', error: 'Not authenticated' })); break; }
          const { data: status } = await supabase.from('bowl_telemetry').select('*').eq('user_id', userId).maybeSingle();
          socket.send(JSON.stringify({ type: 'status_update', status }));
          break;

        case 'heartbeat_response':
          console.log('Heartbeat from:', bowlId || userId);
          break;
      }
    } catch (err) {
      console.error('Error:', err);
      socket.send(JSON.stringify({ type: 'error', error: err.message }));
    }
  });

  socket.on('close', async () => {
    clearInterval(heartbeat);
    if (bowlId && connectionType === 'bowl') {
      connections.delete(`bowl_${bowlId}`);
      await supabase.from('bowl_telemetry').update({ connectivity_status: 'disconnected' }).eq('bowl_id', bowlId);
      notifyUser(bowlId, { type: 'bowl_offline', bowlId });
    }
    if (userId) connections.delete(`user_${userId}`);
    console.log('Connection closed:', bowlId || userId);
  });

  socket.on('error', (err) => console.error('Socket error:', err));
});

async function notifyUser(bowlId, message) {
  const { data: bowl } = await supabase.from('bowl_telemetry').select('user_id').eq('bowl_id', bowlId).maybeSingle();
  if (bowl?.user_id) {
    const conn = connections.get(`user_${bowl.user_id}`);
    if (conn?.socket.readyState === WebSocket.OPEN) conn.socket.send(JSON.stringify(message));
  }
}

server.listen(PORT, () => console.log(`🚀 ZENPAL WebSocket Server on port ${PORT}`));
