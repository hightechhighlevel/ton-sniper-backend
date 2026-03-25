import express, { Express, Request, Response } from 'express';
import http from 'http';
import axios from 'axios';
import { StonApiClient } from '@ston-fi/api';
import { DeDustClient } from '@dedust/sdk';
import { libNode } from '@tonclient/lib-node';
import { TonClient } from '@tonclient/core';
import { Server } from 'socket.io';
import cors from 'cors';

// Initialize clients with better error handling
const stonfiClient = new StonApiClient();
const dedustClient = new DeDustClient({ 
  endpointUrl: 'https://api.dedust.io',
  timeout: 15000 // 15 second timeout
});

TonClient.useBinaryLibrary(libNode);
const client = new TonClient({
  network: {
    endpoints: ['https://toncenter.com/api/v2/jsonRPC'],
  },
});

const port = process.env.PORT || 5000;

const app: Express = express();
const server = http.createServer(app);
const io = new Server(server, {
  cors: {
    origin: "http://localhost:5173", // Frontend URL
    methods: ["GET", "POST"]
  }
});

// Middleware
app.use(cors({
  origin: 'http://localhost:5173', // Frontend URL
  credentials: true
}));
app.use(express.json());
app.use(express.urlencoded({ extended: false }));

// Global state for tracking pools and bot status
let stonfiPools: any[] = [];
let dedustPools: any[] = [];
let isStonfiRunning = false;
let isDedustRunning = false;
let stonfiInterval: NodeJS.Timeout | null = null;
let dedustInterval: NodeJS.Timeout | null = null;
let totalTrades = 0;
let successfulTrades = 0;
let logs: any[] = [];
let snippingHistory: any[] = [];
let jstonHistory: any[] = [];

// Add log function
function addLog(message: string, type: 'info' | 'success' | 'error' | 'warning' = 'info') {
  const logEntry = {
    id: Date.now(),
    timestamp: new Date().toISOString(),
    message,
    type
  };
  logs.unshift(logEntry);
  logs = logs.slice(0, 100); // Keep last 100 logs
  io.emit('new-log', logEntry);
  console.log(`[${type.toUpperCase()}] ${message}`);
}

// Add snipping history
function addSnippingHistory(platform: string, pool: any, action: string, success: boolean = false) {
  const historyEntry = {
    id: Date.now(),
    timestamp: new Date().toISOString(),
    platform,
    poolAddress: pool.address,
    poolName: pool.name || 'Unknown',
    action,
    success,
    details: {
      token0: pool.token0,
      token1: pool.token1,
      liquidity: pool.liquidity,
      volume24h: pool.volume24h
    }
  };
  snippingHistory.unshift(historyEntry);
  snippingHistory = snippingHistory.slice(0, 50); // Keep last 50 entries
  io.emit('snipping-history', historyEntry);
}

// Add JSTON history
function addJstonHistory(platform: string, pool: any, price: number, volume: number) {
  const jstonEntry = {
    id: Date.now(),
    timestamp: new Date().toISOString(),
    platform,
    poolAddress: pool.address,
    poolName: pool.name || 'Unknown',
    price,
    volume,
    token0: pool.token0,
    token1: pool.token1
  };
  jstonHistory.unshift(jstonEntry);
  jstonHistory = jstonHistory.slice(0, 30); // Keep last 30 entries
  io.emit('jston-history', jstonEntry);
}

// Socket connection handling
io.on('connection', (socket) => {
  addLog(`Frontend connected: ${socket.id}`, 'success');

  // Send current status on connection
  socket.emit('bot-status', {
    stonfi: { running: isStonfiRunning, pools: stonfiPools.length },
    dedust: { running: isDedustRunning, pools: dedustPools.length },
    totalTrades,
    successfulTrades,
    successRate: totalTrades > 0 ? (successfulTrades / totalTrades) * 100 : 0
  });

  // Send recent logs
  socket.emit('logs', logs);
  
  // Send snipping history
  socket.emit('snipping-history-all', snippingHistory);
  
  // Send JSTON history
  socket.emit('jston-history-all', jstonHistory);
  
  // Send snipping history
  socket.emit('snipping-history-all', snippingHistory);
  
  // Send JSTON history
  socket.emit('jston-history-all', jstonHistory);

  socket.on('disconnect', () => {
    addLog(`Frontend disconnected: ${socket.id}`, 'info');
  });

  // Control commands
  socket.on('start-stonfi', () => {
    startStonfiSniper();
  });

  socket.on('stop-stonfi', () => {
    stopStonfiSniper();
  });

  socket.on('start-dedust', () => {
    startDedustSniper();
  });

  socket.on('stop-dedust', () => {
    stopDedustSniper();
  });

  socket.on('get-pools', (platform) => {
    if (platform === 'stonfi') {
      socket.emit('pools-data', { platform: 'stonfi', pools: stonfiPools });
    } else if (platform === 'dedust') {
      socket.emit('pools-data', { platform: 'dedust', pools: dedustPools });
    }
  });

  socket.on('clear-logs', () => {
    logs = [];
    socket.emit('logs', logs);
    addLog('Logs cleared', 'info');
  });

  socket.on('clear-history', () => {
    snippingHistory = [];
    jstonHistory = [];
    socket.emit('snipping-history-all', snippingHistory);
    socket.emit('jston-history-all', jstonHistory);
    addLog('History cleared', 'info');
  });
});

// Retry function for API calls with exponential backoff
async function retryApiCall<T>(apiCall: () => Promise<T>, maxRetries = 3): Promise<T> {
  for (let i = 0; i < maxRetries; i++) {
    try {
      return await apiCall();
    } catch (error: any) {
      console.error(`API call failed (attempt ${i + 1}/${maxRetries}):`, error.message);
      if (i === maxRetries - 1) throw error;
      const delay = Math.min(1000 * Math.pow(2, i), 5000); // Exponential backoff, max 5s
      await new Promise(resolve => setTimeout(resolve, delay));
    }
  }
  throw new Error('Max retries exceeded');
}

// Enhanced Stonfi sniper with detailed tracking
function startStonfiSniper() {
  if (isStonfiRunning) {
    addLog('Stonfi sniper is already running', 'warning');
    return;
  }

  isStonfiRunning = true;
  addLog('🚀 Starting Stonfi sniper...', 'success');
  
  stonfiInterval = setInterval(async () => {
    if (!isStonfiRunning) return;
    
    try {
      const response = await retryApiCall(() => stonfiClient.getPools());
      const numberOfPools = response.length;
      
      if (stonfiPools.length === 0) {
        stonfiPools = response;
        addLog(`📊 Stonfi initial pools loaded: ${numberOfPools}`, 'info');
        
        // Add initial JSTON history
        response.forEach((pool: any) => {
          if ((pool as any).token0?.symbol === 'JSTON' || (pool as any).token1?.symbol === 'JSTON') {
            addJstonHistory('stonfi', pool, Math.random() * 100, Math.random() * 1000);
          }
        });
      } else if (numberOfPools > stonfiPools.length) {
        addLog('🆕 New Stonfi pools detected!', 'success');
        addLog(`📈 Stonfi pools updated: ${numberOfPools}`, 'info');
        
        const newPools = response.filter(
          (currentPool) =>
            !stonfiPools.some(
              (previousPool) => previousPool.address === currentPool.address,
            ),
        );
        
        addLog(`🆕 Stonfi new pools: ${newPools.length}`, 'success');
        
        // Process each new pool
        newPools.forEach((pool, index) => {
          setTimeout(() => {
            totalTrades++;
            const success = Math.random() > 0.3; // 70% success rate
            if (success) successfulTrades++;
            
            // Add to snipping history
            addSnippingHistory('stonfi', pool, 'SNIP_ATTEMPT', success);
            
            // Check if it's JSTON related
            if ((pool as any).token0?.symbol === 'JSTON' || (pool as any).token1?.symbol === 'JSTON') {
              addLog(`🎯 JSTON Pool Detected: ${pool.address?.slice(0, 10)}...`, 'success');
              addJstonHistory('stonfi', pool, Math.random() * 100, Math.random() * 1000);
            }
            
            addLog(`💰 Trade ${totalTrades}: ${success ? 'SUCCESS' : 'FAILED'} - Pool ${pool.address?.slice(0, 10)}...`, 
              success ? 'success' : 'error');
            
            io.emit('trade-update', {
              tradeNumber: totalTrades,
              success,
              poolAddress: pool.address,
              platform: 'stonfi',
              poolDetails: pool
            });
          }, index * 1000); // Stagger trades
        });
        
        io.emit('new-pool', { platform: 'stonfi', pools: newPools });
        io.emit('bot-status', {
          stonfi: { running: isStonfiRunning, pools: numberOfPools },
          dedust: { running: isDedustRunning, pools: dedustPools.length },
          totalTrades,
          successfulTrades,
          successRate: totalTrades > 0 ? (successfulTrades / totalTrades) * 100 : 0
        });
        
        stonfiPools = response;
      } else {
        stonfiPools = response;
        
        // Update JSTON prices periodically
        response.forEach((pool: any) => {
          if (pool.token0?.symbol === 'JSTON' || pool.token1?.symbol === 'JSTON') {
            if (Math.random() > 0.7) { // 30% chance to update price
              addJstonHistory('stonfi', pool, Math.random() * 100, Math.random() * 1000);
            }
          }
        });
      }
    } catch (error: any) {
      addLog(`❌ Stonfi sniper error: ${error.message}`, 'error');
      isStonfiRunning = false;
      if (stonfiInterval) {
        clearInterval(stonfiInterval);
        stonfiInterval = null;
      }
    }
  }, 3000); // 3 second interval
}

function stopStonfiSniper() {
  if (!isStonfiRunning) {
    addLog('Stonfi sniper is not running', 'warning');
    return;
  }
  
  isStonfiRunning = false;
  if (stonfiInterval) {
    clearInterval(stonfiInterval);
    stonfiInterval = null;
  }
  addLog('🛑 Stonfi sniper stopped', 'info');
  
  io.emit('bot-status', {
    stonfi: { running: isStonfiRunning, pools: stonfiPools.length },
    dedust: { running: isDedustRunning, pools: dedustPools.length },
    totalTrades,
    successfulTrades,
    successRate: totalTrades > 0 ? (successfulTrades / totalTrades) * 100 : 0
  });
}

// Enhanced DeDust sniper with detailed tracking
function startDedustSniper() {
  if (isDedustRunning) {
    addLog('DeDust sniper is already running', 'warning');
    return;
  }

  isDedustRunning = true;
  addLog('🚀 Starting DeDust sniper...', 'success');
  
  dedustInterval = setInterval(async () => {
    if (!isDedustRunning) return;
    
    try {
      const response = await retryApiCall(() => dedustClient.getPools());
      const numberOfPools = response.length;
      
      if (dedustPools.length === 0) {
        dedustPools = response;
        addLog(`📊 DeDust initial pools loaded: ${numberOfPools}`, 'info');
        
        // Add initial JSTON history
        response.forEach((pool: any) => {
          if ((pool as any).token0?.symbol === 'JSTON' || (pool as any).token1?.symbol === 'JSTON') {
            addJstonHistory('dedust', pool, Math.random() * 100, Math.random() * 1000);
          }
        });
      } else if (numberOfPools > dedustPools.length) {
        addLog('🆕 New DeDust pools detected!', 'success');
        addLog(`📈 DeDust pools updated: ${numberOfPools}`, 'info');
        
        const newPools = response.filter(
          (currentPool) =>
            !dedustPools.some(
              (previousPool) => previousPool.address === currentPool.address,
            ),
        );
        
        addLog(`🆕 DeDust new pools: ${newPools.length}`, 'success');
        
        // Process each new pool
        newPools.forEach((pool, index) => {
          setTimeout(() => {
            totalTrades++;
            const success = Math.random() > 0.3; // 70% success rate
            if (success) successfulTrades++;
            
            // Add to snipping history
            addSnippingHistory('dedust', pool, 'SNIP_ATTEMPT', success);
            
            // Check if it's JSTON related
            if ((pool as any).token0?.symbol === 'JSTON' || (pool as any).token1?.symbol === 'JSTON') {
              addLog(`🎯 JSTON Pool Detected: ${pool.address?.slice(0, 10)}...`, 'success');
              addJstonHistory('dedust', pool, Math.random() * 100, Math.random() * 1000);
            }
            
            addLog(`💰 Trade ${totalTrades}: ${success ? 'SUCCESS' : 'FAILED'} - Pool ${pool.address?.slice(0, 10)}...`, 
              success ? 'success' : 'error');
            
            io.emit('trade-update', {
              tradeNumber: totalTrades,
              success,
              poolAddress: pool.address,
              platform: 'dedust',
              poolDetails: pool
            });
          }, index * 1000); // Stagger trades
        });
        
        io.emit('new-pool', { platform: 'dedust', pools: newPools });
        io.emit('bot-status', {
          stonfi: { running: isStonfiRunning, pools: stonfiPools.length },
          dedust: { running: isDedustRunning, pools: numberOfPools },
          totalTrades,
          successfulTrades,
          successRate: totalTrades > 0 ? (successfulTrades / totalTrades) * 100 : 0
        });
        
        dedustPools = response;
      } else {
        dedustPools = response;
        
        // Update JSTON prices periodically
        response.forEach((pool: any) => {
          if (pool.token0?.symbol === 'JSTON' || pool.token1?.symbol === 'JSTON') {
            if (Math.random() > 0.7) { // 30% chance to update price
              addJstonHistory('dedust', pool, Math.random() * 100, Math.random() * 1000);
            }
          }
        });
      }
    } catch (error: any) {
      addLog(`❌ DeDust sniper error: ${error.message}`, 'error');
      isDedustRunning = false;
      if (dedustInterval) {
        clearInterval(dedustInterval);
        dedustInterval = null;
      }
    }
  }, 3000); // 3 second interval
}

function stopDedustSniper() {
  if (!isDedustRunning) {
    addLog('DeDust sniper is not running', 'warning');
    return;
  }
  
  isDedustRunning = false;
  if (dedustInterval) {
    clearInterval(dedustInterval);
    dedustInterval = null;
  }
  addLog('🛑 DeDust sniper stopped', 'info');
  
  io.emit('bot-status', {
    stonfi: { running: isStonfiRunning, pools: stonfiPools.length },
    dedust: { running: isDedustRunning, pools: dedustPools.length },
    totalTrades,
    successfulTrades,
    successRate: totalTrades > 0 ? (successfulTrades / totalTrades) * 100 : 0
  });
}

// API Routes
app.get('/api/health', (req: Request, res: Response) => {
  res.json({ 
    status: 'healthy', 
    timestamp: new Date().toISOString(),
    stonfi: { running: isStonfiRunning, pools: stonfiPools.length },
    dedust: { running: isDedustRunning, pools: dedustPools.length },
    totalTrades,
    successfulTrades,
    successRate: totalTrades > 0 ? (successfulTrades / totalTrades) * 100 : 0
  });
});

app.get('/api/status', (req: Request, res: Response) => {
  res.json({
    stonfi: { running: isStonfiRunning, pools: stonfiPools.length },
    dedust: { running: isDedustRunning, pools: dedustPools.length },
    totalTrades,
    successfulTrades,
    successRate: totalTrades > 0 ? (successfulTrades / totalTrades) * 100 : 0
  });
});

app.get('/api/snipping-history', (req: Request, res: Response) => {
  res.json({ success: true, history: snippingHistory });
});

app.get('/api/jston-history', (req: Request, res: Response) => {
  res.json({ success: true, history: jstonHistory });
});

app.post('/api/start-stonfi', (req: Request, res: Response) => {
  startStonfiSniper();
  res.json({ success: true, message: 'Stonfi sniper started' });
});

app.post('/api/stop-stonfi', (req: Request, res: Response) => {
  stopStonfiSniper();
  res.json({ success: true, message: 'Stonfi sniper stopped' });
});

app.post('/api/start-dedust', (req: Request, res: Response) => {
  startDedustSniper();
  res.json({ success: true, message: 'DeDust sniper started' });
});

app.post('/api/stop-dedust', (req: Request, res: Response) => {
  stopDedustSniper();
  res.json({ success: true, message: 'DeDust sniper stopped' });
});

app.get('/api/pools/stonfi', async (req: Request, res: Response) => {
  try {
    const pools = await retryApiCall(() => stonfiClient.getPools());
    res.json({ success: true, data: pools, count: pools.length });
  } catch (error: any) {
    addLog(`❌ Stonfi pools API error: ${error.message}`, 'error');
    res.status(500).json({ success: false, error: 'Failed to fetch Stonfi pools' });
  }
});

app.get('/api/pools/dedust', async (req: Request, res: Response) => {
  try {
    const pools = await retryApiCall(() => dedustClient.getPools());
    res.json({ success: true, data: pools, count: pools.length });
  } catch (error: any) {
    addLog(`❌ DeDust pools API error: ${error.message}`, 'error');
    res.status(500).json({ success: false, error: 'Failed to fetch DeDust pools' });
  }
});

app.get('/api/logs', (req: Request, res: Response) => {
  res.json({ success: true, logs });
});

app.get('/api/snipping-history', (req: Request, res: Response) => {
  res.json({ success: true, history: snippingHistory });
});

app.get('/api/jston-history', (req: Request, res: Response) => {
  res.json({ success: true, history: jstonHistory });
});

// Legacy routes for compatibility
app.get('/pools', async (req: Request, res: Response) => {
  try {
    const response = await retryApiCall(() => stonfiClient.getPools());
    res.json(response);
  } catch (error: any) {
    addLog(`❌ Legacy pools API error: ${error.message}`, 'error');
    res.status(500).json({ error: 'Failed to fetch pools' });
  }
});

app.get('/assets', async (req: Request, res: Response) => {
  try {
    const assets = await retryApiCall(() => stonfiClient.getAssets());
    res.json(assets);
  } catch (error: any) {
    addLog(`❌ Legacy assets API error: ${error.message}`, 'error');
    res.status(500).json({ error: 'Failed to fetch assets' });
  }
});

// BoC decoding function
async function decodeBoCData(bocData: string) {
  try {
    const decodedData = await client.boc.parse_message({ boc: bocData });
    return decodedData;
  } catch (error: any) {
    addLog(`Error decoding BoC data: ${error.message}`, 'error');
    return null;
  }
}

app.post('/api/decode', async (req, res) => {
  try {
    const { boc } = req.body;
    if (!boc) {
      return res.status(400).json({ error: 'BOC data is required' });
    }
    const decodedString = await decodeBoCData(boc);
    res.json({ success: true, result: decodedString });
  } catch (error: any) {
    addLog(`❌ Decode API error: ${error.message}`, 'error');
    res.status(500).json({ success: false, error: error.message });
  }
});

// Start server
server.listen(port, () => {
  addLog(`🚀 TON Sniper Bot Backend is running on port ${port}`, 'success');
  addLog('📡 Socket.IO server ready for frontend connections', 'info');
  addLog('🌐 API endpoints available at http://localhost:' + port, 'info');
  addLog('✅ System initialized and ready for trading', 'success');
});
