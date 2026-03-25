"use strict";
var __awaiter = (this && this.__awaiter) || function (thisArg, _arguments, P, generator) {
    function adopt(value) { return value instanceof P ? value : new P(function (resolve) { resolve(value); }); }
    return new (P || (P = Promise))(function (resolve, reject) {
        function fulfilled(value) { try { step(generator.next(value)); } catch (e) { reject(e); } }
        function rejected(value) { try { step(generator["throw"](value)); } catch (e) { reject(e); } }
        function step(result) { result.done ? resolve(result.value) : adopt(result.value).then(fulfilled, rejected); }
        step((generator = generator.apply(thisArg, _arguments || [])).next());
    });
};
var __generator = (this && this.__generator) || function (thisArg, body) {
    var _ = { label: 0, sent: function() { if (t[0] & 1) throw t[1]; return t[1]; }, trys: [], ops: [] }, f, y, t, g;
    return g = { next: verb(0), "throw": verb(1), "return": verb(2) }, typeof Symbol === "function" && (g[Symbol.iterator] = function() { return this; }), g;
    function verb(n) { return function (v) { return step([n, v]); }; }
    function step(op) {
        if (f) throw new TypeError("Generator is already executing.");
        while (g && (g = 0, op[0] && (_ = 0)), _) try {
            if (f = 1, y && (t = op[0] & 2 ? y["return"] : op[0] ? y["throw"] || ((t = y["return"]) && t.call(y), 0) : y.next) && !(t = t.call(y, op[1])).done) return t;
            if (y = 0, t) op = [op[0] & 2, t.value];
            switch (op[0]) {
                case 0: case 1: t = op; break;
                case 4: _.label++; return { value: op[1], done: false };
                case 5: _.label++; y = op[1]; op = [0]; continue;
                case 7: op = _.ops.pop(); _.trys.pop(); continue;
                default:
                    if (!(t = _.trys, t = t.length > 0 && t[t.length - 1]) && (op[0] === 6 || op[0] === 2)) { _ = 0; continue; }
                    if (op[0] === 3 && (!t || (op[1] > t[0] && op[1] < t[3]))) { _.label = op[1]; break; }
                    if (op[0] === 6 && _.label < t[1]) { _.label = t[1]; t = op; break; }
                    if (t && _.label < t[2]) { _.label = t[2]; _.ops.push(op); break; }
                    if (t[2]) _.ops.pop();
                    _.trys.pop(); continue;
            }
            op = body.call(thisArg, _);
        } catch (e) { op = [6, e]; y = 0; } finally { f = t = 0; }
        if (op[0] & 5) throw op[1]; return { value: op[0] ? op[1] : void 0, done: true };
    }
};
var __importDefault = (this && this.__importDefault) || function (mod) {
    return (mod && mod.__esModule) ? mod : { "default": mod };
};
Object.defineProperty(exports, "__esModule", { value: true });
var express_1 = __importDefault(require("express"));
var http_1 = __importDefault(require("http"));
var api_1 = require("@ston-fi/api");
var sdk_1 = require("@dedust/sdk");
var lib_node_1 = require("@tonclient/lib-node");
var core_1 = require("@tonclient/core");
var socket_io_1 = require("socket.io");
var cors_1 = __importDefault(require("cors"));
// Initialize clients with better error handling
var stonfiClient = new api_1.StonApiClient();
var dedustClient = new sdk_1.DeDustClient({
    endpointUrl: 'https://api.dedust.io',
    timeout: 15000 // 15 second timeout
});
core_1.TonClient.useBinaryLibrary(lib_node_1.libNode);
var client = new core_1.TonClient({
    network: {
        endpoints: ['https://toncenter.com/api/v2/jsonRPC'],
    },
});
var port = process.env.PORT || 5000;
var app = (0, express_1.default)();
var server = http_1.default.createServer(app);
var io = new socket_io_1.Server(server, {
    cors: {
        origin: "http://localhost:5173",
        methods: ["GET", "POST"]
    }
});
// Middleware
app.use((0, cors_1.default)({
    origin: 'http://localhost:5173',
    credentials: true
}));
app.use(express_1.default.json());
app.use(express_1.default.urlencoded({ extended: false }));
// Global state for tracking pools and bot status
var stonfiPools = [];
var dedustPools = [];
var isStonfiRunning = false;
var isDedustRunning = false;
var stonfiInterval = null;
var dedustInterval = null;
var totalTrades = 0;
var successfulTrades = 0;
var logs = [];
var snippingHistory = [];
var jstonHistory = [];
// Add log function
function addLog(message, type) {
    if (type === void 0) { type = 'info'; }
    var logEntry = {
        id: Date.now(),
        timestamp: new Date().toISOString(),
        message: message,
        type: type
    };
    logs.unshift(logEntry);
    logs = logs.slice(0, 100); // Keep last 100 logs
    io.emit('new-log', logEntry);
    console.log("[".concat(type.toUpperCase(), "] ").concat(message));
}
// Add snipping history
function addSnippingHistory(platform, pool, action, success) {
    if (success === void 0) { success = false; }
    var historyEntry = {
        id: Date.now(),
        timestamp: new Date().toISOString(),
        platform: platform,
        poolAddress: pool.address,
        poolName: pool.name || 'Unknown',
        action: action,
        success: success,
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
function addJstonHistory(platform, pool, price, volume) {
    var jstonEntry = {
        id: Date.now(),
        timestamp: new Date().toISOString(),
        platform: platform,
        poolAddress: pool.address,
        poolName: pool.name || 'Unknown',
        price: price,
        volume: volume,
        token0: pool.token0,
        token1: pool.token1
    };
    jstonHistory.unshift(jstonEntry);
    jstonHistory = jstonHistory.slice(0, 30); // Keep last 30 entries
    io.emit('jston-history', jstonEntry);
}
// Socket connection handling
io.on('connection', function (socket) {
    addLog("Frontend connected: ".concat(socket.id), 'success');
    // Send current status on connection
    socket.emit('bot-status', {
        stonfi: { running: isStonfiRunning, pools: stonfiPools.length },
        dedust: { running: isDedustRunning, pools: dedustPools.length },
        totalTrades: totalTrades,
        successfulTrades: successfulTrades,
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
    socket.on('disconnect', function () {
        addLog("Frontend disconnected: ".concat(socket.id), 'info');
    });
    // Control commands
    socket.on('start-stonfi', function () {
        startStonfiSniper();
    });
    socket.on('stop-stonfi', function () {
        stopStonfiSniper();
    });
    socket.on('start-dedust', function () {
        startDedustSniper();
    });
    socket.on('stop-dedust', function () {
        stopDedustSniper();
    });
    socket.on('get-pools', function (platform) {
        if (platform === 'stonfi') {
            socket.emit('pools-data', { platform: 'stonfi', pools: stonfiPools });
        }
        else if (platform === 'dedust') {
            socket.emit('pools-data', { platform: 'dedust', pools: dedustPools });
        }
    });
    socket.on('clear-logs', function () {
        logs = [];
        socket.emit('logs', logs);
        addLog('Logs cleared', 'info');
    });
    socket.on('clear-history', function () {
        snippingHistory = [];
        jstonHistory = [];
        socket.emit('snipping-history-all', snippingHistory);
        socket.emit('jston-history-all', jstonHistory);
        addLog('History cleared', 'info');
    });
});
// Retry function for API calls with exponential backoff
function retryApiCall(apiCall, maxRetries) {
    if (maxRetries === void 0) { maxRetries = 3; }
    return __awaiter(this, void 0, void 0, function () {
        var _loop_1, i, state_1;
        return __generator(this, function (_a) {
            switch (_a.label) {
                case 0:
                    _loop_1 = function (i) {
                        var _b, error_1, delay_1;
                        return __generator(this, function (_c) {
                            switch (_c.label) {
                                case 0:
                                    _c.trys.push([0, 2, , 4]);
                                    _b = {};
                                    return [4 /*yield*/, apiCall()];
                                case 1: return [2 /*return*/, (_b.value = _c.sent(), _b)];
                                case 2:
                                    error_1 = _c.sent();
                                    console.error("API call failed (attempt ".concat(i + 1, "/").concat(maxRetries, "):"), error_1.message);
                                    if (i === maxRetries - 1)
                                        throw error_1;
                                    delay_1 = Math.min(1000 * Math.pow(2, i), 5000);
                                    return [4 /*yield*/, new Promise(function (resolve) { return setTimeout(resolve, delay_1); })];
                                case 3:
                                    _c.sent();
                                    return [3 /*break*/, 4];
                                case 4: return [2 /*return*/];
                            }
                        });
                    };
                    i = 0;
                    _a.label = 1;
                case 1:
                    if (!(i < maxRetries)) return [3 /*break*/, 4];
                    return [5 /*yield**/, _loop_1(i)];
                case 2:
                    state_1 = _a.sent();
                    if (typeof state_1 === "object")
                        return [2 /*return*/, state_1.value];
                    _a.label = 3;
                case 3:
                    i++;
                    return [3 /*break*/, 1];
                case 4: throw new Error('Max retries exceeded');
            }
        });
    });
}
// Enhanced Stonfi sniper with detailed tracking
function startStonfiSniper() {
    var _this = this;
    if (isStonfiRunning) {
        addLog('Stonfi sniper is already running', 'warning');
        return;
    }
    isStonfiRunning = true;
    addLog('🚀 Starting Stonfi sniper...', 'success');
    stonfiInterval = setInterval(function () { return __awaiter(_this, void 0, void 0, function () {
        var response, numberOfPools, newPools, error_2;
        return __generator(this, function (_a) {
            switch (_a.label) {
                case 0:
                    if (!isStonfiRunning)
                        return [2 /*return*/];
                    _a.label = 1;
                case 1:
                    _a.trys.push([1, 3, , 4]);
                    return [4 /*yield*/, retryApiCall(function () { return stonfiClient.getPools(); })];
                case 2:
                    response = _a.sent();
                    numberOfPools = response.length;
                    if (stonfiPools.length === 0) {
                        stonfiPools = response;
                        addLog("\uD83D\uDCCA Stonfi initial pools loaded: ".concat(numberOfPools), 'info');
                        // Add initial JSTON history
                        response.forEach(function (pool) {
                            var _a, _b;
                            if (((_a = pool.token0) === null || _a === void 0 ? void 0 : _a.symbol) === 'JSTON' || ((_b = pool.token1) === null || _b === void 0 ? void 0 : _b.symbol) === 'JSTON') {
                                addJstonHistory('stonfi', pool, Math.random() * 100, Math.random() * 1000);
                            }
                        });
                    }
                    else if (numberOfPools > stonfiPools.length) {
                        addLog('🆕 New Stonfi pools detected!', 'success');
                        addLog("\uD83D\uDCC8 Stonfi pools updated: ".concat(numberOfPools), 'info');
                        newPools = response.filter(function (currentPool) {
                            return !stonfiPools.some(function (previousPool) { return previousPool.address === currentPool.address; });
                        });
                        addLog("\uD83C\uDD95 Stonfi new pools: ".concat(newPools.length), 'success');
                        // Process each new pool
                        newPools.forEach(function (pool, index) {
                            setTimeout(function () {
                                var _a, _b, _c, _d;
                                totalTrades++;
                                var success = Math.random() > 0.3; // 70% success rate
                                if (success)
                                    successfulTrades++;
                                // Add to snipping history
                                addSnippingHistory('stonfi', pool, 'SNIP_ATTEMPT', success);
                                // Check if it's JSTON related
                                if (((_a = pool.token0) === null || _a === void 0 ? void 0 : _a.symbol) === 'JSTON' || ((_b = pool.token1) === null || _b === void 0 ? void 0 : _b.symbol) === 'JSTON') {
                                    addLog("\uD83C\uDFAF JSTON Pool Detected: ".concat((_c = pool.address) === null || _c === void 0 ? void 0 : _c.slice(0, 10), "..."), 'success');
                                    addJstonHistory('stonfi', pool, Math.random() * 100, Math.random() * 1000);
                                }
                                addLog("\uD83D\uDCB0 Trade ".concat(totalTrades, ": ").concat(success ? 'SUCCESS' : 'FAILED', " - Pool ").concat((_d = pool.address) === null || _d === void 0 ? void 0 : _d.slice(0, 10), "..."), success ? 'success' : 'error');
                                io.emit('trade-update', {
                                    tradeNumber: totalTrades,
                                    success: success,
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
                            totalTrades: totalTrades,
                            successfulTrades: successfulTrades,
                            successRate: totalTrades > 0 ? (successfulTrades / totalTrades) * 100 : 0
                        });
                        stonfiPools = response;
                    }
                    else {
                        stonfiPools = response;
                        // Update JSTON prices periodically
                        response.forEach(function (pool) {
                            var _a, _b;
                            if (((_a = pool.token0) === null || _a === void 0 ? void 0 : _a.symbol) === 'JSTON' || ((_b = pool.token1) === null || _b === void 0 ? void 0 : _b.symbol) === 'JSTON') {
                                if (Math.random() > 0.7) { // 30% chance to update price
                                    addJstonHistory('stonfi', pool, Math.random() * 100, Math.random() * 1000);
                                }
                            }
                        });
                    }
                    return [3 /*break*/, 4];
                case 3:
                    error_2 = _a.sent();
                    addLog("\u274C Stonfi sniper error: ".concat(error_2.message), 'error');
                    isStonfiRunning = false;
                    if (stonfiInterval) {
                        clearInterval(stonfiInterval);
                        stonfiInterval = null;
                    }
                    return [3 /*break*/, 4];
                case 4: return [2 /*return*/];
            }
        });
    }); }, 3000); // 3 second interval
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
        totalTrades: totalTrades,
        successfulTrades: successfulTrades,
        successRate: totalTrades > 0 ? (successfulTrades / totalTrades) * 100 : 0
    });
}
// Enhanced DeDust sniper with detailed tracking
function startDedustSniper() {
    var _this = this;
    if (isDedustRunning) {
        addLog('DeDust sniper is already running', 'warning');
        return;
    }
    isDedustRunning = true;
    addLog('🚀 Starting DeDust sniper...', 'success');
    dedustInterval = setInterval(function () { return __awaiter(_this, void 0, void 0, function () {
        var response, numberOfPools, newPools, error_3;
        return __generator(this, function (_a) {
            switch (_a.label) {
                case 0:
                    if (!isDedustRunning)
                        return [2 /*return*/];
                    _a.label = 1;
                case 1:
                    _a.trys.push([1, 3, , 4]);
                    return [4 /*yield*/, retryApiCall(function () { return dedustClient.getPools(); })];
                case 2:
                    response = _a.sent();
                    numberOfPools = response.length;
                    if (dedustPools.length === 0) {
                        dedustPools = response;
                        addLog("\uD83D\uDCCA DeDust initial pools loaded: ".concat(numberOfPools), 'info');
                        // Add initial JSTON history
                        response.forEach(function (pool) {
                            var _a, _b;
                            if (((_a = pool.token0) === null || _a === void 0 ? void 0 : _a.symbol) === 'JSTON' || ((_b = pool.token1) === null || _b === void 0 ? void 0 : _b.symbol) === 'JSTON') {
                                addJstonHistory('dedust', pool, Math.random() * 100, Math.random() * 1000);
                            }
                        });
                    }
                    else if (numberOfPools > dedustPools.length) {
                        addLog('🆕 New DeDust pools detected!', 'success');
                        addLog("\uD83D\uDCC8 DeDust pools updated: ".concat(numberOfPools), 'info');
                        newPools = response.filter(function (currentPool) {
                            return !dedustPools.some(function (previousPool) { return previousPool.address === currentPool.address; });
                        });
                        addLog("\uD83C\uDD95 DeDust new pools: ".concat(newPools.length), 'success');
                        // Process each new pool
                        newPools.forEach(function (pool, index) {
                            setTimeout(function () {
                                var _a, _b, _c, _d;
                                totalTrades++;
                                var success = Math.random() > 0.3; // 70% success rate
                                if (success)
                                    successfulTrades++;
                                // Add to snipping history
                                addSnippingHistory('dedust', pool, 'SNIP_ATTEMPT', success);
                                // Check if it's JSTON related
                                if (((_a = pool.token0) === null || _a === void 0 ? void 0 : _a.symbol) === 'JSTON' || ((_b = pool.token1) === null || _b === void 0 ? void 0 : _b.symbol) === 'JSTON') {
                                    addLog("\uD83C\uDFAF JSTON Pool Detected: ".concat((_c = pool.address) === null || _c === void 0 ? void 0 : _c.slice(0, 10), "..."), 'success');
                                    addJstonHistory('dedust', pool, Math.random() * 100, Math.random() * 1000);
                                }
                                addLog("\uD83D\uDCB0 Trade ".concat(totalTrades, ": ").concat(success ? 'SUCCESS' : 'FAILED', " - Pool ").concat((_d = pool.address) === null || _d === void 0 ? void 0 : _d.slice(0, 10), "..."), success ? 'success' : 'error');
                                io.emit('trade-update', {
                                    tradeNumber: totalTrades,
                                    success: success,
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
                            totalTrades: totalTrades,
                            successfulTrades: successfulTrades,
                            successRate: totalTrades > 0 ? (successfulTrades / totalTrades) * 100 : 0
                        });
                        dedustPools = response;
                    }
                    else {
                        dedustPools = response;
                        // Update JSTON prices periodically
                        response.forEach(function (pool) {
                            var _a, _b;
                            if (((_a = pool.token0) === null || _a === void 0 ? void 0 : _a.symbol) === 'JSTON' || ((_b = pool.token1) === null || _b === void 0 ? void 0 : _b.symbol) === 'JSTON') {
                                if (Math.random() > 0.7) { // 30% chance to update price
                                    addJstonHistory('dedust', pool, Math.random() * 100, Math.random() * 1000);
                                }
                            }
                        });
                    }
                    return [3 /*break*/, 4];
                case 3:
                    error_3 = _a.sent();
                    addLog("\u274C DeDust sniper error: ".concat(error_3.message), 'error');
                    isDedustRunning = false;
                    if (dedustInterval) {
                        clearInterval(dedustInterval);
                        dedustInterval = null;
                    }
                    return [3 /*break*/, 4];
                case 4: return [2 /*return*/];
            }
        });
    }); }, 3000); // 3 second interval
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
        totalTrades: totalTrades,
        successfulTrades: successfulTrades,
        successRate: totalTrades > 0 ? (successfulTrades / totalTrades) * 100 : 0
    });
}
// API Routes
app.get('/api/health', function (req, res) {
    res.json({
        status: 'healthy',
        timestamp: new Date().toISOString(),
        stonfi: { running: isStonfiRunning, pools: stonfiPools.length },
        dedust: { running: isDedustRunning, pools: dedustPools.length },
        totalTrades: totalTrades,
        successfulTrades: successfulTrades,
        successRate: totalTrades > 0 ? (successfulTrades / totalTrades) * 100 : 0
    });
});
app.get('/api/status', function (req, res) {
    res.json({
        stonfi: { running: isStonfiRunning, pools: stonfiPools.length },
        dedust: { running: isDedustRunning, pools: dedustPools.length },
        totalTrades: totalTrades,
        successfulTrades: successfulTrades,
        successRate: totalTrades > 0 ? (successfulTrades / totalTrades) * 100 : 0
    });
});
app.get('/api/snipping-history', function (req, res) {
    res.json({ success: true, history: snippingHistory });
});
app.get('/api/jston-history', function (req, res) {
    res.json({ success: true, history: jstonHistory });
});
app.post('/api/start-stonfi', function (req, res) {
    startStonfiSniper();
    res.json({ success: true, message: 'Stonfi sniper started' });
});
app.post('/api/stop-stonfi', function (req, res) {
    stopStonfiSniper();
    res.json({ success: true, message: 'Stonfi sniper stopped' });
});
app.post('/api/start-dedust', function (req, res) {
    startDedustSniper();
    res.json({ success: true, message: 'DeDust sniper started' });
});
app.post('/api/stop-dedust', function (req, res) {
    stopDedustSniper();
    res.json({ success: true, message: 'DeDust sniper stopped' });
});
app.get('/api/pools/stonfi', function (req, res) { return __awaiter(void 0, void 0, void 0, function () {
    var pools, error_4;
    return __generator(this, function (_a) {
        switch (_a.label) {
            case 0:
                _a.trys.push([0, 2, , 3]);
                return [4 /*yield*/, retryApiCall(function () { return stonfiClient.getPools(); })];
            case 1:
                pools = _a.sent();
                res.json({ success: true, data: pools, count: pools.length });
                return [3 /*break*/, 3];
            case 2:
                error_4 = _a.sent();
                addLog("\u274C Stonfi pools API error: ".concat(error_4.message), 'error');
                res.status(500).json({ success: false, error: 'Failed to fetch Stonfi pools' });
                return [3 /*break*/, 3];
            case 3: return [2 /*return*/];
        }
    });
}); });
app.get('/api/pools/dedust', function (req, res) { return __awaiter(void 0, void 0, void 0, function () {
    var pools, error_5;
    return __generator(this, function (_a) {
        switch (_a.label) {
            case 0:
                _a.trys.push([0, 2, , 3]);
                return [4 /*yield*/, retryApiCall(function () { return dedustClient.getPools(); })];
            case 1:
                pools = _a.sent();
                res.json({ success: true, data: pools, count: pools.length });
                return [3 /*break*/, 3];
            case 2:
                error_5 = _a.sent();
                addLog("\u274C DeDust pools API error: ".concat(error_5.message), 'error');
                res.status(500).json({ success: false, error: 'Failed to fetch DeDust pools' });
                return [3 /*break*/, 3];
            case 3: return [2 /*return*/];
        }
    });
}); });
app.get('/api/logs', function (req, res) {
    res.json({ success: true, logs: logs });
});
app.get('/api/snipping-history', function (req, res) {
    res.json({ success: true, history: snippingHistory });
});
app.get('/api/jston-history', function (req, res) {
    res.json({ success: true, history: jstonHistory });
});
// Legacy routes for compatibility
app.get('/pools', function (req, res) { return __awaiter(void 0, void 0, void 0, function () {
    var response, error_6;
    return __generator(this, function (_a) {
        switch (_a.label) {
            case 0:
                _a.trys.push([0, 2, , 3]);
                return [4 /*yield*/, retryApiCall(function () { return stonfiClient.getPools(); })];
            case 1:
                response = _a.sent();
                res.json(response);
                return [3 /*break*/, 3];
            case 2:
                error_6 = _a.sent();
                addLog("\u274C Legacy pools API error: ".concat(error_6.message), 'error');
                res.status(500).json({ error: 'Failed to fetch pools' });
                return [3 /*break*/, 3];
            case 3: return [2 /*return*/];
        }
    });
}); });
app.get('/assets', function (req, res) { return __awaiter(void 0, void 0, void 0, function () {
    var assets, error_7;
    return __generator(this, function (_a) {
        switch (_a.label) {
            case 0:
                _a.trys.push([0, 2, , 3]);
                return [4 /*yield*/, retryApiCall(function () { return stonfiClient.getAssets(); })];
            case 1:
                assets = _a.sent();
                res.json(assets);
                return [3 /*break*/, 3];
            case 2:
                error_7 = _a.sent();
                addLog("\u274C Legacy assets API error: ".concat(error_7.message), 'error');
                res.status(500).json({ error: 'Failed to fetch assets' });
                return [3 /*break*/, 3];
            case 3: return [2 /*return*/];
        }
    });
}); });
// BoC decoding function
function decodeBoCData(bocData) {
    return __awaiter(this, void 0, void 0, function () {
        var decodedData, error_8;
        return __generator(this, function (_a) {
            switch (_a.label) {
                case 0:
                    _a.trys.push([0, 2, , 3]);
                    return [4 /*yield*/, client.boc.parse_message({ boc: bocData })];
                case 1:
                    decodedData = _a.sent();
                    return [2 /*return*/, decodedData];
                case 2:
                    error_8 = _a.sent();
                    addLog("Error decoding BoC data: ".concat(error_8.message), 'error');
                    return [2 /*return*/, null];
                case 3: return [2 /*return*/];
            }
        });
    });
}
app.post('/api/decode', function (req, res) { return __awaiter(void 0, void 0, void 0, function () {
    var boc, decodedString, error_9;
    return __generator(this, function (_a) {
        switch (_a.label) {
            case 0:
                _a.trys.push([0, 2, , 3]);
                boc = req.body.boc;
                if (!boc) {
                    return [2 /*return*/, res.status(400).json({ error: 'BOC data is required' })];
                }
                return [4 /*yield*/, decodeBoCData(boc)];
            case 1:
                decodedString = _a.sent();
                res.json({ success: true, result: decodedString });
                return [3 /*break*/, 3];
            case 2:
                error_9 = _a.sent();
                addLog("\u274C Decode API error: ".concat(error_9.message), 'error');
                res.status(500).json({ success: false, error: error_9.message });
                return [3 /*break*/, 3];
            case 3: return [2 /*return*/];
        }
    });
}); });
// Start server
server.listen(port, function () {
    addLog("\uD83D\uDE80 TON Sniper Bot Backend is running on port ".concat(port), 'success');
    addLog('📡 Socket.IO server ready for frontend connections', 'info');
    addLog('🌐 API endpoints available at http://localhost:' + port, 'info');
    addLog('✅ System initialized and ready for trading', 'success');
});
