/**
 * WebSocket client — manages connection, reconnection, and message routing.
 */

const WS = {
    socket: null,
    connected: false,
    reconnectDelay: 1000,
    maxReconnectDelay: 30000,
    handlers: {},           // type → [callback, ...]
    pendingRequests: {},    // request_id → {resolve, reject, timeout}
    _requestCounter: 0,

    /**
     * Initialize WebSocket connection.
     */
    connect() {
        const token = localStorage.getItem('token');
        if (!token) {
            window.location.href = '/login.html';
            return;
        }

        const protocol = location.protocol === 'https:' ? 'wss:' : 'ws:';
        const url = `${protocol}//${location.host}/ws`;

        try {
            this.socket = new WebSocket(url);
        } catch (e) {
            console.error('WS connection error:', e);
            this._scheduleReconnect();
            return;
        }

        this.socket.onopen = () => {
            console.log('WS connected');
            this.connected = true;
            this.reconnectDelay = 1000;
            this._updateStatus(true);
            this.send('auth', { token });
        };

        this.socket.onclose = (e) => {
            console.log('WS closed:', e.code, e.reason);
            this.connected = false;
            this._updateStatus(false);

            if (e.code === 4002) {
                // Invalid token — redirect to login
                localStorage.removeItem('token');
                window.location.href = '/login.html';
                return;
            }

            this._scheduleReconnect();
        };

        this.socket.onerror = (e) => {
            console.error('WS error:', e);
        };

        this.socket.onmessage = (e) => {
            try {
                const msg = JSON.parse(e.data);
                this._handleMessage(msg);
            } catch (err) {
                console.error('WS message parse error:', err);
            }
        };
    },

    /**
     * Register a handler for a message type.
     */
    on(type, callback) {
        if (!this.handlers[type]) {
            this.handlers[type] = [];
        }
        this.handlers[type].push(callback);
    },

    /**
     * Remove a handler.
     */
    off(type, callback) {
        if (this.handlers[type]) {
            this.handlers[type] = this.handlers[type].filter(h => h !== callback);
        }
    },

    /**
     * Send a message and optionally wait for a response.
     */
    send(type, data = {}) {
        if (!this.socket || this.socket.readyState !== WebSocket.OPEN) {
            console.warn('WS not connected, cannot send:', type);
            return null;
        }

        const msg = { type, data };
        this.socket.send(JSON.stringify(msg));
    },

    /**
     * Send a message and return a Promise that resolves with the response.
     */
    request(type, data = {}, timeout = 10000) {
        return new Promise((resolve, reject) => {
            if (!this.socket || this.socket.readyState !== WebSocket.OPEN) {
                reject(new Error('WebSocket not connected'));
                return;
            }

            const requestId = `req_${++this._requestCounter}_${Date.now()}`;
            const msg = { type, data, request_id: requestId };

            const timer = setTimeout(() => {
                delete this.pendingRequests[requestId];
                reject(new Error(`Request timeout: ${type}`));
            }, timeout);

            this.pendingRequests[requestId] = { resolve, reject, timeout: timer };
            this.socket.send(JSON.stringify(msg));
        });
    },

    /**
     * Handle incoming message — route to handlers or pending requests.
     */
    _handleMessage(msg) {
        const { type, data, request_id } = msg;

        // Check if this is a response to a pending request
        if (request_id && this.pendingRequests[request_id]) {
            const pending = this.pendingRequests[request_id];
            clearTimeout(pending.timeout);
            delete this.pendingRequests[request_id];

            if (type === 'error') {
                pending.reject(new Error(data.message || 'Unknown error'));
            } else {
                pending.resolve({ type, data });
            }
            return;
        }

        // Broadcast to registered handlers
        const callbacks = this.handlers[type] || [];
        for (const cb of callbacks) {
            try {
                cb(data);
            } catch (err) {
                console.error(`Handler error for ${type}:`, err);
            }
        }

        // Also fire 'error' type as a global error
        if (type === 'error' && !callbacks.length) {
            console.error('Server error:', data.message);
        }
    },

    _updateStatus(connected) {
        const dot = document.getElementById('wsStatusDot');
        const text = document.getElementById('wsStatusText');
        if (dot) {
            dot.classList.toggle('connected', connected);
        }
        if (text) {
            text.textContent = connected ? 'Подключен' : 'Отключен';
        }
    },

    _scheduleReconnect() {
        console.log(`WS reconnecting in ${this.reconnectDelay}ms...`);
        setTimeout(() => {
            this.reconnectDelay = Math.min(
                this.reconnectDelay * 1.5,
                this.maxReconnectDelay
            );
            this.connect();
        }, this.reconnectDelay);
    },

    disconnect() {
        if (this.socket) {
            this.socket.close();
            this.socket = null;
        }
    }
};
