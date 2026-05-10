/**
 * Settings tab - API keys, Telegram, password management.
 */

const Settings = {
    init() {
        this.bindApiKeyControls('binance', 'Binance');
        this.bindApiKeyControls('bybit', 'Bybit');

        document.getElementById('btnSaveTelegram')?.addEventListener('click', async () => {
            const token = document.getElementById('telegramToken')?.value?.trim();
            const chatId = document.getElementById('telegramChatId')?.value?.trim();
            const alertMin = document.getElementById('telegramAlertMinutes')?.value?.trim();
            try {
                await SettingsApi.save_telegram({
                    bot_token: token,
                    chat_id: chatId,
                    alert_minutes: alertMin,
                });
                this.showStatus('telegramStatus', 'Настройки Telegram сохранены', 'success');
            } catch (err) {
                this.showStatus('telegramStatus', err.message, 'error');
            }
        });

        document.getElementById('btnTestTelegram')?.addEventListener('click', async () => {
            this.showStatus('telegramStatus', 'Отправка тестового сообщения...', 'info');
            try {
                const resp = await SettingsApi.test_telegram();
                if (resp.data?.success) {
                    this.showStatus('telegramStatus', 'Тестовое сообщение отправлено', 'success');
                } else {
                    this.showStatus('telegramStatus', 'Не удалось отправить тестовое сообщение', 'error');
                }
            } catch (err) {
                this.showStatus('telegramStatus', err.message, 'error');
            }
        });

        document.getElementById('btnChangePassword')?.addEventListener('click', async () => {
            const oldPw = document.getElementById('oldPassword')?.value;
            const newPw = document.getElementById('newPassword')?.value;
            if (!oldPw || !newPw) {
                this.showStatus('passwordStatus', 'Заполните оба поля', 'error');
                return;
            }
            if (newPw.length < 4) {
                this.showStatus('passwordStatus', 'Минимум 4 символа', 'error');
                return;
            }
            try {
                await SettingsApi.change_password({
                    old_password: oldPw,
                    new_password: newPw,
                });
                document.getElementById('oldPassword').value = '';
                document.getElementById('newPassword').value = '';
                this.showStatus('passwordStatus', 'Пароль изменен', 'success');
            } catch (err) {
                this.showStatus('passwordStatus', err.message, 'error');
            }
        });

        WS.on('exchanges_status', (data) => {
            this.updateExchangeDots(data);
        });

        WS.on('connection_status', (data) => {
            this.updateConnectionDots(data.exchanges || []);
        });

        WS.on('init', (data) => {
            if (data.exchanges) {
                this.updateConnectionDots(data.exchanges);
            }
        });
    },

    load() {
        this.refreshExchangeStatus();
        this.loadTelegramSettings();
    },

    bindApiKeyControls(exchange, label) {
        const capitalized = this.capitalize(exchange);
        const saveBtn = document.getElementById(`btnSave${capitalized}Keys`);
        const deleteBtn = document.getElementById(`btnDelete${capitalized}Keys`);
        const publicInput = document.getElementById(`${exchange}PublicKey`);
        const secretInput = document.getElementById(`${exchange}SecretKey`);
        const feedbackId = `${exchange}KeyFeedback`;

        saveBtn?.addEventListener('click', async () => {
            const pub = publicInput?.value?.trim();
            const sec = secretInput?.value?.trim();
            if (!pub || !sec) {
                this.showStatus(feedbackId, 'Заполните оба поля', 'error');
                return;
            }
            try {
                await SettingsApi.save_api_keys({
                    exchange: exchange,
                    public_key: pub,
                    secret_key: sec,
                });
                if (publicInput) publicInput.value = '';
                if (secretInput) secretInput.value = '';
                this.updateApiKeyStatus(exchange, true);
                this.showStatus(feedbackId, 'Ключи сохранены и зашифрованы', 'success');
                this.refreshExchangeStatus();
            } catch (err) {
                this.showStatus(feedbackId, err.message, 'error');
            }
        });

        deleteBtn?.addEventListener('click', async () => {
            if (!confirm(`Удалить ключи ${label}?`)) return;
            try {
                await SettingsApi.delete_api_keys(exchange);
                this.updateApiKeyStatus(exchange, false);
                this.showStatus(feedbackId, 'Ключи удалены', 'warning');
                this.refreshExchangeStatus();
            } catch (err) {
                this.showStatus(feedbackId, err.message, 'error');
            }
        });
    },

    async refreshExchangeStatus() {
        try {
            const resp = await SettingsApi.get_exchanges_status();
            this.updateExchangeDots(resp.data);
        } catch (e) {
            console.error('Failed to get exchange status:', e);
        }
    },

    async loadTelegramSettings() {
        try {
            const resp = await SettingsApi.get_settings();
            const data = resp.data;
            const tokenInput = document.getElementById('telegramToken');
            const chatInput = document.getElementById('telegramChatId');
            if (tokenInput && chatInput) {
                tokenInput.value = '';
                chatInput.value = '';
                if (data.telegram_configured) {
                    tokenInput.placeholder = 'Configured - leave blank to keep';
                    chatInput.placeholder = 'Configured - leave blank to keep';
                } else {
                    tokenInput.placeholder = '';
                    chatInput.placeholder = '';
                }
            }
            if (data.telegram_alert_minutes) {
                document.getElementById('telegramAlertMinutes').value = data.telegram_alert_minutes;
            }
        } catch (e) {
            console.error('Failed to load settings:', e);
        }
    },

    updateExchangeDots(data) {
        if (!data) return;
        const connections = data.connections || [];

        connections.forEach((c) => {
            const dot = document.getElementById(`dot${this.capitalize(c.exchange)}`);
            if (dot) {
                dot.classList.remove('ok', 'error', 'no-keys');
                if (c.connected && c.has_credentials) {
                    dot.classList.add('ok');
                } else if (c.connected && !c.has_credentials) {
                    dot.classList.add('no-keys');
                } else {
                    dot.classList.add('error');
                }
            }
            this.updateApiKeyStatus(c.exchange, Boolean(c.has_credentials));
        });
    },

    updateConnectionDots(exchanges) {
        exchanges.forEach((c) => {
            const dot = document.getElementById(`dot${this.capitalize(c.exchange)}`);
            if (dot) {
                dot.classList.remove('ok', 'error', 'no-keys');
                if (c.connected && c.has_credentials) {
                    dot.classList.add('ok');
                } else if (c.connected) {
                    dot.classList.add('no-keys');
                } else {
                    dot.classList.add('error');
                }
            }
        });
    },

    capitalize(str) {
        return str.charAt(0).toUpperCase() + str.slice(1);
    },

    updateApiKeyStatus(exchange, hasCredentials) {
        const indicator = document.getElementById(`${exchange}KeyIndicator`);
        const text = document.getElementById(`${exchange}KeyStatus`);
        if (indicator) {
            indicator.classList.remove('configured', 'missing');
            indicator.classList.add(hasCredentials ? 'configured' : 'missing');
        }
        if (text) {
            text.textContent = hasCredentials
                ? 'Ключи настроены'
                : 'Ключей нет — введите и сохраните';
        }
    },

    showStatus(elementId, message, type) {
        const el = document.getElementById(elementId);
        if (!el) return;
        el.textContent = type === 'error' ? `Ошибка: ${message}` : message;
        el.style.color = {
            success: 'var(--accent-green)',
            error: 'var(--accent-red)',
            warning: 'var(--accent-yellow)',
            info: 'var(--text-secondary)',
        }[type] || 'var(--text-secondary)';

        setTimeout(() => {
            if (el.textContent === (type === 'error' ? `Ошибка: ${message}` : message)) {
                el.textContent = '';
            }
        }, 5000);
    }
};
