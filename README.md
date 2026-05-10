# Funding Sniper

Торговый бот для арбитража ставки финансирования на криптовалютных фьючерсных биржах.

## Быстрый старт

### 1. Установка зависимостей

```bash
cd backend
pip install -r requirements.txt
```

### 2. Конфигурация

```bash
cp .env.example .env
# Отредактируйте .env — установите JWT_SECRET
```

### 3. Запуск

```bash
cd backend
python main.py
```

Откройте в браузере: `http://localhost:8080`

**Bootstrap admin:** первый запуск с пустой базой создает `admin/admin`. Если нужен другой пароль, задайте `INITIAL_ADMIN_PASSWORD` в `.env` до первого запуска. Для уже существующей базы используются текущие пользователи.

## Архитектура

- **Backend:** Python 3.11+ / asyncio / aiohttp
- **Frontend:** Vanilla HTML/CSS/JS + WebSocket
- **Database:** SQLite (aiosqlite)
- **Биржи:** Binance (v0.1), Bybit/Gate/MEXC/OKX (v0.2)

## Модули

| Модуль | Описание |
|--------|----------|
| Ядро | Мониторинг отрицательных ставок фандинга |
| Исполнитель | Торговля через WebSocket API (low latency) |
| Стукач | Telegram уведомления |
| UI | Веб-терминал с dark theme |
