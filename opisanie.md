# Полное функциональное описание проекта Funding Sniper

## 1. Назначение проекта

`Funding Sniper` — это локальная торгово-аналитическая система для работы с отрицательным фандингом на крипто-фьючерсах. Проект решает две связанные задачи:

1. Мониторинг рынка фандинга:
   - получение ставок фандинга с бирж;
   - фильтрация инструментов по отрицательному фандингу;
   - отображение времени до funding event;
   - ручной запуск торговых сценариев.

2. Исполнение торговых стратегий:
   - классические short-entry стратегии `A/B/C/D`;
   - стратегия `Liquidity Catch (L)` для ловли пролива на Binance вокруг funding.

Дополнительно проект включает:
- локальное хранение истории сделок, логов и аналитических наблюдений;
- работу с API-ключами в зашифрованном виде;
- авторизацию пользователей;
- WebSocket UI;
- Telegram-уведомления и Telegram-команды управления.

Проект рассчитан на запуск на одной машине как локальный сервис с веб-интерфейсом.

## 2. Технологический стек

### Backend

- Язык: `Python 3.11+`
- Сетевой сервер: `aiohttp`
- Асинхронность: `asyncio`
- База данных: `SQLite`
- Асинхронный драйвер БД: `aiosqlite`
- Криптография: `cryptography`, `bcrypt`
- Авторизация: `JWT`
- HTTP/WS клиент: `aiohttp`

### Frontend

- `HTML`
- `CSS`
- `Vanilla JavaScript`
- постоянное соединение с backend через `WebSocket`

### Интеграции

- `Binance`: REST API, public WebSocket streams, WebSocket API для ордеров
- `Bybit`: REST API, public/private WebSocket
- `Telegram Bot API`

## 3. Структура репозитория

### Корень проекта

- `run.py` — простой запуск backend-приложения.
- `README.md` — общее описание проекта.
- `walkthrough.md` — сценарий и бизнес-логика для `Liquidity Catch`.
- `opisanie.md` — этот файл.

### Backend

- `backend/main.py` — главный сервер, маршрутизация, WebSocket, инициализация модулей.
- `backend/config.py` — конфигурация и переменные окружения.
- `backend/auth/` — авторизация, JWT, middleware.
- `backend/core/` — бизнес-логика мониторинга funding, аналитика и адаптеры бирж.
- `backend/executor/` — исполнители торговых задач.
- `backend/storage/` — модели, база данных, шифрование API-ключей.
- `backend/notifier/` — Telegram-уведомления.

### Frontend

- `frontend/index.html` — основное приложение.
- `frontend/login.html` — страница входа.
- `frontend/css/style.css` — стили интерфейса.
- `frontend/js/*.js` — клиентские модули.

### Tests

- `tests/` — набор unit/integration/frontend-тестов по backend, frontend и торговой логике.

## 4. Архитектурная модель

Проект построен как событийная система с единым backend-процессом.

Высокоуровневый поток:

1. Backend поднимает:
   - базу данных;
   - хранилище ключей;
   - менеджер авторизации;
   - адаптеры бирж;
   - funding monitor;
   - task manager;
   - Telegram notifier;
   - сервис наблюдения funding event для LC.

2. Frontend подключается к backend по `WebSocket`.

3. Funding monitor периодически опрашивает биржи и отправляет в UI:
   - список инструментов;
   - ставки funding;
   - время до следующего funding;
   - mark price.

4. Пользователь создаёт задачу через UI.

5. `TaskManager` валидирует данные, создаёт `TradeTask` и запускает нужный executor:
   - `TradeExecutor` для стратегий `A/B/C/D`;
   - `LiquidityCatchExecutor` для стратегии `L`.

6. Executor работает с адаптером биржи:
   - получает market data;
   - ставит ордера;
   - отслеживает состояние;
   - формирует `TradeRecord`.

7. `TaskManager` сохраняет результат в SQLite и отдаёт изменения в UI/Telegram.

## 5. Главные backend-модули

## 5.1. `backend/config.py`

Это центральный модуль конфигурации.

Он:
- читает `.env`;
- определяет путь к БД и каталогу данных;
- задаёт host/port сервера;
- хранит security-настройки JWT;
- хранит bootstrap-данные default user;
- задаёт дефолтные торговые параметры;
- хранит Telegram-настройки.

Важные настройки:
- `HOST`, `PORT`
- `DB_PATH`
- `JWT_SECRET`
- `DEFAULT_FUNDING_THRESHOLD`
- `WARMUP_SECONDS`
- `ORDER_TIMEOUT_SECONDS`
- `BINANCE_RECV_WINDOW_MS`
- `AGGRESSIVE_ENTRY_MODE`

## 5.2. `backend/main.py`

Это точка сборки приложения.

### Его функции

1. Инициализация инфраструктуры:
   - `KeyVault`
   - `Database`
   - `AuthManager`
   - адаптеры бирж
   - `FundingMonitor`
   - `TaskManager`
   - `TelegramNotifier`
   - `FundingObservationService`

2. HTTP-маршруты:
   - `/api/login`
   - `/api/register`
   - `/ws`
   - раздача статических файлов frontend

3. WebSocket-сообщения между UI и backend.

4. Привязка callback-функций:
   - рассылка funding updates;
   - рассылка trade logs;
   - рассылка trade status.

5. Инициализация lifecycle:
   - старт фоновых задач;
   - корректное завершение;
   - остановка monitoring/notifier/service.

`main.py` сам не исполняет стратегию и не содержит торговую математику. Его задача:
- поднять все сервисы;
- связать их;
- маршрутизировать команды UI и Telegram;
- отправлять состояние наружу.

### WebSocket-команды от клиента

Через `handle_ws_message()` backend принимает:
- `auth`
- `get_funding`
- `refresh_funding`
- `set_threshold`
- `create_task`
- `start_task`
- `stop_task`
- `emergency_stop`
- `get_active_tasks`
- `get_history`
- `save_api_keys`
- `delete_api_keys`
- `get_exchanges_status`
- `save_telegram`
- `test_telegram`
- `get_settings`
- `change_password`

## 5.3. Авторизация: `backend/auth/manager.py` и `backend/auth/middleware.py`

### `AuthManager`

Отвечает за:
- создание пользователей;
- хеширование паролей через `bcrypt`;
- проверку паролей;
- выпуск JWT;
- декодирование JWT;
- смену пароля;
- создание default user при первом запуске.

### `auth_middleware`

Проверяет доступ к страницам и API.

Логика:
- публичные маршруты пускаются без токена;
- защищённые маршруты требуют JWT;
- web-page запросы без токена перенаправляются на `/login.html`;
- API-запросы без токена получают `401`.

JWT может приходить в `Authorization` header или в cookie.

## 5.4. Хранилище и данные: `backend/storage/*`

### `backend/storage/models.py`

Это слой доменных моделей.

Ключевые сущности:

- `FundingRate` — funding по инструменту.
- `TradeTask` — задача на исполнение.
- `TradeRecord` — финальный результат сделки.
- `FundingEventObservation` — аналитическая запись для `Liquidity Catch`.

Основные enum:
- `TradeStatus`
- `TaskState`
- `EntryStrategy`

Для LC в `TradeTask` добавлены:
- `lc_ladder_count`
- `lc_ladder_weights`
- `lc_placement_offset_ms`
- `lc_stop_loss_pct`
- `lc_take_profit_factor`
- `lc_profit_activation`
- `lc_profit_lock`
- `lc_zone_width_pct`
- `lc_blackout_s`
- `lc_test_mode`
- `lc_test_drop_multiple`
- `lc_history_source`

### `backend/storage/database.py`

Это асинхронный слой SQLite.

Таблицы:
- `users`
- `api_keys`
- `trades`
- `logs`
- `settings`
- `funding_event_observations`

Основные обязанности:
- создание схемы при старте;
- additive migrations через `ALTER TABLE`;
- сохранение и чтение пользователей;
- сохранение и удаление API-ключей;
- сохранение истории сделок;
- сохранение логов;
- хранение Telegram-настроек;
- запись и чтение `funding_event_observations`.

### `backend/storage/crypto.py`

`KeyVault` отвечает за безопасное шифрование API-ключей.

Логика:
- мастер-ключ хранится локально в файле;
- API-ключи перед записью в БД шифруются;
- при работе адаптера — расшифровываются по запросу.

## 5.5. Монитор funding: `backend/core/funding_monitor.py`

Это постоянный polling-сервис.

Что он делает:
- периодически вызывает `get_funding_rates()` у всех подключённых бирж;
- собирает единый список funding rates;
- фильтрует по threshold;
- сортирует список;
- рассылает результат подписчикам.

Используется для:
- вкладки `Funding`;
- текущего funding в задачах;
- событий для `FundingObservationService`.

## 5.6. Базовый интерфейс биржи: `backend/core/exchange_base.py`

Это абстрактный контракт для всех адаптеров бирж.

Он задаёт обязательные возможности:
- подключение/отключение;
- получение funding rates;
- получение exchange info;
- установка плеча и типа маржи;
- подписка на orderbook/public trade/user-data;
- постановка лимитных ордеров;
- отмена ордеров;
- market close;
- получение статуса ордера;
- получение exposure;
- подготовка trading channel;
- аварийное flatten.

## 5.7. Адаптер Binance: `backend/core/exchanges/binance.py`

Это самый развитый адаптер в проекте. Он покрывает и классическую торговлю, и `Liquidity Catch`.

### Основные блоки

1. Подключение и lifecycle:
   - `connect()`
   - `disconnect()`

2. Синхронизация времени:
   - `_sync_server_time()`
   - `sync_time()`
   - диагностика clock drift

3. Funding и market data:
   - `get_funding_rates()`
   - `get_mark_price()`
   - `get_exchange_info()`

4. Параметры инструмента:
   - `set_leverage()`
   - `set_margin_type()`

5. Market data streams:
   - `connect_orderbook()`
   - `connect_diff_depth()`
   - `connect_market_trades()`
   - `disconnect_*`

6. User-data stream:
   - `connect_user_data()`
   - `disconnect_user_data()`

7. Trading channel:
   - `_ensure_ws_api()`
   - `_ws_api_request()`
   - `prepare_trading_channel()`
   - `is_trading_channel_ready()`

8. Trading actions:
   - `place_limit_order()`
   - `cancel_all_orders()`
   - `market_close()`
   - `emergency_flatten()`

9. Post-trade:
   - `get_order_status()`
   - `get_symbol_exposure()`
   - `get_income_history()`

### Важные особенности реализации

- использует и REST, и WebSocket;
- умеет работать через системный proxy;
- учитывает временной drift;
- использует WebSocket API для постановки ордеров;
- имеет fallback-логику отправки ордеров;
- умеет подключать `diff-depth` и `aggTrade` для LC;
- содержит защиту от rate-limit и временную блокировку части REST-вызовов после `429/418`.

## 5.8. Адаптер Bybit: `backend/core/exchanges/bybit.py`

Адаптер реализует аналогичный контракт под Bybit.

Что умеет:
- синхронизировать время;
- получать funding rates и mark price;
- читать exchange info;
- ставить leverage и margin type;
- подключать public orderbook;
- подключать market trades;
- подключать private user data;
- готовить trade WebSocket;
- ставить limit order;
- отменять ордера;
- закрывать позицию market close;
- читать exposure;
- читать income history;
- делать emergency flatten.

Bybit встроен в общую платформу и используется для классического исполнения через `TradeExecutor`.

## 5.9. Аналитика LC: `backend/core/lc_analyzer.py`

Это исторический аналитический модуль для стратегии `Liquidity Catch`.

### Его задача

Понять, как вели себя прошлые funding events, и на этой основе оценить:
- насколько вероятен meaningful flush;
- насколько глубокий пролив типичен;
- насколько вероятен rebound;
- по какой истории строить вывод: по символу или по fallback-набору.

### Ключевой метод

- `analyze_past_events()`

Он:
1. Подтягивает наблюдения по символу из БД.
2. При необходимости дополняет недостающие наблюдения из исторических данных.
3. Фильтрует только валидные события.
4. Считает:
   - `median_drop_multiple`
   - `p70_drop_multiple`
   - `median_rebound_ratio`
   - confidence
   - source
   - счётчики выбранных событий

### Как работает confidence

- `high` — хватает валидной истории по самой монете;
- `medium` — пришлось использовать fallback `all`;
- `low/none` — истории недостаточно или она слаба.

### Что такое `drop_multiple`

Это отношение:

`фактический post-funding drop / abs(funding_rate)`

Например:
- funding = `2%`
- initial drop = `3%`
- значит `drop_multiple = 1.5x`

Далее executor переводит это в ожидаемый процент:

`expected_drop_pct = current_funding * median_drop_multiple`

## 5.10. Heatmap и локальный стакан: `backend/core/lc_heatmap.py`

Этот модуль нужен только для `Liquidity Catch`.

### `LocalOrderbook`

Это локальная копия стакана, которая строится по схеме:
- один `REST snapshot`;
- потом постоянные `diff-depth` обновления по WebSocket.

Он умеет:
- принять snapshot;
- применить diff event;
- следить за `last_update_id`;
- обнаруживать sequence break.

### `HeatmapAnalyzer`

Анализирует локальный стакан и ищет сильные bid-зоны ниже цены.

На выходе модуль даёт:
- `score`
- `quality`: `weak | medium | strong`
- ценовую зону, если она найдена.

## 5.11. Observer funding events: `backend/core/lc_observer.py`

Этот модуль формирует историческую базу для LC.

### `FundingEventObserver`

На уровне одного события:
- берёт tape вокруг funding;
- выбирает `reference_price`;
- считает lows/highs на окнах `5s/15s/30s/60s`;
- строит drop/rebound метрики;
- создаёт `FundingEventObservation`.

### `FundingObservationService`

Это фоновый сервис, который:
- подписывается на funding updates;
- решает, какие события надо наблюдать;
- заранее подключает `aggTrade`;
- собирает tape вокруг `T0`;
- сохраняет наблюдение в БД.

Без этого сервиса у LC не будет накопленной истории для `lc_analyzer.py`.

## 5.12. Общие ценовые правила: `backend/executor/order_strategies.py`

Это набор общих helper-функций для классического executor.

Что содержит:
- округление до биржевого tick size;
- расчёт агрессивных offset ticks;
- выбор reference price;
- расчёт entry price;
- расчёт close price.

## 5.13. `TradeExecutor`: классические стратегии `A/B/C/D`

Файл: `backend/executor/trade_executor.py`

Это основной исполнитель обычных funding-сделок.

### Что он делает

1. Синхронизирует время с биржей.
2. Подключает:
   - orderbook;
   - public trades;
   - user data.
3. Ждёт подход к `T0`.
4. Строит цену входа по выбранной стратегии.
5. Ставит лимитный ордер.
6. Ждёт fill через WS и/или polling.
7. После `T0` контролирует выход.
8. Закрывает сделку.
9. Формирует `TradeRecord`.

### Что внутри отслеживается

- best bid / ask;
- последние сделки;
- user-data события;
- optimistic fill state;
- timeout;
- order status;
- clock diagnostics.

## 5.14. `Liquidity Catch`: исполнитель и состояние

Файлы:
- `backend/executor/lc_executor.py`
- `backend/executor/lc_state.py`

### Идея стратегии

Это отдельный сценарий торговли вокруг funding, где задача не зашортить funding-движение, а поймать пролив вниз и отскок.

Базовая концепция:
- до funding заранее выставляется `buy ladder`;
- ladder ставится в ценовую зону вероятного flush;
- во время blackout делается теневой контроль fills;
- после blackout позиция сверяется с биржей и ведётся по TP/SL/trailing.

### Внутренние runtime-сущности (`lc_state.py`)

Используются:
- `LadderOrderState`
- `ShadowPosition`

`LadderOrderState` хранит состояние отдельного ордера лесенки:
- цена;
- количество;
- side;
- order id;
- client order id;
- был ли inferred fill;
- был ли уже подтверждён биржей.

`ShadowPosition` — локальная теневая модель позиции.

Она умеет:
- принимать inferred fills;
- считать shadow qty;
- считать shadow VWAP;
- потом reconcile с реальным exchange state.

## 5.15. Жизненный цикл `LiquidityCatchExecutor`

`LiquidityCatchExecutor` построен фазами.

### Phase 1. Analysis

- вызывает `FundingEventAnalyzer`;
- получает:
  - confidence
  - history source
  - median drop multiple
  - rebound ratio
  - event counts
- строит первичную оценку `expected_drop`.

### Phase 2. Warmup

Запускается заранее до `T0`.

Что происходит:
- синхронизация времени;
- подготовка trading channel;
- подключение `public trade WS`;
- подключение `diff depth WS`;
- bootstrap локального стакана:
  - snapshot + replay buffered depth events;
- readiness check до placement deadline.

Если к дедлайну не готовы каналы исполнения:
- сделка пропускается как `NO_TRADE`.

### Qualification

Executor решает, торговать или нет.

Режимы:
- `TRADE` — если история/heatmap дают достаточное основание;
- `SKIP` — если сигнал слаб;
- `FORCED TEST MODE` — если включён test mode.

В test mode:
- qualification форсируется;
- используются реальные ордера;
- для расчёта drop может использоваться отдельный test drop multiple из UI.

### Phase 3. Ladder Placement

Расчёт делается от:
- `reference price` из tape;
- funding rate;
- `drop_multiple`;
- `lc_zone_width_pct`;
- `lc_ladder_count`;
- `lc_ladder_weights`;
- `lc_placement_offset_ms`.

Формируется зона:
- верх зоны — ожидаемый flush;
- низ зоны — глубже, на добавочную глубину зоны;
- если найден сильный heatmap cluster, он может скорректировать зону.

Далее:
- цены лестницы равномерно раскладываются по зоне;
- объёмы задаются весами;
- все ордера отправляются параллельно.

### Phase 4. Blackout

Во время blackout:
- executor не пытается активно переигрывать рынок;
- track-ит public trades;
- делает inferred fills по пересечению цены с ladder;
- поддерживает `ShadowPosition`;
- при необходимости может отправить emergency close по tape, если цена резко ломает сценарий.

### Phase 5. Reconciliation

После blackout:
- отменяются оставшиеся лимитные ордера;
- читается фактическая позиция на бирже;
- shadow state reconcile-ится с exchange state;
- если fill не было — фиксируется `NO_TRADE`.

### Phase 6. Management

Если позиция открыта:
- рассчитывается entry;
- выставляются внутренние цели:
  - `SL`
  - `TP`
  - `profit activation`
  - `profit lock`
- позиция ведётся по live market data.

Варианты завершения:
- take profit;
- hard stop loss;
- trailing lock;
- timeout management.

### Phase 7. Post-trade cleanup

После завершения:
- повторная отмена ордеров;
- получение income history;
- safety-flatten остаточного exposure;
- сбор `TradeRecord`.

### Payload статуса для UI

Executor также отправляет `lc_analysis` в status callback:
- event_count
- confidence
- median_drop
- median_rebound
- heatmap_quality
- heatmap_score
- flush_zone_top
- flush_zone_bottom
- decision

## 5.16. `TaskManager`: центральный менеджер задач

Файл: `backend/executor/task_manager.py`

Это координатор исполнения.

### Основные обязанности

1. Создание `TradeTask`.
2. Валидация входных параметров:
   - символ;
   - биржа;
   - funding;
   - объём;
   - quantity mode;
   - стратегия.

3. Преобразование объёма:
   - если объём задан в `USDT`, менеджер переводит его в coin quantity через mark price и exchange info.

4. Выбор executor:
   - обычные стратегии -> `TradeExecutor`
   - `L` -> `LiquidityCatchExecutor`

5. Подключение callback’ов:
   - логов;
   - статусов.

6. Жизненный цикл background task:
   - запуск;
   - остановка;
   - emergency stop;
   - сохранение результата в БД.

7. Post-trade reconciliation:
   - сбор trade result;
   - income history;
   - завершение задачи.

### Дополнительные функции

- `get_active_tasks()`
- `stop_all()`
- `emergency_stop()`

## 5.17. Telegram notifier: `backend/notifier/telegram.py`

Этот модуль делает интеграцию с Telegram.

Что умеет:
- хранить bot token / chat id;
- тестировать отправку;
- отправлять funding alerts;
- отправлять результаты сделок;
- поднимать polling loop для команд;
- взаимодействовать с backend-командами.

## 6. Frontend: структура и логика

Frontend минималистичный и полностью завязан на backend WebSocket.

## 6.1. `frontend/index.html`

Это основная dashboard-страница.

Содержит вкладки:
- `Funding`
- `Trading`
- `History`
- `Settings`

На ней расположены:
- таблица funding-инструментов;
- форма создания сделки;
- LC-панель с настройками лестницы и risk-параметров;
- список активных задач;
- live log window;
- история сделок;
- блок настроек API ключей/Telegram/пароля.

## 6.2. `frontend/login.html`

Страница авторизации.

Используется вместе с `auth.js`.

## 6.3. `frontend/js/app.js`

Главный frontend-координатор.

Что делает:
- проверяет наличие токена;
- инициализирует модули:
  - `Funding`
  - `Trading`
  - `History`
  - `Settings`
- подключает `WS`;
- ведёт UTC clock;
- переключает вкладки;
- при переключении подгружает нужные данные.

## 6.4. `frontend/js/auth.js`

Отвечает за логин:
- отправляет `POST /api/login`;
- сохраняет `token` и `username` в `localStorage`;
- перенаправляет на `/`.

## 6.5. `frontend/js/ws.js`

Единый клиент WebSocket.

Функции:
- подключение к `/ws`;
- reconnection с backoff;
- отправка сообщений;
- request/response через `request_id`;
- маршрутизация broadcast-сообщений по типам;
- обновление индикатора соединения в UI.

## 6.6. `frontend/js/funding.js`

Управляет вкладкой funding.

Что делает:
- принимает `funding_update`;
- рендерит таблицу funding-инструментов;
- сортирует таблицу;
- считает countdown до funding;
- поддерживает threshold;
- умеет делать refresh;
- строит ссылки на торговые страницы бирж.

## 6.7. `frontend/js/trading.js`

Самый важный frontend-модуль.

### Функции

1. Создание и запуск задач.
2. Отображение активных задач.
3. Рендер countdown до `T0`.
4. Приём `trade_status` и `log_entry`.
5. Кнопки `start`, `stop`, `emergency stop`.
6. Поддержка стратегии `Liquidity Catch`.

### LC-функциональность

В `trading.js` реализованы:
- показ/скрытие LC-панели;
- test mode toggle;
- настройка ladder count;
- настройка ladder weights;
- валидация, что сумма весов = 100%;
- отправка LC-параметров в `create_task`;
- обновление LC analysis panel на основе `lc_analysis`.

### Что именно отправляется для LC

- `lc_ladder_count`
- `lc_ladder_weights`
- `lc_placement_offset_ms`
- `lc_stop_loss_pct`
- `lc_take_profit_factor`
- `lc_profit_activation`
- `lc_profit_lock`
- `lc_zone_width_pct`
- `lc_blackout_s`
- `lc_test_mode`
- `lc_test_drop_multiple`
- `lc_history_source`

### Визуализация LC analysis

UI показывает:
- число событий и confidence;
- median drop;
- median rebound;
- flush zone;
- heatmap quality и score;
- trade decision.

Для дешёвых монет используется адаптивная точность отображения цен.

## 6.8. `frontend/js/history.js`

Управляет вкладкой истории.

Что делает:
- запрашивает `get_history`;
- рендерит таблицу сделок;
- считает summary:
  - total
  - success
  - failed
  - net pnl

Отображает:
- symbol
- exchange
- entry/close
- qty
- pnl
- fee
- funding_paid
- status
- duration

## 6.9. `frontend/js/settings.js`

Управляет вкладкой настроек.

Что делает:
- сохраняет API-ключи Binance и Bybit;
- удаляет API-ключи;
- загружает и сохраняет Telegram settings;
- отправляет тестовое сообщение в Telegram;
- меняет пароль пользователя;
- обновляет индикаторы статуса бирж и наличия API-ключей.

## 7. Сценарий работы обычной сделки

### Шаг 1. Пользователь выбирает инструмент

На вкладке funding пользователь видит отрицательный funding и выбирает символ.

### Шаг 2. Создание задачи

На вкладке trading пользователь задаёт:
- биржу;
- символ;
- `T0`;
- объём;
- funding;
- проскальзывание;
- стратегию;
- плечо.

### Шаг 3. `TaskManager.create_task()`

Менеджер:
- валидирует данные;
- нормализует количество;
- создаёт `TradeTask`;
- сохраняет в active state.

### Шаг 4. Запуск

`TaskManager.start_task()` поднимает `TradeExecutor`.

### Шаг 5. Warmup и market data

Executor:
- синхронизирует часы;
- подключает orderbook/public trade/user data;
- ждёт готовность данных к `T0`.

### Шаг 6. Entry

По выбранной стратегии рассчитывается entry price.

### Шаг 7. Fill tracking

Используются:
- user-data events;
- order status polling;
- локальная модель исполнения.

### Шаг 8. Exit

Позиция закрывается по правилам executor.

### Шаг 9. Record

`TradeRecord` уходит в БД, UI и Telegram.

## 8. Сценарий работы `Liquidity Catch`

### 1. Funding monitor фиксирует подходящий funding event

Frontend передаёт текущий funding и параметры сделки.

### 2. Анализ истории

`lc_analyzer` строит:
- expected drop;
- confidence;
- rebound expectations.

### 3. Warmup заранее до `T0`

Поднимаются:
- trading channel;
- market trades;
- diff depth;
- local orderbook;
- heatmap.

### 4. Qualification

Решение:
- trade
- skip
- forced test mode

### 5. Расчёт зоны

Строится flush zone:
- верх — ожидаемый flush;
- низ — глубже на добавочную глубину зоны;
- heatmap может скорректировать диапазон.

### 6. Ladder placement

Несколько buy limit ордеров:
- распределяются по зоне;
- объём делится по весам.

### 7. Blackout

В коротком окне после `T0`:
- фиксируются fills;
- обновляется shadow position;
- возможен emergency protection.

### 8. Reconciliation

Идёт сверка:
- что реально заполнилось;
- какая итоговая позиция на бирже.

### 9. Management

Если позиция есть:
- считается средний вход;
- применяются:
  - SL
  - TP
  - trailing
  - timeout

### 10. Cleanup и запись результата

Происходит:
- снятие хвостовых ордеров;
- сбор income history;
- защита от остаточного exposure;
- запись trade result.

## 9. Взаимодействие модулей между собой

### Backend-поток

`FundingMonitor` -> `main.py broadcaster` -> `frontend Funding`

`frontend Trading` -> `main.py WS handler` -> `TaskManager`

`TaskManager` -> `TradeExecutor / LiquidityCatchExecutor`

`Executor` -> `ExchangeAdapter`

`Executor` -> callbacks -> `TaskManager` -> `main.py broadcaster` -> `frontend`

`Executor / TaskManager` -> `Database`

`FundingMonitor` -> `FundingObservationService` -> `Database`

`Database observations` -> `FundingEventAnalyzer` -> `LiquidityCatchExecutor`

`TaskManager / main.py` -> `TelegramNotifier`

### Frontend-поток

`WS` — единый транспорт для:
- funding table;
- active tasks;
- trade status;
- logs;
- history;
- settings responses.

## 10. Логирование и наблюдаемость

Проект активно логирует все основные фазы.

Логи включают:
- создание/запуск/остановку задач;
- фазы executor;
- funding analysis;
- readiness каналов;
- постановку ордеров;
- WebSocket API roundtrip;
- cancel/reconcile/management;
- Telegram и сетевые ошибки.

Для LC особенно важны логи:
- `Analysis Complete`
- `Depth bootstrap complete`
- `Qualification`
- `Placing BUY Limit`
- `Phase 4/5/6/7`

## 11. Безопасность

В проекте есть несколько уровней защиты.

### 1. Пользовательская авторизация

- login/password;
- JWT;
- auth middleware.

### 2. Шифрование API-ключей

- ключи не хранятся в открытом виде;
- используется локальный мастер-ключ.

### 3. Ограничение доступа к UI/API

- без токена защищённые маршруты не доступны.

### 4. Безопасность исполнения

- stop task;
- emergency stop;
- exchange emergency flatten;
- cancel all orders;
- residual exposure cleanup.

## 12. Тестовое покрытие

Проект покрыт большим набором тестов.

Проверяются:
- auth manager и middleware;
- crypto/key vault;
- database;
- funding monitor;
- Telegram notifier;
- Binance adapter;
- Bybit adapter;
- WebSocket broadcasting;
- frontend integration;
- order strategies;
- `TradeExecutor`;
- `TaskManager`;
- весь стек `Liquidity Catch`:
  - analyzer
  - observer
  - heatmap
  - executor
  - main integration

То есть в проекте есть не только unit-тесты, но и интеграционные тесты по критическим сценариям.

## 13. Что проект делает на практике

В прикладном смысле проект позволяет:

1. Смотреть отрицательный funding по нескольким биржам.
2. Выбирать инструмент вручную.
3. Настраивать и запускать торговую задачу на `T0`.
4. Исполнять обычные стратегии вокруг funding.
5. Исполнять `Liquidity Catch` с heatmap, локальным стаканом и ladder.
6. Видеть live-статусы и логи.
7. Хранить историю сделок и аналитику funding events.
8. Управлять системой через Telegram.

## 14. Текущее архитектурное состояние проекта

На текущий момент проект состоит из двух полноценных контуров.

### Контур 1. Основная платформа

Включает:
- UI;
- авторизацию;
- API-ключи;
- funding monitor;
- адаптеры бирж;
- обычный trade executor;
- историю и настройки.

### Контур 2. Liquidity Catch

Включает:
- observer funding events;
- исторический analyzer;
- local orderbook + heatmap;
- warmup orchestration;
- ladder placement;
- blackout/reconciliation;
- position management;
- LC analysis panel в UI.

## 15. Краткая карта ответственности по файлам

### Вход и сервер

- `run.py` — запуск приложения
- `backend/main.py` — создание aiohttp app и orchestration
- `backend/config.py` — глобальная конфигурация

### Безопасность

- `backend/auth/manager.py`
- `backend/auth/middleware.py`
- `backend/storage/crypto.py`

### Данные

- `backend/storage/models.py`
- `backend/storage/database.py`

### Биржи и рынок

- `backend/core/exchange_base.py`
- `backend/core/funding_monitor.py`
- `backend/core/exchanges/binance.py`
- `backend/core/exchanges/bybit.py`

### LC-аналитика

- `backend/core/lc_analyzer.py`
- `backend/core/lc_heatmap.py`
- `backend/core/lc_observer.py`

### Исполнение сделок

- `backend/executor/order_strategies.py`
- `backend/executor/trade_executor.py`
- `backend/executor/lc_state.py`
- `backend/executor/lc_executor.py`
- `backend/executor/task_manager.py`

### Уведомления

- `backend/notifier/telegram.py`

### UI

- `frontend/index.html`
- `frontend/login.html`
- `frontend/js/app.js`
- `frontend/js/ws.js`
- `frontend/js/funding.js`
- `frontend/js/trading.js`
- `frontend/js/history.js`
- `frontend/js/settings.js`
- `frontend/js/auth.js`
- `frontend/css/style.css`

## 16. Итог

`Funding Sniper` — это модульная локальная торговая система, где:

- backend на `aiohttp + asyncio` управляет биржевыми адаптерами, задачами и хранением данных;
- frontend на `vanilla JS` даёт live UI по WebSocket;
- `TaskManager` связывает пользовательские действия с исполнителями;
- `TradeExecutor` обслуживает обычные стратегии;
- `LiquidityCatchExecutor` реализует отдельную стратегию ловли пролива и отскока вокруг funding;
- `Database` и `FundingObservationService` превращают систему не только в терминал, но и в накопитель торговой аналитики.

Если смотреть архитектурно, проект уже представляет собой не один скрипт, а полноценную событийную торговую платформу с разделением на:
- транспорт;
- безопасность;
- бизнес-логику;
- исполнение;
- хранение;
- UI;
- уведомления;
- аналитику стратегии.
