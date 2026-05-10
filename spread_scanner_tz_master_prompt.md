# Funding Sniper — Техническое задание и Master Prompt для AI-агента

## 1. Контекст

Проект `Funding Sniper` — локальная торгово-аналитическая система на `Python 3.11+`, `aiohttp`, `asyncio`, `SQLite`, `aiosqlite`, с frontend на `HTML/CSS/Vanilla JavaScript` и постоянным соединением с backend через `WebSocket`.

Нужно встроить в текущий проект новый модуль **Spread Scanner** как отдельный контур внутри существующего backend и как новую вкладку в UI.

Цель модуля:
- быть фундаментом под фазу 2 для торговли межбиржевым спредом;
- дать удобный визуальный мониторинг устойчивых расхождений цен между биржами;
- дать историю спреда и инструменты визуального анализа того, как спред сходился в прошлом.

На первом этапе торговля спреда не реализуется, но модель данных и архитектура должны содержать подготовительные hooks/stubs для фазы 2.

---

## 2. Scope первой версии

### 2.1. Что входит

Первая версия должна:
1. Находить устойчивые спреды между `Binance Futures` и `Bybit Futures`.
2. Работать только с `USDT perpetual` инструментами.
3. Поддерживать мониторинг **всех общих пар** между Binance и Bybit.
4. Иметь новую вкладку UI: `Spread Scanner`.
5. Показывать список найденных устойчивых спредов.
6. Давать график истории выбранного спреда.
7. Давать карточку аналитики по выбранному инструменту.
8. Давать фильтрацию по порогу спреда из UI, по умолчанию `0.6%`.
9. Считать устойчивым только тот спред, который держится **не менее 1 минуты**.
10. Показывать спред до тех пор, пока он не станет ниже пользовательского порога.
11. Хранить агрегированную историю спредов для графиков и визуального анализа.
12. Содержать расширяемую архитектуру под подключение `OKX`, `MEXC`, `Bitget`, `BingX` в будущем.
13. Содержать подготовительные модели и интерфейсы под phase 2 execution.

### 2.2. Что не входит

Первая версия не должна:
- автоматически открывать сделки;
- учитывать ликвидность как критерий отбора;
- отправлять Telegram-уведомления;
- реализовывать UI alerts/sounds/new badges;
- делать сложную классификацию сигналов типа weak/strong;
- строить execution logic для спред-арбитража.

---

## 3. Бизнес-логика поиска спреда

### 3.1. Поддерживаемые рынки

На первом этапе сравниваются:
- `Binance USDT perpetual futures`
- `Bybit USDT perpetual futures`

Нужно заложить заглушки/расширяемый интерфейс для следующих будущих бирж:
- OKX
- MEXC
- Bitget
- BingX

### 3.2. Матчинг инструментов

Названия инструментов на биржах могут отличаться. Нужен отдельный слой нормализации и сопоставления символов.

Обязательные требования:
- ввести `canonical symbol` внутри системы;
- строить сопоставление не через UI, а в backend;
- использовать отдельный registry/matcher слой;
- первая версия может использовать deterministic normalization + registry mapping, без сложной эвристики;
- matcher должен быть расширяемым для будущих бирж.

Рекомендуемая схема:
- `backend/core/spread_symbol_registry.py`
- `backend/core/spread_symbol_matcher.py`

### 3.3. Что считается спредом

Система должна считать и хранить **три вида спреда одновременно**.

#### 1. Raw spread по last price
Используется для визуального анализа.

Пример:
- `binance_last`
- `bybit_last`
- `raw_spread_abs`
- `raw_spread_pct`

#### 2. Executable spread: Long Binance / Short Bybit
Используется как реализуемый торговый спред в одном направлении.

Должен считаться по bid/ask, а не по last.

#### 3. Executable spread: Long Bybit / Short Binance
Используется как реализуемый торговый спред в противоположном направлении.

Итог: в backend, storage и UI должны существовать оба направления executable spread, а также raw spread.

### 3.4. Порог сигнала

Порог спреда задаётся пользователем в UI.

Значение по умолчанию:
- `0.6%`

Система должна показывать только те возможности, которые:
- находятся выше текущего пользовательского порога;
- удерживаются выше порога непрерывно хотя бы `1 минуту`.

### 3.5. Устойчивость сигнала

Мгновенные всплески не считаются сигналом.

Правило устойчивости:
- сигнал появляется в списке только после того, как соответствующий тип спреда находится выше порога не менее `60 секунд`;
- сигнал остаётся в списке, пока значение не опустится ниже порога.

### 3.6. Что значит “спред сошёлся”

Система должна поддерживать **два режима аналитики схождения**:

1. `threshold convergence`
   - спред считался сошедшимся, когда опустился ниже пользовательского порога.

2. `near-zero convergence`
   - спред считался сошедшимся, когда приблизился почти к нулю.

Для near-zero convergence в первой версии допустимо использовать конфигурируемую константу, например `0.10%`, вынесенную в config.

### 3.7. Funding данные

В таблице и карточке инструмента нужно показывать funding rates обеих бирж:
- `binance_funding`
- `bybit_funding`

Funding не участвует в фильтрации первой версии, но должен быть доступен для анализа.

---

## 4. Архитектурное решение

### 4.1. Размещение в проекте

Модуль должен быть встроен в текущий `Funding Sniper`, но как **самостоятельный модульный контур внутри backend**.

То есть:
- не отдельный внешний сервис;
- не отдельный репозиторий;
- не “пара функций в existing funding_monitor.py”;
- а выделенный контур по аналогии с Funding Monitor.

### 4.2. Основной backend модуль

Нужен отдельный сервис:
- `SpreadMonitor`

Он отвечает за:
- загрузку общего universe символов между биржами;
- нормализацию символов;
- подписку на рыночные данные;
- построение snapshot-ов спреда;
- поддержание event state устойчивого спреда;
- обновление агрегированной истории;
- рассылку live-состояния в UI.

### 4.3. Источник данных

Принятое решение:
- ingestion: через public WebSocket, а не через редкий REST polling;
- rendering: редкий UI refresh;
- storage: агрегированные свечи спреда.

Причина:
- REST слишком редкий для точного детекта устойчивого спреда и может привести к неточной оценке duration;
- WebSocket лучше подходит для backend ingestion;
- UI не должен отрисовываться на каждое входящее событие.

### 4.4. Частоты обновления

#### Backend market snapshot cadence
- целевая частота: `2–5 секунд`

#### UI refresh
- целевая частота: `5–10 секунд`

#### Исторический график
- строится не по live tick UI stream;
- строится по агрегированной истории из storage.

### 4.5. Хранилище истории

Нужно хранить **вариант B как базу**.

То есть для каждого snapshot/candle хранить:
- canonical symbol
- timestamp / bucket timestamp
- `binance_last`
- `bybit_last`
- `binance_bid`
- `binance_ask`
- `bybit_bid`
- `bybit_ask`
- `raw_spread_abs`
- `raw_spread_pct`
- `exec_long_binance_short_bybit_pct`
- `exec_long_bybit_short_binance_pct`
- funding rates обеих бирж (если доступны на момент агрегации)

Система должна хранить агрегированные свечи спреда, а не полную тиковую историю.

### 4.6. Подготовка к phase 2

В модели данных и архитектуре нужно предусмотреть stubs под будущую торговлю:
- preferred direction
- notional_usdt
- open_threshold_pct
- close_threshold_pct
- max_hold_time
- execution_status
- future spread trade task models/interfaces

Но без реализации исполнения сделок.

---

## 5. Рекомендуемая структура файлов

Ниже рекомендуемая структура. Агент может корректировать имена, но должен сохранить разделение ответственности.

```text
backend/
  core/
    spread_monitor.py
    spread_symbol_registry.py
    spread_symbol_matcher.py
    spread_market_types.py
    spread_aggregator.py
    spread_event_tracker.py
    spread_metrics.py
    exchanges/
      spread_market_provider_base.py
      binance_spread_provider.py
      bybit_spread_provider.py
      okx_spread_provider.py          # stub
      mexc_spread_provider.py         # stub
      bitget_spread_provider.py       # stub
      bingx_spread_provider.py        # stub

  storage/
    spread_models.py
    spread_repository.py
    migrations_spread.py

frontend/
  js/
    spread-scanner.js
    spread-chart.js
  css/
    spread-scanner.css
```

При необходимости можно объединить некоторые storage-файлы, но важно не смешивать:
- ingestion,
- matching,
- event tracking,
- aggregation,
- persistence,
- WS/UI contracts.

---

## 6. Storage schema

### 6.1. Таблица mapping символов

```sql
spread_symbol_map (
  id INTEGER PRIMARY KEY,
  canonical_symbol TEXT NOT NULL UNIQUE,
  base_asset TEXT NOT NULL,
  quote_asset TEXT NOT NULL,
  contract_type TEXT NOT NULL,
  binance_symbol TEXT,
  bybit_symbol TEXT,
  okx_symbol TEXT,
  mexc_symbol TEXT,
  bitget_symbol TEXT,
  bingx_symbol TEXT,
  is_active INTEGER NOT NULL DEFAULT 1,
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL
)
```

### 6.2. Таблица агрегированных свечей спреда

Рекомендуемое имя:
- `spread_candles`

```sql
spread_candles (
  id INTEGER PRIMARY KEY,
  canonical_symbol TEXT NOT NULL,
  timeframe TEXT NOT NULL,
  bucket_start_ts TEXT NOT NULL,

  binance_last_open REAL,
  binance_last_high REAL,
  binance_last_low REAL,
  binance_last_close REAL,

  bybit_last_open REAL,
  bybit_last_high REAL,
  bybit_last_low REAL,
  bybit_last_close REAL,

  raw_spread_pct_open REAL,
  raw_spread_pct_high REAL,
  raw_spread_pct_low REAL,
  raw_spread_pct_close REAL,

  raw_spread_abs_open REAL,
  raw_spread_abs_high REAL,
  raw_spread_abs_low REAL,
  raw_spread_abs_close REAL,

  exec_lb_sb_pct_open REAL,
  exec_lb_sb_pct_high REAL,
  exec_lb_sb_pct_low REAL,
  exec_lb_sb_pct_close REAL,

  exec_lby_sbn_pct_open REAL,
  exec_lby_sbn_pct_high REAL,
  exec_lby_sbn_pct_low REAL,
  exec_lby_sbn_pct_close REAL,

  binance_bid_close REAL,
  binance_ask_close REAL,
  bybit_bid_close REAL,
  bybit_ask_close REAL,

  binance_funding_close REAL,
  bybit_funding_close REAL,

  sample_count INTEGER NOT NULL DEFAULT 0,
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL,

  UNIQUE(canonical_symbol, timeframe, bucket_start_ts)
)
```

### 6.3. Таблица active/persistent spread events

Рекомендуемое имя:
- `spread_events`

```sql
spread_events (
  id INTEGER PRIMARY KEY,
  canonical_symbol TEXT NOT NULL,
  spread_type TEXT NOT NULL,
  direction TEXT NOT NULL,
  threshold_pct REAL NOT NULL,

  started_at TEXT NOT NULL,
  qualified_at TEXT,
  last_seen_at TEXT NOT NULL,
  ended_at TEXT,

  peak_spread_pct REAL,
  latest_spread_pct REAL,
  duration_seconds INTEGER NOT NULL DEFAULT 0,
  is_active INTEGER NOT NULL DEFAULT 1,

  convergence_mode TEXT,
  converged_at TEXT,
  convergence_seconds INTEGER,

  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL
)
```

### 6.4. Таблица конфигурации / phase 2 stubs

Можно использовать либо существующую таблицу settings, либо отдельную таблицу spread_trade_profiles.

Минимальные stub-поля, которые должны быть заложены в коде или БД:
- `preferred_direction`
- `notional_usdt`
- `open_threshold_pct`
- `close_threshold_pct`
- `max_hold_minutes`
- `execution_status`

---

## 7. Формулы и метрики

### 7.1. Raw spread

Рекомендуемая формула процента:

```text
raw_spread_pct = ((bybit_last - binance_last) / midpoint(binance_last, bybit_last)) * 100
```

или эквивалентная симметричная формула через mid.

Агент должен:
- выбрать одну консистентную симметричную формулу;
- использовать её одинаково в backend, storage и UI;
- зафиксировать её в комментариях и тестах.

### 7.2. Executable spread — direction 1

`Long Binance / Short Bybit`

Использовать реализуемые цены:
- покупка на Binance = `binance_ask`
- продажа на Bybit = `bybit_bid`

### 7.3. Executable spread — direction 2

`Long Bybit / Short Binance`

Использовать реализуемые цены:
- покупка на Bybit = `bybit_ask`
- продажа на Binance = `binance_bid`

### 7.4. Age / duration

Для каждого устойчивого активного сигнала хранить и показывать:
- `started_at`
- `qualified_at`
- `duration_seconds`
- `last_update_time`

### 7.5. Метрики карточки инструмента

В карточке выбранного инструмента должны быть доступны:
- текущий raw spread
- текущий executable spread в обе стороны
- duration
- funding на Binance
- funding на Bybit
- z-score
- max/min за выбранный период
- оценка времени схождения

### 7.6. Convergence analytics

Нужно поддержать оба режима:
- threshold convergence
- near-zero convergence

Минимум для первой версии:
- вычислять `time_to_threshold_convergence`
- вычислять `time_to_near_zero_convergence`
- если для выбранного периода данных недостаточно — возвращать null/empty и не падать

---

## 8. История и графики

### 8.1. Таймфреймы

Первая версия должна поддерживать:
- `1m`
- `5m`
- `15m`
- `1h`
- `4h`

### 8.2. History depth

Минимальный таргет по доступной истории:
- `1m` → до `24h`
- `5m` → до `7d`
- `15m` → до `30d`
- `1h` → до `90d`
- `4h` → до `180d`

Если конкретного объёма истории пока не накоплено, UI должен корректно показывать доступную историю без ошибок.

### 8.3. Что рисовать на графике

#### Обязательно
- график spread time series по выбранному timeframe

#### Дополнительно в первой версии
Рекомендуется поддержать переключение между режимами:
1. `Spread`
2. `Price Overlay`

В режиме `Spread`:
- отображать spread line/candles
- отображать max/min
- при наличии — z-score overlays или secondary stat display

В режиме `Price Overlay`:
- отображать обе цены инструмента: Binance и Bybit
- использовать это для визуального понимания природы дивергенции

Если полный overlay усложняет первую итерацию UI, допускается реализовать его как phase 1.5 enhancement, но кодовая архитектура должна не блокировать его добавление.

### 8.4. Источник данных для графика

График должен строиться:
- по агрегированной истории из backend storage;
- не напрямую по живому потоку тиков.

---

## 9. UI / UX

### 9.1. Новая вкладка

Название вкладки:
- `Spread Scanner`

### 9.2. Layout

Подтверждённый layout:
- слева список найденных spread opportunities;
- справа сверху график выбранного инструмента;
- справа снизу карточка деталей и аналитики.

### 9.3. Левая панель — список сигналов

Должна содержать:
- строку поиска по символу;
- threshold filter;
- выбор сортировки;
- список найденных активных устойчивых спредов.

### 9.4. Колонки списка

Обязательные поля:
- `symbol`
- `binance price`
- `bybit price`
- `absolute spread`
- `spread %`
- `age / duration`
- `funding on both exchanges`
- `last update time`

### 9.5. Визуальное выделение

Нужна heat intensity визуализация по величине спреда.

То есть:
- чем сильнее спред, тем заметнее highlight строки/значения;
- не использовать слишком тяжёлую анимацию;
- визуализация должна оставаться читабельной.

### 9.6. Сортировка

Список должен поддерживать сортировку. Минимум:
- по текущему spread %
- по duration
- по last update time
- по symbol

### 9.7. Правая верхняя часть — график

Нужно поддержать:
- переключение timeframe
- переключение режима графика (`Spread`, опционально `Price Overlay`)
- корректную подгрузку истории

### 9.8. Правая нижняя часть — карточка деталей

Карточка должна показывать:
- symbol
- canonical mapping / matched symbols
- raw spread текущий
- executable spread в обе стороны
- binance last / bid / ask
- bybit last / bid / ask
- funding rates обеих бирж
- age / duration
- z-score
- max/min за период
- convergence stats
- last update time

### 9.9. UI refresh

Live-обновление UI должно происходить реже, чем ingestion backend.

Целевая частота:
- `5–10 секунд`

UI не должен пытаться перерисовываться на каждое market data событие.

### 9.10. Алерты

В первой версии UI alerts не нужны.

---

## 10. Backend runtime behavior

### 10.1. SpreadMonitor lifecycle

`SpreadMonitor` должен:
1. При старте загрузить доступные инструменты Binance и Bybit.
2. Построить пересечение universe для USDT perpetual.
3. Нормализовать символы в canonical registry.
4. Подключить market data providers.
5. Поддерживать текущий latest snapshot по каждой бирже и символу.
6. На cadence 2–5 секунд пересчитывать spread snapshots.
7. Обновлять active event state.
8. Агрегировать данные в spread candles.
9. Отправлять live summary в UI.

### 10.2. Event tracker

Нужен отдельный компонент типа `SpreadEventTracker`.

Он должен:
- отслеживать, когда спред впервые превысил threshold;
- отслеживать, удерживался ли он непрерывно 60 секунд;
- помечать момент qualification;
- завершать событие, когда спред ушёл ниже threshold;
- сохранять event state.

### 10.3. Threshold handling

Порог задаётся в UI пользователем.

Так как порог может меняться, логика должна быть разделена:
- backend хранит сырые snapshots и event-capable state;
- UI-запросы могут получать active opportunities для указанного threshold;
- либо backend может вести event tracking по текущему active threshold user setting.

Для первой версии допустимо реализовать общий глобальный threshold setting.

Если реализуется user-specific threshold, агент должен сделать это аккуратно и не ломать текущую auth/settings модель.

### 10.4. Funding integration

Funding значения должны подтягиваться из существующего funding-контура или через переиспользование exchange adapters.

Нельзя дублировать бизнес-логику funding без необходимости.

---

## 11. WebSocket / API контракты

Агент должен реализовать контракты последовательно и документировать их.

### 11.1. Команды от клиента

Минимальный набор команд:

- `get_spread_overview`
- `get_spread_history`
- `set_spread_threshold`
- `get_spread_settings`
- `get_spread_symbol_details`

Опционально:
- `get_spread_universe`
- `set_spread_sort`
- `set_spread_chart_mode`

### 11.2. Broadcast-события от backend

Минимальный набор:

- `spread_overview_update`
- `spread_event_update`
- `spread_settings_update`

### 11.3. Пример overview payload

```json
{
  "type": "spread_overview_update",
  "items": [
    {
      "canonical_symbol": "BTCUSDT",
      "binance_symbol": "BTCUSDT",
      "bybit_symbol": "BTCUSDT",
      "binance_last": 65000.0,
      "bybit_last": 65420.0,
      "raw_spread_abs": 420.0,
      "raw_spread_pct": 0.644,
      "exec_long_binance_short_bybit_pct": 0.58,
      "exec_long_bybit_short_binance_pct": -0.71,
      "binance_funding": -0.0012,
      "bybit_funding": -0.0008,
      "duration_seconds": 132,
      "last_update_time": "2026-04-13T10:20:00Z"
    }
  ]
}
```

### 11.4. Пример history response

```json
{
  "type": "spread_history_response",
  "canonical_symbol": "BTCUSDT",
  "timeframe": "5m",
  "chart_mode": "spread",
  "candles": [
    {
      "bucket_start_ts": "2026-04-13T10:00:00Z",
      "raw_spread_pct_open": 0.42,
      "raw_spread_pct_high": 0.71,
      "raw_spread_pct_low": 0.35,
      "raw_spread_pct_close": 0.51,
      "exec_lb_sb_pct_close": 0.46,
      "exec_lby_sbn_pct_close": -0.62,
      "binance_last_close": 65010.0,
      "bybit_last_close": 65330.0
    }
  ],
  "stats": {
    "z_score": 1.72,
    "period_max": 0.93,
    "period_min": 0.11,
    "avg_time_to_threshold_convergence_s": 1800,
    "avg_time_to_near_zero_convergence_s": 4200
  }
}
```

---

## 12. Выбор UI chart library

Агент может выбрать удобную лёгкую библиотеку для графика.

Требования:
- библиотека должна быть достаточно лёгкой для текущего Vanilla JS UI;
- не должна требовать радикального переписывания frontend;
- должна поддерживать time series;
- должна поддерживать update / redraw без тяжёлого overhead.

Допускается использовать, например:
- Lightweight Charts
- Chart.js

Предпочтение: решение с низким integration cost и хорошей читаемостью графика.

---

## 13. Нефункциональные требования

### 13.1. Производительность

Система должна:
- работать на одной локальной машине;
- быть пригодной к последующему переносу на VPS `2 CPU / 2 GB RAM`;
- не хранить чрезмерно тяжёлую тиковую историю;
- использовать агрегирование вместо full tick persistence.

### 13.2. Надёжность

Любые сетевые сбои должны:
- логироваться;
- не ронять весь backend;
- инициировать reconnect logic в market providers;
- не ломать UI вкладку.

### 13.3. Поддерживаемость

Нельзя смешивать:
- provider logic,
- symbol mapping,
- persistence,
- event tracking,
- UI serialization.

### 13.4. Расширяемость

Архитектура должна позволять:
- подключить новые биржи;
- добавить execution phase 2;
- добавить paper opportunity logging;
- добавить Telegram alerts позже.

---

## 14. Миграции

Агент должен:
- добавить миграции для новых spread-таблиц;
- реализовать additive migrations в стиле проекта;
- не ломать существующую БД;
- предусмотреть инициализацию таблиц при старте приложения.

---

## 15. Тесты

Агент обязан написать код **с тестами**.

### 15.1. Unit tests

Минимум покрыть:
- symbol normalization
- symbol matching
- raw spread formula
- executable spread formulas в обе стороны
- threshold qualification logic
- sustained duration logic (1 minute)
- convergence calculations
- candle aggregation

### 15.2. Integration tests

Минимум покрыть:
- SpreadMonitor lifecycle
- storage writes/reads для history
- WS payload generation
- history request flow
- overview request flow

### 15.3. Frontend tests

Если в проекте уже есть подходящий паттерн frontend/integration tests — использовать его.

Минимум проверить:
- рендер списка spread opportunities
- выбор инструмента
- подгрузку графика
- переключение timeframe
- отображение карточки деталей

---

## 16. Acceptance criteria

Фича считается готовой, если:

1. В UI есть новая вкладка `Spread Scanner`.
2. Система получает market data Binance и Bybit по WebSocket.
3. Система строит normalized universe общих USDT perpetual символов.
4. Система корректно считает raw spread и executable spreads в обе стороны.
5. Пользователь может задать threshold из UI.
6. В списке отображаются только устойчивые спреды, державшиеся не менее 1 минуты.
7. Список обновляется без дёрганья UI и без перерисовки на каждый тик.
8. Для выбранного инструмента доступен график истории по timeframe `1m/5m/15m/1h/4h`.
9. Карточка деталей показывает текущие цены, спреды, funding и статистику.
10. История хранится в БД в агрегированном виде.
11. Есть миграции.
12. Есть unit + integration tests.
13. Код не ломает текущий Funding Sniper.
14. В коде есть hooks/stubs для phase 2 execution.

---

## 17. Пошаговый план внедрения

### Phase 1 — Domain and storage foundation

Сделать:
- spread domain models
- symbol normalization registry
- symbol matcher
- DB schema + migrations
- repository layer
- spread formulas + metrics helpers

Результат:
- можно сохранять и читать spread candles/events;
- есть чистая доменная модель.

### Phase 2 — Market data ingestion and monitor

Сделать:
- provider base interface
- Binance market provider
- Bybit market provider
- SpreadMonitor
- event tracker
- aggregator

Результат:
- backend умеет в live режиме строить spread state и агрегированную историю.

### Phase 3 — WebSocket contracts and backend integration

Сделать:
- WS commands
- broadcast payloads
- интеграцию в `backend/main.py`
- конфигурацию и lifecycle startup/shutdown

Результат:
- frontend может получать overview, history и details.

### Phase 4 — UI tab implementation

Сделать:
- вкладку `Spread Scanner`
- left panel list
- right chart panel
- detail card
- sorting / threshold filter / timeframe selector
- chart mode abstraction

Результат:
- рабочая пользовательская вкладка.

### Phase 5 — Tests and hardening

Сделать:
- unit tests
- integration tests
- frontend tests where practical
- reconnect handling
- empty-state UX
- graceful degradation when history is missing

Результат:
- модуль стабилен и готов к использованию.

### Phase 6 — Phase 2 preparation hooks

Сделать без реализации торговли:
- data model stubs for spread trade tasks
- future execution interfaces
- paper opportunity logging hooks

Результат:
- база готова к последующему добавлению арбитражного исполнения.

---

## 18. Master Prompt для AI-агента

Ниже master prompt, который нужно использовать для coding agent.

---

# MASTER PROMPT

Ты — senior Python/async/backend/frontend engineer, системный архитектор и expert coding agent.

Работаешь внутри существующего проекта `Funding Sniper`.

## Твоя задача

Нужно реализовать новый модуль **Spread Scanner** как встроенный контур в текущем проекте.

### Основная цель

Сделать первую фазу системы мониторинга межбиржевых спредов между `Binance Futures` и `Bybit Futures`, которая:
- ищет устойчивые расхождения цен;
- показывает их в отдельной UI вкладке `Spread Scanner`;
- строит исторический график спреда;
- даёт базу под phase 2, где пользователь позже сможет одновременно открывать long/short на двух биржах.

## Важные ограничения

1. Не ломай существующий Funding Sniper.
2. Используй текущий стек проекта:
   - Python 3.11+
   - aiohttp
   - asyncio
   - SQLite
   - aiosqlite
   - HTML/CSS/Vanilla JS
   - WebSocket UI transport
3. Модуль должен быть встроен в проект, но как самостоятельный backend contour.
4. Пиши код с тестами, миграциями и UI.
5. Сохраняй расширяемость под новые биржи и phase 2 execution.

## Что нужно реализовать

### 1. Domain model

Нужно реализовать доменные модели и helper-логику для:
- canonical symbol mapping
- raw spread
- executable spread в обе стороны
- spread candles
- spread events
- convergence analytics
- future phase 2 execution stubs

### 2. Symbol normalization and matching

Нужно создать отдельный слой нормализации символов.

Требования:
- canonical symbol inside the system
- deterministic matching
- support for exchange-specific symbols
- future-ready extension for OKX, MEXC, Bitget, BingX

### 3. Market providers

Нужно реализовать market data provider abstraction.

Сейчас реально подключить:
- Binance spread market provider
- Bybit spread market provider

Для будущих бирж сделать stubs:
- OKX
- MEXC
- Bitget
- BingX

Источник данных для первой версии:
- public WebSocket ingestion

### 4. SpreadMonitor

Нужно сделать отдельный сервис `SpreadMonitor`, который:
- загружает universe общих USDT perpetual символов;
- соединяет и обновляет market snapshots;
- пересчитывает spread snapshots на cadence 2–5 сек;
- отслеживает устойчивые события;
- агрегирует историю в свечи;
- отдаёт данные в UI.

### 5. Event tracking rules

Сигнал должен попадать в UI только если:
- spread выше пользовательского threshold;
- это состояние удерживается не менее 60 секунд.

Сигнал остаётся активным, пока spread не опустится ниже threshold.

Нужно поддерживать:
- threshold convergence
- near-zero convergence

### 6. UI

Нужно добавить новую вкладку `Spread Scanner`.

Layout:
- слева список найденных spread opportunities;
- справа сверху график;
- справа снизу карточка деталей.

Список должен включать:
- symbol
- Binance price
- Bybit price
- absolute spread
- spread %
- age/duration
- funding на обеих биржах
- last update time

Нужны:
- threshold filter
- sorting
- timeframe selector
- visual heat intensity by spread magnitude

### 7. History and charts

Нужно поддержать timeframe:
- 1m
- 5m
- 15m
- 1h
- 4h

График должен строиться по агрегированной истории из БД, а не по live ticks.

Рекомендуется сделать режимы:
- Spread
- Price Overlay

Если overlay сильно усложняет первую итерацию, сделай архитектуру под него и, если нужно, ограничь первую поставку режимом Spread, но не блокируй future extension.

### 8. WebSocket contracts

Реализуй команды и ответы для:
- spread overview
- spread history
- spread details
- spread settings / threshold

Payloads должны быть предсказуемыми, сериализуемыми и пригодными для тестов.

### 9. Storage

Нужно добавить миграции и persistence для:
- symbol mapping
- spread candles
- spread events

Хранилище должно быть агрегированным, без full tick persistence.

### 10. Future hooks for phase 2

Нужно предусмотреть stubs для:
- direction
- notional_usdt
- open_threshold_pct
- close_threshold_pct
- max_hold_time
- execution_status

Но без реализации сделок.

## Формулы

### Raw spread

Используй одну консистентную симметричную формулу через mid/reference midpoint. Зафиксируй её в коде и тестах.

### Executable spreads

Реализуй два направления:
1. Long Binance / Short Bybit
2. Long Bybit / Short Binance

Используй executable bid/ask prices.

## Производительность

- ingestion backend: cadence 2–5 sec
- UI refresh: 5–10 sec
- chart from aggregated history
- solution should be able to run locally and later on 2 CPU / 2 GB RAM VPS

## Качество кода

Обязательно:
- строгая и ясная структура модулей;
- try/except вокруг сетевых операций;
- аккуратные лог-сообщения;
- без дублирования бизнес-логики;
- без смешивания UI serialization и market provider internals.

## Что нужно вернуть в результате

1. Код backend
2. Код frontend
3. Миграции
4. Тесты
5. Краткий changelog по добавленным файлам
6. Пояснение по принятым решениям, если где-то есть разумные компромиссы

## Порядок выполнения

Выполняй строго по фазам:
1. Domain + storage
2. Providers + SpreadMonitor
3. WS/API integration
4. UI tab
5. Tests + hardening
6. Phase 2 stubs

После каждой фазы проверяй:
- не сломан ли existing project flow;
- не нарушены ли текущие naming conventions и style patterns проекта.

## Definition of done

Фича считается завершённой, когда:
- вкладка `Spread Scanner` работает;
- overview показывает устойчивые спреды;
- history строится по timeframe;
- details card показывает метрики;
- миграции применяются;
- тесты проходят;
- архитектура готова к phase 2.

---

## 19. Дополнительные указания для агента

- Если в проекте уже есть reusable exchange/funding code, переиспользуй его.
- Не копируй дублирующий код funding adapters без необходимости.
- Если library choice для chart спорная, выбери более лёгкий и интегрируемый вариант.
- Если часть overlay-режима не успевает в первую поставку, реализуй так, чтобы его можно было добавить без переписывания backend contracts.
- Не добавляй Telegram alerts в первой версии, но не проектируй код так, чтобы их невозможно было встроить позже.
- Не делай premature optimization, но не проектируй полную тиковую историю.

