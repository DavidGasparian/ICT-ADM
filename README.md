# Лабораторная работа №5. Elasticsearch, Kibana, ILM и мониторинг

## Ход работы

### 1. Развернул стенд

Сначала подготовил `docker-compose.yml` для Elasticsearch 8.15.3 и Kibana 8.15.3. Elasticsearch запустил в одноузловом режиме. Затем добавил `elasticsearch-exporter`, Prometheus и Grafana для сбора и просмотра метрик.

Из каталога `iks/lab5` поднял контейнеры:

```bash
docker compose up -d
```

После запуска Elasticsearch доступен на `localhost:9200`, Kibana — на `localhost:5601`, Prometheus — на `localhost:9090`, Grafana — на `localhost:3000`.

### 2. Проверил состояние кластера

Запросил состояние Elasticsearch:

```bash
curl -s 'http://localhost:9200/_cluster/health?pretty'
```

Статус оказался `yellow`: основные шарды назначены, но реплики индексов `app-logs-*` остались `unassigned`. Причина в том, что Elasticsearch не размещает основной шард и его реплику на одном узле. Для этого учебного стенда оставил одну реплику, чтобы показать такое поведение. Статус можно сделать `green`, добавив второй узел или установив `number_of_replicas: 0`; во втором случае резервной копии шарда не будет.

![Состояние кластера](screenshots/cluster-health.png)

### 3. Подготовил индекс и загрузил логи

Создал ILM-политику `app-logs-policy` и index template `app-logs-template`. В шаблоне задал типы полей: `timestamp` — `date`, `level`, `service` и `trace_id` — `keyword`, `message` — `text`. Также связал шаблон с политикой и указал alias `app-logs` для записи.

Создал первый индекс `app-logs-000001` и назначил ему alias `app-logs` с `is_write_index: true`. Скриптом `scripts/generate-logs.sh` сгенерировал 40 записей в `data/app-logs.ndjson` и загрузил их через Bulk API в alias. Поэтому дальнейшая запись не привязана к имени конкретного индекса.

Эти подготовительные действия, включая ожидание готовности сервисов, собраны в скрипте:

```bash
./scripts/bootstrap.sh
```

### 4. Выполнил поисковые запросы

Проверил загруженные данные несколькими запросами. Все запросы находятся в `elasticsearch/search-queries.ndjson`, а повторить их можно командой:

```bash
./scripts/demo-queries.sh
```

Сначала выполнил полнотекстовый `match` по полю `message` с фразой `database timeout`. Получил 10 документов. Поле `message` имеет тип `text`, поэтому запрос ищет по проанализированному тексту.

![Результат полнотекстового поиска](screenshots/search-result.png)

Затем через `bool.filter` нашёл записи с `level: ERROR` за последние семь дней — 8 документов. Точным запросом `term` по `trace_id: trace-0007` нашёл один документ. Наконец, агрегацией `terms` по `level` подсчитал записи каждого уровня: INFO — 24, ERROR — 8, WARN — 8.

![Агрегация по уровню логов](screenshots/aggregation-by-level.png)

### 5. Посмотрел данные в Kibana

Создал data view `app-logs-*` с временным полем `timestamp`. Затем подготовил Lens-визуализацию `Application logs by level` и dashboard `Application logs dashboard`. Сохранённые объекты экспортировал в `kibana/saved-objects.ndjson`; `bootstrap.sh` импортирует их при запуске.

![Визуализация в Kibana](screenshots/kibana-visualization.png)

### 6. Настроил и проверил rollover

В ILM-политике `elasticsearch/ilm-policy.json` настроил переход на новый индекс через один день или при размере основного шарда 5 MB. Фаза `delete` удаляет индекс спустя три дня. Шаблон применяет эту политику к индексам `app-logs-*`.

Чтобы проверить rollover сразу, не дожидаясь порогов политики, выполнил отдельный демонстрационный запрос с условием `max_docs: 1`:

```bash
curl -X POST 'http://localhost:9200/app-logs/_rollover?pretty' \
  -H 'Content-Type: application/json' \
  -d '{"conditions":{"max_docs":1}}'
```

После запроса появился `app-logs-000002`, а alias `app-logs` переключился на него как на индекс для записи. Пороги самой ILM-политики при этом не менял.

![Индексы после rollover](screenshots/indices-after-rollover.png)

### 7. Проверил мониторинг

Настроил `elasticsearch-exporter` для получения метрик Elasticsearch и Prometheus для их опроса каждые пять секунд. В Grafana через файлы `monitoring/grafana/` подключил источник данных и dashboard `Elasticsearch — Lab 5`.

На dashboard проверил три показателя: активные и неназначенные шарды, использование JVM heap и свободное место на диске.

![Состояние шардов](screenshots/monitoring-shards.png)

![Использование JVM heap](screenshots/monitoring-jvm-heap.png)

![Свободное место на диске](screenshots/monitoring-disk-free.png)

Для возможных оповещений выбрал следующие метрики:

| Метрика | Пример условия | Что показывает |
|---|---|---|
| `elasticsearch_cluster_health_unassigned_shards` | Больше 0 дольше 5 минут | Неназначенные шарды. В этом одноузловом стенде показатель ожидаемо ненулевой из-за реплик. |
| `elasticsearch_jvm_memory_used_bytes / elasticsearch_jvm_memory_max_bytes` | Больше 85% дольше 10 минут | Длительно высокую загрузку памяти JVM. |
| `elasticsearch_filesystem_data_available_bytes` | Меньше 15% ёмкости | Недостаток свободного места для индексов и новых логов. |

## Результат

Я развернул стек, загрузил 40 логов, проверил поиск и агрегацию, собрал визуализацию в Kibana, продемонстрировал создание второго индекса через rollover и настроил мониторинг в Grafana. Скриншоты в `screenshots/` показывают результаты этих шагов на локальном стенде.

Для повторного запуска достаточно выполнить `docker compose up -d` и `./scripts/bootstrap.sh` из этого каталога. Остановить контейнеры с сохранением данных можно командой `docker compose down`.
