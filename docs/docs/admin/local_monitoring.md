# Получение данных о кластере

В данном разделе приведена информация о средствах диагностики
запущенного кластера Picodata.

Сбор служебных данных о состоянии кластера возможен после
[подключения](../tutorial/connecting.md) к кластеру в консоли. После
этого доступны команды, показывающие состояние raft-группы, отдельных
инстансов, собранных из них репликасетов и т.д.

См. также:

- [Dashboard для Grafana](grafana_monitoring.md)

## Получение лидера raft-группы {: #getting_raft_leader }

Узнать лидера raft-группы, а также ID и статус текущего инстанса:

```
pico.raft_status();
```

Пример вывода:

```
---
- term: 2
  leader_id: 1
  raft_state: Leader
  id: 1
...
```

В ответе `GET /api/v1/cluster` поле `leaderUuid` содержит UUID
инстанса, соответствующего `leader_id`. Если лидер неизвестен или
его UUID недоступен, поле отсутствует.

## Получение состава raft-группы {: #getting_raft_group }

Просмотр состава raft-группы и данных инстансов:

```
box.space._pico_instance:fselect();
```

Пример вывода:

```
---
- - ​+-------------+--------------------------------------+-------+---------------+--------------------------------------+-------------+------------+--------------+
  - ​|instance_name|            instance_uuid             |raft_id|replicaset_name|           replicaset_uuid            |current_state|target_state|failure_domain|
  - ​+-------------+--------------------------------------+-------+---------------+--------------------------------------+-------------+--------------+--------------+
  - ​|   "i1"    |"68d4a766-4144-3248-aeb4-e212356716e4"|   1   |     "r1"      |"e0df68c5-e7f9-395f-86b3-30ad9e1b7b07"|["Online",1] |["Online",1]|      {}      |
  - ​|   "i2"    |"24c4ac5f-4981-3441-879c-aee1edb608a6"|   2   |     "r1"      |"e0df68c5-e7f9-395f-86b3-30ad9e1b7b07"|["Online",1] |["Online",1]|      {}      |
  - ​|   "i3"    |"5d7a7353-3e82-30fd-af0d-261436544389"|   3   |     "r2"      |"eff4449e-feb2-3d73-87bc-75807cb23191"|["Online",1] |["Online",1]|      {}      |
  - ​|   "i4"    |"826cbe5e-6979-3191-9e22-e39deef142f0"|   4   |     "r2"      |"eff4449e-feb2-3d73-87bc-75807cb23191"|["Online",1] |["Online",1]|      {}      |
  - ​+-------------+--------------------------------------+-------+---------------+--------------------------------------+-------------+------------+--------------+
...
```

Можно отдельно посмотреть список репликасетов, их UUID и вес:

```
box.space._pico_replicaset:fselect();
```

Пример вывода:

```
---
- — ​+---------------+--------------------------------------+-----------+------+
  - ​|replicaset_name|           replicaset_uuid            |master_name|weight|
  - ​+---------------+--------------------------------------+-----------+------+
  - ​|     "r1"      |"e0df68c5-e7f9-395f-86b3-30ad9e1b7b07"|   "i1"    |  1   |
  - ​|     "r2"      |"eff4449e-feb2-3d73-87bc-75807cb23191"|   "i3"    |  1   |
  - ​+---------------+--------------------------------------+-----------+------+
...
```

Таблицы выше позволяют узнать текущий и целевой уровень ([state](../overview/glossary.md#state))
каждого инстанса, а также вес (`weight`) репликасета. Уровни отражают
конфигурацию остальных инстансов относительно текущего, а вес
репликасета — его наполненность инстансами согласно фактору репликации
(см. [подробнее](../tutorial/deploy.md#failure_domains)). Вес
репликасета определяет его
приоритет при распределении бакетов с данными.

## Получение версии схемы данных {: #getting_data_schema }

Узнать текущую версию схему данных можно с помощью команды:

```
box.space._pico_property:get("current_schema_version");
---
- ['current_schema_version', 1]
...
```

Каждое изменение схемы данных в кластере приводит к
увеличению этого номера.

## Просмотр отладочного журнала {: #reading_log }

Способ просмотра отладочного журнала инстансов зависит от того, как был
запущен кластер Picodata.

Если при запуске инстанса командой `picodata run` в консоли не был явно
указан способ вывода отладочного журнала, то он выводится в ту же
консоль.

Если кластер развернут при помощи [файла конфигурации], то в нем вывод
отладочного журнала может быть настроен в файл или в службу `syslog`.
Этим поведением управляет параметр конфигурации
[`instance.log.destination`].

[`instance.log.destination`]: ../reference/config.md#instance_log_destination
[файла конфигурации]: ../reference/config.md#config_file_description

При развёртывании кластера через Ansible отладочный журнал по умолчанию
выводится в службу `syslog`.

Для доступа к отладочному журналу:

- при выводе в файл используйте команду `tail -f` или любой другой
инструмент просмотра файлов
- при выводе журнала в `syslog` используйте команду `journalctl`

При использовании службы `syslog` для просмотра журнала конкретного
инстанса вам понадобится знать имя его сервиса. При развёртывании через
Ansible оно по умолчанию формируется как
`<cluster_name>@<instance_name>.service`. Например, для кластера с именем
`test` и инстанса `default-1000` команда для просмотра отладочного
журнала будет такой:

```shell
journalctl -u test@default-1000.service
```

Пример вывода:

```
systemd[1]: Starting Picodata cluster test@default-1000...
systemd[1]: Started Picodata cluster test@default-1000.
picodata[4731]: 'cluster.name': "test"
picodata[4731]: 'cluster.tier': {"default": {"replication_factor": 3, "bucket_count": 3000, "can_vote": true}}
picodata[4731]: 'cluster.default_replication_factor': 1
picodata[4731]: 'instance.instance_dir': "/var/lib/picodata/test/default-1000"
picodata[4731]: 'instance.name': "default-1000"
picodata[4731]: 'instance.iproto.listen': "0.0.0.0:13301"
picodata[4731]: 'instance.http.listen': "0.0.0.0:18001"
picodata[4731]: 'instance.admin_socket': "/var/run/picodata/test/default-1000.sock"
picodata[4731]: [supervisor:4731] running StartDiscover
picodata[4733]: entering discovery phase
...
```

### Журнал raft-лидера {: #reading_raft_leader_log }

Отладочный журнал raft-лидера представляет особый интерес при
диагностике неполадок в кластере т.к. содержит важную информацию об
изменениях, происходящих с конфигурацией и топологией. Raft-лидером в
каждый момент времени является только один инстанс в кластере и именно
он управляет остальными. Для доступа к отладочному журналу raft-лидера
выполните следующие шаги.

Вычислите raft-лидера в кластере. Для этого [подключитесь](../tutorial/connecting.md) к
административной консоли любого инстанса:

```shell
picodata admin ./admin.sock
```

Переключите язык ввода на Lua и узнайте идентификатор текущего
raft-лидера:

```
\lua;
pico.raft_status();
```

Пример вывода:

```
---
- main_loop_status: idle
  leader_id: 2
  id: 1
  term: 30
  raft_state: Follower
...
```

C помощью полученного `leader_id` выясните адрес сервера, на котором
запущен этот инстанс:

```sql
\sql;
SELECT "name", "_pico_instance"."raft_id", "_pico_peer_address"."address"
FROM "_pico_instance" JOIN "_pico_peer_address"
ON "_pico_peer_address"."raft_id"="_pico_instance"."raft_id"
WHERE "_pico_instance"."raft_id" = 2;
```

Пример вывода:

```
+-------------------------+---------+--------------------+
| name                    | raft_id | address            |
+========================================================+
| "default-2000"          | 2       | "192.168.0.2:3301" |
+-------------------------+---------+--------------------+
(1 rows)
```

Дальнейшие шаги зависят от варианта запуска. При развёртывании кластера
через Ansible потребуется подключиться к серверу по SSH и открыть
диагностический журнал через `journalctl`, см. [Просмотр отладочного
журнала](#reading_log).

## Получение данных по HTTP API {: #instance_health_check }

Инстанс Picodata отдаёт сведения о своём состоянии и работоспособности
по HTTP API на ряд эндпоинтов, описанных ниже. HTTP-код `200` означает
положительный результат, `503` — ошибку.

Для формирования корректного URL используйте адрес, указанный для
параметра [HTTP_LISTEN], например:

```shell
http://127.0.0.1:8081/api/v1/health/status
```

### Параметры инстанса и кластера {: #status_endpoint }

Эндпоинт `/api/v1/health/status` требует авторизации на инстансе
Picodata. Для получения данных авторизации отправьте в терминале запрос
следующего вида, указав данные [ранее созданного пользователя]:

```shell
curl -X POST http://127.0.0.1:8081/api/v1/session   -H "Content-Type: application/json"   -d '{
    "username": "alice",
    "password": "T0psecret"
  }' | jq
```

[ранее созданного пользователя]: access_control.md#create_user

!!! note "Примечание"
    В этом и последующих примерах используется форматирование JSON-вывода
    при помощи консольной утилиты [`jq`](https://jqlang.org).

В ответ Picodata пришлёт два токена (`auth` и `refresh`). Пример:

```shell
{
  "auth": "eyJ0eXAiOiJKV1QiLCJhbGciOiJIUzI1NiJ9.eyJzdWIiOiJhbGljZSIsImV4cCI6MTc3MzQ5NzQwNSwidHlwIjoiYXV0aCIsInJvbGVzIjpbImV4ZWN1dGUiLCJjcmVhdGUiLCJyZWFkIiwid3JpdGUiLCJsb2dpbiIsImFsdGVyIl19.-NXOef7e9ckRwGlJBuzOdXtRhI2nBhEZj5P1Wip7w30",
  "refresh": "eyJ0eXAiOiJKV1QiLCJhbGciOiJIUzI1NiJ9.eyJzdWIiOiJhbGljZSIsImV4cCI6MTgwNDk0NzAwNSwidHlwIjoicmVmcmVzaCJ9.gEP-qlJjhlIhzg_05-8ntAaf9MeH4qiFw0ib_DiRM7U"
}
```

Токен `auth` по умолчанию действует в течение 30 минут (см. параметр
[`jwt_auth_token_lifetime`]). Теперь вы можете получить
данные о состоянии инстанса, указав токен в заголовке `Authorization:
Bearer <token>`:

```shell
curl -s "http://127.0.0.1:8081/api/v1/health/status"     -H "Authorization: Bearer eyJ0eXAiOiJKV1QiLCJhbGciOiJIUzI1NiJ9.eyJzdWIiOiJhbGljZSIsImV4cCI6MTc3MzQ5NzQwNSwidHlwIjoiYXV0aCIsInJvbGVzIjpbImV4ZWN1dGUiLCJjcmVhdGUiLCJyZWFkIiwid3JpdGUiLCJsb2dpbiIsImFsdGVyIl19.-NXOef7e9ckRwGlJBuzOdXtRhI2nBhEZj5P1Wip7w30" | jq
```

??? note "Пример вывода"
    ```json
    {
      "status": "healthy",
      "timestamp": 1773411090,
      "uptimeSeconds": 14573,
      "name": "i1",
      "uuid": "2c4a425b-49c7-4e0f-86bd-1a479cd6ce4a",
      "version": "25.5.0-1848-g41efc83dc",
      "raftId": 1,
      "tier": "default",
      "replicaset": "default_1",
      "currentState": "Online",
      "targetState": "Online",
      "targetStateReason": "wakeup",
      "targetStateChangeTime": "2026-03-12 14:45:55.637123218 +00:00:00",
      "limboOwner": 0,
      "raft": {
        "state": "Follower",
        "term": 9,
        "leaderId": 3,
        "leaderName": "i3",
        "appliedIndex": 162,
        "commitedIndex": 162,
        "compactedIndex": 0,
        "persistedIndex": 162
      },
      "buckets": {
        "active": 8192,
        "pinned": 0,
        "sending": 0,
        "receiving": 0,
        "garbage": 0,
        "total": 16384
      },
      "cluster": {
        "uuid": "24502c90-de10-4172-9a4c-82b8856caaf1",
        "version": "25.5.0-1609-g92f7550fa"
      }
    }
    ```

Токен `refresh` по умолчанию действует в течение 120 часов (5 суток, см.
параметр [`jwt_refresh_token_lifetime`]). Он предназначен
для того, чтобы обновить auth-токен без предоставления данных авторизации.
В ответ на запрос обновления выдаётся новая пара токенов `auth` и
`refresh`. Пример запроса на выдачу новых токенов с помощью refresh-токена:

[`jwt_auth_token_lifetime`]: ../reference/db_config.md#jwt_auth_token_lifetime
[`jwt_refresh_token_lifetime`]: ../reference/db_config.md#jwt_refresh_token_lifetime

```shell
curl -s "http://127.0.0.1:8081/api/v1/session"     -H "Authorization: Bearer eyJ0eXAiOiJKV1QiLCJhbGciOiJIUzI1NiJ9.eyJzdWIiOiJhbGljZSIsImV4cCI6MTgwNDk0NzAwNSwidHlwIjoicmVmcmVzaCJ9.gEP-qlJjhlIhzg_05-8ntAaf9MeH4qiFw0ib_DiRM7U" | jq
```

Чтобы отозвать refresh-токен, отправьте запрос:

```shell
curl -i -X DELETE "http://127.0.0.1:8081/api/v1/session" \
    -H "Authorization: Bearer <refresh-token>"
```

Если из содержимого JWT можно определить тип `auth`, сервер возвращает `401`
с ошибкой `authError` и сообщением `invalid token type` независимо от подписи,
срока действия токена и включённости JWT-аутентификации. Для остальных непустых
Bearer-токенов сервер возвращает `204 No Content` независимо от корректности
токена и текущих прав пользователя. Отсутствующий или неверно оформленный
заголовок возвращает `401`. Отзываются только refresh-токены с
корректной подписью и сроком действия. Отозванный refresh-токен больше не позволяет получить новую пару токенов ни на одном инстансе, в том числе после
перезапуска. Уже выданный auth-токен действует до истечения своего срока.
При отключённой JWT-аутентификации запрос не изменяет состояние кластера.

### Оценка состояния инстанса для Kubernetes {: #k8s_endpoints }

Эндпоинты, предназначенные для оценки состояния инстанса в [Kubernetes],
не требуют авторизации и могут использоваться как в адресной строке
веб-браузера, так и в терминале (например, с `curl`). Доступны следующие
эндпоинты:


|         Эндпоинт         |                   Описание                   |  HTTP-коды   | Авторизация  |
|:------------------------:|:--------------------------------------------:|:------------:|:------------:|
| `/api/v1/health/startup` | Признак того, что инстанс успешно загрузился | `200`/`503`  | не требуется |
|  `/api/v1/health/live`   |  Признак того, что инстанс доступен в сети   | всегда `200` | не требуется |
|  `/api/v1/health/ready`  |   Признак того, что инстанс готов к работе   | `200`/`503`  | не требуется |


!!! note "Примечание"
    По умолчанию, данные эндпоинты в Picodata включены
    и доступны без дополнительной настройки. В [файле конфигурации] можно
    явным образом отключить их, указав параметр
    [`instance.http.kubernetes_probes`] со значением `false`.

[`instance.http.kubernetes_probes`]: ../reference/config.md#instance_http_kubernetes_probes
[файле конфигурации]: ../reference/config.md
[Kubernetes]: deploy_kubernetes.md

Оценка успешного запуска инстанса (`startup`) строится на следующих
критериях:

- [состояние инстанса] оценивается как `Online`
- [Raft-лидер] в кластере определён
- репликасет, в котором состоит инстанс, [наполнен] (в таблице `_pico_replicaset`
в столбце `state` для него должно быть указано `ready`).

Для успешного ответа при обращении к эндпоинту `/ready` достаточно первых двух
критериев.

Согласно спецификации Kubernetes, эндпоинты `/ready` и `/live` будут отдавать
валидное состояние только после того, как `/startup` вернул код `200`. Иными
словами, нет смысла запрашивать `/ready` или `/live` до того как инстанс успешно
запустится и `/startup` вернёт код `200`.

[состояние инстанса]: ../tutorial/deploy.md#check_status
[Raft-лидер]: ../overview/glossary.md#raft_leader
[наполнен]: ../tutorial/node_add.md#check

Пример положительного ответа на запрос состояния:

```json
{"status": "ok"}
```

Пример отрицательного ответа:

```json
Failure (503):
{"status": "not_ready", "reason": "instance state is Offline"}
```

## Метрики инстанса {: #instance_metrics }

Функциональность сбора метрик позволяет получать параметры работы СУБД
из инстанса Picodata и предоставлять доступ к ним для внешних систем в
формате Prometheus.

### Включение сбора метрик {: #enable_metrics }

Модуль сбора метрик автоматически включается при использовании
встроенного HTTP-сервера в Picodata. Для этого нужно при запуске
инстанса использовать параметр `--http-listen` и задать адрес
веб-сервера. Например:

```shell
picodata run --http-listen '127.0.0.1:8081'
```

См. также:

- Параметр конфигурации [instance.http.listen]

[instance.http.listen]: ../reference/config.md#instance_http_listen
[HTTP_LISTEN]: ../reference/config.md#instance_http_listen

### Метрики в консоли {: #curl_metrics }

Метрики инстанса Picodata можно получить в консоли, используя `curl`:

```shell
curl --location 'http://127.0.0.1:8081/metrics'
```

См. также:

- [Справочник метрик](../reference/metrics.md)

