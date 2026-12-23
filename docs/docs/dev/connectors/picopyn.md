# Picopyn

В данном разделе приведено описание [Python-драйвера] для работы с СУБД Picodata.

## Общие сведения {: #intro }

Драйвер Picopyn представляет собой пакет для Python, реализующий
подключение и работу с СУБД Picodata из Python-приложений.

Picopyn предоставляет как асинхронный, так и синхронный интерфейс.

Дополнительные примеры и подробности реализации можно найти на
[странице Readthedocs для Picopyn](https://picopyn.readthedocs.io).

Версии драйвера Picopyn требуют определённых версий СУБД Picodata.
Ниже показана таблица совместимости версий:

| Picopyn         | Picodata          |
|-----------------|-------------------|
| 0.1.1           | >=25.2.1, <25.4.4 |
| 0.2.0           | >=25.4.4, <25.5.1 |
| 1.0.0           | >=25.5.1, <26.1.x |
| >=2.0.0, <4.0.0 | >=26.1.1, <26.2.x |
| 4.0.0           | >=26.2.1, <26.3.x |
| ⚠️ В разработке | 26.3.x            |


[Python-драйвера]: https://git.picodata.io/core/drivers/picopyn
[PYPI]: https://pypi.org/project/picopyn/
[asyncpg]: https://github.com/MagicStack/asyncpg
[psycopg]: https://www.psycopg.org/

## Поддерживаемые функции {: #features }

Драйвер Picopyn обеспечивает следующую функциональность:

- поддержка пула подключений с возможностью менять его настройки на ходу
- опциональное автоматическое обнаружение узлов кластера Picodata
- возможность выбора стратегии балансировки подключений
- фильтрация узлов для открытия соединений по их роли в репликасете (лидеры, реплики), принадлежности к тиру
- асинхронный API, основанный на [asyncpg]
    - автоматическая маршрутизация запросов с учётом распределения данных по шардам (см. ограничения и подробности в [документации](https://picopyn.readthedocs.io/en/stable/async/#picopyn.asynchronous.Pool.execute))
    - "ручная" маршрутизация запросов для указанного ключа шардирования (см. ограничения и подробности в [документации](https://picopyn.readthedocs.io/en/stable/async/#picopyn.asynchronous.Pool.acquire_by_sharding_key))
    - автоматическая подстройка пула соединений под актуальную топологию кластера (см. ограничения и подробности в [документации](https://picopyn.readthedocs.io/en/stable/async/#picopyn.asynchronous.Pool.topology))
    - маршрутизация запросов на конкретный узел кластера с указанием его UUID или имени (name) (см. подробности в [документации](https://picopyn.readthedocs.io/en/stable/async/#picopyn.asynchronous.Pool.acquire_by_instance))
    - временное исключение инстансов из выборки пула при повторяющихся ошибках соединения (см. подробности в [документации](https://picopyn.readthedocs.io/en/stable/async/#picopyn.asynchronous.Pool.instance_ejection_enabled))
    - API для сбора метрик (см. подробности в [документации](https://picopyn.readthedocs.io/en/stable/async/#picopyn.asynchronous.Pool.stats))
- синхронный [DBAPI-совместимый](https://peps.python.org/pep-0249/) API, основанный на [psycopg]
    - автоматическая маршрутизация запросов с учётом распределения данных по шардам (см. ограничения и подробности в [документации](https://picopyn.readthedocs.io/en/stable/sync/#picopyn.synchronous.Pool.execute))
    - "ручная" маршрутизация запросов для указанного ключа шардирования (см. ограничения и подробности в [документации](https://picopyn.readthedocs.io/en/stable/sync/#picopyn.synchronous.Pool.connection_by_sharding_key))
    - автоматическая подстройка пула соединений под актуальную топологию кластера (см. ограничения и подробности в [документации](https://picopyn.readthedocs.io/en/stable/sync/#picopyn.synchronous.Pool.topology))
    - маршрутизация запросов на конкретный узел кластера с указанием его UUID или имени (name) (см. подробности в [документации](https://picopyn.readthedocs.io/en/stable/sync/#picopyn.synchronous.Pool.connection_by_instance))
    - временное исключение отказавших инстансов из выборки пула при повторяющихся ошибках соединения (см. подробности в [документации](https://picopyn.readthedocs.io/en/stable/sync/#picopyn.synchronous.Pool.instance_ejection_enabled))
    - API для сбора метрик (см. подробности в [документации](https://picopyn.readthedocs.io/en/stable/sync/#picopyn.synchronous.Pool.stats))

## Подключение {: #enabling }

Установите драйвер из [PYPI]:

```shell
pip install picopyn
```

Или из исходного кода:

```shell
git clone https://git.picodata.io/core/drivers/picopyn.git
cd picopyn
pip install -e .
```

## Примеры использования {: #usage_example }

### Использование асинхронного драйвера {: #async_driver }

```python
import asyncio
from picopyn.asynchronous import Pool

async def main():
    # create and open connection pool to the picodata cluster
    pool = Pool(dsn="postgresql://admin:pass@localhost:5432", enable_discovery=True)
    await pool.open()

    # execute DDL operations
    await pool.execute('''
        CREATE TABLE "warehouse" (id INTEGER NOT NULL, item TEXT NOT NULL, PRIMARY KEY (id)) USING memtx DISTRIBUTED BY (id) OPTION (TIMEOUT = 3.0);
    ''')

    # execute DML/DQL operations
    await pool.execute('INSERT INTO "warehouse" VALUES ($1::int, $2::varchar)', 1, "test")
    rows = await pool.fetch('SELECT * FROM "warehouse"')
    print(rows)

    await pool.close()

asyncio.run(main())
```

### Использование синхронного драйвера {: #sync_driver }

```python
from picopyn.synchronous import connect

# create and connect to the picodata cluster
with connect("postgresql://admin:pass@localhost:5432") as conn:
    cur = conn.cursor()

    # execute DDL operations
    cur.execute('''
        CREATE TABLE "warehouse" (id INTEGER NOT NULL, item TEXT NOT NULL, PRIMARY KEY (id)) USING memtx DISTRIBUTED BY (id) OPTION (TIMEOUT = 3.0);
    ''')

    # execute DML/DQL operations
    cur.execute('INSERT INTO "warehouse" VALUES (%s, %s)', (1, "test"))
    cur.execute('SELECT * FROM "warehouse"')
    print(cur.fetchall())
```

## Изменение параметров {: #configure }

### Параметры асинхронного пула подключений {: #pool_settings }

Используйте следующие параметры для класса `Pool`:

- `dsn` (_str_) — имя источника данных (data source name) в формате
  `postgresql://user:pass@host:port`
- `balance_strategy` (_callable, optional_) — стратегия балансировки
  нагрузки. По умолчанию используется `round-robin`
- `max_size` (_int_) — максимальное число подключений в пуле. Значение
  не может быть меньше 1
- `enable_discovery` (_bool_) — признак автоматического обнаружения
  узлов кластера Picodata. При значении `True` драйвер будет искать
  доступные узлы кластера, при `False` — использовать только указанный в
  `dsn` узел
- `forbidden_tiers` (_str, optional_) — тиры, к узлам которых пул не
  открывает соединения, через запятую (например, `"arbiter,readonly"`).
  По умолчанию разрешены все тиры
- `instance_role` (_str, optional_) — роль инстансов в репликасете, к
  которым пул открывает соединения: `any` (по умолчанию), `leader` или
  `replica`. Для `replica` автоматическая маршрутизация запросов по
  шардам отключена, так как она выполняется на лидерах
- `instance_ejection_failure_threshold` (_int, optional_) — число ошибок
  соединения у одного инстанса за `instance_ejection_failure_window`,
  после которого инстанс исключается из выборки пула
- `instance_ejection_failure_window` (_float, optional_) — промежуток
  времени в секундах, за который считаются ошибки соединения
- `instance_ejection_duration` (_float, optional_) — время в секундах,
  на которое инстанс исключается из выборки пула
- `connect_kwargs` — дополнительные параметры подключения в формате
  `ключ = значение`

Параметры `instance_ejection_*` работают только вместе: исключение
инстансов включается, если заданы все три.

Пример использования параметров:

```python
def random_strategy(connections):
    import random
    return random.choice(connections)

>>> pool = Pool(
...     dsn="postgresql://admin:pass@localhost:5432",
...     balance_strategy=random_strategy,
...     max_size=10,
...     enable_discovery=True
... )
```
