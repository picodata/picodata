# CREATE TABLE

[DDL](ddl.md)-команда `CREATE TABLE` используется для создания новой
шардированной или глобальной таблицы.

## Синтаксис {: #syntax }

![Create table](../../images/ebnf/create_table.svg)

### Тип колонки {: #unrestricted_type }

??? note "Диаграмма"
    ![Column type](../../images/ebnf/unrestricted_type.svg)

## Параметры {: #params }

* **TABLE** — имя таблицы. Соответствует правилам имен для всех [объектов](object.md)
  в кластере

* **UNLOGGED** — обозначить шардированную таблицу как нежурналируемую.
  Обновления такой таблицы не будут записываться в [журнал упреждающей
  записи](../../overview/glossary.md#wal). Если доступность мастера
  репликасета, на котором хранится нежурналируемая таблица, теряется
  (например, при перезапуске соответствующего инстанса), то данные
  таблицы будут утеряны. Нежурналируемые таблицы не реплицируются, и
  могут быть созданы только на [движке хранения
  данных](../../overview/glossary.md#db_engine) `memtx`. Достоинством
  нежурналируемых таблиц является более быстрое исполнение
  [DML](dml.md)-запросов

* **IF NOT EXISTS** — позволяет избежать ошибки в случае, если такая
  таблица в кластере уже есть

* **PRIMARY KEY** — первичный ключ. Обеспечивает уникальность и сортировку данных только
  в рамках одного экземпляра кластера. Глобальную уникальность записи он не дает.
  Поддерживается специальный синтаксис с указанием первой колонкой системной колонки
  [bucket_id](../../architecture/distributed_sql.md#).
  В этом случае системная колонка добавляется в первичный ключ в префикс, а отдельный [служебный
  индекс](../../overview/glossary.md#auto_index) `bucket_id` не создается.
  Синтаксис с `bucket_id` поддерживается только для шардированных таблиц.

    Для каждой колонки первичного ключа можно указать порядок сортировки:
    `ASC` (по возрастанию) или `DESC` (по убыванию). Если порядок не
    указан, используется `ASC`. Порядок определяет направление
    соответствующей части первичного индекса. Его можно задать как в
    списке колонок (`PRIMARY KEY (a DESC, b ASC)`), так и после встроенного
    ограничения (`id INTEGER PRIMARY KEY DESC`). Для виртуальной колонки
    `bucket_id` порядок задается тем же способом.

* **DISTRIBUTED GLOBALLY** — глобальное распределение таблицы. В результате данные в
  таблице идентичны на всех экземплярах кластера и синхронизируются через Raft-журнал.
  Поддерживается только для движка хранения данных `memtx`

* **DISTRIBUTED BY** — шардирование таблицы по набору колонок. В
  результате каждый экземпляр содержит только часть данных в таблице.
  Шардирование таблицы задается один раз при ее создании и в дальнейшем
  не может быть изменено

* **IN TIER** — имя [тира](../../overview/glossary.md#tier),
в котором будет создана шардированная таблица.
Если параметр не задан, будет использован тир, для которого задано
значение `is_default=true` в [системной таблице](../../architecture/system_tables.md#_pico_tier) `_pico_tier`.

* **MEMTX** — движок хранения данных в памяти

* **VINYL** — дисковый движок хранения данных, использующий LSM-деревья (Log Structured
  Merge Tree)

* **BLOOM_FPR** (`vinyl`) — вероятность ложноположительного срабатывания фильтра Блума
* **RUN_SIZE_RATIO** (`vinyl`) — соотношение между размерами разных уровней в LSM-дереве
* **PAGE_SIZE** (`vinyl`) — размер страницы в байтах, используемой для операций чтения и записи на диск
* **RANGE_SIZE** (`vinyl`) — максимальный размер LSM-поддерева по умолчанию в байтах
* **RUN_COUNT_PER_LEVEL** (`vinyl`) — максимальное количество файлов на уровне в LSM-дереве
* **COMPRESSION_LEVEL** (`vinyl`) — уровень сжатия данных в индексе.
  Применяется Zstd со шкалой уровней в диапазоне от `-7` до `22`. По
  умолчанию используется уровень сжатия `3`. Значение `0` является
  служебным и означает "использовать сжатие по умолчанию"

## Общие опции и параметры {: #common_options }

Для данной команды доступны следующие общие опции и параметры SQL:

* [TIMEOUT](common_options.md#timeout)
* [WAIT APPLIED](common_options.md#wait_applied)

## Требуемые привилегии {: #required_privileges }

Данная команда требует привилегии `CREATE TABLE`.

См. также:

- [Управление доступом — Таблица привилегий](../../admin/access_control.md#privileges_table)

## Примеры {: #examples }

```sql title="Минимально возможная команда"
CREATE TABLE warehouse (
    id INTEGER PRIMARY KEY);
```

!!! note "Примечание"
    Если параметр `DISTRIBUTED` не указан, то по умолчанию таблица будет шардирована по колонкам первичного ключа.

```sql title="Создание таблицы с использованием движка хранения <code>memtx</code>"
CREATE TABLE warehouse (
    id INTEGER NOT NULL,
    item TEXT NOT NULL,
    type TEXT NOT NULL,
    PRIMARY KEY (id))
USING memtx DISTRIBUTED BY (id)
OPTION (TIMEOUT = 3.0);
```

```sql title="Создание таблицы с ограничением PRIMARY KEY в определении колонки"
CREATE TABLE warehouse (
    id INTEGER PRIMARY KEY DESC,
    item TEXT NOT NULL,
    type TEXT NOT NULL)
USING memtx DISTRIBUTED BY (id)
OPTION (TIMEOUT = 3.0);
```

```sql title="Создание таблицы с составным первичным ключом"
CREATE TABLE warehouse (
    id INTEGER NOT NULL,
    item TEXT NOT NULL,
    type TEXT NOT NULL,
    PRIMARY KEY (id DESC, item ASC))
USING memtx DISTRIBUTED BY (id)
OPTION (TIMEOUT = 3.0);
```

```sql title="Создание таблицы с шардированием в тире <i>default</i>"
CREATE TABLE warehouse (
    id INTEGER PRIMARY KEY,
    item TEXT NOT NULL,
    type TEXT NOT NULL)
USING memtx DISTRIBUTED BY (id)
IN TIER "default"
OPTION (TIMEOUT = 3.0);
```

```sql title="Создание таблицы с колонками-массивами"
CREATE TABLE measurements (
    id INTEGER PRIMARY KEY,
    samples DOUBLE ARRAY,
    tags TEXT[]);
```
!!! note "Примечание"
    Тип колонки-[массива](../sql_types.md#array) поддерживает следующие эквивалентные формы записи:
    `T ARRAY`, `T ARRAY[N]`, `T[]`, `T[N]`, `T[][]`, `T[N][M]`. Длина массива и размерность
    игнорируются и используются только для документирования.
