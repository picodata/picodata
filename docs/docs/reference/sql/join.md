# Соединение таблиц {: #join }

Соединение (`JOIN`) используется при SELECT-запросах с целью получения данных
из двух или более таблиц. Данный параметр позволяет соединять колонки таблиц
по заданному условию (оператор `ON`) и тем самым создавать новую
результирующую таблицу из указанных столбцов изначальных таблиц.
Соединение таблиц производится с использованием перекрестного (декартова)
произведения их кортежей (строк).

См. также:

- [SELECT](select.md)

## Расположение таблиц {: #join_tables }

Запрос с соединением всегда подразумевает наличие _внешней_ таблицы, а
также одной или нескольких _внутренних_ таблиц. Внешняя таблица
находится слева от параметра `JOIN`, а внутренние — справа.

Соединение таблиц всегда производится последовательно, в порядке,
указанном в запросе:

```sql
"table1" JOIN "table2" JOIN "table3" -> ("table1" JOIN "table2") JOIN "table3"
```

## Типы соединения {: #join_types }

Picodata поддерживает три типа соединения: `INNER JOIN`, `LEFT JOIN` и
`CROSS JOIN`.

### INNER JOIN {: #inner_join }

`INNER JOIN` — внутреннее соединение. Используется по умолчанию в тех
случаях, когда в запросе указан параметр `JOIN` без уточнения.

![INNER JOIN](../../images/inner_join.svg)

Данный тип означает, что к колонкам каждого кортежа из внутренней
(правой) части запроса присоединяются только колонки тех кортежей
внешней (левой) части, которые удовлетворяют условию соединения `ON`.
Если во внешней части не нашлось подходящего кортежа, то внутренний
кортеж не попадает в результат.

### LEFT JOIN {: #left_join }

`LEFT JOIN` / `LEFT OUTER JOIN`— внешнее левое соединение.

![LEFT JOIN](../../images/left_join.svg)

Данный тип означает, что к колонкам каждого кортежа из внешней (левой)
части запроса присоединяются только колонки тех кортежей внутренней
(правой) части, которые удовлетворяют условию соединения `ON`. Если во
внутренней части не нашлось подходящего кортежа, то вместо значений
его колонок будет подставлен `NULL`.

### CROSS JOIN {: #cross_join }

`CROSS JOIN` — перекрестное соединение. Каждый кортеж внешней (левой)
части запроса соединяется с каждым кортежем внутренней (правой) части.
Условие соединения `ON` не указывается: `a CROSS JOIN b` равносильно
`a INNER JOIN b ON TRUE`, как в PostgreSQL.

```sql
SELECT a.name, b.stock
FROM items a
CROSS JOIN items b
WHERE a.id = 1 AND b.id < 4
ORDER BY 2;
```

Результат:

```shell
+--------+-------+
| name   | stock |
+================+
| bricks | 177   |
|--------+-------|
| bricks | 998   |
|--------+-------|
| bricks | 1123  |
+--------+-------+
(3 rows)
```

## Табличные функции {: #table_functions }

Справа от `JOIN` может стоять табличная функция
([GENERATE_SERIES](generate_series.md), [UNNEST](unnest.md)). Ее аргументы
могут ссылаться на колонки источников слева, и тогда функция вычисляется
для каждой строки левой части, как функция с `LATERAL` в PostgreSQL.

## Условия соединения {: #join_condition }

Условие соединения позволяет сопоставить строки разных таблиц и является
обязательным для запросов с `INNER JOIN` и `LEFT JOIN`. Условие следует после
ключевого слова `ON` и, в большинстве случаев, соответствует одному из
следующих типов:

- равенство колонок (`items.id = orders.id`)
- математическое выражение (`items.id > 2`)
- литерал (`TRUE` / `FALSE`)

Любое соединение с JOIN является декартовым произведением кортежей из
внешней и внутренней таблицы с фильтрацией по условию соединения.
Поэтому результирующая таблица может быть как максимально возможного
размера (например, при условии `ON TRUE` будут взаимно перемножены _все_
кортежи), так и некоторого меньшего размера, в зависимости от заданного
условия.

См. также:

- [Выражение (expression)](select.md#expression)

## Примеры запросов {: #join_examples }

Разница между левым и внутренним соединением проявляется в случаях,
когда для части кортежей внешней таблицы отсутствуют подходящие под
условие соединения кортежи из внутренней таблицы. При внутреннем
соединении они будут отфильтрованы, при левом внешнем — оставлены, но на
месте отсутствующих значений будет `nil`.

Покажем это на примере соединения по равенству колонок для таблиц
`items` и `orders`.

??? example "Подготовка тестового окружения"
    Примеры использования команд включают в себя запросы к [тестовым
    таблицам](../legend.md).

Пример левого соединения:

```sql
SELECT items.name, items.stock, orders.amount
FROM items
LEFT JOIN orders
ON items.name = orders.item;
```

Результат:

```shell
+------------+-------------+---------------+
| ITEMS.NAME | ITEMS.STOCK | ORDERS.AMOUNT |
+==========================================+
| "bricks"   | 1123        | nil           |
|------------+-------------+---------------|
| "panels"   | 998         | nil           |
|------------+-------------+---------------|
| "piles"    | 177         | nil           |
|------------+-------------+---------------|
| "bars"     | 90211       | 100           |
|------------+-------------+---------------|
| "blocks"   | 16          | 20000         |
+------------+-------------+---------------+
(5 rows)
```

Пример внутреннего соединения:

```sql
SELECT items.name, items.stock, orders.amount
FROM items
INNER JOIN orders
ON items.name = orders.item;
```

Результат:

```shell
+------------+-------------+---------------+
| ITEMS.NAME | ITEMS.STOCK | ORDERS.AMOUNT |
+==========================================+
| "bars"     | 90211       | 100           |
|------------+-------------+---------------|
| "blocks"   | 16          | 20000         |
+------------+-------------+---------------+
(2 rows)
```

## Множественные соединения {: #multiple_joins }

Соединять можно не только две, но и большее число таблиц. В запросе с
несколькими соединениями могут быть использованы разные комбинации
левого и внутреннего соединения.

Сделаем соединение трех таблиц с тем, чтобы получить список всех позиций
на складе с указанием их типа и остатков независимо от того,
заказывались для них дополнительные поставки или нет.

![MULTIPLE JOINS](../../images/multiple_joins.svg)

Запрос:

```sql
SELECT warehouse.item, warehouse.type, items.stock, orders.amount
FROM warehouse
INNER JOIN items
ON warehouse.id = items.id
LEFT JOIN orders
ON items.name = orders.item;
```

Результат:

```shell
+----------------+----------------+-------------+---------------+
| WAREHOUSE.ITEM | WAREHOUSE.TYPE | ITEMS.STOCK | ORDERS.AMOUNT |
+===============================================================+
| "bricks"       | "heavy"        | 1123        | nil           |
|----------------+----------------+-------------+---------------|
| "bars"         | "light"        | 998         | nil           |
|----------------+----------------+-------------+---------------|
| "blocks"       | "heavy"        | 177         | nil           |
|----------------+----------------+-------------+---------------|
| "piles"        | "light"        | 90211       | 100           |
|----------------+----------------+-------------+---------------|
| "panels"       | "light"        | 16          | 20000         |
+----------------+----------------+-------------+---------------+
(5 rows)
```

## Перемещение данных {: #join_motions }

При выполнении распределенного запроса, соединение таблиц может
сопровождаться полным или частичным перемещением данных, либо не
требовать перемещения данных совсем. Критерием здесь выступает условие
соединения (`ON`).

При необходимости перемещения данных, в план выполнения запроса перед
сканированием внутренней таблицы добавляется motion-узел, который
обеспечивает перекачку недостающих данных на бакеты, содержащие данные
внешней таблицы.

См. также:

- [EXPLAIN и варианты перемещения данных](explain_facets/logical.md#data_motion_types)

### Отсутствие перемещения {: #no_motion }

Перемещение данных не происходит, если в условии соединения использовано
равенство колонок, которые входят в ключи распределения соответствующих
таблиц.

К примеру, в условии соединения указано `ON "items"."id" =
"orders"."id"`, и таблицы "items" и "orders" обе распределены по
своим колонкам "id":

```sql
EXPLAIN (LOGICAL)
SELECT items.name, items.stock, orders.amount
FROM items
INNER JOIN orders
ON items.id = orders.id;
```

```
projection (items.name::text -> name, items.stock::int -> stock, orders.amount::int -> amount)
  join on (items.id::int = orders.id::int)
    scan items
    scan orders
```

### Частичное перемещение {: #segment_motion }

Частичное перемещение означает, что недостающая часть внутренней таблицы
должна быть скопирована на узлы, содержащие данные внешней таблицы.

К примеру, в условии соединения указано `ON "items"."id" =
"orders"."id"`, но таблица "items" распределена по колонке "id", а
"orders" — по какой-то другой колонке:

```sql
EXPLAIN (LOGICAL) SELECT id, item FROM orders
JOIN
(SELECT nmbr, product FROM deliveries) AS new_table
ON orders.id = new_table.nmbr;
```

```sql
projection (orders.id::int -> id, orders.item::text -> item)
  join on (orders.id::int = new_table.nmbr::int)
    scan orders
    motion [policy: segment([ref(nmbr)]), program: ReshardIfNeeded]
      scan new_table
        projection (deliveries.nmbr::int -> nmbr, deliveries.product::text -> product)
          scan deliveries
```

### Полное перемещение {: #full_motion }

Полное перемещение означает, что вся внутренняя таблица
должна быть скопирована на узлы, содержащие данные внешней таблицы.

Такая ситуация возникает, если в условии соединения указана колонка
внешней таблицы, не входящая в ее ключ распределения.

таким примером может служить равенство `items.name` = `orders.item` при
том, что обе таблицы распределены только по `id`:

```sql
EXPLAIN (LOGICAL) SELECT items.name, items.stock, orders.amount
FROM items
INNER JOIN orders
ON items.name = orders.item;
```

```sql
projection (items.name::text -> name, items.stock::int -> stock, orders.amount::int -> amount)
  join on (items.name::text = orders.item::text)
    scan items
    motion [policy: full, program: ReshardIfNeeded]
      projection (orders.id::int -> id, orders.bucket_id::int -> bucket_id, orders.item::text -> item, orders.amount::int -> amount, orders.since::datetime -> since)
        scan orders
```

Также, при использовании математических выражений или литералов, перемещение всегда будет полным:

```sql
EXPLAIN (LOGICAL) SELECT items.name, items.stock, orders.amount
FROM items
INNER JOIN orders
ON items.id > 2;
```

```sql
projection (items.name::text -> name, items.stock::int -> stock, orders.amount::int -> amount)
  join on (items.id::int > 2::int)
    scan items
    motion [policy: full, program: ReshardIfNeeded]
      projection (orders.id::int -> id, orders.bucket_id::int -> bucket_id, orders.item::text -> item, orders.amount::int -> amount, orders.since::datetime -> since)
        scan orders
```

```sql
EXPLAIN (LOGICAL) SELECT items.name, items.stock, orders.amount
FROM items
INNER JOIN orders
ON TRUE;
```

```sql
projection (items.name::text -> name, items.stock::int -> stock, orders.amount::int -> amount)
  join on (true::bool)
    scan items
    motion [policy: full, program: ReshardIfNeeded]
      projection (orders.id::int -> id, orders.bucket_id::int -> bucket_id, orders.item::text -> item, orders.amount::int -> amount, orders.since::datetime -> since)
        scan orders
```

### Ограничение числа таблиц {: #join_table_limit }

Узел хранения допускает не больше 64 таблиц в одном соединении.
Подзапросы и [CTE](with.md) во входах соединения подставляются в него
вместе со своими таблицами. Одной таблицей считаются:

- подзапрос или CTE с агрегатными функциями, `GROUP BY`, `HAVING`,
  `DISTINCT`, оконными функциями, `LIMIT` или операциями над
  множествами (`UNION`, `EXCEPT` и т. п.);
- правый вход `LEFT JOIN`;
- вход, перемещенный узлом `motion`.

Если соединение включало бы больше 64 таблиц, планировщик добавляет
полное перемещение для внутреннего входа, а если 64 таблицы уже
содержит внешний вход — для обоих входов. Такое соединение выполняется
в несколько стадий.
