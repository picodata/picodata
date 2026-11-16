# Примеры топологии кластера

Данная статья продолжает [обзор сценариев использования
Picodata](../overview/use_cases.md) и более подробно рассказывает о
выборе топологии кластера СУБД с точки зрения катастрофоустойчивого
развёртывания и обеспечения доступности.

Ниже рассмотрены три конфигурации для разных требований к доступности:

- защита от отказа сервера
- размещение данных в двух датацентрах с арбитрами в трёх локациях
- размещение данных в трёх датацентрах.

Для каждой конфигурации показаны файл настроек Picodata, инвентарный
файл и плейбук Ansible, а также файл значений Helm Chart.

## Выбор конфигурации {: #choose_topology }

Рассмотрим три минимальных варианта конфигурации с точки зрения использования одного или нескольких датацентров:

| Вариант                                     | Инстансы с данными (can_vote=false) | Репликасеты с данными и фактор репликации | Голосующие узлы Raft (can_vote=true)        | Расчётный отказ                                                                 |
|---------------------------------------------|-------------------------------------|-------------------------------------------|---------------------------------------------|---------------------------------------------------------------------------------|
| [Один датацентр](#one_dc)                   | 3, по одному на сервер              | 1 × RF=3                                  | 3 арбитра на разных серверах                | Один сервер                                                                     |
| [Два датацентра и арбитры](#two_dc_arbiter) | 4, по два в каждом основном ДЦ      | 2 × RF=2                                  | 3 арбитра, размещение 1+1+1 в трёх локациях | Любой один ДЦ |
| [Три датацентра](#three_dc)                 | 6, по два в каждом ДЦ          | 2 × RF=3                                  | 3 арбитра, размещение 1+1+1                 | Любой один ДЦ                                                                   |

Во всех примерах голосуют только инстансы отдельного тира `arbiter`
с `can_vote: true`. В нём три репликасета с `RF=1`, то есть три инстанса.
Тир `default` хранит шардированные данные и имеет `can_vote: false`;
его инстансы не участвуют в формировании кворума Raft.

Указано поведение после завершения первоначального формирования
кластера. При отказе возможна пауза на обнаружение недоступных инстансов
и переключение лидеров. Для продолжения работы нужны также доступные
клиентские подключения, сеть и достаточные ресурсы на оставшихся
серверах.

### Оценка отказоустойчивости {: #replication_and_quorum }

[Репликасет](../overview/glossary.md#replicaset) тира с данными хранит одну
часть шардированных данных; его инстансы содержат копии этой части.
[Фактор репликации](../reference/config.md#cluster_tier_tier_replication_factor)
`RF` определяет количество копий. Добавление репликасетов увеличивает
ёмкость и производительность такого тира: Picodata перераспределяет между ними
[бакеты](../overview/glossary.md#bucket). Таким образом, репликация обеспечивает
избыточность, а [шардирование](../overview/description.md#sharding) —
горизонтальное масштабирование.

Для оценки отказоустойчивости нужно независимо проверить два условия:

- **Кворум Raft для всего кластера.** Он нужен для изменения топологии,
  схемы и глобальных таблиц. При `N` голосующих инстансах кворум равен
  `floor(max(RF,N)/2) + 1`. Из трёх голосующих инстансов нужны два, из пяти — три.
  Право участвовать в голосовании задаёт параметр тира
  [`can_vote`](../reference/config.md#cluster_tier_tier_can_vote).
  При 1 или 2 подходящих инстансах голосуют все, при 3–4 — три,
  при 5 и более — пять. Остальные узлы получают журнал как `learner`.
- **Доступность каждого репликасета с данными.** В синхронном режиме
  запись требует `floor(max(RF,N)/2) + 1` подтверждений именно внутри этого
  репликасета. При `RF=3` достаточно двух копий, при `RF=2` нужны обе.
  В асинхронном режиме подтверждение клиенту не означает, что изменение
  уже дошло до другой реплики; при аварии мастера последние изменения
  могут быть потеряны.

Автоматическая замена голосующих узлов сама требует действующего кворума
Raft. Если большинство уже потеряно, наличие неголосующих инстансов
не позволяет автоматически восстановить кворум.

См. также:

- [Raft и отказоустойчивость](../architecture/raft_failover.md)
- [Синхронная репликация](../basics/sync_replication.md)
- [Управление топологией](../architecture/topology_management.md)

### Домены отказа {: #failure_domains }

Параметр [`instance.failure_domain`](../reference/config.md#instance_failure_domain)
описывает общее оборудование или локацию инстансов. Picodata не включает
инстансы в автоматически формируемый репликасет, если у них совпадает
хотя бы одна пара «ключ — значение» домена отказа.

Внутри одного ДЦ указывайте независимые стойки и серверы. Общий компонент
`DC: DC1` у всех инстансов запретит объединить их в репликасет.
В геораспределённой конфигурации, напротив, общий компонент датацентра
позволяет разнести копии данных между ДЦ. Названия серверов и стоек
должны быть уникальны в пределах кластера.

См. также:

- [Репликация и зоны доступности](../tutorial/deploy.md#failure_domains)

## Понятие арбитра {: #arbiter }

Арбитр — инстанс Picodata, выделенный для участия в консенсусе Raft.
Это назначение узла, а не отдельный тип процесса или специальное имя тира.
Для арбитров создают отдельный тир с `can_vote: true`, `replication_factor: 1`
и `bucket_count: 0`. В этом тире не размещают шардированные данные
и сервисы прикладных плагинов. Всем тирам с данными задают
`can_vote: false`: в кворуме Raft участвуют только инстансы тира-арбитра.

В тире-арбитре следует держать несколько инстансов — обычно три или пять.
При `RF=1` каждый из них образует отдельный репликасет. Три арбитра
сохраняют кворум при отказе одного, пять — при отказе двух.
Единственный арбитр становится единственным голосующим узлом:
его потеря лишает кластер кворума, даже если все инстансы с данными
остаются доступны.

Выражение «арбитр не хранит данные» относится только к шардированным
таблицам. Арбитр хранит журнал Raft, системные и глобальные таблицы,
поэтому ему тоже нужны постоянный диск, память и надёжная сеть.
Он может стать Raft-лидером. Параметр `replication_factor: 1` у его тира
не отключает репликацию глобального состояния через Raft.

Арбитры нужно размещать в независимых доменах отказа. В одном ДЦ это
разные серверы, желательно в разных стойках. В геораспределённой схеме
три арбитра размещают по одному в каждой из трёх локаций; пять можно
распределить как 2+2+1.
Если все арбитры находятся в одной локации,
её потеря лишит кластер кворума.

В примере с двумя ДЦ с данными по одному арбитру находится в каждом
основном ДЦ, третий — в независимой локации с сетевыми связями с обоими ДЦ.
После потери любой одной локации или одного арбитра остаются два голоса
из трёх. Можно менять топологию, исключать потерянные инстансы и добавлять
новые. При разделении сети изменения через Raft может подтвердить только
часть кластера, собравшая большинство арбитров.

!!! note "Сохранность данных при использовании арбитра"
    Арбитр не подтверждает синхронные записи за отсутствующую реплику
    шардированных данных. При `RF=2` и синхронной репликации потеря одного
    ДЦ остановит запись в соответствующие репликасеты, даже если Raft
    сохраняет кворум. Для сохранения подтверждённых записей и продолжения
    записи после потери любого ДЦ используйте три копии данных в трёх ДЦ
    и синхронную репликацию.

См. также

- [Использование тиров для повышения отказоустойчивости](../architecture/raft_failover.md#tier_based_failover)

## Примеры развёртывания {: #preparation }

Примеры рассчитаны на новое развёртывание Picodata 26.2.1 или более новой
совместимой версии. Тиры, фактор и режим репликации задаются до первого
запуска: переключить готовый кластер между этими вариантами простой
заменой конфигурации нельзя. IP-адреса, размеры дисков и объёмы памяти
приведены для примера; подберите их по [рекомендациям по ресурсам](sizing.md).

### Шаблон роли для Ansible {: #ansible_template }

Используйте [инструкцию по Ansible](deploy_ansible.md) для подготовки
серверов и SSH-доступа. В примерах ниже используется официальная роль
с шаблоном `templates/instance-conf-26.j2`, поддерживающим
`replication_mode`. Для воспроизводимости можно установить проверенную
ревизию роли:

???+ example "requirements.yml"
    ```yaml
    roles:
      - name: picodata.picodata_ansible
    ```

```shell
ansible-galaxy role install -fr requirements.yml
mkdir -p hosts/group_vars playbooks
ansible-vault create vault.yml
```

В `vault.yml` задайте `admin_password` и `service_password` с паролями
для администратора и межузлового взаимодействия. Плейбуки ниже загружают
этот файл. Общие переменные для всех трёх вариантов сохраните рядом
с инвентарными файлами:

???+ example "hosts/group_vars/all.yml"
    ```yaml
    listen_address: '{{ ansible_host }}'
    pg_address: '{{ listen_address }}'
    first_bin_port: 13301
    first_http_port: 18001
    first_pg_port: 15001
    ```

Роль выбирает серверы тира по `host_group` и `tiers.<имя>.host_groups`.
Группы инвентарного файла описывают домены отказа: в первом варианте это
стойки, во втором и третьем — датацентры. Не добавляйте технические группы
для тиров в дерево инвентарного файла: для этого служит переменная
`host_group`. Роль использует список групп хоста при формировании домена
отказа (`G`) и имя хоста для его серверного компонента (`H`).

Для каждого варианта используется один и тот же шаблон роли, наполненный
соответствующим словарём `tiers`. Ниже показан его фрагмент, отвечающий
за топологию; настройки портов, TLS, каталогов и служб остаются в полном
шаблоне установленной роли. Заменять файл роли этим фрагментом не нужно.

???+ example "templates/instance-conf-26.j2 — фрагмент для всех трёх вариантов"
    ```jinja
    cluster:
      name: '{{ cluster_name }}'
      default_bucket_count: {{ default_bucket_count }}
      tier:
    {% for name, params in tiers.items() %}
        {{ name }}:
          replication_factor: {{ params.replication_factor | default(1) }}
          can_vote: {{ params.can_vote | default(true) | to_json }}
          bucket_count: {{ params.bucket_count | default(default_bucket_count) }}
          replication_mode: {{ params.replication_mode | default('async') }}
    {% endfor %}
    instance:
      tier: '{{ tier.key }}'
      peer: {{ peer_list }}
      failure_domain: { {{ fd }} }
    ```

В каждой конфигурации ниже приведён пример результата для первого сервера.
При ручном развёртывании перенесите одинаковый раздел `cluster` на все
инстансы, а `instance` заполните для каждого сервера отдельно. Ansible
генерирует эти настройки и имена инстансов самостоятельно.

### Использование Kubernetes Operator {: #helm_preparation }

Установите [Kubernetes Operator через Helm](deploy_kubernetes.md#helm_operator)
и создайте [Secret с паролем администратора](deploy_kubernetes.md#secret)
`picodata-admin-secret` в namespace `picodata`. Далее используются файлы
значений чарта `picodata/picodata-cluster` версии `0.1.0` и поля
`PicoclusterDB` из оператора `v0.14.2`.

Примеры предполагают один Kubernetes-кластер, охватывающий нужные зоны,
с доступными между ними сетью подов и DNS. Для переживания аварии ДЦ
отказоустойчивость нужна также управляющим узлам Kubernetes и хранилищу.
На worker-узлах должны быть корректные метки `topology.kubernetes.io/zone`
со значениями `dc1`, `dc2`, `dc3`; разные имена зон должны соответствовать
реально независимым локациям. PVC должны создаваться в зоне своего пода,
например через подходящий StorageClass с `WaitForFirstConsumer`.

Оператор создаёт StatefulSet для каждого репликасета и запрещает размещать
его реплики на одном worker-узле. Для нескольких ДЦ ниже дополнительно
заданы [ограничения распределения подов](https://kubernetes.io/docs/concepts/scheduling-eviction/topology-spread-constraints/):
`matchLabelKeys: [picodata.io/replicaset]` применяет правило отдельно
к каждому репликасету с данными, `minDomains` задаёт число зон, а `DoNotSchedule`
оставляет под ожидающим, если требуемое размещение невозможно.
Нужен Kubernetes 1.30+ с включённой поддержкой `matchLabelKeys`.

В указанной версии CRD нет полей `tiers[].bucketCount` и
`tiers[].replicationMode`. Поэтому эти параметры задаются через
[`PICODATA_CONFIG_PARAMETERS`](../reference/cli.md#run_config_parameter)
в `tiers[].env`. Передаётся полный словарь `cluster.tier`, одинаковый
для всех подов, включая поды арбитров. Это дополняет конфигурацию, которую
генерирует оператор, до первого запуска Picodata.

## Один датацентр: защита от отказа сервера {: #one_dc }

Вариант подходит для сервиса, которому нужна устойчивость к отказу одного
сервера, но не всего ДЦ. Три инстанса тира `default` образуют один
репликасет с синхронной репликацией. Разместите их на разных серверах,
желательно в независимых стойках. Ещё три инстанса образуют тир `arbiter`
с тремя репликасетами по одному инстансу.

| Стойка | Сервер с данными | Сервер тира `arbiter` |
|--------|-----------------|----------------------|
| `RACK1` | `srv-1` — `192.168.10.11` | `arb-1` — `192.168.10.21` |
| `RACK2` | `srv-2` — `192.168.10.12` | `arb-2` — `192.168.10.22` |
| `RACK3` | `srv-3` — `192.168.10.13` | `arb-3` — `192.168.10.23` |

В Raft голосуют только три арбитра. После отказа одного сервера или одной
из указанных стоек сохраняются оба кворума: не менее двух голосов Raft
и двух копий данных. Потеря двух арбитров лишает кластер кворума Raft,
а потеря двух копий данных останавливает синхронную запись.
Потеря всего ДЦ останавливает кластер.

### Конфигурация Picodata {: #one_dc_config }

???+ example "picodata.yaml на srv-1"
    ```yaml
    cluster:
      name: one-dc
      tier:
        default:
          replication_factor: 3
          replication_mode: sync
          can_vote: false
          bucket_count: 3000
        arbiter:
          replication_factor: 1
          replication_mode: async
          can_vote: true
          bucket_count: 0
    instance:
      name: srv-1
      tier: default
      instance_dir: /var/lib/picodata/one-dc/srv-1
      peer: [192.168.10.21:13301, 192.168.10.22:13301, 192.168.10.23:13301]
      failure_domain: {RACK: RACK1, HOST: srv-1}
      iproto:
        listen: 0.0.0.0:13301
        advertise: 192.168.10.11:13301
      pgproto:
        listen: 0.0.0.0:15001
      http:
        listen: 0.0.0.0:18001
    ```

Для каждого арбитра используйте тот же раздел `cluster` и `tier: arbiter`
в разделе `instance`. Задайте его имя, адрес, отдельный `instance_dir`
и домен отказа из таблицы; например, для `arb-1` —
`failure_domain: {RACK: RACK1, HOST: arb-1}`.

### Ansible {: #one_dc_ansible }

Словарь `tiers` подставляется в [общий шаблон роли](#ansible_template).
Для `default` по формуле `1 × 3 / 3 = 1` роль запустит один инстанс
на каждом сервере с данными, для `arbiter` — `3 × 1 / 3 = 1`
на каждом сервере арбитров. Переменная `host_group` разделяет эти серверы.

???+ example "hosts/one-dc.yml"
    ```yaml
    all:
      vars:
        cluster_name: one-dc
        tiers:
          default:
            replicaset_count: 1
            replication_factor: 3
            replication_mode: sync
            can_vote: false
            host_groups: [STORAGES]
            config:
              memtx:
                memory: 512M
          arbiter:
            replicaset_count: 3
            replication_factor: 1
            can_vote: true
            bucket_count: 0
            host_groups: [ARBITERS]
            config:
              memtx:
                memory: 128M
    RACK1:
      hosts:
        srv-1:
          ansible_host: 192.168.10.11
          host_group: STORAGES
        arb-1:
          ansible_host: 192.168.10.21
          host_group: ARBITERS
    RACK2:
      hosts:
        srv-2:
          ansible_host: 192.168.10.12
          host_group: STORAGES
        arb-2:
          ansible_host: 192.168.10.22
          host_group: ARBITERS
    RACK3:
      hosts:
        srv-3:
          ansible_host: 192.168.10.13
          host_group: STORAGES
        arb-3:
          ansible_host: 192.168.10.23
          host_group: ARBITERS
    ```

???+ example "playbooks/one-dc.yml"
    ```yaml
    - name: Deploy Picodata in one datacenter
      hosts: all
      become: true
      vars_files:
        - ../vault.yml
      roles:
        - picodata.picodata_ansible
    ```

```shell
ansible-playbook -i hosts/one-dc.yml playbooks/one-dc.yml --ask-vault-pass
```

### Helm Chart {: #one_dc_helm }

Нужны минимум три worker-узла в зоне `dc1` с ресурсами для шести подов:
трёх с данными и трёх арбитров. Реплики данных разносит оператор,
а арбитры из разных репликасетов — явное правило `podAntiAffinity`
для всего тира `arbiter`. На одном worker-узле могут находиться под
с данными и арбитр. Для защиты от отказа стойки дополнительно разнесите
worker-узлы и поды по стойкам; правило по имени worker-узла само по себе
этого не обеспечивает.

???+ example "values-one-dc.yaml"
    ```yaml
    fullnameOverride: one-dc
    clusterName: one-dc
    image:
      tag: "26.2.1"
    adminPassword:
      create: false
      secretName: picodata-admin-secret
      key: password
    cluster:
      defaultBucketCount: 3000
    tiers:
      - name: default
        replicasets: 1
        replicationFactor: 3
        canVote: false
        storage:
          size: 10Gi
        memtx:
          memory: "512M"
        pg:
          enabled: true
        resources:
          requests:
            cpu: "1"
            memory: "1Gi"
        nodeSelector:
          topology.kubernetes.io/zone: dc1
        env: &topology
          - name: PICODATA_CONFIG_PARAMETERS
            value: >-
              cluster.tier={default: {replication_factor: 3, replication_mode: sync, can_vote: false, bucket_count: 3000}, arbiter: {replication_factor: 1, replication_mode: async, can_vote: true, bucket_count: 0}}
      - name: arbiter
        replicasets: 3
        replicationFactor: 1
        canVote: true
        storage:
          size: 2Gi
        memtx:
          memory: "128M"
        pg:
          enabled: false
        resources:
          requests:
            cpu: "1"
            memory: "512Mi"
        env: *topology
        nodeSelector:
          topology.kubernetes.io/zone: dc1
        affinity:
          podAntiAffinity:
            requiredDuringSchedulingIgnoredDuringExecution:
              - topologyKey: kubernetes.io/hostname
                labelSelector:
                  matchLabels:
                    app.kubernetes.io/name: arbiter-one-dc
    ```

```shell
helm install one-dc picodata/picodata-cluster --version 0.1.0 \
  -n picodata -f values-one-dc.yaml
```

Для масштабирования тира `default` добавляйте полные репликасеты
по три инстанса, сохраняя разделение их копий по серверам. Например, увеличение
`replicaset_count` в Ansible или `replicasets` в Helm с 1 до 2 даст
два репликасета и шесть инстансов с данными. В Ansible это два инстанса
на каждом из трёх серверов с данными: предварительно проверьте запас
ресурсов. Три арбитра продолжают обеспечивать кворум независимо
от числа инстансов тира `default`.

## Два датацентра с данными и арбитры в трёх локациях {: #two_dc_arbiter }

Вариант подходит, если шардированные данные можно хранить только в двух основных ДЦ,
а в третьей локации доступен небольшой сервер для одного из арбитров.
Ещё два арбитра находятся в основных ДЦ, по одному в каждом.
Здесь выбрана асинхронная репликация: у каждого из двух репликасетов
есть по одной копии в `DC1` и `DC2`.

| Локация | Серверы с данными | Сервер тира `arbiter` | Голоса Raft |
|---------|------------------|----------------------|-------------|
| `DC1` | `dc1-1` — `192.168.10.11`, `dc1-2` — `192.168.10.12` | `arb-1` — `192.168.10.21` | 1 |
| `DC2` | `dc2-1` — `192.168.20.11`, `dc2-2` — `192.168.20.12` | `arb-2` — `192.168.20.21` | 1 |
| `DC3` | Нет | `arb-3` — `192.168.30.21` | 1 |

На каждом сервере с данными работает один неголосующий инстанс `default`.
Три инстанса тира `arbiter` образуют три репликасета с `RF=1` и обеспечивают
все голоса Raft. При потере любой одной локации остаются два голоса
из трёх. При потере `DC1` или `DC2` в оставшемся основном ДЦ есть копия
каждого репликасета с данными, однако она может отставать от потерянного
мастера. Продолжение обслуживания зависит от завершения переключения
мастеров; сохранность всех ранее подтверждённых асинхронных записей
не гарантируется.

Это отличие от схемы с данными в трёх ДЦ принципиально: тир-арбитр сохраняет
управляемость, но не создаёт третью копию шардированных данных.
Резервное копирование также остаётся необходимым.

### Конфигурация Picodata {: #two_dc_config }

???+ example "picodata.yaml на dc1-1"
    ```yaml
    cluster:
      name: two-dc
      tier:
        default:
          replication_factor: 2
          replication_mode: async
          can_vote: false
          bucket_count: 3000
        arbiter:
          replication_factor: 1
          replication_mode: async
          can_vote: true
          bucket_count: 0
    instance:
      name: dc1-1
      tier: default
      instance_dir: /var/lib/picodata/two-dc/dc1-1
      peer: [192.168.10.21:13301, 192.168.20.21:13301, 192.168.30.21:13301]
      failure_domain: {DC: DC1, HOST: dc1-1}
      iproto:
        listen: 0.0.0.0:13301
        advertise: 192.168.10.11:13301
      pgproto:
        listen: 0.0.0.0:15001
      http:
        listen: 0.0.0.0:18001
    ```

Для каждого арбитра оставьте тот же раздел `cluster`, а в `instance`
укажите `tier: arbiter`, его имя и адрес из таблицы, отдельный `instance_dir`
и соответствующий домен отказа. Например, для `arb-3` это
`name: arb-3`, адрес `192.168.30.21` и `failure_domain: {DC: DC3, HOST: arb-3}`.
Все узлы должны знать оба тира, даже если на сервере запускается только один.

### Ansible {: #two_dc_ansible }

В [шаблон роли](#ansible_template) поступают оба тира. Для `default`
получается `2 × 2 / 4 = 1` инстанс на сервер, для `arbiter` —
`3 × 1 / 3 = 1`. Переменная `host_group` отделяет серверы арбитров от
серверов с данными, не меняя группировку по ДЦ.

???+ example "hosts/two-dc.yml"
    ```yaml
    all:
      vars:
        cluster_name: two-dc
        tiers:
          default:
            replicaset_count: 2
            replication_factor: 2
            replication_mode: async
            can_vote: false
            host_groups: [STORAGES]
            config:
              memtx:
                memory: 512M
          arbiter:
            replicaset_count: 3
            replication_factor: 1
            can_vote: true
            bucket_count: 0
            host_groups: [ARBITERS]
            config:
              memtx:
                memory: 128M
    DC1:
      hosts:
        dc1-1:
          ansible_host: 192.168.10.11
          host_group: STORAGES
        dc1-2:
          ansible_host: 192.168.10.12
          host_group: STORAGES
        arb-1:
          ansible_host: 192.168.10.21
          host_group: ARBITERS
    DC2:
      hosts:
        dc2-1:
          ansible_host: 192.168.20.11
          host_group: STORAGES
        dc2-2:
          ansible_host: 192.168.20.12
          host_group: STORAGES
        arb-2:
          ansible_host: 192.168.20.21
          host_group: ARBITERS
    DC3:
      hosts:
        arb-3:
          ansible_host: 192.168.30.21
          host_group: ARBITERS
    ```

???+ example "playbooks/two-dc.yml"
    ```yaml
    - name: Deploy Picodata with data in two datacenters and three arbiters
      hosts: all
      become: true
      vars_files:
        - ../vault.yml
      roles:
        - picodata.picodata_ansible
    ```

```shell
ansible-playbook -i hosts/two-dc.yml playbooks/two-dc.yml --ask-vault-pass
```

### Helm Chart {: #two_dc_helm }

Три пода тира `arbiter` распределены по одному между `dc1`, `dc2` и `dc3`;
поды с данными допускаются только в `dc1` и `dc2`. Для данных ограничение
распределения применяется к каждому из двух репликасетов: одна его копия
должна находиться в каждой основной зоне. Для арбитров оно применяется
ко всему тиру, поскольку каждый арбитр образует отдельный репликасет.
Одинаковый `cluster.tier` передан обоим тирам через YAML-якорь `&topology`.
Нужны по два worker-узла в основных зонах и ещё один в `dc3`, с ресурсами
для четырёх подов с данными и трёх арбитров.

???+ example "values-two-dc.yaml"
    ```yaml
    fullnameOverride: two-dc
    clusterName: two-dc
    image:
      tag: "26.2.1"
    adminPassword:
      create: false
      secretName: picodata-admin-secret
      key: password
    cluster:
      defaultBucketCount: 3000
    tiers:
      - name: default
        replicasets: 2
        replicationFactor: 2
        canVote: false
        storage:
          size: 10Gi
        memtx:
          memory: "512M"
        pg:
          enabled: true
        resources:
          requests:
            cpu: "1"
            memory: "1Gi"
        env: &topology
          - name: PICODATA_CONFIG_PARAMETERS
            value: >-
              cluster.tier={default: {replication_factor: 2, replication_mode: async, can_vote: false, bucket_count: 3000}, arbiter: {replication_factor: 1, replication_mode: async, can_vote: true, bucket_count: 0}}
        affinity:
          nodeAffinity:
            requiredDuringSchedulingIgnoredDuringExecution:
              nodeSelectorTerms:
                - matchExpressions:
                    - key: topology.kubernetes.io/zone
                      operator: In
                      values: [dc1, dc2]
          podAntiAffinity:
            requiredDuringSchedulingIgnoredDuringExecution:
              - topologyKey: kubernetes.io/hostname
                labelSelector:
                  matchLabels:
                    app.kubernetes.io/name: default-two-dc
        topologySpreadConstraints:
          - maxSkew: 1
            minDomains: 2
            topologyKey: topology.kubernetes.io/zone
            whenUnsatisfiable: DoNotSchedule
            labelSelector:
              matchLabels:
                app.kubernetes.io/name: default-two-dc
            matchLabelKeys: [picodata.io/replicaset]
      - name: arbiter
        replicasets: 3
        replicationFactor: 1
        canVote: true
        storage:
          size: 2Gi
        memtx:
          memory: "128M"
        pg:
          enabled: false
        resources:
          requests:
            cpu: "1"
            memory: "512Mi"
        env: *topology
        affinity:
          nodeAffinity:
            requiredDuringSchedulingIgnoredDuringExecution:
              nodeSelectorTerms:
                - matchExpressions:
                    - key: topology.kubernetes.io/zone
                      operator: In
                      values: [dc1, dc2, dc3]
          podAntiAffinity:
            requiredDuringSchedulingIgnoredDuringExecution:
              - topologyKey: kubernetes.io/hostname
                labelSelector:
                  matchLabels:
                    app.kubernetes.io/name: arbiter-two-dc
        topologySpreadConstraints:
          - maxSkew: 1
            minDomains: 3
            topologyKey: topology.kubernetes.io/zone
            whenUnsatisfiable: DoNotSchedule
            labelSelector:
              matchLabels:
                app.kubernetes.io/name: arbiter-two-dc
    ```

```shell
helm install two-dc picodata/picodata-cluster --version 0.1.0 \
  -n picodata -f values-two-dc.yaml
```

Масштабируйте тир `default` парами инстансов: одна новая копия в каждом
основном ДЦ. Число арбитров в этой схеме не увеличивается, все инстансы
с данными остаются неголосующими. После расширения проверьте, что три
голосующих арбитра по-прежнему расположены как 1+1+1. Подробнее
о проверках размещения — [ниже](#verification).

## Три датацентра: доступность записи после потери ДЦ {: #three_dc }

Вариант подходит для данных, для которых важны сохранность подтверждённых
записей и продолжение записи при отказе любого одного ДЦ.
Используются два репликасета с `RF=3` и синхронной репликацией.
Каждый репликасет с данными имеет по одной копии в каждом ДЦ.
Отдельный тир `arbiter` содержит три репликасета с `RF=1`, по одному
арбитру в каждом ДЦ.

| Локация | Серверы с данными | Сервер тира `arbiter` | Голоса Raft |
|---------|------------------|----------------------|-------------|
| `DC1` | `dc1-1` — `192.168.10.11`, `dc1-2` — `192.168.10.12` | `arb-1` — `192.168.10.21` | 1 |
| `DC2` | `dc2-1` — `192.168.20.11`, `dc2-2` — `192.168.20.12` | `arb-2` — `192.168.20.21` | 1 |
| `DC3` | `dc3-1` — `192.168.30.11`, `dc3-2` — `192.168.30.12` | `arb-3` — `192.168.30.21` | 1 |

На каждом сервере с данными работает один неголосующий инстанс `default`.
Все три голоса принадлежат арбитрам. После потери любого ДЦ останутся
два голоса из трёх и две копии каждого репликасета с данными — оба
кворума сохранятся.

Цена такой схемы — три копии данных и межцентровая задержка подтверждения
записи. Сеть и ресурсы двух оставшихся ДЦ должны выдерживать рабочую
нагрузку. Одновременная потеря двух ДЦ выходит за пределы этой схемы.

### Конфигурация Picodata {: #three_dc_config }

???+ example "picodata.yaml на dc1-1"
    ```yaml
    cluster:
      name: three-dc
      tier:
        default:
          replication_factor: 3
          replication_mode: sync
          can_vote: false
          bucket_count: 3000
        arbiter:
          replication_factor: 1
          replication_mode: async
          can_vote: true
          bucket_count: 0
    instance:
      name: dc1-1
      tier: default
      instance_dir: /var/lib/picodata/three-dc/dc1-1
      peer: [192.168.10.21:13301, 192.168.20.21:13301, 192.168.30.21:13301]
      failure_domain: {DC: DC1, HOST: dc1-1}
      iproto:
        listen: 0.0.0.0:13301
        advertise: 192.168.10.11:13301
      pgproto:
        listen: 0.0.0.0:15001
      http:
        listen: 0.0.0.0:18001
    ```

Для каждого арбитра используйте тот же раздел `cluster` и `tier: arbiter`
в разделе `instance`. Задайте его имя, адрес, отдельный `instance_dir`
и домен отказа из таблицы; например, для `arb-1` —
`failure_domain: {DC: DC1, HOST: arb-1}`.

### Ansible {: #three_dc_ansible }

В [общий шаблон роли](#ansible_template) передаются оба тира. В `default`
из шести серверов получатся два репликасета с `RF=3` и синхронной репликацией:
`2 × 3 / 6 = 1` инстанс на сервер. В `arbiter` будут три репликасета с `RF=1`:
`3 × 1 / 3 = 1` инстанс на сервер арбитров.

???+ example "hosts/three-dc.yml"
    ```yaml
    all:
      vars:
        cluster_name: three-dc
        tiers:
          default:
            replicaset_count: 2
            replication_factor: 3
            replication_mode: sync
            can_vote: false
            host_groups: [STORAGES]
            config:
              memtx:
                memory: 512M
          arbiter:
            replicaset_count: 3
            replication_factor: 1
            can_vote: true
            bucket_count: 0
            host_groups: [ARBITERS]
            config:
              memtx:
                memory: 128M
    DC1:
      hosts:
        dc1-1:
          ansible_host: 192.168.10.11
          host_group: STORAGES
        dc1-2:
          ansible_host: 192.168.10.12
          host_group: STORAGES
        arb-1:
          ansible_host: 192.168.10.21
          host_group: ARBITERS
    DC2:
      hosts:
        dc2-1:
          ansible_host: 192.168.20.11
          host_group: STORAGES
        dc2-2:
          ansible_host: 192.168.20.12
          host_group: STORAGES
        arb-2:
          ansible_host: 192.168.20.21
          host_group: ARBITERS
    DC3:
      hosts:
        dc3-1:
          ansible_host: 192.168.30.11
          host_group: STORAGES
        dc3-2:
          ansible_host: 192.168.30.12
          host_group: STORAGES
        arb-3:
          ansible_host: 192.168.30.21
          host_group: ARBITERS
    ```

???+ example "playbooks/three-dc.yml"
    ```yaml
    - name: Deploy Picodata in three datacenters
      hosts: all
      become: true
      vars_files:
        - ../vault.yml
      roles:
        - picodata.picodata_ansible
    ```

```shell
ansible-playbook -i hosts/three-dc.yml playbooks/three-dc.yml --ask-vault-pass
```

### Helm Chart {: #three_dc_helm }

Для каждого репликасета с данными задаётся распределение по трём зонам.
Получатся шесть подов с данными, по два на зону, и три арбитра, по одному
на зону. Нужны шесть worker-узлов с ресурсами для девяти подов:
правило `podAntiAffinity` разносит поды одного тира по разным серверам.
Ограничение распределения арбитров по зонам действует на весь тир `arbiter`.

???+ example "values-three-dc.yaml"
    ```yaml
    fullnameOverride: three-dc
    clusterName: three-dc
    image:
      tag: "26.2.1"
    adminPassword:
      create: false
      secretName: picodata-admin-secret
      key: password
    cluster:
      defaultBucketCount: 3000
    tiers:
      - name: default
        replicasets: 2
        replicationFactor: 3
        canVote: false
        storage:
          size: 10Gi
        memtx:
          memory: "512M"
        pg:
          enabled: true
        resources:
          requests:
            cpu: "1"
            memory: "1Gi"
        env: &topology
          - name: PICODATA_CONFIG_PARAMETERS
            value: >-
              cluster.tier={default: {replication_factor: 3, replication_mode: sync, can_vote: false, bucket_count: 3000}, arbiter: {replication_factor: 1, replication_mode: async, can_vote: true, bucket_count: 0}}
        affinity:
          nodeAffinity:
            requiredDuringSchedulingIgnoredDuringExecution:
              nodeSelectorTerms:
                - matchExpressions:
                    - key: topology.kubernetes.io/zone
                      operator: In
                      values: [dc1, dc2, dc3]
          podAntiAffinity:
            requiredDuringSchedulingIgnoredDuringExecution:
              - topologyKey: kubernetes.io/hostname
                labelSelector:
                  matchLabels:
                    app.kubernetes.io/name: default-three-dc
        topologySpreadConstraints:
          - maxSkew: 1
            minDomains: 3
            topologyKey: topology.kubernetes.io/zone
            whenUnsatisfiable: DoNotSchedule
            labelSelector:
              matchLabels:
                app.kubernetes.io/name: default-three-dc
            matchLabelKeys: [picodata.io/replicaset]
      - name: arbiter
        replicasets: 3
        replicationFactor: 1
        canVote: true
        storage:
          size: 2Gi
        memtx:
          memory: "128M"
        pg:
          enabled: false
        resources:
          requests:
            cpu: "1"
            memory: "512Mi"
        env: *topology
        affinity:
          nodeAffinity:
            requiredDuringSchedulingIgnoredDuringExecution:
              nodeSelectorTerms:
                - matchExpressions:
                    - key: topology.kubernetes.io/zone
                      operator: In
                      values: [dc1, dc2, dc3]
          podAntiAffinity:
            requiredDuringSchedulingIgnoredDuringExecution:
              - topologyKey: kubernetes.io/hostname
                labelSelector:
                  matchLabels:
                    app.kubernetes.io/name: arbiter-three-dc
        topologySpreadConstraints:
          - maxSkew: 1
            minDomains: 3
            topologyKey: topology.kubernetes.io/zone
            whenUnsatisfiable: DoNotSchedule
            labelSelector:
              matchLabels:
                app.kubernetes.io/name: arbiter-three-dc
    ```

```shell
helm install three-dc picodata/picodata-cluster --version 0.1.0 \
  -n picodata -f values-three-dc.yaml
```

Для масштабирования тира `default` добавляйте тройки инстансов: по одному
в каждом ДЦ. При увеличении числа репликасетов с данными сохраняйте `RF=3`,
синхронный режим и `can_vote: false`. Количество голосующих арбитров
остаётся равным трём; после расширения проверяйте их размещение 1+1+1
отдельно от размещения реплик данных.

## Эксплуатация развёрнутых кластеров {: #verification }

Проверьте сформированные репликасеты и домены отказа через
[консоль](../tutorial/connecting.md) или [веб-интерфейс](../tutorial/webui.md).
В SQL-консоли выполните:

```sql
SELECT name, tier, replicaset_name, failure_domain, current_state
FROM _pico_instance
ORDER BY tier, replicaset_name, name;

SELECT name, replication_factor, can_vote, bucket_count
FROM _pico_tier;
```

Убедитесь, что каждый репликасет заполнен до заданного RF, все инстансы
перешли в `Online`, а копии разнесены по нужным доменам отказа.
Для тира `arbiter` проверьте `bucket_count = 0`, `replication_factor = 1`,
`can_vote = true` и наличие трёх репликасетов на независимых серверах.
У тиров с данными должно быть `can_vote = false`. Поле `can_vote` показывает
право участия в голосовании, а не фактический состав голосующих узлов:
убедитесь, что все три арбитра вошли в голосующий состав Raft.
Состояние Raft и его лидера проверяйте средствами
[локального мониторинга](local_monitoring.md).

Для Kubernetes дополнительно проверьте размещение на физических узлах:

```shell
kubectl get picoclusterdb -n picodata
kubectl get pods -n picodata -o wide
kubectl get nodes -L topology.kubernetes.io/zone
```

!!! note "Домены отказа в Kubernetes"
    В рассматриваемой версии оператор задаёт Picodata домен
    `HOST=<имя пода>`. Метки зон Kubernetes автоматически в него
    не переносятся. Копии данных разносит планировщик по правилам выше.
    Для тира `arbiter` правило `podAntiAffinity` охватывает все его
    репликасеты, а в геораспределённых примерах `topologySpreadConstraints`
    разносит три арбитра по трём зонам. У этого правила нет
    `matchLabelKeys: [picodata.io/replicaset]`: каждый репликасет арбитра
    состоит из одного инстанса, поэтому ограничивать нужно весь тир.
    Масштабирование тира с данными не меняет число голосов. При изменении
    числа арбитров отдельно пересчитайте кворум и проверьте распределение
    именно голосующих инстансов по зонам; при пяти голосах ни одна зона
    не должна содержать больше двух, чтобы кластер пережил её потерю.

На тестовом стенде проверьте отказ одного сервера с данными, одного ДЦ
и отдельно одного инстанса тира-арбитра. Ожидаемые последствия отказа ДЦ
зависят от выбранной топологии. Проверяйте как кворум Raft, так и чтение
и запись в каждый репликасет с данными. В асинхронной схеме отдельно
измерьте возможное отставание реплик. Не считайте состояние `Running`
у подов доказательством готовности базы данных к этим отказам.

При расширении через Ansible используйте процедуру
[добавления инстансов](deploy_ansible.md#manage_cluster) и тег `expand`,
а через Helm — обновлённый полный файл значений и `helm upgrade`.
Увеличивайте число репликасетов, а не RF существующего тира.
Если Ansible вычисляет дробное число инстансов на сервер, скорректируйте
число серверов или репликасетов согласно [формулам расчёта](deploy_ansible.md#estimation).

После аварии восстановите избыточность до следующего отказа. Исключайте
безвозвратно потерянные инстансы с помощью [picodata expel](../tutorial/node_expel.md#expel)
и добавляйте замены по инструкции [добавления узла](../tutorial/node_add.md).
Репликация не заменяет [резервное копирование](backup_and_restore.md):
ошибочные изменения данных распространяются и на реплики.

## Приложение: исходные данные {: #sources }

Примеры используют формат из статей [Развёртывание через Ansible](deploy_ansible.md)
и [Развёртывание через Kubernetes Operator](deploy_kubernetes.md).
Соответствие параметров можно проверить в следующих исходных файлах:

- [Шаблон конфигурации роли Ansible](https://git.picodata.io/core/picodata-ansible/-/blob/9ea91cc5b63f7d40c89828800185fb670eefa47e/templates/instance-conf-26.j2)
  и [переменные роли](../reference/ansible_variables.md).
- [Файл значений Helm Chart](https://git.picodata.io/core/picodata-operator/-/blob/d931c4df3052bc26761b07a2c7c36e4f8b3c0fa3/chart-cluster/values.yaml),
  [поля CRD](https://git.picodata.io/core/picodata-operator/-/blob/d931c4df3052bc26761b07a2c7c36e4f8b3c0fa3/api/v1/picoclusterdb_types.go),
  [генерация конфигурации](https://git.picodata.io/core/picodata-operator/-/blob/d931c4df3052bc26761b07a2c7c36e4f8b3c0fa3/internal/controller/configmap.go)
  и [размещение инстансов оператором](https://git.picodata.io/core/picodata-operator/-/blob/d931c4df3052bc26761b07a2c7c36e4f8b3c0fa3/internal/controller/statefulset.go).
- [Выбор голосующих узлов Raft](https://git.picodata.io/core/picodata/-/blob/{{ git_ref }}/src/governor/conf_change.rs)
  и [проверка доменов отказа](https://git.picodata.io/core/picodata/-/blob/{{ git_ref }}/src/failure_domain.rs).
- [Кворум синхронной репликации](https://git.picodata.io/core/picodata/-/blob/{{ git_ref }}/src/replicaset.rs)
  и [обработка тиров без бакетов](https://git.picodata.io/core/picodata/-/blob/{{ git_ref }}/src/governor/sharding.rs).
