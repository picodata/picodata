---
hide:
  - toc
---

# Справочник настроек

В таблице ниже приведены все настройки Picodata, доступные для
изменения. Указаны способы изменения, значения по умолчанию и прочая
полезная информация.

Справочник разделен на две части:

- [настройки запуска Picodata](#picodata_start_settings) (параметры инстанса и кластера), управляемые через файл конфигурации и параметры CLI
- [настройки СУБД и локальные параметры](#sql_settings), управляемые через SQL-запросы

<style>
.md-typeset table.sortable a.link {
    color: #000;
    text-decoration: none;
}

table.sortable td,
table.legend td {
    vertical-align: middle;
    padding: 0.75em 0.5em;
    line-height: 1.3;
}

table.sortable th.heading {
    text-align: center;
}

.legend-id {
    line-height: 2.5em;
    margin-left: 0.5em;
}

.legend-dash {
    margin: 0 0.5em;
}

.instance,
.cluster,
.sql-cluster,
.sql-local,
.sql-tier {
    padding: 0.1em 0.5em;
    border-radius: 1em;
    font-family: monospace;
}

.instance {
    background-color: #d9ead3;
}

.cluster {
    background-color: #fff2cc;
}

.sql-cluster {
    background-color: #9fcaff;
}

.sql-tier {
    background-color: #6acc78;
}

.sql-local {
    background-color: #ff758a;
}

/* Sortable tables */
table.sortable thead {
    background-color: #eee;
    color: #666;
    white-space: nowrap;
}

table.sortable {
    width: 87em;
}

table.sortable th,
table.sortable td {
    font-size: .64rem;
}

table.sortable th {
    vertical-align: middle;
}

table.sortable td {
    overflow-wrap: anywhere;
}

table.sortable th + th,
table.sortable td + td {
    border-left: 1px solid #ccc;
}

table.sortable tbody td {
    border-top: 1px solid #ccc;
}

table.sortable tbody tr:nth-child(2n) td {
    background-color: var(--md-typeset-table-color--light);
}

table.sortable tbody tr:nth-child(2n+1) td {
    background-color: var(--md-default-bg-color);
}

.settings-table-scroll {
    width: 100%;
    max-width: 100%;
    min-width: 0;
    border: 1px solid #9e9e9e;
    border-radius: 10px;
    overflow-x: auto;
}

/* Looks like h3, but is not a heading: the search index is cut into sections by
   headings, and a heading here would take the settings table into the legend's
   section, which is excluded from search. */
.md-typeset p.legend-title {
    font-family: Montserrat, sans-serif;
    font-size: 1.25em;
    font-weight: 700;
    letter-spacing: -0.02em;
    line-height: 1.5;
    margin: 0.8em 0;
}

table.legend {
    border-collapse: separate;
    border: 1px solid #9e9e9e;
    border-radius: 10px;
    width: 100%;
}

.settings-copy {
    cursor: copy;
    font: inherit;
    color: inherit;
    text-align: inherit;
    white-space: inherit;
}

.settings-copy:hover,
.settings-copy:focus-visible {
    outline: 1px dashed var(--md-accent-fg-color);
    outline-offset: 2px;
}

.settings-copy-status {
    position: fixed;
    bottom: 1rem;
    left: 50%;
    transform: translateX(-50%);
    z-index: 10;
    padding: 0.5rem 1rem;
    border-radius: 0.2rem;
    color: var(--md-default-bg-color);
    background: var(--md-default-fg-color);
    font-size: 0.7rem;
}
</style>

## Настройки запуска Picodata {: #picodata_start_settings }

<p class="legend-title" id="legend_picodata" data-search-exclude>Легенда</p>

<table class="legend" data-search-exclude><tr><td>
    <span class="instance legend-id">audit</span><span class="legend-dash">—</span>настройка применима к отдельному инстансу<br>
    <span class="cluster legend-id">cluster-name</span><span class="legend-dash">—</span>настройка применима ко всему кластеру<br>
</td></tr></table>
<br>
<div markdown="span" class="settings-table-scroll" role="region" aria-label="Настройки запуска Picodata" tabindex="0">
<table markdown="span" class="sortable">
    <thead>
        <tr>
            <th class="heading" style="width:15%"><button>Название</button></th>
            <th class="heading" style="width:15%"><button>Описание</button></th>
            <th class="heading" style="width:10%"><button>Значение <br> по умолчанию</button></th>
            <th class="heading" style="width:25%"><button>CLI</button></th>
            <th class="heading"><button>Файл конфигурации</button></th>
            <th class="heading" style="width:20%" data-copy-column><button>Переменная</button></th>
        </tr>
    </thead>
    <tbody>
        <tr>
            <td><span class="cluster">—</span></td>
            <td>Начальный пароль администратора кластера; применяется при первоначальной инициализации. См. [требования к паролю](../admin/access_control.md#allowed_passwords).</td>
            <td>null</td>
            <td>
            `export PICODATA_ADMIN_PASSWORD='T0psecret'`
            </td>
            <td>
            </td>
            <td>PICODATA_ADMIN_PASSWORD</td>
        </tr>
        <tr>
            <td><span class="instance">admin-sock</span></td>
            <td>Путь к unix-сокету для подключения к консоли администратора</td>
            <td>admin.sock в рабочей директории инстанса</td>
            <td>[picodata run --admin-sock](cli.md#run_admin_sock)</td>
            <td>[instance.admin_socket](config.md#instance_admin_socket)</td>
            <td>PICODATA_ADMIN_SOCK</td>
        </tr>
        <tr>
            <td><span class="instance">audit</span></td>
            <td>Конфигурация журнала аудита</td>
            <td>null</td>
            <td>[picodata run --audit](cli.md#run_audit)</td>
            <td>[instance.audit](config.md#instance_audit)</td>
            <td>PICODATA_AUDIT_LOG</td>
        </tr>
        <tr>
            <td><span class="instance">boot_timeout</span></td>
            <td>Время, в течение которого инстанс ожидает загрузки перед присоединением к кластеру (с)</td>
            <td>7200</td>
            <td>[picodata run -c instance.boot_timeout=3600](cli.md#run_config_parameter)</td>
            <td>[instance.boot.timeout](config.md#instance_boot_timeout)</td>
            <td></td>
        </tr>
        <tr>
            <td><span class="cluster">bucket_count</span></td>
            <td>Число сегментов в тире</td>
            <td>3000</td>
            <td></td>
            <td>[cluster.tier.<tier_name\>.bucket_count](config.md#cluster_tier_tier_bucket_count)</td>
            <td></td>
        </tr>
        <tr>
            <td><span class="cluster">can_vote</span></td>
            <td>Признак тира, определяющий возможность инстансов участвовать в голосовании на выборах raft-лидера.</td>
            <td>true</td>
            <td>[picodata run -c cluster.tier='{"default": {"replication_factor": 1, "can_vote": false}}'](cli.md#run_config_parameter)</td>
            <td>[cluster.tier.<tier_name\>.can_vote](config.md#cluster_tier_tier_can_vote)</td>
            <td></td>
        </tr>
        <tr>
            <td><span class="cluster">cluster.name</span></td>
            <td>Имя кластера</td>
            <td>demo</td>
            <td></td>
            <td>[cluster.name](config.md#cluster_name)</td>
            <td></td>
        </tr>
        <tr>
            <td><span class="cluster">config</span></td>
            <td>Путь к файлу конфигурации в формате YAML</td>
            <td>null</td>
            <td>[picodata run --config](cli.md#run_config)</td>
            <td></td>
            <td>PICODATA_CONFIG_FILE</td>
        </tr>
        <tr>
            <td><span class="instance">config-parameter</span></td>
            <td>Список пар ключ-значение, определяющий параметры конфигурации</td>
            <td>null</td>
            <td>[picodata run --config-parameter](cli.md#run_config_parameter)</td>
            <td></td>
            <td>PICODATA_CONFIG_PARAMETERS</td>
        </tr>
        <tr>
            <td><span class="cluster">default_bucket_count</span></td>
            <td>Число сегментов в кластере по умолчанию</td>
            <td>3000</td>
            <td></td>
            <td>[cluster.default_bucket_count](config.md#cluster_default_bucket_count)</td>
            <td></td>
        </tr>
        <tr>
            <td><span class="instance">failure-domain</span></td>
            <td>Список пар ключ-значение, разделенных запятыми, определяющий географическое расположение сервера</td>
            <td>{}</td>
            <td>[picodata run --failure-domain](cli.md#run_failure_domain)</td>
            <td>[instance.failure_domain](config.md#instance_failure_domain)</td>
            <td>PICODATA_FAILURE_DOMAIN</td>
        </tr>
        <tr>
            <td><span class="instance">http.advertise</span></td>
            <td>Публичный сетевой адрес инстанса по протоколу HTTP</td>
            <td>{instance.http.listen}</td>
            <td></td>
            <td>[instance.http.advertise](config.md#instance_http_advertise)</td>
            <td></td>
        </tr>
        <tr>
            <td><span class="instance">http.enabled</span></td>
            <td>Признак поддержки HTTP-сокета на стороне Picodata.</td>
            <td>true</td>
            <td></td>
            <td>[instance.http.enabled](config.md#instance_http_enabled)</td>
            <td></td>
        </tr>
        <tr>
            <td><span class="instance">http.kubernetes_probes</span></td>
            <td>Переключатель доступности набора дополнительных эндпоинтов для Kubernetes (`/api/v1/health/{live,ready,startup}`)</td>
            <td>true</td>
            <td></td>
            <td>[instance.http.kubernetes_probes](config.md#instance_http_kubernetes_probes)</td>
            <td></td>
        </tr>
        <tr>
            <td><span class="instance">http.listen</span></td>
            <td>Адрес HTTP-сервера</td>
            <td>null</td>
            <td>[picodata run --http-listen](cli.md#run_http_listen)</td>
            <td>[instance.http.listen](config.md#instance_http_listen)</td>
            <td>PICODATA_HTTP_LISTEN</td>
        </tr>
        <tr>
            <td><span class="instance">http.tls.enabled</span></td>
            <td>Признак использования зашифрованного подключения (HTTPS) для работы с метриками и веб-интерфейсом</td>
            <td>false</td>
            <td>[picodata run -c instance.http.tls.enabled=true](cli.md#run_config_parameter)</td>
            <td>[instance.http.tls.enabled](config.md#instance_http_tls)</td>
            <td></td>
        </tr>
        </tr>
            <td><span class="instance">http.tls.cert_file</span></td>
            <td>Путь к файлу серверного сертификата для использования с TLS/SSL при подключении по протоколу HTTP</td>
            <td></td>
            <td>[picodata run -c instance.http.tls.cert_file=https/cert.pem](cli.md#run_config_parameter)</td>
            <td>[instance.http.tls.cert_file](config.md#instance_http_tls)</td>
            <td></td>
        </tr>
        <tr>
            <td><span class="instance">http.tls.key_file</span></td>
            <td>Путь к файлу закрытого ключа для использования с TLS/SSL при подключении по протоколу HTTP</td>
            <td></td>
            <td>[picodata run -c instance.http.tls.key_file=https/key.pem](cli.md#run_config_parameter)</td>
            <td>[instance.http.tls.key_file](config.md#instance_http_tls)</td>
            <td></td>
        </tr>
        <tr>
            <td><span class="cluster">init-replication-factor</span></td>
            <td>Число реплик (инстансов с одинаковым набором хранимых данных) для каждого репликасета</td>
            <td>1</td>
            <td>[picodata run --init-replication-factor](cli.md#run_init_replication_factor)</td>
            <td>[cluster.default_replication_factor](config.md#cluster_tier_tier_replication_factor)</td>
            <td>PICODATA_INIT_REPLICATION_FACTOR</td>
        </tr>
        <tr>
            <td><span class="instance">instance-dir</span></td>
            <td>Рабочая директория инстанса</td>
            <td>./</td>
            <td>[picodata run --instance-dir](cli.md#run_instance_dir)</td>
            <td>[instance.instance_dir](config.md#instance_instance_dir)</td>
            <td>PICODATA_INSTANCE_DIR</td>
        </tr>
        <tr>
            <td><span class="instance">instance.name</span></td>
            <td>Имя инстанса</td>
            <td>null</td>
            <td>[picodata run --instance-name](cli.md#run_instance_name)</td>
            <td>[instance.name](config.md#instance_instance_dir)</td>
            <td>PICODATA_INSTANCE_NAME</td>
        </tr>
        <tr>
            <td><span class="instance">iproto.advertise</span></td>
            <td>Публичный сетевой адрес инстанса</td>
            <td>127.0.0.1:3301</td>
            <td>[picodata run --iproto-advertise](cli.md#run_iproto_advertise)</td>
            <td>[instance.iproto.advertise](config.md#instance_iproto_advertise)</td>
            <td>PICODATA_IPROTO_ADVERTISE</td>
        </tr>
        <tr>
            <td><span class="instance">iproto.listen</span></td>
            <td>Сетевой адрес инстанса</td>
            <td>127.0.0.1:3301</td>
            <td>[picodata run --iproto-listen](cli.md#run_iproto_listen)</td>
            <td>[instance.listen](config.md#instance_iproto_listen)</td>
            <td>PICODATA_IPROTO_LISTEN</td>
        </tr>
        <tr>
            <td><span class="cluster">iproto.tls.enabled</span></td>
            <td>Признак использования аутентификации по сертификату при доступе к инстансу (mutual TLS, mTLS) по протоколу IPROTO</td>
            <td>false</td>
            <td></td>
            <td>[instance.iproto.tls.enabled](config.md#instance_iproto_tls)</td>
            <td></td>
        </tr>
        <tr>
            <td><span class="instance">iproto.tls.cert_file</span></td>
            <td>Путь к файлу серверного сертификата для использования с mTLS по протоколу IPROTO</td>
            <td></td>
            <td>[picodata run -c instance.iproto.tls.cert_file=iproto/server.crt](cli.md#run_config_parameter)</td>
            <td>[instance.iproto.tls.cert_file](config.md#instance_iproto_tls)</td>
            <td></td>
        </tr>
        <tr>
            <td><span class="instance">iproto.tls.key_file</span></td>
            <td>Путь к файлу закрытого ключа для использования с mTLS по протоколу IPROTO</td>
            <td></td>
            <td>[picodata run -c instance.iproto.tls.key_file=iproto/server.key](cli.md#run_config_parameter)</td>
            <td>[instance.iproto.tls.key_file](config.md#instance_iproto_tls)</td>
            <td></td>
        </tr>
        <tr>
            <td><span class="cluster">iproto.tls.ca_file</span></td>
            <td>Путь к файлу корневого сертификата для использования с mTLS по протоколу IPROTO</td>
            <td></td>
            <td>[picodata run -c instance.iproto.tls.ca_file=iproto/ca.crt](cli.md#run_config_parameter)</td>
            <td>[instance.iproto.tls.ca_file](config.md#instance_iproto_tls)</td>
            <td></td>
        </tr>
        <tr>
            <td><span class="instance">ldap.connect</span></td>
            <td>Адрес LDAP-сервера, к которому Picodata будет подключаться для аутентификации пользователей методом `ldap`</td>
            <td>null</td>
            <td>[picodata run -c instance.ldap.connect=ldap.picodata.int:389](cli.md#run_config_parameter)</td>
            <td>[instance.ldap.connect](config.md#instance_ldap_connect)</td>
            <td></td>
        </tr>
        <tr>
            <td><span class="instance">ldap.dn_format</span></td>
            <td>Произвольная формат-строка, используемая для формирования DN для LDAP-запроса `BIND`</td>
            <td>null</td>
            <td>[picodata run -c instance.ldap.dn_format='cn=$USER,ou=users,dc=example,dc=org'](cli.md#run_config_parameter)</td>
            <td>[instance.ldap.dn_format](config.md#instance_ldap_dn_format)</td>
            <td></td>
        </tr>
        <tr>
            <td><span class="instance">ldap.enabled</span></td>
            <td>Признак поддержки LDAP-аутентификации на стороне Picodata</td>
            <td>false</td>
            <td>[picodata run -c instance.ldap.enabled=true](cli.md#run_config_parameter)</td>
            <td>[instance.ldap.enabled](config.md#instance_ldap_enabled)</td>
            <td></td>
        </tr>
        <tr>
            <td><span class="instance">ldap.tls.ca_file</span></td>
            <td>Путь к файлу с альтернативными доверенными корневыми сертификатами (CA) для LDAP</td>
            <td>null</td>
            <td>[picodata run -c instance.ldap.tls.ca_file=/etc/picodata/ldap-ca.pem](cli.md#run_config_parameter)</td>
            <td>[instance.ldap.tls.ca_file](config.md#instance_ldap_tls_ca_file)</td>
            <td></td>
        </tr>
        <tr>
            <td><span class="instance">ldap.tls.enabled</span></td>
            <td>Признак использования шифрования TLS при подключении к LDAP-серверу</td>
            <td>false</td>
            <td>[picodata run -c instance.ldap.tls.enabled=true](cli.md#run_config_parameter)</td>
            <td>[instance.ldap.tls.enabled](config.md#instance_ldap_tls_enabled)</td>
            <td></td>
        </tr>
        <tr>
            <td><span class="instance">ldap.tls.method</span></td>
            <td>Метод подключения при использовании TLS с LDAP</td>
            <td>implicit</td>
            <td>[picodata run -c instance.ldap.tls.method=start_tls](cli.md#run_config_parameter)</td>
            <td>[instance.ldap.tls.method](config.md#instance_ldap_tls_method)</td>
            <td></td>
        </tr>
        <tr>
            <td><span class="instance">log</span></td>
            <td>Конфигурация отладочного журнала</td>
            <td>null</td>
            <td>[picodata run --log](cli.md#run_log)</td>
            <td>[instance.log.destination](config.md#instance_log_destination)</td>
            <td>PICODATA_LOG</td>
        </tr>
        <tr>
            <td><span class="instance">log-level</span></td>
            <td>Уровень важности событий, регистрируемых в отладочном журнале</td>
            <td>info</td>
            <td>[picodata run --log-level](cli.md#run_log_level)</td>
            <td>[instance.log.level](config.md#instance_log_level)</td>
            <td>PICODATA_LOG_LEVEL</td>
        </tr>
        <tr>
            <td><span class="instance">memtx-memory</span></td>
            <td>Объем оперативной памяти в байтах, используемый движком хранения memtx</td>
            <td>67108864</td>
            <td>[picodata run --memtx-memory](cli.md#run_memtx_memory)</td>
            <td>[instance.memtx.memory](config.md#instance_memtx_memory)</td>
            <td>PICODATA_MEMTX_MEMORY</td>
        </tr>
        <tr>
            <td><span class="instance">memtx-system-memory</span></td>
            <td>Объем оперативной памяти в байтах, используемый движком хранения memtx для системных таблиц</td>
            <td>268435456</td>
            <td>[picodata run --memtx-memory](cli.md#run_memtx_memory)</td>
            <td>[instance.memtx.system_memory](config.md#instance_memtx_system_memory)</td>
            <td>PICODATA_MEMTX_SYSTEM_MEMORY</td>
        </tr>
        <tr>
            <td><span class="instance">memtx.max_tuple_size</span></td>
            <td>Максимальный размер кортежа в байтах для движка хранения memtx</td>
            <td>1048576</td>
            <td>[picodata run -c instance.memtx.max_tuple_size=2M](cli.md#run_config_parameter)</td>
            <td>[instance.memtx.max_tuple_size](config.md#instance_memtx_max_tuple_size)</td>
            <td></td>
        </tr>
        <tr>
            <td><span class="instance">password-file</span></td>
            <td>Путь к файлу с паролем указанного пользователя</td>
            <td>null</td>
            <td>[picodata expel --password-file](cli.md#expel_password_file)</td>
            <td></td>
            <td>PICODATA_PASSWORD_FILE</td>
        </tr>
        <tr>
            <td><span class="instance">peer</span></td>
            <td>Список сетевых адресов других инстансов, разделенных запятыми</td>
            <td>- 127.0.0.1:3301</td>
            <td>
            [picodata run --peer](cli.md#run_peer)<br>
            [picodata expel --peer](cli.md#expel_peer)<br>
            [picodata status --peer](cli.md#status_peer)
            </td>
            <td>
            [instance.peer](config.md#instance_peer)
            </td>
            <td>PICODATA_PEER</td>
        </tr>
        <tr>
            <td><span class="instance">pgproto.advertise</span></td>
            <td>Публичный адрес сервера для подключения по протоколу PostgreSQL</td>
            <td>127.0.0.1:4327</td>
            <td>[picodata run --pg-advertise](cli.md#run_pg_advertise)</td>
            <td>[instance.pgproto.advertise](config.md#instance_pgproto_advertise)</td>
            <td>PICODATA_PG_ADVERTISE</td>
        </tr>
        <tr>
            <td><span class="instance">pgproto.enabled</span></td>
            <td>Признак поддержки PostgreSQL-протокола на стороне Picodata</td>
            <td>true</td>
            <td></td>
            <td>[instance.pgproto.enabled](config.md#instance_pgproto_enabled)</td>
            <td></td>
        </tr>
        <tr>
            <td><span class="instance">pgproto.listen</span></td>
            <td>Адрес сервера для подключения по протоколу PostgreSQL</td>
            <td>127.0.0.1:4327</td>
            <td>[picodata run --pg-listen](cli.md#run_pg_listen)</td>
            <td>[instance.pgproto.listen](config.md#instance_pgproto_listen)</td>
            <td>PICODATA_PG_LISTEN</td>
        </tr>
        <tr>
            <td><span class="instance">pgproto.tls.enabled</span></td>
            <td>Признак использования протокола TSL/SSL или mTLS при подключении к SQL-консоли</td>
            <td>false</td>
            <td>[picodata run -c instance.pgproto.tls.enabled=true](cli.md#run_config_parameter)</td>
            <td>[instance.pgproto.tls](config.md#instance_pgproto_tls)</td>
            <td></td>
        </tr>
            <td><span class="instance">pgproto.tls.cert_file</span></td>
            <td>Путь к файлу серверного сертификата для использования с TLS/SSL или mTLS при подключении по протоколу PostgreSQL</td>
            <td></td>
            <td>[picodata run -c instance.pgproto.tls.cert_file=pgproto/server.crt](cli.md#run_config_parameter)</td>
            <td>[instance.pgproto.tls.cert_file](config.md#instance_pgproto_tls)</td>
            <td></td>
        </tr>
        <tr>
            <td><span class="instance">pgproto.tls.key_file</span></td>
            <td>Путь к файлу закрытого ключа для использования с TLS/SSL или mTLS при подключении по протоколу PostgreSQL</td>
            <td></td>
            <td>[picodata run -c instance.pgproto.tls.key_file=pgproto/server.key](cli.md#run_config_parameter)</td>
            <td>[instance.pgproto.tls.key_file](config.md#instance_pgproto_tls)</td>
            <td></td>
        </tr>
        <tr>
            <td><span class="cluster">pgproto.tls.ca_file</span></td>
            <td>Путь к файлу корневого сертификата для использования с TLS/SSL или mTLS при подключении по протоколу PostgreSQL</td>
            <td></td>
            <td>[picodata run -c instance.pgproto.tls.ca_file=pgproto/ca.crt](cli.md#run_config_parameter)</td>
            <td>[instance.pgproto.tls.ca_file](config.md#instance_pgproto_tls)</td>
            <td></td>
        </tr>
        <tr>
            <td><span class="instance">replicaset-name</span></td>
            <td>Имя репликасета. Используется при инициализации кластера и присоединении инстанса к уже существующему кластеру</td>
            <td>null</td>
            <td>[picodata run --replicaset-name](cli.md#run_replicaset_name)</td>
            <td>[instance.replicaset_name](config.md#instance_replicaset_name)</td>
            <td>PICODATA_REPLICASET_NAME</td>
        </tr>
        <tr>
            <td><span class="cluster">replication_factor</span></td>
            <td>Фактор репликации тира.</td>
            <td>1</td>
            <td>[picodata run -c cluster.tier='{"default": {"replication_factor": 3, "can_vote": true}}'](cli.md#run_config_parameter)</td>
            <td>[cluster.tier.<tier_name\>.replication_factor](config.md#cluster_tier_tier_replication_factor)</td>
            <td></td>
        </tr>
        <tr>
            <td><span class="cluster">replication_mode</span></td>
            <td>Режим репликации шардированных таблиц тира (синхронный/асинхронный).</td>
            <td>async</td>
            <td>[picodata run -c cluster.tier='{"default": {"replication_mode": "sync", "can_vote": true}}'](cli.md#run_config_parameter)</td>
            <td>[cluster.tier.<tier_name\>.replication_mode](config.md#cluster_tier_tier_replication_mode)</td>
            <td></td>
        </tr>
        <tr>
            <td><span class="instance">service-password-file</span></td>
            <td>Путь к текстовому файлу с паролем для системного пользователя pico_service</td>
            <td>null</td>
            <td>
            [picodata plugin configure --service-password-file](cli.md#plugin_configure_service_password_file)<br>
            [picodata status --service-password-file](cli.md#status_service_password_file)
            </td>
            <td></td>
            <td>PICODATA_SERVICE_PASSWORD_FILE</td>
        </tr>
        <tr>
            <td><span class="instance">script</span></td>
            <td>Путь к файлу Lua-скрипта, который будет выполнен после присоединения инстанса к кластеру</td>
            <td>null</td>
            <td>[picodata run --script](cli.md#run_script)</td>
            <td></td>
            <td>PICODATA_SCRIPT</td>
        </tr>
        <tr>
            <td><span class="instance">share-dir</span></td>
            <td>Путь к директории, содержащей файлы плагинов</td>
            <td>/usr/share/picodata</td>
            <td>[picodata run --share-dir](cli.md#run_share_dir)</td>
            <td>[instance.share_dir](config.md#instance_share_dir)</td>
            <td>PICODATA_SHARE_DIR</td>
        </tr>
        <tr>
            <td><span class="cluster">shredding</span></td>
            <td>Режим безопасного удаления рабочих файлов инстанса</td>
            <td>false</td>
            <td>[picodata run --shredding](cli.md#run_shredding)</td>
            <td>[cluster.shredding](config.md#cluster_shredding)</td>
            <td>PICODATA_SHREDDING</td>
        </tr>
        <tr>
            <td><span class="instance">tier</span></td>
            <td>Имя тира, которому будет принадлежать инстанс</td>
            <td>default</td>
            <td>[picodata run --tier](cli.md#run_tier)</td>
            <td>[instance.tier](config.md#instance_tier)</td>
            <td>PICODATA_INSTANCE_TIER</td>
        </tr>
        <tr>
            <td><span class="cluster">tls-auth</span></td>
            <td>Признак использования аутентификации по сертификату при доступе к инстансу, на
            котором включен и настроен mTLS. При значении `true` необходимо
            использовать остальные параметры mTLS (т.е. указать путь к клиентскому
            сертификату, закрытому клиентскому ключу и корневому сертификату).</td>
            <td>false</td>
            <td>
            [picodata expel --tls-auth](cli.md#tls_auth)<br>
            [picodata plugin configure --tls-auth](cli.md#tls_auth)<br>
            [picodata status --tls-auth](cli.md#tls_auth)
            </td>
            <td></td>
            <td>PICODATA_IPROTO_TLS_AUTH</td>
        </tr>
        <tr>
            <td><span class="cluster">tls-ca</span></td>
            <td>Путь к файлу корневого сертификата для доступа к инстансу, на котором
            включен и настроен mTLS.</td>
            <td></td>
            <td>
            [picodata expel --tls-ca](cli.md#tls_ca)<br>
            [picodata plugin configure --tls-ca](cli.md#tls_ca)<br>
            [picodata status --tls-ca](cli.md#tls_ca)
            </td>
            <td></td>
            <td>PICODATA_IPROTO_TLS_CA</td>
        </tr>
        <tr>
            <td><span class="instance">tls-cert</span></td>
            <td>Путь к файлу клиентского сертификата для доступа к инстансу, на котором
            включен и настроен mTLS.</td>
            <td></td>
            <td>
            [picodata expel --tls-cert](cli.md#tls_cert)<br>
            [picodata plugin configure --tls-cert](cli.md#tls_cert)<br>
            [picodata status --tls-cert](cli.md#tls_cert)
            </td>
            <td></td>
            <td>PICODATA_IPROTO_TLS_CERT</td>
        </tr>
        <tr>
            <td><span class="instance">tls-key</span></td>
            <td>
            Путь к файлу закрытого клиентского ключа для доступа к инстансу, на котором
            включен и настроен mTLS.</td>
            <td></td>
            <td>
            [picodata expel --tls-key](cli.md#tls_key)<br>
            [picodata plugin configure --tls-key](cli.md#tls_key)<br>
            [picodata status --tls-key](cli.md#tls_key)
            </td>
            <td></td>
            <td>PICODATA_IPROTO_TLS_KEY</td>
        </tr>
        <tr>
            <td><span class="instance">vinyl.bloom_fpr</span></td>
            <td>Вероятность ложноположительного срабатывания фильтра Блума для движка хранения vinyl, измеряемая в долях единицы</td>
            <td>0.05</td>
            <td>[picodata run -c instance.vinyl.bloom_fpr=0.10](cli.md#run_config_parameter)</td>
            <td>[instance_vinyl_bloom_fpr](config.md#instance_vinyl_bloom_fpr)</td>
            <td></td>
        </tr>
        <tr>
            <td><span class="instance">vinyl.cache</span></td>
            <td>Размер кеша в байтах для движка хранения vinyl</td>
            <td>134217728</td>
            <td>[picodata run -c instance.vinyl.cache=256M](cli.md#run_config_parameter)</td>
            <td>[instance_vinyl_cache](config.md#instance_vinyl_cache)</td>
            <td></td>
        </tr>
        <tr>
            <td><span class="instance">vinyl.max_tuple_size</span></td>
            <td>Максимальный размер кортежа в байтах для движка хранения vinyl</td>
            <td>1048576</td>
            <td>[picodata run -c instance.vinyl.max_tuple_size=2M](cli.md#run_config_parameter)</td>
            <td>[instance.vinyl.max_tuple_size](config.md#instance_vinyl_max_tuple_size)</td>
            <td></td>
        </tr>
        <tr>
            <td><span class="instance">vinyl.memory</span></td>
            <td>Максимальное количество оперативной памяти в байтах, которое использует движок хранения vinyl</td>
            <td>134217728</td>
            <td>[picodata run -c instance.vinyl.memory=256M](cli.md#run_config_parameter)</td>
            <td>[instance.vinyl.memory](config.md#instance_vinyl_memory)</td>
            <td></td>
        </tr>
        <tr>
            <td><span class="instance">vinyl.page_size</span></td>
            <td>Размер страницы в байтах, используемой движком хранения vinyl для операций чтения и записи на диск</td>
            <td>8192</td>
            <td>[picodata run -c instance.vinyl.page_size=16M](cli.md#run_config_parameter)</td>
            <td>[instance.vinyl.page_size](config.md#instance_vinyl_page_size)</td>
            <td></td>
        </tr>
        <tr>
            <td><span class="instance">vinyl.range_size</span></td>
            <td>Максимальный размер LSM-поддерева по умолчанию в байтах для движка хранения vinyl</td>
            <td>1073741824</td>
            <td>[picodata run -c instance.vinyl.range_size=2G](cli.md#run_config_parameter)</td>
            <td>[instance.vinyl.range_size](config.md#instance_vinyl_range_size)</td>
            <td></td>
        </tr>
        <tr>
            <td><span class="instance">vinyl.read_threads</span></td>
            <td>Максимальное количество потоков чтения для движка хранения vinyl</td>
            <td>1</td>
            <td>[picodata run -c instance.vinyl.read_threads=2](cli.md#run_config_parameter)</td>
            <td>[instance.vinyl.read_threads](config.md#instance_vinyl_read_threads)</td>
            <td></td>
        </tr>
        <tr>
            <td><span class="instance">vinyl.run_size_ratio</span></td>
            <td>Соотношение между размерами разных уровней в LSM-дереве для движка хранения vinyl</td>
            <td>3.5</td>
            <td>[picodata run -c instance.vinyl.run_size_ratio=7.0](cli.md#run_config_parameter)</td>
            <td>[instance.vinyl.run_size_ratio](config.md#instance_vinyl_run_size_ratio)</td>
            <td></td>
        </tr>
        <tr>
            <td><span class="instance">vinyl.timeout</span></td>
            <td>Максимальное время обработки запроса движком хранения vinyl в секундах</td>
            <td>60.0</td>
            <td>[picodata run -c instance.vinyl.timeout=120.0](cli.md#run_config_parameter)</td>
            <td>[instance.vinyl.timeout](config.md#instance_vinyl_timeout)</td>
            <td></td>
        </tr>
        <tr>
            <td><span class="instance">vinyl.write_threads</span></td>
            <td>Максимальное количество потоков записи для движка хранения vinyl</td>
            <td>4</td>
            <td>[picodata run -c instance.vinyl.write_threads=8](cli.md#run_config_parameter)</td>
            <td>[instance.vinyl.write_threads](config.md#instance_vinyl_write_threads)</td>
            <td></td>
        </tr>
        <tr>
            <td><span class="instance">wal_dir</span></td>
            <td>Директория для хранения файлов журнала упреждающей записи (WAL)</td>
            <td>значение `instance-dir`</td>
            <td>[picodata run -c instance.wal_dir=/mnt/fast-disk/wal](cli.md#run_config_parameter)</td>
            <td>[instance.wal_dir](config.md#instance_wal_dir)</td>
            <td></td>
        </tr>
    </tbody>
</table>
</div>

## Настройки СУБД и локальные параметры {: #sql_settings }

<p class="legend-title" id="legend_db" data-search-exclude>Легенда</p>

<table class="legend" data-search-exclude><tr><td>
    <span class="sql-cluster legend-id">pg_portal_max</span><span class="legend-dash">—</span>настройка применима к кластеру<br>
    <span class="sql-tier legend-id">iproto_net_msg_max</span><span class="legend-dash">—</span>настройка применима к отдельному тиру<br>
    <span class="sql-local legend-id">log_level</span><span
        class="legend-dash">—</span>настройка применима к отдельному инстансу
    и может быть изменена динамически<br>
</td></tr></table>
<br>

<div markdown="span" class="settings-table-scroll" role="region" aria-label="Настройки СУБД и локальные параметры" tabindex="0">
<table markdown="span" class="sortable">
    <thead>
        <tr>
            <th style="width:30%"><button>Название</button></th>
            <th style="width:30%"><button>Описание</button></th>
            <th style="width:10%"><button>Значение <br> по умолчанию</button></th>
            <th style="width:10%" data-copy-column><button>Пример SQL-команды</button></th>
        </tr>
    </thead>
    <tbody>
        <tr>
            <td><span class="sql-cluster">[auth_login_attempt_max](db_config.md#auth_login_attempt_max){.link}</span></td>
            <td>Максимальное количество неуспешных попыток аутентификации</td>
            <td>4</td>
            <td>
            ```sql
            ALTER SYSTEM SET auth_login_attempt_max = 5;
            ```
            </td>
        </tr>
        <tr>
            <td><span class="sql-cluster">[auth_password_enforce_digits](db_config.md#auth_password_enforce_digits){.link}</span></td>
            <td>Признак пароля пользователя, требующий наличия хотя бы одной цифры</td>
            <td>true</td>
            <td>
            ```sql
            ALTER SYSTEM SET auth_password_enforce_digits = false;
            ```
            </td>
        </tr>
        <tr>
            <td><span class="sql-cluster">[auth_password_enforce_specialchars](db_config.md#auth_password_enforce_specialchars){.link}</span></td>
            <td>Признак пароля пользователя, требующий наличия хотя бы одного спецсимвола</td>
            <td>false</td>
            <td>
            ```sql
            ALTER SYSTEM SET auth_password_enforce_specialchars = true;
            ```
            </td>
        </tr>
        <tr>
            <td><span class="sql-cluster">[auth_password_enforce_lowercase](db_config.md#auth_password_enforce_lowercase){.link}</span></td>
            <td>Признак пароля пользователя, требующий наличия хотя бы одного символа в нижнем регистре</td>
            <td>true</td>
            <td>
            ```sql
            ALTER SYSTEM SET auth_password_enforce_lowercase = false;
            ```
            </td>
        </tr>
        <tr>
            <td><span class="sql-cluster">[auth_password_enforce_uppercase](db_config.md#auth_password_enforce_uppercase){.link}</span></td>
            <td>Признак пароля пользователя, требующий наличия хотя бы одного символа в верхнем регистре</td>
            <td>true</td>
            <td>
            ```sql
            ALTER SYSTEM SET auth_password_enforce_uppercase = false;
            ```
            </td>
        </tr>
        <tr>
            <td><span class="sql-cluster">[auth_password_length_min](db_config.md#auth_password_length_min){.link}</span></td>
            <td>Минимальная длина пароля, требуемая при установке или изменении пароля пользователя в Picodata</td>
            <td>8</td>
            <td>
            ```sql
            ALTER SYSTEM SET auth_password_length_min = 9;
            ```
            </td>
        </tr>
        <tr>
            <td><span class="sql-cluster">[governor_auto_offline_timeout](db_config.md#governor_auto_offline_timeout){.link}</span></td>
            <td>Время в секундах, после которого инстанс, не отвечающий на запросы от raft-лидера, будет автоматически переведен в состояние Offline</td>
            <td>30.0</td>
            <td>
            ```sql
            ALTER SYSTEM SET governor_auto_offline_timeout = 40.1;
            ```
            </td>
        </tr>
        <tr>
            <td><span class="sql-cluster">[governor_check_replication_error](db_config.md#governor_check_replication_error){.link}</span></td>
            <td>Режим проверки неполадок в системе репликации</td>
            <td>true</td>
            <td>
            ```sql
            ALTER SYSTEM SET governor_check_replication_error = false;
            ```
            </td>
        </tr>
        <tr>
            <td><span class="sql-cluster">[governor_common_rpc_timeout](db_config.md#governor_common_rpc_timeout){.link}</span></td>
            <td>Время ожидания до перехода губернатора к новой итерации цикла, за которое инстансы должны ответить губернатору на его RPC-запросы</td>
            <td>3.0</td>
            <td>
            ```sql
            ALTER SYSTEM SET governor_common_rpc_timeout = 4.0;
            ```
            </td>
        </tr>
        <tr>
            <td><span class="sql-cluster">[governor_plugin_rpc_timeout](db_config.md#governor_plugin_rpc_timeout){.link}</span></td>
            <td>Время ожидания до перехода губернатора к новой итерации цикла, за которое инстансы должны ответить губернатору на его RPC-запросы для настройки системы плагинов</td>
            <td>10.0</td>
            <td>
            ```sql
            ALTER SYSTEM SET governor_plugin_rpc_timeout = 20;
            ```
            </td>
        </tr>
        <tr>
            <td><span class="sql-cluster">[governor_raft_op_timeout](db_config.md#governor_raft_op_timeout){.link}</span></td>
            <td>Время ожидания до перехода губернатора к новой итерации цикла, за которое предложенные губернатором изменения в raft-журнал должны быть применены к локальной raft-машине</td>
            <td>3.0</td>
            <td>
            ```sql
            ALTER SYSTEM SET governor_raft_op_timeout = 4.0;
            ```
            </td>
        </tr>
        <tr>
            <td><span class="sql-cluster">[governor_rpc_batch_size](db_config.md#governor_rpc_batch_size){.link}</span></td>
            <td>Размер группы RPC-запросов, которую губернатор отправляет за одну итерацию цикла</td>
            <td>200</td>
            <td>
            ```sql
            ALTER SYSTEM SET governor_rpc_batch_size = 80;
            ```
            </td>
        </tr>
        <tr>
            <td><span class="sql-tier">[iproto_net_msg_max](db_config.md#iproto_net_msg_max){.link}</span></td>
            <td>Максимальное количество сообщений, которое Picodata обрабатывает параллельно</td>
            <td>768</td>
            <td>
            ```sql
            ALTER SYSTEM SET iproto_net_msg_max = 400 FOR TIER default;
            ```
            </td>
        </tr>
        <tr>
            <td><span class="sql-local">[log_level](sql/pico_log_level.md){.link}</span></td>
            <td>Уровень важности событий, регистрируемых в отладочном журнале</td>
            <td>1</td>
            <td>
            ```sql
            ALTER SYSTEM SET LOCAL log_level = 'warn';
            ```
            </td>
        </tr>
        <tr>
            <td><span class="sql-tier">[memtx_checkpoint_count](db_config.md#memtx_checkpoint_count){.link}</span></td>
            <td>Максимальное количество снапшотов, хранящихся в директории `memtx_dir`</td>
            <td>1</td>
            <td>
            ```sql
            ALTER SYSTEM SET memtx_checkpoint_count = 200 FOR TIER default;
            ```
            </td>
        </tr>
        <tr>
            <td><span class="sql-tier">[memtx_checkpoint_interval](db_config.md#memtx_checkpoint_interval){.link}</span></td>
            <td>Период активности службы создания снапшотов (checkpoint daemon) в секундах</td>
            <td>3600.0</td>
            <td>
            ```sql
            ALTER SYSTEM SET memtx_checkpoint_interval= 7200.0 FOR TIER default;
            ```
            </td>
        </tr>
        <tr>
            <td><span class="sql-cluster">[pg_portal_max](db_config.md#pg_portal_max){.link}</span></td>
            <td>Размер хранилища порталов PostgreSQL</td>
            <td>100000</td>
            <td>
            ```sql
            ALTER SYSTEM SET pg_portal_max = 2048;
            ```
            </td>
        </tr>
        <tr>
            <td><span class="sql-cluster">[pg_statement_max](db_config.md#pg_statement_max){.link}</span></td>
            <td>Размер хранилища стейтментов PostgreSQL</td>
            <td>100000</td>
            <td>
            ```sql
            ALTER SYSTEM SET pg_statement_max = 2048;
            ```
            </td>
        </tr>
        <tr>
            <td><span class="sql-cluster">[plugin_check_migration_hash](db_config.md#plugin_check_migration_hash){.link}</span></td>
            <td>Проверка изменения контрольных сумм у файлов миграций плагинов</td>
            <td>true</td>
            <td>
            ```sql
            ALTER SYSTEM SET plugin_check_migration_hash = false;
            ```
            </td>
        </tr>
        <tr>
            <td><span class="sql-cluster">[raft_snapshot_chunk_size_max](db_config.md#raft_snapshot_chunk_size_max){.link}</span></td>
            <td>Максимальный размер фрагмента в raft-снапшоте в байтах</td>
            <td>16777216</td>
            <td>
            ```sql
            ALTER SYSTEM SET raft_snapshot_chunk_size_max = 16777217;
            ```
            </td>
        </tr>
        <tr>
            <td><span class="sql-cluster">[raft_snapshot_read_view_close_timeout](db_config.md#raft_snapshot_read_view_close_timeout){.link}</span></td>
            <td>Время в секундах, после которого окно чтения (read view) снапшота будет принудительно закрыто</td>
            <td>86400</td>
            <td>
            ```sql
            ALTER SYSTEM SET raft_snapshot_read_view_close_timeout = 86500;
            ```
            </td>
        </tr>
        <tr>
            <td><span class="sql-cluster">[raft_wal_count_max](db_config.md#raft_wal_count_max){.link}</span></td>
            <td>Максимальное количество записей в raft-журнале, при превышении которого он будет автоматически компактизирован</td>
            <td>16384</td>
            <td>
            ```sql
            ALTER SYSTEM SET raft_wal_count_max = 65536;
            ```
            </td>
        </tr>
        <tr>
            <td><span class="sql-cluster">[raft_wal_mode](db_config.md#raft_wal_mode){.link}</span></td>
            <td>Режим сброса raft-состояния на диск</td>
            <td>write</td>
            <td>
            ```sql
            ALTER SYSTEM SET raft_wal_mode = 'sync';
            ```
            </td>
        </tr>
        <tr>
            <td><span class="sql-cluster">[raft_wal_size_max](db_config.md#raft_wal_size_max){.link}</span></td>
            <td>Максимальный размер raft-журнала в байтах, при превышении которого он будет автоматически компактизирован</td>
            <td>67108864</td>
            <td>
            ```sql
            ALTER SYSTEM SET raft_wal_size_max = 67108865;
            ```
            </td>
        </tr>
        <tr>
            <td><span class="sql-cluster">[sql_log](db_config.md#sql_log){.link}</span></td>
            <td>Включение логирования SQL запросов в лог-файл</td>
            <td>false</td>
            <td>
            ```sql
            ALTER SYSTEM SET sql_log = true;
            ```
            </td>
        </tr>
        <tr>
            <td><span class="sql-cluster">[sql_storage_cache_count_max](db_config.md#sql_storage_cache_count_max){.link}</span></td>
            <td>Максимальное количество prepared statement-ов для размещения в LRU-кеше на узлах хранения Vshard</td>
            <td>50</td>
            <td>
            ```sql
            ALTER SYSTEM SET sql_storage_cache_count_max = 60;
            ```
            </td>
        </tr>
        <tr>
            <td><span class="sql-cluster">[sql_storage_cache_size_max](db_config.md#sql_storage_cache_size_max){.link}</span></td>
            <td>Динамический параметр Box API, регулирующий размер LRU-кеша в байтах</td>
            <td>5242880</td>
            <td>
            ```sql
            ALTER SYSTEM SET sql_storage_cache_size_max = 15242880;
            ```
            </td>
        </tr>
        <tr>
            <td><span class="sql-cluster">[sql_motion_row_max](db_config.md#sql_motion_row_max){.link}</span></td>
            <td>Максимальное количество строк в виртуальной таблице, собирающей результаты отдельных локальных запросов</td>
            <td>5000</td>
            <td>
            ```sql
            ALTER SYSTEM SET sql_motion_row_max = 10000;
            ```
            </td>
        </tr>
        <tr>
            <td><span class="sql-cluster">[sql_parse_step_max](db_config.md#sql_parse_step_max){.link}</span></td>
            <td>Максимальное количество шагов разбора текста SQL-запроса</td>
            <td>30000000</td>
            <td>
            ```sql
            ALTER SYSTEM SET sql_parse_step_max = 60000000;
            ```
            </td>
        </tr>
        <tr>
            <td><span class="sql-cluster">[sql_predicate_propagation](db_config.md#sql_predicate_propagation){.link}</span></td>
            <td>Признак распространения условий: вывода новых условий из равенств и переноса условий ближе к данным</td>
            <td>true</td>
            <td>
            ```sql
            ALTER SYSTEM SET sql_predicate_propagation = false;
            ```
            </td>
        </tr>
        <tr>
            <td><span class="sql-cluster">[sql_runtime_concurrency_max](db_config.md#sql_runtime_concurrency_max){.link}</span></td>
            <td>Максимальное количество SQL-запросов, одновременно выполняющихся на одном инстансе</td>
            <td>50</td>
            <td>
            ```sql
            ALTER SYSTEM SET sql_runtime_concurrency_max = 4;
            ```
            </td>
        </tr>
        <tr>
            <td><span class="sql-cluster">[sql_vdbe_opcode_max](db_config.md#sql_vdbe_opcode_max){.link}</span></td>
            <td>Максимальное количество команд при исполнении локального плана с помощью VDBE на узле кластера</td>
            <td>45000</td>
            <td>
            ```sql
            ALTER SYSTEM SET sql_vdbe_opcode_max = 90000;
            ```
            </td>
        </tr>
    </tbody>
</table>
</div>
