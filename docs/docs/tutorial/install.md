# Установка Picodata

Данный раздел содержит сведения об установке Picodata из готовых
пакетов, а также сборке продукта из исходного кода.

## Обзор доступных сборок {: #available_packages }

Мы предоставляем готовые пакеты с Picodata для следующих операционных систем:

- [RHEL 8–9 и совместимые с ним дистрибутивы, например Rocky Linux](#rhel8)
- [Fedora 43–44](#fedora)
- [РЕД ОС 7.x и 8.x](#redos)
- [Astra Linux 1.7 и 1.8 SE](#astra)
- [Debian 12 "Bookworm" и 13 "Trixie"](#debian)
- [Ubuntu 22.04 (Jammy Jellyfish), 24.04 (Noble Numbat), 26.04 (Resolute Raccoon) и совместимые дистрибутивы](#ubuntu)
- [Семейство Alt Linux на основе платформ p9, p10 и p11](#altlinux)
- [ROSA Chrome (платформа 2021.1)](#rosalinux)

Готовые пакеты можно установить как через добавление репозиториев, так и
скачав напрямую — см. [инструкции](#distro_specific_guides) для
отдельных дистрибутивов ниже. Имейте в виду, что готовые пакеты имеют в
качестве "мягкой" зависимости компонент PostgreSQL, содержащий `psql` —
рекомендуемое приложение для [подключения] к Picodata. Это означает, что
пакетный менеджер ОС может установить вместе с Picodata также и пакет с
`psql`.

[подключения]: ../tutorial/connecting.md

Picodata также развивает свой форк Tarantool, который имеет ряд
технологических отличий от стандартного Tarantool, в том числе поддержку
кластерного SQL и дополнительные Rust API. Скачать нашу версию Tarantool
вы также можете по инструкциям ниже.

Также доступны:

- [ночные сборки](#nightly_builds) мастер-веток наших продуктов
- [Docker-образы](#docker_images) с Picodata

<a name="priv"></a>

См. также:

- [Страница загрузки Picodata](https://picodata.io/download/)

!!! note "Примечание"
    Действия по настройке репозиториев Picodata и установке готовых пакетов
    следует производить в терминале с правами администратора. Авторизуйтесь
    под пользователем `root` или повысьте привилегии через `sudo -i`.

## Инструкции для дистрибутивов Linux {: #distro_specific_guides }

### RHEL 8/Rocky 8 {: #rhel8 }

Импортируйте ключ репозитория Picodata, используя следующую команду в
терминале (здесь и далее команды следует вводить с <a href="#priv">правами администратора</a>):

```shell
rpm --import https://download.picodata.io/tarantool-picodata/picodata.gpg.key
```

Подключите репозиторий:

```shell
rpm --import https://download.picodata.io/tarantool-picodata/picodata.gpg.key
echo '
[picodata]
name=Picodata Yum Repo
baseurl=https://download.picodata.io/tarantool-picodata/el/$releasever/$basearch
enabled=1
gpgcheck=1
' > /etc/yum.repos.d/picodata.repo
```

После успешного выполнения команды в вашей системе появится
дополнительный репозиторий в `/etc/yum.repos.d/picodata.repo`.

Установите пакет Picodata, скопировав и вставив в терминал следующие
команды:

```shell
dnf clean all
dnf install -y picodata
```

Для того чтобы установить только пакет с нашей версией Tarantool,
введите следующую команду:

```shell
dnf install -y tarantool-picodata
```

### RHEL 9/Rocky 9 {: #rhel9 }

Создайте файл `/etc/yum.repos.d/picodata.repo`:

```shell
echo '
[picodata]
name=Picodata Yum Repo
baseurl=https://binary.picodata.io/repository/yum/el/$releasever/$basearch/RELEASE
enabled=1
gpgcheck=0'  > /etc/yum.repos.d/picodata.repo
```

Установите Picodata (здесь и далее команды следует вводить с <a href="#priv">правами администратора</a>):

```shell
dnf install -y picodata
```

Для того чтобы установить только пакет с нашей версией Tarantool,
введите следующую команду:

```shell
dnf install -y tarantool-picodata
```

### Fedora 43–44 {: #fedora }

Создайте файл `/etc/yum.repos.d/picodata.repo`:

```shell
echo '
[picodata]
name=Picodata Yum Repo
baseurl=https://binary.picodata.io/repository/yum/fedora/$releasever/$basearch/RELEASE
enabled=1
gpgcheck=0'  > /etc/yum.repos.d/picodata.repo
```

Установите Picodata (здесь и далее команды следует вводить с <a href="#priv">правами администратора</a>):

```shell
dnf install -y picodata
```

Для того чтобы установить только пакет с нашей версией Tarantool,
введите следующую команду:

```shell
dnf install -y tarantool-picodata
```

### РЕД ОС/RED OS 7.x и 8.x {: #redos }

Импортируйте ключ репозитория Picodata, используя следующую команду в
терминале (здесь и далее команды следует вводить с <a href="#priv">правами администратора</a>):

```shell
rpm --import https://download.picodata.io/tarantool-picodata/picodata.gpg.key
```

Подключите репозиторий:

```shell
echo "
[picodata]
name=Picodata Yum Repo
baseurl=https://download.picodata.io/tarantool-picodata/redos/\$releasever/\$basearch
enabled=1
gpgcheck=1
" > /etc/yum.repos.d/picodata.repo
```

Установите пакет Picodata, скопировав и вставив в терминал следующие
команды:

```shell
dnf clean all
dnf install -y picodata
```

Для того чтобы установить только пакет с нашей версией Tarantool,
введите следующую команду:

```shell
dnf install -y tarantool-picodata
```

### Astra Linux 1.7/1.8 SE {: #astra }

Подключите репозиторий Picodata, используя следующие команды в терминале
(здесь и далее команды следует вводить с <a href="#priv">правами администратора</a>):

```shell
apt-get update
apt-get install -y --no-install-recommends gpg curl apt-transport-https software-properties-common
curl -s https://download.picodata.io/tarantool-picodata/picodata.gpg.key | gpg --no-default-keyring --keyring gnupg-ring:/etc/apt/trusted.gpg.d/picodata.gpg --import
chmod 644 /etc/apt/trusted.gpg.d/picodata.gpg
```

Создайте файл `/etc/apt/sources.list.d/picodata.list`.

Для версии 1.7 SE:

```shell
echo '
deb [arch=amd64] https://download.picodata.io/tarantool-picodata/astra/ 1.7 main
' > /etc/apt/sources.list.d/picodata.list
```

Для версии 1.8 SE:

```shell
echo '
deb [arch=amd64] https://download.picodata.io/tarantool-picodata/astra/ 1.8 main
' > /etc/apt/sources.list.d/picodata.list
```

Обновите список источников:

```shell
apt-get update
```

Установите пакет Picodata, скопировав и вставив в терминал следующую
команду:

```shell
apt install picodata
```
`
Для того чтобы установить только пакет с нашей версией Tarantool, введите следующую команду:

```shell
apt install tarantool-picodata
```

Для работы в режиме _Замкнутой программной среды (ЗПС)_ выполните дополнительную команду:

```shell
curl -s https://download.picodata.io/tarantool-picodata/astra/picodata_pub.key -o /etc/digsig/keys/picodata_pub.key
```

После этого потребуется перезагрузка.

### Debian 12–13 {: #debian }

Подключите репозиторий Picodata, используя следующие команды в терминале (здесь и далее команды следует вводить с <a href="#priv">правами администратора</a>):

```shell
curl -s https://download.picodata.io/tarantool-picodata/picodata.gpg.key | gpg --no-default-keyring --keyring gnupg-ring:/etc/apt/trusted.gpg.d/picodata.gpg --import
chmod 644 /etc/apt/trusted.gpg.d/picodata.gpg
```

Создайте файл `/etc/apt/sources.list.d/picodata.list`:

```shell
. /etc/os-release
echo "
deb [arch=amd64] https://download.picodata.io/tarantool-picodata/debian/ $VERSION_CODENAME main
" > /etc/apt/sources.list.d/picodata.list
```

Обновите список источников:

```shell
apt-get update
```

Установите пакет Picodata, скопировав и вставив в терминал следующую команду:

```shell
apt install picodata
```

Для того чтобы установить только пакет с нашей версией Tarantool,
введите следующую команду:

```shell
apt install tarantool-picodata
```

### Ubuntu 22.04, 24.04, 26.04 {: #ubuntu }

Подключите репозиторий Picodata, используя следующие команды в терминале (здесь и далее команды следует вводить с <a href="#priv">правами администратора</a>):

```shell
curl -s https://download.picodata.io/tarantool-picodata/picodata.gpg.key | gpg --no-default-keyring --keyring gnupg-ring:/etc/apt/trusted.gpg.d/picodata.gpg --import
chmod 644 /etc/apt/trusted.gpg.d/picodata.gpg
```

Создайте файл `/etc/apt/sources.list.d/picodata.list`:

```shell
. /etc/os-release
echo "
deb [arch=amd64] https://download.picodata.io/tarantool-picodata/ubuntu/ $VERSION_CODENAME main
" > /etc/apt/sources.list.d/picodata.list
```

Обновите список источников:

```shell
apt-get update
```

Установите пакет Picodata, скопировав и вставив в терминал следующую
команду:

```shell
apt install picodata
```

Для того чтобы установить только пакет с нашей версией Tarantool,
введите следующую команду:

```shell
apt install tarantool-picodata
```

### Alt Linux (платформа p10) {: #altlinux }

Подключите репозиторий Picodata, используя следующие команды в терминале
(здесь и далее команды следует вводить с <a href="#priv">правами администратора</a>)):

```shell
apt-get install -y gpg curl apt-https
curl -s https://download.picodata.io/tarantool-picodata/picodata.gpg.key | gpg --no-default-keyring --keyring gnupg-ring:/usr/lib/alt-gpgkeys/pubring.gpg --import
echo "
rpm [picodata] https://download.picodata.io/tarantool-picodata/altlinux p10/x86_64 main
rpm [picodata] https://download.picodata.io/tarantool-picodata/altlinux p10/x86_64 debuginfo
rpm-src [picodata] https://download.picodata.io/tarantool-picodata/altlinux p10/x86_64 main
" > /etc/apt/sources.list.d/picodata.list
echo '
simple-key "picodata" {
       Fingerprint "2EB992F946D6AD71A035BC5B6F7E9F5C3F63892C";
       Name "kdy@picodata.io";
}
' > /etc/apt/vendors.list.d/picodata.list
```

Обновите список источников:

```shell
apt-get update
```

Установите пакет Picodata, скопировав и вставив в терминал следующую
команду:

```shell
apt-get install picodata
```

Для того чтобы установить только пакет с нашей версией Tarantool,
введите следующую команду:

```shell
apt-get install tarantool-picodata
```

### ROSA Chrome (платформа 2021.1) {: #rosalinux }

Подключите репозиторий Picodata, используя следующие команды в терминале (здесь и далее команды следует вводить с <a href="#priv">правами администратора</a>)):

```shell
rpm --import https://download.picodata.io/tarantool-picodata/picodata.gpg.key
echo "
[picodata]
name=Picodata Yum Repo
baseurl=https://download.picodata.io/tarantool-picodata/rosa/\$releasever/\$basearch
enabled=1
gpgcheck=1
" > /etc/yum.repos.d/picodata.repo
```

Установите пакет Picodata, скопировав и вставив в терминал следующую
команду:

```shell
dnf install picodata
```

Для того чтобы установить только пакет с нашей версией Tarantool,
введите следующую команду:

```shell
dnf install tarantool-picodata
```

### Ночные сборки {: #nightly_builds }

Подключите репозиторий ночных сборок с помощью следующей команды:

```shell
curl -L https://download.binary.picodata.io/tarantool-picodata/install.sh | bash
```

!!! warning "Внимание!"
    Одновременное использование репозиториев Picodata
    для релизных сборок и ночных невозможно!

### Docker-образы {: #docker_images }

Доступны Docker-образы с Picodata, в том числе, distroless:

```shell
docker pull picodata/picodata:latest
docker pull picodata/picodata:<номер версии>
docker pull picodata/picodata-distroless:<номер версии>
```

Сборка из мастера:

```shell
docker pull docker.binary.picodata.io/picodata:master
docker pull docker.binary.picodata.io/picodata:master-distroless
```

Примеры команд:

```shell
docker pull picodata/picodata:26.2.1
docker pull picodata/picodata:26
docker pull picodata/picodata-distroless:26.2
docker pull docker.binary.picodata.io/picodata:master
```

Образы собраны на базе ОС Rocky Linux 8, доступны под архитектуры x86 и arm.

## Установка из исходного кода {: #installing_from_sources }

Вы можете также собрать Picodata из исходного кода в Linux и macOS,
используя инструкции ниже.

### Необходимые инструменты {: #prerequisites }

<!--
IMPORTANT
Указанная здесь версия rust должна быть согласована с Cargo.toml, см:
https://git.picodata.io/core/picodata/-/blob/master/Cargo.toml#L6
-->

- [Rust и Cargo](http://www.rustup.rs) 1.100.1 или новее
- cmake 3.16 или новее
- gcc, g++
- libstdc++-static
- openssl
- NodeJS и Yarn 4 (требуются для сборки веб-интерфейса Picodata)

### Установка зависимостей для сборки {: #build_dependencies }

#### Rust и Cargo {: #rust_and_cargo }

Установка Rust и Cargo универсальна для всех поддерживаемых ОС:

```shell
curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh
source "$HOME/.cargo/env"
```

#### NodeJS  {: #nodejs }

Установите NodeJS для вашей ОС:

??? example "RHEL 8/9 и деривативы, Fedora 43–44"
    ```shell
    curl -sL https://rpm.nodesource.com/setup_lts.x | sudo bash -
    sudo dnf install nodejs
    ```

??? example "Ubuntu 22.04 и 24.04"
    ```shell
    sudo apt update
    sudo apt install -y curl gpg ca-certificates
    curl -fsSL https://nodesource.com | sudo -E bash -
    sudo apt install -y nodejs
    sudo corepack enable
    ```

??? example "Ubuntu 26.04"
    ```shell
    sudo apt update
    sudo apt install -y curl gnupg ca-certificates
    curl -fsSL https://deb.nodesource.com/setup_24.x | sudo -E bash -
    sudo apt install -y nodejs
    ```

??? example "Alt Server p10"
    ```shell
    su -
    apt-get install curl
    curl https://raw.githubusercontent.com/creationix/nvm/master/install.sh | bash
    source ~/.bashrc
    nvm install --lts
    ```

??? example "macOS"
    Установите NodeJS при помощи пакетного менеджера [Brew](https://brew.sh).<br>
    Установка Brew:
    ```shell
    /bin/bash -c "$(curl -fsSL https://raw.githubusercontent.com/Homebrew/install/HEAD/install.sh)"
    ```
    Установка NodeJS:
    ```
    brew install node
    ```

#### Yarn {: #yarn }

Для сборки веб-интерфейса требуется Yarn 4. Рекомендуем использовать
Corepack, который сам установит необходимую версию Yarn, поэтому
придерживайтесь следующего порядка действий:

- убедитесь, что в системе не используется Yarn, поставляемый в виде пакета для ОС
- включите Corepack: `corepack enable`
- если предыдущая команда не выполняется из-за отсутствия Corepack,
  установите его командой `npm install -g corepack` (возможно,
  потребуются права администратора ОС), после чего выполните команду
  `corepack enable`

<!--
Далее приведены команды для установки остальных зависимостей под разные ОС.

??? example "RHEL 8/9 и деривативы, Fedora 41-43"
    Только для ОС, основанных на RHEL 8/9:
    ```shell
    sudo dnf config-manager --set-enabled powertools
    ```
    Установка общих зависимостей для сборки:
    ```shell
    sudo dnf in -y gcc gcc-c++ make perl automake libtool cmake git patch libstdc++-static openssl-devel
    ```


??? example "Ubuntu 22.04 и 24.04"
    Установка общих зависимостей для сборки:
    ```shell
    sudo apt-get install build-essential git cmake autoconf libtool curl libssl-dev pkg-config -y
    ```


??? example "Alt Server p10 и p11"
    Установка общих зависимостей для сборки:
    ```shell
    su -
    apt-get install -y gcc gcc-c++ cmake git patch libstdc++-devel-static libgomp-devel-static libssl-devel-static autoconf systemd-devel automake make libtool clang
    ```

??? example "macOS"
    Сборка под macOS почти не отличается от таковой в Linux. Потребуется
    macOS 10.15 Catalina, либо более новая версия (11+).
    Установите актуальные версии [Rust и
    Cargo](https://rustup.rs), а также NodeJS и Corepack.
-->

### Получение исходного кода {: #getting_sources }

Получите исходный код Picodata и установите общие зависимости для сборки (для всех [поддерживаемых ОС](#available_packages)):

```shell
git clone https://github.com/picodata/picodata.git --recursive && cd picodata
curl https://download.picodata.io/tarantool-picodata/install_builddeps.sh | bash
```

!!! note "Примечание"
    Перед выполнением этих команд убедитесь, что в системе присутствуют Git и Curl.

### Сборка {: #building }

Используйте приведенные ниже команды для сборки Picodata. Для получения
debug-версии:

```shell
make build
```

Для получения release-версии:

```shell
make build-release-pkg
```

Исполняемый файл `picodata` появится в директории `target/debug` или
`target/release` соответственно. Далее его следует скопировать в
директорию, входящую в `$PATH`, например в `/usr/bin` или
`/usr/local/bin`.

### Проверка установки {: #post_install_check }

Когда программное обеспечение Picodata установлено, то можно проверить
наличие в системе основного исполняемого файла `picodata`, используя
следующую команду:

```shell
which picodata
```

Ответом на нее должно быть значение `/usr/bin/picodata`, либо — если вы
устанавливали ПО вручную с другим префиксом — иное расположение,
включенное в `$PATH`. Чтобы убедиться в работоспособности ПО, а также
посмотреть его версию, используйте следующую команду:

```shell
picodata --help
```

В состав ПО также включены юнит-тесты, позволяющие проверить
работоспособность основных функций. Юнит-тесты можно запустить следующей
командой:

```shell
picodata test
```

Пример вывода команды:

```shell
running 6 tests
test test_traft_pool ... ok
test test_storage_peers ... ok
test test_storage_state ... ok
test test_storage_log ... ok
test test_mailbox ... ok
test test_version ... ok

test result: ok. 6 passed; 0 failed; finished in 0.88s
```

## Обновление Picodata {: #update_picodata }

См. [Обновление кластера](../admin/cluster_update.md).

## Удаление Picodata {: #uninstall_picodata }

Порядок действий для удаления Picodata:

- перед удалением необходимо остановить все запущенные на данном хосте
  инстансы Picodata
- для каждого инстанса требуется удалить его рабочую директорию
  ([instance_dir](../reference/config.md#instance_instance_dir))
- если Picodata была установлена из готового пакета для определенной ОС,
  то следует удалить этот пакет, используя системный менеджер пакетов
  (например, `sudo apt remove picodata` или `sudo dnf remove picodata`)
- если Picodata была собрана из исходного кода, то необходимо удалить
  исполняемый файл `picodata`. Если этот файл был ранее помещен в одну
  из директорий, входящих в `$PATH`, то следует явно удалить его оттуда:
  `sudo rm -rf $(which picodata)`. После этого следует удалить
  директорию с Git-репозиторием Picodata
- после удаления следует удостовериться, что команда `which picodata`
  сигнализирует об отсутствии исполняемого файла `picodata` в `$PATH`

См. также:

- [Запуск Picodata](run.md)
- [Аргументы командной строки Picodata](../reference/cli.md)
