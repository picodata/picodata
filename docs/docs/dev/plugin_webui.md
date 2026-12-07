# Разработка веб-интерфейса плагина

Плагин может добавить собственные страницы в веб-интерфейс Picodata. Страницы объявляются
в манифесте плагина, а их код, стили и переводы поставляются в одном пакете с серверной
частью. Picodata добавляет страницы в боковое меню и позволяет использовать их с тем же пользователем.

![Пример плагина в боковом меню Picodata](../images/plugin-webui-dashboard-menu.png)

В этом руководстве создадим страницу плагина `ui_example` версии `0.1.0`.
Она будет показывать текущие язык и тему, использовать стили Picodata и
открываться по адресу `/plugin/ui_example/dashboard`.

## Подготовка {: #prerequisites }

Потребуются Picodata с поддержкой [WebUI](../tutorial/webui.md) и включенным HTTP-сервером
(`--http-listen`), Node.js и npm, а также
[Pike](plugin_create.md#install_pike).

Если у вас еще нет плагина, создайте его
[из шаблона Pike](plugin_create.md#create_plugin_with_pike):

```shell
cargo pike plugin new ui_example --without-git
cd ui_example
```

Далее все пути указаны относительно корня этого проекта. Сервис
`example_service`, созданный шаблоном, оставим без изменений. Если вы добавляете
страницу к существующему плагину, используйте его имя, версию и сервисы.

Создайте отдельный проект фронтенда:

```shell
mkdir front
cd front
npm init -y
```

Для установки npm-пакетов Picodata используйте репозиторий
`https://binary.picodata.io/repository/npm/`.
Создайте файл `.npmrc` в `front/`:

```ini title="front/.npmrc"
@picodata:registry=https://binary.picodata.io/repository/npm/
```

Установите зависимости:

```shell
npm install @picodata/ui-kit
npm install --save-dev vite typescript @picodata/webui-sdk-dev
```

Пакет `@picodata/ui-kit` содержит типы SDK и элементы оформление (дизайн-токены).

## Минимальная страница {: #page }

Точка входа страницы — ES-модуль, который экспортирует по умолчанию класс,
наследующий `HTMLElement`. Плагин не вызывает `customElements.define()`:
регистрацией тега и созданием экземпляра занимается оболочка Picodata.

Создайте `front/src/page.ts`:

```typescript title="front/src/page.ts"
import type { WebuiPageElement, WebuiSdk } from "@picodata/ui-kit";

export default class Dashboard extends HTMLElement implements WebuiPageElement {
  webuiSdk!: WebuiSdk;
  private readonly root = this.attachShadow({ mode: "open" });
  private subscriptions: Array<() => void> = [];

  connectedCallback() {
    this.root.innerHTML = `
      <style>
        :host {
          display: block;
          height: 100%;
          overflow: auto;
          font-family: var(--pico-font-family);
          color: var(--pico-color-text-primary);
          background: var(--pico-color-bg-light);
        }
        section {
          margin: 24px;
          padding: 24px;
          border-radius: var(--pico-radius-default);
          box-shadow: var(--pico-shadow-elevation-1);
        }
      </style>
      <section>
        <h1>Dashboard</h1>
        <p id="context"></p>
      </section>
    `;

    const renderContext = () => {
      this.root.querySelector("#context")!.textContent =
        `Locale: ${this.webuiSdk.getLocale()}, theme: ${this.webuiSdk.theme}`;
    };

    renderContext();
    this.subscriptions = [
      this.webuiSdk.onLocaleChange(renderContext),
      this.webuiSdk.onThemeChange(renderContext),
    ];
  }

  disconnectedCallback() {
    this.subscriptions.forEach((unsubscribe) => unsubscribe());
    this.subscriptions = [];
  }
}
```

Shadow DOM изолирует стили страницы от стилей оболочки. Для него задайте
`:host { display: block; height: 100%; }`, чтобы страница занимала высоту
точки монтирования. Можно обойтись без Shadow DOM, но тогда отсутствие конфликтов глобальных
стилей нужно будет проверить на стороне плагина.

При уходе со страницы оболочка удаляет элемент и освобождает его SDK.
В `disconnectedCallback()` освободите подписки, таймеры, сокеты, отмените
незавершенные запросы. Страница
должна корректно открываться повторно, в том числе после отключения
и повторного включения плагина.

## Сборка ES-модуля {: #build }

Настройте Vite в режиме библиотеки. Результат сборки должен попасть в
директорию `webui/` в корне плагина:

```javascript title="front/vite.config.mjs"
import { defineConfig } from "vite";
import { fileURLToPath } from "node:url";

export default defineConfig({
  base: "./",
  build: {
    outDir: "../webui",
    emptyOutDir: true,
    lib: {
      entry: fileURLToPath(new URL("./src/page.ts", import.meta.url)),
      formats: ["es"],
      fileName: () => "page.js",
    },
  },
});
```

Соберите страницу из `front/`:

```shell
npx vite build
```

Оболочка загружает `page.js` через динамический `import()`, поэтому сборка
должна сохранять `default export` класса. HTML-страница, IIFE или скрипт,
который сам регистрирует custom element, не подходят для этого контракта.
Браузер должен разрешать все импорты собранного модуля: зависимости времени
выполнения включайте в сборку. React, MUI и другие библиотеки оболочки
не предоставляются плагину как общие зависимости.

В примере CSS находится внутри Shadow DOM. Если ваш сборщик выделяет CSS
в отдельный файл, загрузите его в Shadow DOM самостоятельно: импорт
JavaScript-модуля не подключает такой CSS автоматически. Дополнительные
элементы и изображения также должны войти в `webui/`. Для ресурсов рядом
с модулем используйте относительные URL, например
`new URL("./image.svg", import.meta.url)`, а не пути от корня WebUI.

## Манифест и подписи в меню {: #manifest }

Добавьте секцию `webui:` в `manifest.yaml.template` **на верхнем уровне**,
рядом с `services:`. Сохраните имеющиеся параметры сервисов, конфигурацию и миграции.
Например, для нового плагина манифест после подстановки версии имеет вид:

```yaml title="manifest.yaml"
name: ui_example
description: Plugin with a WebUI page
version: 0.1.0
services:
  - name: example_service
    description: example service
    default_configuration:
      value: example
migration: []
webui:
  - slug: dashboard
    title: dashboard.title
    entry: page.js
    auth: cluster
```

Pike генерирует этот файл из `manifest.yaml.template` при сборке.
Новые значения `webui` необходимо добавить в шаблон.

| Поле страницы | Значение |
| --- | --- |
| `slug` | Уникальное в пределах плагина имя страницы; для примера — `dashboard`. Используйте простое имя сегмента URL, например буквы, цифры и дефисы. |
| `title` | Ключ перевода подписи страницы в боковом меню. |
| `entry` | Путь к ES-модулю **относительно `assets/webui/`** в установленном плагине. Для `webui/page.js` укажите `page.js`, без префикса `webui/` или `assets/webui/`. |
| `auth` | Необязательное поле: `cluster` по умолчанию или `plugin`. |

При установке Picodata проверяет уникальность `slug` и существование файла
`entry`. Абсолютные пути и выход из директории через `..` не допускаются.
Порядок записей в `webui:` задает порядок страниц внутри группы плагина
в боковом меню. Отсутствие секции означает, что у плагина нет страниц.

Создайте файлы переводов **после сборки Vite**, поскольку `emptyOutDir`
очищает `webui/`:

```shell
mkdir -p ../webui/i18n
```

```json title="webui/i18n/ru.json"
{
  "plugin.title": "Пример плагина",
  "dashboard.title": "Обзор"
}
```

```json title="webui/i18n/en.json"
{
  "plugin.title": "Example plugin",
  "dashboard.title": "Dashboard"
}
```

Оболочка запрашивает `/plugin-ui/ui_example/0.1.0/i18n/<locale>.json`.
Для отсутствующего перевода используется русская локаль, затем сам
ключ страницы; подпись группы без перевода `plugin.title` заменяется именем плагина.
Текст внутри custom element плагин переводит самостоятельно с помощью `getLocale()` и `onLocaleChange()`.

Для повторяемой сборки можно хранить словари в `front/public/i18n/`:
Vite скопирует их в `webui/i18n/` и тогда не потребуется восстанавливать
их вручную после каждой сборки.

## Упаковка и пути на диске {: #packaging }

Добавьте `webui` в элемент `custom_assets` скрипта, который будет использован Pike для сборки:

```rust title="build.rs"
use pike::helpers::build;

fn main() {
    let params = build::ParamsBuilder::default()
        .custom_assets(["webui"])
        .build()
        .unwrap();
    build::main(&params);
}
```

Если в проекте уже есть дополнительные ассеты, добавьте `webui` в их список.
`custom_assets` задается в `build.rs`, а не в `manifest.yaml`. Пути считаются
от корня проекта плагина. Pike копирует директорию под ее именем в `assets/`:

| Этап | Путь к точке входа |
| --- | --- |
| После сборки фронтенда | `<project>/webui/page.js` |
| После `cargo build` | `<project>/target/debug/ui_example/0.1.0/assets/webui/page.js` |
| После распаковки пакета в `share_dir` | `<share_dir>/ui_example/0.1.0/assets/webui/page.js` |
| URL статического файла | `/plugin-ui/ui_example/0.1.0/page.js` |
| URL страницы в оболочке | `/plugin/ui_example/dashboard` |

Переместитесь выше, в корень плагина, и соберите пакет:

```shell
cd ..
cargo pike plugin pack
```

Pike собирает серверную часть и создает архив в `target/`. Он не запускает
Vite: фронтенд должен быть собран **до** Cargo/Pike. Для локальной проверки без архива достаточно `cargo build`.

После распаковки архива в `share_dir` на каждом инстансе должно получиться:

```text
<share_dir>/
└── ui_example/
    └── 0.1.0/
        ├── manifest.yaml
        ├── libui_example.so
        └── assets/
            └── webui/
                ├── page.js
                └── i18n/
                    ├── ru.json
                    └── en.json
```

Миграции и остальные файлы плагина также остаются в пакете. При ручной
установке без Pike создайте ту же структуру `assets/webui/` самостоятельно.
Picodata раздает ассеты при включении плагина независимо от размещения его сервисов
на тирах и отключает конечную точку при отключении плагина.

## Контракт `webuiSdk` {: #sdk }

Типы экспортируются из корня `@picodata/ui-kit` и используются через
`import type`. SDK присваивается конкретному экземпляру страницы; глобального
объекта SDK нет.

| Член `WebuiSdk` | Контракт |
| --- | --- |
| `readonly version: string` | SemVer контракта SDK, совпадающий с версией UI Kit оболочки. Это не версия плагина и не версия Picodata. |
| `readonly apiBaseUrl: string` | Базовый URL API. В текущей оболочке — пустая строка для запросов к тому же origin. |
| `readonly theme: "light" \| "dark"` | Текущая тема. |
| `getLocale(): string` | Текущая локаль, например `ru` или `en`. |
| `onThemeChange(listener): () => void` | Подписка на изменения темы; listener получает новую тему. Возвращает функцию отписки. |
| `onLocaleChange(listener): () => void` | Подписка на изменения локали; listener получает новую локаль. Возвращает функцию отписки. |
| `getSessionToken(): string` | Синхронно возвращает текущий access-токен сессии Picodata или пустую строку при отсутствии сессии. Само чтение не проверяет срок действия токена. |
| `refreshSession(): Promise<string>` | Просит оболочку обновить сессию и возвращает новый access-токен. Параллельные обновления объединяются оболочкой. |
| `reportFatalError(error: unknown): void` | Сообщает о невосстановимой ошибке; оболочка размонтирует страницу и показывает общий экран ошибки. |

При несовместимом изменении контракта до версии `1.0.0` повышается minor-версия
UI Kit. Учитывайте `webuiSdk.version` при поддержке разных выпусков оболочки.
Исключения асинхронного кода и ошибки рендера используемого фреймворка
обрабатывает сам плагин: при необходимости передайте их в `reportFatalError()`.
Не включайте учетные данные в сообщение об ошибке.

### Запросы и обновление сессии {: #session }

В режиме `auth: cluster` страница требует входа в Picodata. Перед каждым
запросом читайте `getSessionToken()`, а не сохраняйте токен при монтировании.
Передавайте его как `Authorization: Bearer <token>` только доверенному API.
Сам SDK не отправляет запросы страницы и не повторяет их автоматически.

Пример для GET-запроса к API кластера с одной повторной попыткой после 401:

```typescript title="front/src/api.ts"
import type { WebuiSdk } from "@picodata/ui-kit";

export async function getClusterJson(
  sdk: WebuiSdk,
  path: string,
  signal: AbortSignal,
): Promise<unknown> {
  // Принимаем только пути API кластера, а не произвольные внешние URL.
  if (!path.startsWith("/api/v1/")) throw new Error("Invalid API path");

  const send = () => fetch(`${sdk.apiBaseUrl}${path}`, {
    signal,
    headers: { Authorization: `Bearer ${sdk.getSessionToken()}` },
  });

  let response = await send();
  if (response.status === 401) {
    await sdk.refreshSession();
    if (signal.aborted || !sdk.getSessionToken()) {
      throw new DOMException("Request cancelled", "AbortError");
    }
    response = await send();
  }
  if (!response.ok) throw new Error(`HTTP ${response.status}`);
  return response.json();
}
```

Передавайте сигнал `AbortController` страницы и вызывайте `abort()` при
отключении; не применяйте поздний ответ к уже закрытой странице.
Для запросов, изменяющих данные, повтор должен учитывать идемпотентность
конкретной операции.

`refreshSession()` отклоняет Promise с ошибкой типа `WebuiSessionError`:
`code: "SESSION_EXPIRED"` означает, что сессию восстановить нельзя,
`code: "REFRESH_FAILED"` — что обновление не удалось, например из-за сети.
Не создавайте бесконечный цикл повторов. Ответ 403 означает недостаток прав
и не требует обновления токена. Не реализуйте собственный refresh сессии
Picodata и не храните ее токены отдельно от оболочки.

`auth: plugin` предназначен для страниц с собственной аутентификацией,
например OIDC. Такая страница видна и монтируется без входа в Picodata;
ее серверная часть сама проверяет личность и права пользователя. SDK
продолжает предоставлять тему и локаль, но сессии Picodata может не быть.
Этот режим не отключает аутентификацию API кластера. В обоих режимах
видимость страницы в меню не заменяет авторизацию операций на сервере.

## Дизайн-токены {: #design_tokens }

Оболочка подключает `@picodata/ui-kit/tokens.css` на уровне документа.
CSS-переменные `--pico-*` наследуются внутрь Shadow DOM, поэтому встроенная
страница из примера уже получает шрифт, цвета, радиус и тень Picodata.
Повторно включать таблицу токенов в ее production-сборку не требуется.

Для автономного превью подключите CSS в точке входа документа:

```typescript
import "@picodata/ui-kit/tokens.css";
```

Таблица стилей также содержит `@font-face` и ссылки на файлы шрифтов Montserrat,
которые поставляются с пакетом. Для настройки собственного UI-фреймворка
можно получить типизированные значения:

```typescript
import { tokens } from "@picodata/ui-kit/tokens";

const primaryColor = tokens.palette.primary.main;
```

Доступны также `@picodata/ui-kit/tokens.json` и `@picodata/ui-kit/tokens.ts`.
Сопоставляйте токены с настройками Tailwind/MUI своего плагина; пакет
не содержит готовых компонентов или общего React-рантайма. При использовании
Emotion направляйте его стили в Shadow DOM страницы. Для реакции на тему
в JavaScript служат `theme` и `onThemeChange()`: текущий пакет содержит
одну таблицу токенов, и смена значения темы сама по себе не создает темную палитру.

## Автономное превью {: #preview }

Создайте отдельную точку входа, которая устанавливает dev-SDK до монтирования
страницы. Production entry `src/page.ts` не должен импортировать этот файл:

```html title="front/index.html"
<!doctype html>
<html lang="ru">
  <head><meta charset="UTF-8"><title>Plugin preview</title></head>
  <body>
    <div id="app"></div>
    <script type="module" src="/src/preview.ts"></script>
  </body>
</html>
```

```typescript title="front/src/preview.ts"
import "@picodata/ui-kit/tokens.css";
import { mountPluginPage } from "@picodata/webui-sdk-dev";
import Dashboard from "./page";

const preview = mountPluginPage(document.querySelector<HTMLElement>("#app")!,
  Dashboard, {
    plugin: "ui_example",
    slug: "dashboard",
    version: "0.1.0",
    theme: "light",
    locale: "ru",
    apiBaseUrl: "",
    token: "",
  });

if (import.meta.hot) import.meta.hot.dispose(() => preview.dispose());
```

Запустите из `front/` команду `npx vite`.
Страница примера не обращается к API, поэтому для нее достаточно пустого
токена. Установка dev-SDK сама по себе не создает сессию Picodata. 
Для запросов к dev-кластеру передайте токен во время выполнения и настройте
прокси dev-сервера или CORS серверной части. Не включайте действительный
токен в исходники или сборку.

`preview.setLocale("en")` и `preview.setTheme("dark")` позволяют проверить
подписки страницы. При завершении превью вызывайте `preview.dispose()`.

Production-сборка по-прежнему использует `src/page.ts` и dev-SDK и его
обертка не должны попасть в граф импортов этой сборки.

## Установка и проверка {: #verification }

Установите пакет на инстансы кластера, настроив `--share-dir` и
`--http-listen`, как описано в [управлении плагинами](plugin_mgmt.md).
Для нового плагина выполните в административной SQL-консоли:

```sql
CREATE PLUGIN ui_example 0.1.0;
ALTER PLUGIN ui_example 0.1.0 ADD SERVICE example_service TO TIER default;
ALTER PLUGIN ui_example 0.1.0 ENABLE;
```

Если шаблон содержит миграции, перед включением примените их с помощью
[`ALTER PLUGIN ... MIGRATE TO`](../reference/sql/alter_plugin.md).
Для локального кластера из шаблона можно вместо ручной установки использовать
`cargo pike run --with-web-auth`: Pike установит и включит плагин, сохранив
аутентификацию WebUI. Предварительно [соберите фронтенд](#build).

Проверьте результат:

1. Войдите в WebUI Picodata. В боковом меню должна появиться группа
   «Пример плагина» со страницей «Обзор».
2. Откройте `/plugin/ui_example/dashboard`. Должны появиться заголовок
   `Dashboard` и текущие язык и тема.
3. В инструментах разработчика браузера проверьте ответ
   `GET /api/v1/plugin-ui/pages`: для страницы должны быть указаны
   `plugin: ui_example`, `version: 0.1.0`, `entry: page.js`, `auth: cluster`.
   Без аутентификации этот endpoint возвращает только страницы `auth: plugin`.
4. Проверьте загрузку `/plugin-ui/ui_example/0.1.0/page.js` и файлов
   `i18n/ru.json`, `i18n/en.json`. Если файл не найден, проверьте наличие
   `assets/webui/` на том инстансе, который обслуживает HTTP-запрос.
5. Смените язык, уйдите со страницы и откройте ее снова. Проверьте обновление
   контекста и отсутствие оставшихся подписок или фоновых запросов.
6. Выполните `ALTER PLUGIN ui_example 0.1.0 DISABLE;`: страницы должны
   исчезнуть из списка и меню, статический маршрут должен перестать работать.

Если при установке возникает ошибка о несуществующем `entry`, убедитесь,
что фронтенд собран до Cargo, `webui` указан в `custom_assets`, а в манифесте
стоит `entry: page.js`, а не `entry: webui/page.js`. Если модуль загружается,
но страница не монтируется, проверьте его `default export` и сообщения
консоли браузера. Ошибки загрузки модуля и регистрации элемента оболочка
показывает как ошибку страницы.

При выпуске новой версии поставляйте ассеты вместе с новым манифестом и
версией плагина. Версия входит в URL ассетов и имя custom element: после
обновления оболочка загружает новую версию.
