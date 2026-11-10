# @picodata/webui-sdk-dev

Run the same plugin page locally and inside Picodata. This package implements
the SDK contract from `@picodata/ui-kit` and provides a small custom element
mounting helper. It has no React or MUI runtime dependency.

## Installation

Configure the Picodata Nexus registry as described in the
[UI Kit README](https://git.picodata.io/core/picodata/-/blob/master/webui/packages/ui-kit/README.md), then install:

```bash
yarn add @picodata/ui-kit
yarn add --dev @picodata/webui-sdk-dev
```

The SDK supports modern browsers with Custom Elements, ES modules, and
`AbortController`.

## Quick Start

The production page exports an `HTMLElement` class and uses only the SDK types:

```ts
import type { WebuiPageElement, WebuiSdk } from "@picodata/ui-kit";

export default class Page extends HTMLElement implements WebuiPageElement {
  webuiSdk!: WebuiSdk;
  private unsubscribe?: () => void;

  connectedCallback() {
    this.textContent = this.webuiSdk.getLocale();
    this.unsubscribe = this.webuiSdk.onLocaleChange((locale) => {
      this.textContent = locale;
    });
  }

  disconnectedCallback() {
    this.unsubscribe?.();
  }
}
```

Create a separate preview entry point:

```ts
import "@picodata/ui-kit/tokens.css";
import { mountPluginPage } from "@picodata/webui-sdk-dev";
import Page from "./page";

const preview = mountPluginPage(
  document.querySelector<HTMLElement>("#app")!,
  Page,
  {
    plugin: "example",
    slug: "dashboard",
    version: "0.1.0",
    theme: "light",
    locale: "en",
    apiBaseUrl: "",
    token: "",
  }
);

preview.setTheme("dark");
preview.setLocale("ru");
```

Call `preview.dispose()` when leaving the preview or disposing its entry module.
With Vite, register cleanup for hot reload:

```ts
if (import.meta.hot) import.meta.hot.dispose(() => preview.dispose());
```

Build the production bundle from `page.ts`, not the preview entry. Only the
preview imports this package and the tokens stylesheet; in Picodata the host
provides both. Using a devDependency alone does not exclude code from a bundle:
the production import graph must not include the preview entry.

## SDK Context

`installWebuiSdk(element, options)` assigns `element.webuiSdk` and returns a
controller with `sdk`, `setToken`, `setTheme`, `setLocale`, and `dispose`.
If the element already has an SDK, it leaves the property untouched and returns
`undefined`, including when the SDK is inherited or readonly. No global SDK is
installed. Call the installer before connecting the element to the document.

Defaults are an empty token and API base URL, light theme, and `en` locale.
The controller notifies subscribers only when a value changes. Disposing it
clears subscriptions, stops notifications, aborts an in-flight refresh, and
makes the token accessor return an empty string. A mounted preview owns its
SDK; call `preview.dispose()` to remove its element and release the SDK together.

The SDK's `version` identifies the UI Kit contract used at build time. The dev
package has its own SemVer version. Neither is the plugin version used in the
custom element tag.

Theme and locale changes exercise SDK subscriptions. The plugin is responsible
for reacting to them, just as it is inside the host. The UI Kit currently ships
one token stylesheet; setting `theme` does not invent a dark token palette.

## Authentication and Requests

Installing the SDK does not log in or create a Picodata session. Obtain a token
from a development cluster and pass it at runtime through `token` or `setToken`.
Tokens are held in memory, never written to browser storage. Do not commit a
real token into the preview source or include it in a production bundle.

The SDK does not proxy or replay requests. Page code uses `apiBaseUrl` when
constructing its own requests. For a backend on another origin, configure a
proxy in your development server or enable the backend's intended CORS policy.
Cookies and a plugin's own OIDC flow still require the corresponding backend.

Without a token, `refreshSession()` rejects with `SESSION_EXPIRED`. With a token
but no refresh callback, it rejects with `REFRESH_FAILED`. To supply refresh
behavior, pass a `refreshSession({ token, apiBaseUrl, signal })` callback returning
a promise for a new token. Concurrent calls share the same promise. Throw an
error with `code: "SESSION_EXPIRED"` if the session cannot be recovered; other
errors produce `REFRESH_FAILED`. The rejected error preserves the original
cause in `cause`. Returning an empty token expires the session.
The callback should respect `signal`; results from an old session or a disposed
preview are ignored even if it does not. No refresh endpoint is called implicitly.

Pages with `auth: plugin` continue to own their authentication. The dev SDK
does not replace the plugin's backend or login flow.

## Mounting and Errors

`mountPluginPage(container, Page, options)` expects a connected container and
the default class exported by a plugin entry. It encodes plugin, slug, and
version into the same tag format as Picodata, registers the class once, creates
an element, assigns its SDK, and then connects it. The page reads the SDK in
`connectedCallback`; it is not available in the constructor.

Only one preview managed by this package is active per document. Mounting
another page disposes the previous SDK and removes the previous element first,
even when the container changes. The browser invokes lifecycle callbacks;
the helper never invokes them manually. Each mount gets a fresh element and SDK.
The plugin must release its own subscriptions, timers, and sockets in
`disconnectedCallback` and support mounting again.

Registering the same page and version again reuses its tag. A new plugin
version gets a new tag. If development hot reload replaces the class without
changing its version, reload the preview document: Custom Elements cannot
unregister a tag. A normal Vite full reload supports this workflow.

`reportFatalError(error)` unmounts the preview page, disposes its SDK, logs the
error, displays a generic error message, and calls optional `onFatalError`.
The callback also receives exceptions thrown by SDK subscribers. Standalone
installation without the mounting helper defaults to logging fatal errors.

Import errors must be handled by the preview entry that imports the page.
Invalid classes and registration/construction failures throw. Exceptions in
custom element lifecycle callbacks are reported by the browser and do not
necessarily propagate to the caller of `append`; framework render errors and
asynchronous errors also require the plugin's own error boundary/handler.
Report unrecoverable errors through the SDK, as in the real host.

## Development

From `webui`:

```bash
yarn install --immutable
yarn test:sdk-dev
yarn preview:sdk-dev
```

Open the URL printed by Vite for an example with theme/locale controls, session
refresh, page replacement, and fatal-error reporting. The example's page entry
uses the same contract as a production plugin. `/test/` runs the mounting checks
in a real browser. No running Picodata cluster is needed for this example.

`test:sdk-dev` checks the SDK contract: developer context, preservation of an
existing SDK, subscriptions, session errors, concurrent refreshes, and disposal.
The browser checks cover mounting order, remounting with a fresh SDK and only
one live page, versioned registration, fatal errors, constructor failure, and
disconnection. These checks follow the SDK and lifecycle requirements in the ADR;
the browser checks are run manually and are not part of the CI job.

`yarn build:sdk-dev` compiles TypeScript and generates the SDK contract version
from the UI Kit manifest. Build output under `dist` is not committed. Consumers
install compiled JavaScript and declarations and do not need to build the SDK.

## Publication

The package uses the existing Yarn/Nexus publication process. The `test-ui-kit`
and `check-ui-kit-version` CI jobs also test this package and check its published
contents. On stable Picodata release tags, `publish-ui-kit` publishes both
packages before release packaging. Both package checks read Nexus anonymously.
Publication uses `NPM_REGISTRY_URL` and `NPM_REGISTRY_TOKEN` from GitLab CI/CD.

```bash
yarn check:sdk-dev
yarn publish:sdk-dev
```

Publication stages `AUTHORS` and `LICENSE` from the repository root. The archive
contains compiled code, declarations, README, and license/author files, without
preview or test sources. Only AUTHORS changes are excluded from the version
comparison. Bump this package's version when any other published contents change,
including the compiled UI Kit contract version. The UI Kit peer dependency must
cover that contract version. An already published equivalent version is skipped.

## Resources

- [Plugin WebUI ADR](https://git.picodata.io/core/picodata/-/blob/master/doc/adr/2026-09-09-plugin-ui.md)

## License

BSD-2-Clause. The published package includes the repository's LICENSE and AUTHORS.
