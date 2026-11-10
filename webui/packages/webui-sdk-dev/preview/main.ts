import "@picodata/ui-kit/tokens.css";
import { mountPluginPage } from "../dist/index.js";
import Page from "./page";

const container = document.querySelector<HTMLElement>("#page")!;
const theme = document.querySelector<HTMLSelectElement>("#theme")!;
const locale = document.querySelector<HTMLSelectElement>("#locale")!;
const status = document.querySelector<HTMLElement>("#status")!;
let preview: ReturnType<typeof mountPluginPage>;
const mount = () => {
  status.textContent = "";
  preview = mountPluginPage(container, Page, {
    plugin: "example",
    slug: "dashboard",
    version: "0.1.0",
    theme: theme.value === "dark" ? "dark" : "light",
    locale: locale.value,
    token: "demo-only",
    refreshSession: async () => "demo-refreshed",
    onFatalError: () => {
      status.textContent =
        "The failed page was unmounted. Use Remount page to try again.";
    },
  });
};
theme.addEventListener("change", () =>
  preview.setTheme(theme.value === "dark" ? "dark" : "light")
);
locale.addEventListener("change", () => preview.setLocale(locale.value));
document.querySelector("#remount")!.addEventListener("click", mount);
document
  .querySelector("#unmount")!
  .addEventListener("click", () => preview.dispose());
window.addEventListener("pagehide", () => preview.dispose());
mount();
if (import.meta.hot) import.meta.hot.dispose(() => preview.dispose());
