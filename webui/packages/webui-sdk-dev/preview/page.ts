import type { WebuiPageElement, WebuiSdk, Unsubscribe } from "@picodata/ui-kit";

export default class Page extends HTMLElement implements WebuiPageElement {
  webuiSdk!: WebuiSdk;
  private subscriptions: Unsubscribe[] = [];
  private root = this.attachShadow({ mode: "open" });

  connectedCallback() {
    const render = () => {
      const sdk = this.webuiSdk;
      this.root.innerHTML = `
        <style>
          :host { display: block; font-family: var(--pico-font-family, sans-serif); }
          article { border-radius: var(--pico-radius-default); padding: 16px; }
          article.dark { color: #eee; background: #252525; }
          button { padding: 8px; font: inherit; margin-right: 12px; }
        </style>
        <article>
          <h2></h2><p></p>
          <button id="refresh">Refresh demo session</button>
          <button id="fail">Report fatal error</button>
          <output></output>
        </article>`;
      const article = this.root.querySelector("article")!;
      article.className = sdk.theme;
      article.lang = sdk.getLocale();
      this.root.querySelector("h2")!.textContent =
        sdk.getLocale() === "ru" ? "Страница плагина" : "Plugin page";
      this.root.querySelector("p")!.textContent = `SDK ${sdk.version} · ${
        sdk.theme
      } · ${sdk.getLocale()}`;
      this.root
        .querySelector("#refresh")!
        .addEventListener("click", async () => {
          try {
            await sdk.refreshSession();
            this.root.querySelector("output")!.textContent =
              "Demo session refreshed";
          } catch (error) {
            sdk.reportFatalError(error);
          }
        });
      this.root
        .querySelector("#fail")!
        .addEventListener("click", () =>
          sdk.reportFatalError(new Error("Demo failure"))
        );
    };
    render();
    this.subscriptions = [
      this.webuiSdk.onThemeChange(render),
      this.webuiSdk.onLocaleChange(render),
    ];
  }

  disconnectedCallback() {
    this.subscriptions.forEach((unsubscribe) => unsubscribe());
    this.subscriptions = [];
    this.root.replaceChildren();
  }
}
