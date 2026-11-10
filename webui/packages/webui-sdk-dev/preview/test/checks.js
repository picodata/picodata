import { mountPluginPage } from "../../dist/index.js";

const fixture = document.querySelector("#fixture");
const checks = document.querySelector("#checks");
let failures = 0;
const assert = (condition, message) => {
  if (!condition) throw new Error(message);
};
const check = (name, run) => {
  const item = document.createElement("li");
  try {
    run();
    item.textContent = `PASS: ${name}`;
  } catch (error) {
    failures++;
    item.textContent = `FAIL: ${name}: ${error.message}`;
  }
  checks.append(item);
};
const options = {
  plugin: "example",
  slug: "page",
  version: "1.0.0",
  token: "demo",
};
let connects = 0,
  disconnects = 0,
  live = 0,
  maxLive = 0;
class Page extends HTMLElement {
  connectedCallback() {
    assert(this.webuiSdk, "SDK missing before connectedCallback");
    this.sdkAtConnect = this.webuiSdk;
    connects++;
    live++;
    maxLive = Math.max(maxLive, live);
    this.textContent = this.webuiSdk.getLocale();
    this.off = this.webuiSdk.onLocaleChange((locale) => {
      this.textContent = locale;
    });
  }
  disconnectedCallback() {
    this.off?.();
    disconnects++;
    live--;
  }
}
let preview;
check("mount assigns SDK before the real connectedCallback", () => {
  preview = mountPluginPage(fixture, Page, options);
  assert(
    connects === 1 && preview.element.sdkAtConnect === preview.sdk,
    "Incorrect lifecycle order"
  );
});
check(
  "remount reuses the registered tag with a fresh SDK and no overlapping pages",
  () => {
    const previous = preview;
    preview = mountPluginPage(fixture, Page, options);
    assert(
      previous.element.localName === preview.element.localName,
      "Tag not reused"
    );
    assert(previous.sdk !== preview.sdk, "SDK was reused");
    assert(
      previous.sdk.getSessionToken() === "" && !previous.element.isConnected,
      "Old page not disposed"
    );
    assert(
      disconnects === 1 && live === 1 && maxLive === 1,
      "Multiple live pages"
    );
    previous.dispose();
    assert(preview.element.isConnected, "Old handle disposed new page");
  }
);
check("another version can register the same exported class", () => {
  const tag = preview.element.localName;
  preview = mountPluginPage(fixture, Page, { ...options, version: "2.0.0" });
  assert(
    preview.element.localName !== tag && live === 1,
    "Versioned registration failed"
  );
});
check(
  "fatal error removes page and old SDK cannot affect a subsequent mount",
  () => {
    let errors = 0;
    preview = mountPluginPage(fixture, Page, {
      ...options,
      onFatalError: () => errors++,
    });
    const old = preview;
    preview.sdk.reportFatalError(new Error("Intentional browser test failure"));
    assert(
      !preview.element.isConnected && live === 0 && errors === 1,
      "Fatal page kept alive"
    );
    assert(fixture.querySelector('[role="alert"]'), "No error view");
    preview = mountPluginPage(fixture, Page, options);
    old.sdk.reportFatalError(new Error("Late error"));
    assert(
      preview.element.isConnected && !fixture.querySelector('[role="alert"]'),
      "Late error broke new mount"
    );
  }
);
check("constructor failure is detected and displayed", () => {
  class Broken extends HTMLElement {
    constructor() {
      super();
      throw new Error("Intentional constructor failure");
    }
  }
  let threw = false;
  try {
    mountPluginPage(fixture, Broken, { ...options, slug: "broken" });
  } catch {
    threw = true;
  }
  assert(
    threw && fixture.querySelector('[role="alert"]'),
    "Failed construction not reported"
  );
});
check("disposal invokes real disconnectedCallback only once", () => {
  preview = mountPluginPage(fixture, Page, options);
  const before = disconnects;
  preview.dispose();
  preview.dispose();
  assert(
    disconnects === before + 1 && live === 0,
    "Disposal leaked or ran twice"
  );
});
document.querySelector("#result").textContent = failures
  ? `${failures} checks failed`
  : `All ${checks.children.length} checks passed`;
