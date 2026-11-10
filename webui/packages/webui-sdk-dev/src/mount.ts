import type { WebuiPageElement } from "@picodata/ui-kit";
import { installWebuiSdk } from "./sdk.js";
import type { DevWebuiSdkController, DevWebuiSdkOptions } from "./sdk.js";

export interface PluginPreviewOptions extends DevWebuiSdkOptions {
  plugin: string;
  slug: string;
  version: string;
}

export interface PluginPreview extends DevWebuiSdkController {
  readonly element: WebuiPageElement;
}

const previews = new WeakMap<Document, () => void>();
const encode = (value: string) =>
  Array.from(new TextEncoder().encode(value), (byte) =>
    byte.toString(16).padStart(2, "0")
  ).join("");

export function mountPluginPage(
  container: HTMLElement,
  Page: CustomElementConstructor,
  options: PluginPreviewOptions
): PluginPreview {
  const document = container.ownerDocument;
  const view = document.defaultView;
  if (!view || !container.isConnected) {
    throw new Error("The preview container must be connected to a document");
  }
  for (const value of [options.plugin, options.slug, options.version]) {
    if (typeof value !== "string" || !value) {
      throw new Error("Plugin name, page slug and version must not be empty");
    }
  }
  if (
    typeof Page !== "function" ||
    !(Page.prototype instanceof view.HTMLElement)
  ) {
    throw new Error("Plugin entry must export an HTMLElement class as default");
  }
  const tag = `picodata-plugin-${encode(options.plugin)}-${encode(
    options.slug
  )}-${encode(options.version)}`;
  const registry = view.customElements;
  const registered = registry.get(tag);
  if (registered && !(registered.prototype instanceof Page)) {
    throw new Error(
      "The page class changed; reload the preview to register it again"
    );
  }
  if (!registered) registry.define(tag, class extends Page {});
  previews.get(document)?.();

  let element: WebuiPageElement | undefined;
  let runtime: DevWebuiSdkController | undefined;
  let failed = false;
  let disposed = false;
  let errorView: HTMLElement | undefined;
  const dispose = () => {
    if (disposed) return;
    disposed = true;
    runtime?.dispose();
    element?.remove();
    errorView?.remove();
    if (previews.get(document) === dispose) previews.delete(document);
  };
  const fail = (error: unknown) => {
    if (disposed || failed) return;
    failed = true;
    runtime?.dispose();
    element?.remove();
    errorView = document.createElement("p");
    errorView.setAttribute("role", "alert");
    errorView.textContent =
      "Plugin preview failed. See the browser console for details.";
    container.append(errorView);
    console.error("Plugin preview failed", error);
    options.onFatalError?.(error);
  };
  previews.set(document, dispose);
  try {
    element = document.createElement(tag) as WebuiPageElement;
    const Constructor = registry.get(tag)!;
    if (!(element instanceof Constructor))
      throw new Error("Plugin element construction failed");
    runtime = installWebuiSdk(element, { ...options, onFatalError: fail });
    if (!runtime) throw new Error("The plugin element already has an SDK");
    container.append(element);
    return { ...runtime, element, dispose };
  } catch (error) {
    if (!failed) fail(error);
    throw error;
  }
}
