import type {
  WebuiSdk,
  WebuiSessionErrorCode,
  WebuiTheme,
} from "@picodata/ui-kit";
import { sdkVersion } from "./sdk-version.js";

export interface DevSessionContext {
  token: string;
  apiBaseUrl: string;
  signal: AbortSignal;
}

export interface DevWebuiSdkOptions {
  token?: string;
  theme?: WebuiTheme;
  locale?: string;
  apiBaseUrl?: string;
  refreshSession?: (context: DevSessionContext) => Promise<string>;
  onFatalError?: (error: unknown) => void;
}

export interface DevWebuiSdkController {
  readonly sdk: WebuiSdk;
  setToken(token: string): void;
  setTheme(theme: WebuiTheme): void;
  setLocale(locale: string): void;
  dispose(): void;
}

const sessionError = (code: WebuiSessionErrorCode, cause?: unknown) =>
  Object.assign(new Error(code), { code, cause });

export function installWebuiSdk(
  element: HTMLElement & { webuiSdk?: WebuiSdk },
  options: DevWebuiSdkOptions = {}
): DevWebuiSdkController | undefined {
  if (element.webuiSdk !== undefined) return undefined;

  let disposed = false;
  let token = options.token ?? "";
  let theme = options.theme ?? "light";
  let locale = options.locale ?? "en";
  let revision = 0;
  let refreshing: Promise<string> | undefined;
  let abort: AbortController | undefined;
  const apiBaseUrl = options.apiBaseUrl ?? "";
  const themes = new Set<(theme: WebuiTheme) => void>();
  const locales = new Set<(locale: string) => void>();
  const reportFatalError = (error: unknown) => {
    if (disposed) return;
    if (options.onFatalError) options.onFatalError(error);
    else console.error("Plugin preview failed", error);
  };
  const subscribe = <T>(
    listeners: Set<(value: T) => void>,
    listener: (value: T) => void
  ) => {
    if (!disposed) listeners.add(listener);
    return () => {
      listeners.delete(listener);
    };
  };
  const notify = <T>(listeners: Set<(value: T) => void>, value: T) => {
    for (const listener of [...listeners]) {
      if (disposed) break;
      if (!listeners.has(listener)) continue;
      try {
        listener(value);
      } catch (error) {
        reportFatalError(error);
      }
    }
  };
  const sdk: WebuiSdk = {
    version: sdkVersion,
    apiBaseUrl,
    get theme() {
      return theme;
    },
    getLocale: () => locale,
    getSessionToken: () => (disposed ? "" : token),
    onThemeChange: (listener) => subscribe(themes, listener),
    onLocaleChange: (listener) => subscribe(locales, listener),
    reportFatalError,
    refreshSession() {
      if (disposed || !token)
        return Promise.reject(sessionError("SESSION_EXPIRED"));
      if (refreshing) return refreshing;
      const refresh = options.refreshSession;
      if (!refresh) return Promise.reject(sessionError("REFRESH_FAILED"));
      const scope = revision;
      const controller = new AbortController();
      abort = controller;
      const current = () => !disposed && revision === scope;
      const request = Promise.resolve()
        .then(() => {
          if (!current()) throw sessionError("SESSION_EXPIRED");
          return refresh({ token, apiBaseUrl, signal: controller.signal });
        })
        .then((next) => {
          if (!current()) throw sessionError("SESSION_EXPIRED");
          if (typeof next !== "string") throw sessionError("REFRESH_FAILED");
          if (!next) {
            token = "";
            throw sessionError("SESSION_EXPIRED");
          }
          token = next;
          return token;
        })
        .catch((error: unknown) => {
          const expired =
            !current() ||
            (error instanceof Error &&
              "code" in error &&
              error.code === "SESSION_EXPIRED");
          if (expired && current()) token = "";
          throw sessionError(
            expired ? "SESSION_EXPIRED" : "REFRESH_FAILED",
            error
          );
        })
        .finally(() => {
          if (refreshing === request) {
            refreshing = undefined;
            abort = undefined;
          }
        });
      refreshing = request;
      return request;
    },
  };
  element.webuiSdk = sdk;
  return {
    sdk,
    setToken(next) {
      if (disposed) return;
      revision++;
      token = next;
      abort?.abort();
      abort = undefined;
      refreshing = undefined;
    },
    setTheme(next) {
      if (disposed || next === theme) return;
      theme = next;
      notify(themes, theme);
    },
    setLocale(next) {
      if (disposed || next === locale) return;
      locale = next;
      notify(locales, locale);
    },
    dispose() {
      if (disposed) return;
      disposed = true;
      abort?.abort();
      token = "";
      themes.clear();
      locales.clear();
    },
  };
}
