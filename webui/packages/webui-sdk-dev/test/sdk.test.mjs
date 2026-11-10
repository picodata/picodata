import assert from "node:assert/strict";
import { readFileSync, readdirSync } from "node:fs";
import { test } from "node:test";
import { installWebuiSdk } from "../dist/index.js";
import ts from "typescript";
import { buildWebuiSdkDev } from "../../../scripts/build-webui-sdk-dev.mjs";

const deferred = () => {
  let resolve, reject;
  const promise = new Promise((yes, no) => {
    resolve = yes;
    reject = no;
  });
  return { promise, resolve, reject };
};

test("assigns the shared contract with the UI Kit version and developer context", () => {
  const element = {};
  const runtime = installWebuiSdk(element, {
    token: "dev-token",
    theme: "dark",
    locale: "ru",
    apiBaseUrl: "http://localhost:8080",
  });
  const { version } = JSON.parse(
    readFileSync(new URL("../../ui-kit/package.json", import.meta.url))
  );
  assert.equal(element.webuiSdk, runtime.sdk);
  assert.equal(runtime.sdk.version, version);
  assert.equal(runtime.sdk.getSessionToken(), "dev-token");
  assert.equal(runtime.sdk.theme, "dark");
  assert.equal(runtime.sdk.getLocale(), "ru");
  assert.equal(runtime.sdk.apiBaseUrl, "http://localhost:8080");
});

test("preserves a host SDK, including inherited and readonly properties", () => {
  const sdk = Object.freeze({ host: true });
  for (const element of [
    { webuiSdk: sdk },
    Object.create({ webuiSdk: sdk }),
    Object.defineProperty({}, "webuiSdk", { value: sdk }),
  ]) {
    assert.equal(installWebuiSdk(element), undefined);
    assert.equal(element.webuiSdk, sdk);
  }
  const element = {};
  const first = installWebuiSdk(element);
  assert.equal(installWebuiSdk(element), undefined);
  assert.equal(element.webuiSdk, first.sdk);
});

test("notifies only changed values, supports unsubscribe and isolates listener errors", () => {
  const errors = [],
    events = [];
  const runtime = installWebuiSdk(
    {},
    { onFatalError: (error) => errors.push(error) }
  );
  const off = runtime.sdk.onThemeChange((value) => events.push(value));
  runtime.sdk.onLocaleChange(() => {
    throw new Error("listener failed");
  });
  runtime.sdk.onLocaleChange((value) => events.push(value));
  runtime.setTheme("light");
  runtime.setTheme("dark");
  off();
  off();
  runtime.setTheme("light");
  runtime.setLocale("ru");
  runtime.setLocale("ru");
  assert.deepEqual(events, ["dark", "ru"]);
  assert.equal(errors.length, 1);
});

test("does not invent a session or refresh a developer token without a callback", async () => {
  const runtime = installWebuiSdk({});
  assert.equal(runtime.sdk.getSessionToken(), "");
  await assert.rejects(runtime.sdk.refreshSession(), {
    code: "SESSION_EXPIRED",
  });
  runtime.setToken("token");
  await assert.rejects(runtime.sdk.refreshSession(), {
    code: "REFRESH_FAILED",
  });
  assert.equal(runtime.sdk.getSessionToken(), "token");
});

test("concurrent refreshes share a promise and update the token", async () => {
  const pending = deferred();
  let calls = 0;
  const runtime = installWebuiSdk(
    {},
    {
      token: "old",
      apiBaseUrl: "/api",
      refreshSession: async (context) => {
        calls++;
        assert.equal(context.token, "old");
        assert.equal(context.apiBaseUrl, "/api");
        assert.equal(context.signal.aborted, false);
        return pending.promise;
      },
    }
  );
  const first = runtime.sdk.refreshSession();
  assert.equal(runtime.sdk.refreshSession(), first);
  pending.resolve("new");
  assert.equal(await first, "new");
  assert.equal(calls, 1);
  assert.equal(runtime.sdk.getSessionToken(), "new");
});

test("failed refresh can be retried and distinguishes expiry from transport failures", async () => {
  let result = new Error("network");
  const runtime = installWebuiSdk(
    {},
    {
      token: "old",
      refreshSession: async () => {
        throw result;
      },
    }
  );
  await assert.rejects(runtime.sdk.refreshSession(), {
    code: "REFRESH_FAILED",
    cause: result,
  });
  assert.equal(runtime.sdk.getSessionToken(), "old");
  result = Object.assign(new Error("expired"), { code: "SESSION_EXPIRED" });
  await assert.rejects(runtime.sdk.refreshSession(), {
    code: "SESSION_EXPIRED",
    cause: result,
  });
  assert.equal(runtime.sdk.getSessionToken(), "");
});

test("disposal clears subscriptions, aborts refresh and ignores late page work", async () => {
  const pending = deferred();
  let signal;
  const runtime = installWebuiSdk(
    {},
    {
      token: "old",
      refreshSession: (context) => {
        signal = context.signal;
        return pending.promise;
      },
      onFatalError: () => assert.fail("disposed fatal callback"),
    }
  );
  runtime.sdk.onThemeChange(() => assert.fail("disposed theme listener"));
  const request = runtime.sdk.refreshSession();
  await Promise.resolve();
  runtime.dispose();
  runtime.dispose();
  assert.equal(signal.aborted, true);
  runtime.setTheme("dark");
  runtime.setLocale("ru");
  runtime.setToken("late");
  runtime.sdk.reportFatalError(new Error("late"));
  pending.resolve("late");
  await assert.rejects(request, { code: "SESSION_EXPIRED" });
  assert.equal(runtime.sdk.getSessionToken(), "");
});

test("refresh preserves non-Error rejection causes", async () => {
  const cause = { reason: "connection closed" };
  const runtime = installWebuiSdk(
    {},
    {
      token: "token",
      refreshSession: async () => {
        throw cause;
      },
    }
  );
  await assert.rejects(runtime.sdk.refreshSession(), (error) => {
    assert.equal(error.code, "REFRESH_FAILED");
    assert.equal(error.cause, cause);
    return true;
  });
});

test("SDK build emits LF on Windows and reports output write errors", (t) => {
  const directory = new URL("../dist/", import.meta.url);
  for (const file of readdirSync(directory).filter((name) =>
    /\.(js|ts)$/.test(name)
  )) {
    assert.ok(
      !readFileSync(new URL(file, directory), "utf8").includes("\r"),
      file
    );
  }
  const write = t.mock.method(ts.sys, "writeFile", () => {
    throw new Error("Intentional output write failure");
  });
  t.after(() => {
    write.mock.restore();
    buildWebuiSdkDev();
  });
  assert.throws(
    () => buildWebuiSdkDev(),
    (error) => {
      assert.match(error.message, /TS5033/);
      assert.match(error.message, /sdk\.js/);
      assert.match(error.message, /Intentional output write failure/);
      return true;
    }
  );
});
