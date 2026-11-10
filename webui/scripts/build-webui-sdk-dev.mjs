import {
  mkdirSync,
  readFileSync,
  writeFileSync,
  copyFileSync,
  rmSync,
} from "node:fs";
import { fileURLToPath, pathToFileURL } from "node:url";
import ts from "typescript";

export function buildWebuiSdkDev() {
  const root = new URL("../packages/webui-sdk-dev/", import.meta.url);
  const config = ts.readConfigFile(
    fileURLToPath(new URL("tsconfig.json", root)),
    ts.sys.readFile
  );
  if (config.error)
    throw new Error(
      ts.flattenDiagnosticMessageText(config.error.messageText, "\n")
    );
  const parsed = ts.parseJsonConfigFileContent(
    config.config,
    ts.sys,
    fileURLToPath(root)
  );
  const program = ts.createProgram(parsed.fileNames, parsed.options);
  const diagnostics = [...parsed.errors, ...ts.getPreEmitDiagnostics(program)];
  const formatDiagnostics = (errors) =>
    ts.formatDiagnosticsWithColorAndContext(errors, {
      getCanonicalFileName: (file) => file,
      getCurrentDirectory: ts.sys.getCurrentDirectory,
      getNewLine: () => "\n",
    });
  if (diagnostics.length) throw new Error(formatDiagnostics(diagnostics));
  rmSync(new URL("dist/", root), { recursive: true, force: true });
  const result = program.emit();
  if (result.emitSkipped || result.diagnostics.length) {
    throw new Error(
      result.diagnostics.length
        ? formatDiagnostics(result.diagnostics)
        : "SDK build failed: no files were emitted"
    );
  }
  const { version } = JSON.parse(
    readFileSync(
      new URL("../packages/ui-kit/package.json", import.meta.url),
      "utf8"
    )
  );
  mkdirSync(new URL("dist/", root), { recursive: true });
  writeFileSync(
    new URL("dist/sdk-version.js", root),
    `export const sdkVersion = ${JSON.stringify(version)};\n`
  );
  copyFileSync(
    new URL("src/sdk-version.d.ts", root),
    new URL("dist/sdk-version.d.ts", root)
  );
}

if (
  process.argv[1] &&
  import.meta.url === pathToFileURL(process.argv[1]).href
) {
  buildWebuiSdkDev();
}
