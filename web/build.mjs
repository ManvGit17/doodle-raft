// Bundles src/ into dist/app.js and copies the static files next to it.
// dist/ is committed so `go build` works without Node.
import { build } from "esbuild";
import { copyFileSync, mkdirSync } from "node:fs";

mkdirSync("dist", { recursive: true });
await build({
  entryPoints: ["src/main.ts"],
  bundle: true,
  minify: true,
  sourcemap: false,
  target: ["es2022"],
  outfile: "dist/app.js",
  legalComments: "none",
});
for (const f of ["index.html", "style.css", "favicon.svg"]) {
  copyFileSync(`static/${f}`, `dist/${f}`);
}
console.log("built web/dist");
