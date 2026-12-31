import type { DashboardData } from "$lib/api/dashboard";

const escapeHtml = (text: string) =>
  text.replace(/[&<>"]/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;" })[c]!);

/** A model may have written the charts and notes. Whatever is in them, the page loads and sends nothing. */
const POLICY =
  "default-src 'none'; script-src 'unsafe-inline' 'unsafe-eval' blob: data:; style-src 'unsafe-inline'; " +
  "img-src data: blob:; font-src data:; connect-src data: blob:; worker-src data: blob:; " +
  "form-action 'none'; base-uri 'none'";

/**
 * One HTML file that shows a dashboard, with its data and without a server or the internet.
 * `script` is the text of `datasight-page.js`, and `css` can set the design tokens.
 */
export function dashboardPage(data: DashboardData, script: string, css = ""): string {
  // In a script, only these could end it or start a comment. In JSON, < is always in a string.
  const json = JSON.stringify(data).replaceAll("<", "\\u003c");
  const code = script.replace(/<(?=\/script|!--|script)/gi, "\\x3C");
  return `<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta http-equiv="Content-Security-Policy" content="${POLICY}">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>${escapeHtml(data.title || "Dashboard")}</title>
<style>body { margin: 0; font-family: system-ui, sans-serif } ${css.replaceAll("<", "")}</style>
</head>
<body>
<datasight-dashboard></datasight-dashboard>
<script type="application/json" id="dashboard">${json}</script>
<script type="module">${code}</script>
</body>
</html>
`;
}
