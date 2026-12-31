/** The script of an exported page (`dashboardPage`): all of the elements in one file. */
import { DatasightDashboard } from "./elements.svelte";

const data = JSON.parse(document.getElementById("dashboard")!.textContent!);
const dark = matchMedia("(prefers-color-scheme: dark)").matches;
document.documentElement.setAttribute("data-theme", dark ? "dark" : "light");
document.querySelector<DatasightDashboard>("datasight-dashboard")!.data = data;
