// Dev-only smoke test for the console: loads the page in jsdom (canvas stubbed), lets it fetch the real API,
// then checks that the DOM was filled. Usage: npm i jsdom && node tools/smoke_console.js http://127.0.0.1:8000
const { JSDOM, VirtualConsole } = require("jsdom");
const base = process.argv[2] || "http://127.0.0.1:8000";
(async () => {
  const errors = [];
  const vc = new VirtualConsole();
  vc.on("jsdomError", e => errors.push(String(e.detail || e.message || e)));
  vc.on("error", e => errors.push(String(e)));
  const html = await (await fetch(base + "/")).text();
  const dom = new JSDOM(html, { url: base + "/", runScripts: "dangerously", virtualConsole: vc, pretendToBeVisual: true,
    beforeParse(w) {
      w.fetch = (u, o) => fetch(new URL(u, base).href, o);
      const noop = new Proxy(function () {}, { get: (t, k) => (k === "measureText" ? () => ({ width: 5 }) : noop), apply: () => noop, set: () => true });
      w.HTMLCanvasElement.prototype.getContext = () => noop;
    } });
  await new Promise(r => setTimeout(r, 2500));
  const d = dom.window.document, q = s => d.querySelectorAll(s).length;
  const out = { kpi_cards: q(".kpi"), incident_rows: q("#incTable tbody tr.inc"), legend_items: q("#legend span"),
    suspect_cards: q(".susp"), suspect_svgs: q(".susp svg"), ref: d.getElementById("ref").textContent,
    feed: d.getElementById("feedRange").textContent, errors };
  console.log(JSON.stringify(out, null, 1));
  // exercise interactions: filter chips, problems-only, row height, incident click
  d.querySelectorAll("#incFilter .chip")[3].click();
  const all = q("#incTable tbody tr.inc");
  d.getElementById("fProblems").checked = true; d.getElementById("fProblems").dispatchEvent(new dom.window.Event("change"));
  dom.window.Element.prototype.scrollIntoView = () => {};   // jsdom has no layout
  d.querySelector("#incTable tbody tr.inc").click();
  await new Promise(r => setTimeout(r, 300));
  console.log("rows when 'All' chip clicked:", all, "| errors after interactions:", errors.length, errors);
  process.exit(errors.length ? 1 : 0);
})();
