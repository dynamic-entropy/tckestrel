// Interactive parts of the site. Each one starts only when its element is there.
(() => {
  const el = (tag, props = {}, ...children) => {
    const node = document.createElement(tag);
    for (const [key, value] of Object.entries(props)) {
      if (key === "class") node.className = value;
      else if (key in node && typeof value !== "string") node[key] = value;
      else node.setAttribute(key, value);
    }
    node.append(...children);
    return node;
  };
  const svg = (tag, props = {}, text) => {
    const node = document.createElementNS("http://www.w3.org/2000/svg", tag);
    for (const [key, value] of Object.entries(props)) node.setAttribute(key, value);
    if (text !== undefined) node.textContent = text;
    return node;
  };
  const num = (value, digits = 1) =>
    value.toLocaleString("en", { maximumFractionDigits: digits });
  const gbps = (value) => `${num(value, 2)} Gbps`;
  const plural = (n, word) => `${num(n)} ${word}${n === 1 ? "" : "s"}`;
  const clock = (s) => {
    const minutes = Math.round(s / 60);
    return minutes < 60 ? `${minutes} min` : `${Math.floor(minutes / 60)} h ${String(minutes % 60).padStart(2, "0")} min`;
  };
  const load = (name) => fetch(new URL(`data/${name}.json`, document.baseURI)).then((r) => {
    if (!r.ok) throw new Error(`${name}: ${r.status}`);
    return r.json();
  });

  // One choice out of a few, as a labelled row of radio buttons.
  let groups = 0;
  const choice = (label, options, value, change) => {
    const name = `choice-${++groups}`;
    return el("fieldset", { class: "choice" }, el("legend", {}, label),
      ...options.map(([key, text]) => {
        const input = el("input", { type: "radio", name, value: String(key) });
        input.checked = key === value;
        input.addEventListener("change", () => change(key));
        return el("label", {}, input, el("span", {}, text));
      }));
  };

  // ---- Workload matrix ----
  const short = (site) => site.replace(/^T\d_[A-Z]{2}_/, "");

  async function matrix(root) {
    const { dests, rows } = await load("matrix");
    let jobRate = 0.1, picked = null, edited = null;
    const totals = el("p", { class: "totals", "aria-live": "polite" });
    const detail = el("div", { class: "detail", "aria-live": "polite" });
    const buttons = [];
    const scroll = el("div", { class: "scroll" });
    const table = el("table", { class: "matrix" });
    table.setAttribute("aria-label", "Target throughput in Gbps. Rows are sources, columns are destinations.");
    table.append(el("thead", {}, el("tr", {}, el("th", { scope: "col" }, "Source ↓ Dest →"),
      ...dests.map((d) => el("th", { scope: "col", title: d }, el("span", {}, short(d)))))));
    const body = el("tbody");
    rows.forEach((row, y) => {
      const line = el("tr", {}, el("th", { scope: "row", title: row.source }, short(row.source)));
      buttons.push(row.rates.map((rate, x) => {
        if (!rate) {
          line.append(el("td", { class: "none" }, el("span", { "aria-label": "no link" }, "·")));
          return null;
        }
        const button = el("button", { type: "button", tabIndex: -1 }, num(rate));
        button.dataset.heat = Math.max(0, Math.min(6, Math.floor(Math.log2(rate / 0.1) + 1e-9)));
        button.addEventListener("click", () => pick(y, x));
        line.append(el("td", {}, button));
        return button;
      }));
      body.append(line);
    });
    table.append(body);
    scroll.append(table);
    table.addEventListener("keydown", (event) => {
      const step = { ArrowUp: [-1, 0], ArrowDown: [1, 0], ArrowLeft: [0, -1], ArrowRight: [0, 1] }[event.key];
      if (!step || !picked) return;
      event.preventDefault();
      let [y, x] = picked;
      do { y += step[0]; x += step[1]; } while (buttons[y] && x in buttons[y] && !buttons[y][x]);
      if (buttons[y]?.[x]) { pick(y, x); buttons[y][x].focus(); }
    });

    function pick(y, x) {
      if (picked) {
        const old = buttons[picked[0]][picked[1]];
        old.tabIndex = -1;
        old.removeAttribute("aria-pressed");
      }
      picked = [y, x];
      edited = null;
      buttons[y][x].tabIndex = 0;
      buttons[y][x].setAttribute("aria-pressed", "true");
      show();
    }

    function refresh() {
      let links = 0, rate = 0, jobs = 0, rejected = 0;
      rows.forEach((row, y) => row.rates.forEach((cell, x) => {
        if (!cell) return;
        const count = Plan.jobs(cell, jobRate);
        links += 1;
        rate += cell;
        if (count) jobs += count; else rejected += 1;
        buttons[y][x].classList.toggle("rejected", !count);
        buttons[y][x].setAttribute("aria-label", `${rows[y].source} to ${dests[x]}, ${gbps(cell)}, `
          + (count ? plural(count, "job") : "not a multiple of the job rate"));
      }));
      totals.replaceChildren(
        el("span", {}, el("b", {}, num(links)), " links"),
        el("span", {}, el("b", {}, num(rate)), " Gbps total target"),
        rejected
          ? el("span", { class: "bad" }, el("b", {}, num(rejected)), " links are not a multiple of the job rate; TCKestrel rejects this matrix")
          : el("span", {}, el("b", {}, num(jobs)), " concurrent jobs"));
      show();
    }

    function show() {
      const [y, x] = picked, rate = edited ?? rows[y].rates[x];
      const count = rate > 0 ? Plan.jobs(rate, jobRate) : null;
      const input = el("input", { type: "number", min: "0.05", step: "0.05", value: String(rate) });
      input.addEventListener("change", () => {
        edited = input.valueAsNumber > 0 ? Math.min(input.valueAsNumber, 1000) : null;
        show();
        detail.querySelector("input").focus();
      });
      const head = [
        el("h3", {}, `${short(rows[y].source)} → ${short(dests[x])}`),
        el("p", {}, "Jobs run at ", el("code", {}, dests[x]), " and read files stored at ", el("code", {}, rows[y].source), "."),
        el("label", { class: "rate" }, "Link rate ", input, " Gbps"),
      ];
      if (!count) {
        detail.replaceChildren(...head, el("p", { class: "bad" },
          `${gbps(rate)} is not a multiple of the ${gbps(jobRate)} job rate. TCKestrel rejects the matrix at validation.`));
        return;
      }
      const last = Plan.wall(count - 1, count);
      const facts = [
        ["Jobs", num(count), `${num(rate, 2)} ÷ ${num(jobRate, 2)}`],
        ["Loss per failed job", `${num(100 / count, 1)}%`, "of link throughput until replacement"],
        ["Volume per job", `${num(Plan.bytes(jobRate, Plan.wall(0, count)) / 1e9, 1)} GB` + (count > 1 ? ` to ${num(Plan.bytes(jobRate, last) / 1e9, 1)} GB` : ""), "over its run time"],
        ["Link volume", `${num(rate * 1e9 / 8 * 86400 / 1e12, 1)} TB`, "per day at target"],
      ];
      detail.replaceChildren(...head,
        el("dl", {}, ...facts.map(([name, value, note]) =>
          el("div", {}, el("dt", {}, name), el("dd", {}, el("b", {}, value), " ", note)))),
        ends(count));
    }

    function ends(count) {
      const first = Plan.wall(0, count), last = Plan.wall(count - 1, count);
      const figure = el("figure", { class: "ends" });
      const strip = svg("svg", { viewBox: "0 0 300 34", role: "img", "aria-label": `Job end times between ${clock(first)} and ${clock(last)}` });
      strip.append(svg("line", { x1: 6, x2: 294, y1: 24, y2: 24, class: "axis" }));
      const shown = Math.min(count, 60);
      for (let i = 0; i < shown; i++) {
        const at = 6 + 288 * (Plan.wall(i, shown) - Plan.BASE_S) / Plan.SPREAD_S;
        strip.append(svg("line", { x1: at, x2: at, y1: 5, y2: 21, class: "tick" }));
      }
      figure.append(strip, el("figcaption", {}, count === 1
        ? `One job with a run time of ${clock(first)}.`
        : `Run times are staggered from ${clock(first)} to ${clock(last)}.`));
      return figure;
    }

    const legend = el("p", { class: "heat-legend" }, "Gbps ",
      ...["0.1", "0.2", "0.4", "0.8", "1.6", "3.2", "6.4+"].map((text, heat) => {
        const key = el("span", {}, text);
        key.dataset.heat = heat;
        return key;
      }));
    root.replaceChildren(
      choice("Job rate", [[0.05, "0.05"], [0.1, "0.1"], [0.2, "0.2"], [0.5, "0.5"], [1, "1 Gbps"]], jobRate, (v) => { jobRate = v; refresh(); }),
      totals,
      el("div", { class: "matrix-body" },
        el("div", {}, el("p", { class: "matrix-note" }, "Target throughput in Gbps. Rows are sources, columns are destinations."), scroll, legend),
        detail));
    const from = rows.findIndex((r) => r.source === "T2_CH_CERN"), to = dests.indexOf("T1_US_FNAL");
    pick(from, to);
    refresh();
    const cell = buttons[from][to];
    scroll.scrollLeft = cell.getBoundingClientRect().right - scroll.getBoundingClientRect().right + 60;
  }

  // ---- Token bucket ----
  function bucket(root) {
    const set = { target: 1e9, path: 10, stall: 30 };
    const W = 680, L = 46, R = 12;
    const X = (t) => L + (W - L - R) * t / Bucket.END;
    const summary = el("p", { class: "totals", "aria-live": "polite" });
    const charts = el("div", { class: "charts" });
    const readout = el("div", { class: "readout", "aria-live": "polite" });
    let run, at = null, hairs = [];

    function plot({ title, height, top, unit, value, line, lineText, cls }) {
      const bottom = height - 24, Y = (v) => bottom - (bottom - 12) * v / top;
      const chart = svg("svg", { viewBox: `0 0 ${W} ${height}`, role: "img", tabindex: 0, "aria-label": `${title}. Use the arrow keys to read values.` });
      if (set.stall) {
        chart.append(svg("rect", { x: X(Bucket.STALL_AT), width: X(set.stall) - L, y: 12, height: bottom - 12, class: "stall" }));
        chart.append(svg("text", { x: X(Bucket.STALL_AT) + 4, y: 24, class: "note" }, "path stalled"));
      }
      for (const v of [0, top / 2, top]) {
        chart.append(svg("line", { x1: L, x2: W - R, y1: Y(v), y2: Y(v), class: "grid" }));
        chart.append(svg("text", { x: L - 6, y: Y(v) + 4, "text-anchor": "end" }, num(v)));
      }
      for (let t = 0; t <= Bucket.END; t += 60)
        chart.append(svg("text", { x: X(t), y: height - 6, "text-anchor": t ? (t === Bucket.END ? "end" : "middle") : "start" }, `${t} s`));
      const points = run.seconds.map((s) => `${X(s.t).toFixed(1)},${Y(value(s)).toFixed(1)}`).join(" ");
      chart.append(svg("polyline", { points, class: `series ${cls}` }));
      chart.append(svg("line", { x1: L, x2: W - R, y1: Y(line), y2: Y(line), class: "reference" }));
      chart.append(svg("text", { x: W - R, y: Y(line) - 5, "text-anchor": "end", class: "note" }, lineText));
      const hair = svg("line", { y1: 12, y2: bottom, class: "hair", visibility: "hidden" });
      chart.append(hair);
      hairs.push(hair);
      const move = (event) => {
        const box = chart.getBoundingClientRect();
        read(Math.round(((event.clientX - box.left) / box.width * W - L) / (W - L - R) * Bucket.END));
      };
      chart.addEventListener("pointermove", move);
      chart.addEventListener("pointerdown", move);
      chart.addEventListener("keydown", (event) => {
        const step = { ArrowLeft: -5, ArrowRight: 5 }[event.key];
        if (step) { event.preventDefault(); read((at ?? 60) + step); }
      });
      return el("figure", {}, el("figcaption", {}, el("b", {}, title), ` ${unit}`), chart);
    }

    function read(t) {
      at = Math.max(1, Math.min(Bucket.END, t));
      const s = run.seconds[at - 1];
      hairs.forEach((h) => { h.setAttribute("x1", X(at)); h.setAttribute("x2", X(at)); h.setAttribute("visibility", "visible"); });
      readout.replaceChildren(el("span", {}, "At ", el("b", {}, `${at} s`)),
        el("span", {}, el("b", {}, num(s.rate / 1e6, 0)), " Mbps delivered"),
        el("span", {}, el("b", {}, num(s.credit)), " s token balance"),
        el("span", {}, el("b", {}, num(s.waiting)), " reads outstanding (limit 16)"));
    }

    function draw() {
      run = Bucket.simulate(set);
      hairs = [];
      const target = set.target / 1e6, peak = Math.max(...run.seconds.map((s) => s.rate)) / 1e6;
      const top = target * Math.max(1.5, Math.ceil(peak / target * 1.05 * 2) / 2);
      charts.replaceChildren(
        plot({ title: "Delivered throughput", unit: "Mbps, mean of the last 10 seconds", height: 210, top, value: (s) => s.rate / 1e6, line: target, lineText: "target", cls: "rate" }),
        plot({ title: "Token balance", unit: "seconds of target rate", height: 150, top: 24, value: (s) => s.credit, line: Bucket.CAP_S, lineText: "cap, 20 s", cls: "credit" }));
      const share = Math.min(100, run.total / run.planned * 100);
      summary.replaceChildren(
        el("span", {}, el("b", {}, `${num(share, 0)}%`), " of target volume delivered"),
        el("span", {}, el("b", {}, `${num(peak / target, 1)}×`), " target at peak (10 s mean)"));
      read(at ?? 60);
    }

    const change = (key) => (value) => { set[key] = value; draw(); };
    root.replaceChildren(el("div", { class: "controls" },
      choice("Target", [[1e8, "100 Mbps"], [4e8, "400 Mbps"], [1e9, "1 Gbps"]], set.target, change("target")),
      choice("Path capacity", [[0.8, "0.8× target"], [2, "2×"], [10, "10×"]], set.path, change("path")),
      choice("Path stall", [[0, "0 s"], [10, "10 s"], [30, "30 s"], [60, "60 s"]], set.stall, change("stall"))),
      summary, charts, readout);
    draw();
  }

  // ---- Failure scenarios ----
  const LABEL = { running: "running", idle: "idle", failed: "failed", held: "held", empty: "empty" };
  const DECISION = {
    hold: "No action", replenish: "Submit free indexes", setup: "Link stopped",
    "setup-probe": "Probe the link", "no-reads": "Index suspended", "pass failed": "Pass failed, outcome indeterminate",
  };

  async function faults(root) {
    const scenarios = await load("scenarios");
    let current = 0, step = 0;
    const tabs = scenarios.map((s, i) => {
      const button = el("button", { type: "button" }, s.name);
      button.addEventListener("click", () => { current = i; step = 0; show(); });
      return button;
    });
    const stage = el("div", { class: "stage" });
    const spoken = el("p", { class: "visually-hidden", "aria-live": "polite" });
    const back = el("button", { type: "button", class: "md-button" }, "← Back");
    const next = el("button", { type: "button", class: "md-button md-button--primary" }, "Next pass →");
    back.addEventListener("click", () => { step -= 1; show(); });
    next.addEventListener("click", () => {
      if (step < scenarios[current].frames.length - 1) step += 1;
      else { current = (current + 1) % scenarios.length; step = 0; }
      show();
    });

    function show() {
      const s = scenarios[current], f = s.frames[step], end = step === s.frames.length - 1;
      tabs.forEach((t, i) => t.setAttribute("aria-pressed", String(i === current)));
      back.disabled = step === 0;
      next.textContent = end ? "Next scenario →" : "Next pass →";
      const slots = f.seen.map((slot, i) => {
        const change = f.submit.includes(i) ? "+ submitted" : f.remove.includes(i) ? "− removed" : "";
        const where = slot.s === "failed" ? `exit ${slot.exit}` : slot.host || "";
        return el("li", { class: `slot ${slot.s}` }, el("b", {}, `Index ${i}`), el("span", {}, LABEL[slot.s]),
          el("small", {}, where || "\u00a0"), el("em", {}, change || "\u00a0"));
      });
      const minutes = f.t / 60;
      stage.replaceChildren(
        el("p", { class: "when" }, `Pass ${step + 1} of ${s.frames.length} · ${minutes ? `minute ${minutes}` : "start"}`),
        el("h3", {}, f.title),
        el("p", { class: "story" }, f.text),
        el("p", { class: "legend" }, "Queue state at the start of the pass, and actions taken"),
        el("ul", { class: "slots" }, ...slots),
        el("p", { class: "decision" }, el("b", {}, DECISION[f.reason] ?? f.reason), " ", el("code", {}, f.reason),
          f.achieved === null ? "" : ` · reported ${num(f.achieved, 2)} of ${num(f.target, 2)} Gbps`),
        el("details", {}, el("summary", {}, "Controller log"), el("pre", {}, el("code", {}, f.log.join("\n")))),
        ...(end ? [el("p", { class: "lesson" }, s.lesson)] : []));
      spoken.textContent = `${s.name}, pass ${step + 1} of ${s.frames.length}. ${f.title}. ${f.text}`;
    }
    root.replaceChildren(el("div", { class: "tabs", role: "group", "aria-label": "Scenario" }, ...tabs),
      el("div", { class: "player" }, spoken, stage, el("div", { class: "steps" }, back, next)));
    show();
  }

  const start = { matrix, bucket, faults };
  for (const root of document.querySelectorAll("[data-live]")) {
    Promise.resolve().then(() => start[root.dataset.live](root)).catch((error) => {
      console.error(error);
      root.textContent = "This interactive view could not be loaded. The text on this page covers the same material.";
    });
  }
})();
