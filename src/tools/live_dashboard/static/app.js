"use strict";
(() => {
  const $ = (id) => document.getElementById(id);
  const text = (id, value) => {
    if ($(id).textContent !== value) $(id).textContent = value;
  };
  const readable = (value) => String(value ?? "unknown").replaceAll("_", " ");
  const format = (value) =>
    Number.isFinite(value) ? value.toLocaleString() : "—";
  const compactFormat = (value) =>
    Number.isFinite(value)
      ? value.toLocaleString(undefined, {
          notation: "compact",
          maximumFractionDigits: 1,
        })
      : "—";
  const colors = {
    good: ["#233b33", "#70d5ad"],
    warning: ["#403626", "#ecc475"],
    bad: ["#422c30", "#ee8a89"],
    unknown: ["#293139", "#8796a0"],
    blue: ["#27374a", "#89b9f4"],
  };
  const tone = (status) => {
    if (
      ["responding", "running", "leader", "follower", "empty"].includes(status)
    )
      return "good";
    if (
      [
        "unresponsive",
        "paused",
        "missing",
        "no_consumers",
        "conflict",
        "unavailable",
      ].includes(status)
    )
      return "bad";
    if (["recovering", "warming_up", "in_flight"].includes(status))
      return "blue";
    if (["waiting", "electing", "restarting"].includes(status))
      return "warning";
    return "unknown";
  };
  const nodeTone = (node) => (node.details?.failed ? "bad" : tone(node.status));
  const severity = (status) =>
    ({ bad: 5, unknown: 4, warning: 3, blue: 2, good: 1 })[tone(status)];
  const layers = new Set(["data", "tcp"]),
    expanded = new Set(),
    positions = new Map();
  let basePositions = new Map(),
    structureKey = "";
  let latest = null,
    displayed = null,
    paused = false,
    instances = false,
    selected = null,
    view = { nodes: [], edges: [] },
    fitted = false,
    query = "",
    updateFailed = false;
  if (!window.cytoscape || !window.PipelineLayout) {
    text(
      "empty-graph",
      "The local graph scripts are unavailable. Check /vendor/cytoscape.min.js and /layout.js.",
    );
    return;
  }
  const cy = window.cytoscape({
    container: $("graph"),
    elements: [],
    layout: { name: "preset" },
    minZoom: 0.1,
    maxZoom: 2.5,
    wheelSensitivity: 0.18,
    style: [
      {
        selector: "node",
        style: {
          shape: "data(shape)",
          width: "data(width)",
          height: "data(height)",
          "background-color": "data(fill)",
          "border-color": "data(border)",
          "border-width": 1.5,
          label: "data(label)",
          color: "#e9eeef",
          "font-size": 16,
          "font-family": "system-ui, sans-serif",
          "text-valign": "center",
          "text-halign": "center",
          "text-wrap": "wrap",
          "text-max-width": 175,
          "line-height": 1.4,
          "overlay-opacity": 0,
        },
      },
      { selector: "node.queue", style: { "border-style": "dashed" } },
      {
        selector: "edge",
        style: {
          width: 1.4,
          "curve-style": "bezier",
          "target-arrow-shape": "triangle",
          "line-color": "data(color)",
          "target-arrow-color": "data(color)",
          "arrow-scale": 0.8,
          opacity: 0.65,
          "overlay-opacity": 0,
          "line-style": "data(lineStyle)",
        },
      },
      { selector: ".muted", style: { opacity: 0.32 } },
      {
        selector: "node.focus",
        style: { "border-width": 3, "border-color": "#f0f5f7" },
      },
      { selector: "edge.focus", style: { opacity: 1, width: 2.6 } },
    ],
  });
  function el(tag, value, className) {
    const node = document.createElement(tag);
    if (value !== undefined) node.textContent = value;
    if (className) node.className = className;
    return node;
  }
  function aggregate(group, children) {
    const statuses = {};
    children.forEach((n) => {
      statuses[n.status] = (statuses[n.status] || 0) + 1;
    });
    const status = children.reduce((a, b) =>
      severity(a.status) >= severity(b.status) ? a : b,
    ).status;
    const metrics = children[0].kind === "queue" ? {} : null;
    if (metrics)
      for (const key of ["ready", "unacknowledged", "total", "consumers"])
        metrics[key] = children.every((n) => Number.isFinite(n.metrics?.[key]))
          ? children.reduce((sum, n) => sum + n.metrics[key], 0)
          : null;
    return {
      id: `group:${group}`,
      label: readable(group.replace(/^queue:/, "")),
      group,
      kind: children[0].kind,
      status,
      metrics,
      children,
      statuses,
      position: {
        x:
          children.reduce((s, n) => s + (n.position?.x || 0), 0) /
          children.length,
        y:
          children.reduce((s, n) => s + (n.position?.y || 0), 0) /
          children.length,
      },
      details: {
        failed: children.some((n) => n.details?.failed),
        instances: children.map((n) => ({
          id: n.id,
          status: n.status,
          exit_code: n.details?.exit_code,
        })),
        status_counts: statuses,
      },
    };
  }
  function nodeLabel(n) {
    const title = n.label.length > 33 ? `${n.label.slice(0, 31)}…` : n.label;
    if (n.kind === "queue") {
      const m = n.metrics || {};
      return `${title}${n.children ? ` ×${n.children.length}` : ""}\nready ${compactFormat(m.ready)} · unacked ${compactFormat(m.unacknowledged)}\n${compactFormat(m.total)} total · ${compactFormat(m.consumers)} consumers`;
    }
    if (!n.children) return `${title}\n${readable(n.status)}`;
    const count = n.children.filter((c) => c.status === "responding").length;
    if (
      n.children.some((c) => c.details?.observation === "monitor heartbeat")
    ) {
      return `${title} ×${n.children.length}\n${count}/${n.children.length} responding${n.status !== "responding" ? `\n${readable(n.status)}` : ""}`;
    }
    return `${title} ×${n.children.length}\n${readable(n.status)}`;
  }
  function buildView(snapshot) {
    const allowed = snapshot.edges.filter((e) => layers.has(e.layer)),
      referenced = new Set(allowed.flatMap((e) => [e.source, e.target]));
    const raw = snapshot.nodes.filter(
      (n) =>
        n.kind !== "queue" ||
        referenced.has(n.id) ||
        n.details?.configured === false,
    );
    const groups = new Map();
    for (const n of raw) {
      if (!groups.has(n.group)) groups.set(n.group, []);
      groups.get(n.group).push(n);
    }
    const mapped = new Map(),
      nodes = [];
    for (const [group, children] of groups) {
      if (children.length > 1 && !instances && !expanded.has(group)) {
        const id = `g:${group}`;
        children.forEach((n) => mapped.set(n.id, id));
        nodes.push({ id, record: aggregate(group, children) });
      } else
        children.forEach((record) => {
          const id = `n:${record.id}`;
          mapped.set(record.id, id);
          nodes.push({ id, record });
        });
    }
    const edges = new Map();
    for (const e of allowed) {
      const source = mapped.get(e.source),
        target = mapped.get(e.target);
      if (!source || !target || source === target) continue;
      const id = `e:${JSON.stringify([source, target, e.layer])}`;
      if (!edges.has(id))
        edges.set(id, { id, source, target, layer: e.layer, originals: [] });
      edges.get(id).originals.push(e);
    }
    return { nodes, edges: [...edges.values()] };
  }
  function offsetFor(item) {
    return (
      positions.get(item.id) ||
      positions.get(`g:${item.record.group}`) || { x: 0, y: 0 }
    );
  }
  function positionNodes(animate) {
    const reducedMotion = window.matchMedia(
      "(prefers-reduced-motion: reduce)",
    ).matches;
    for (const item of view.nodes) {
      const base = basePositions.get(item.id);
      const offset = offsetFor(item);
      const target = { x: base.x + offset.x, y: base.y + offset.y };
      const node = cy.getElementById(item.id);
      node.stop(true, false);
      if (animate && !reducedMotion) {
        node.animate(
          { position: target },
          { duration: 220, queue: false, easing: "ease-out-cubic" },
        );
      } else node.position(target);
    }
  }
  function renderGraph({ forceLayout = false } = {}) {
    if (!displayed) return;
    view = buildView(displayed);
    const nextKey = window.PipelineLayout.layoutKey(
      view.nodes,
      displayed.nodes,
    );
    const rearrange = forceLayout || nextKey !== structureKey;
    const groupOrigins = new Map();
    cy.nodes().forEach((node) => {
      const previous = node.scratch("group");
      if (!previous) return;
      const group = groupOrigins.get(previous) || { x: 0, y: 0, count: 0 };
      const at = node.position();
      group.x += at.x;
      group.y += at.y;
      group.count += 1;
      groupOrigins.set(previous, group);
    });
    if (rearrange)
      basePositions = window.PipelineLayout.compactLayout(
        view.nodes,
        displayed.nodes,
      );
    const ids = new Set([...view.nodes, ...view.edges].map((n) => n.id));
    const lineColors = {
      data: "#829eac",
      tcp: "#89b9f4",
      control: "#d9ab78",
      supervision: "#b19ce3",
      election: "#e18fb8",
    };
    cy.batch(() => {
      cy.elements()
        .filter((n) => !ids.has(n.id()))
        .remove();
      for (const item of view.nodes) {
        const n = item.record,
          p = colors[nodeTone(n)];
        const data = {
          id: item.id,
          label: nodeLabel(n),
          fill: p[0],
          border: p[1],
          shape:
            n.kind === "queue"
              ? "barrel"
              : n.group === "rabbitmq"
                ? "hexagon"
                : "round-rectangle",
          ...window.PipelineLayout.nodeSize(n),
        };
        const existing = cy.getElementById(item.id);
        if (existing.empty()) {
          const origin = groupOrigins.get(n.group);
          const base = basePositions.get(item.id);
          const offset = offsetFor(item);
          cy.add({
            group: "nodes",
            data,
            position: origin
              ? { x: origin.x / origin.count, y: origin.y / origin.count }
              : { x: base.x + offset.x, y: base.y + offset.y },
          });
        } else existing.data(data);
        cy.getElementById(item.id).scratch("group", n.group);
        cy.getElementById(item.id).classes(
          n.kind === "queue" ? "queue" : "service",
        );
      }
      for (const edge of view.edges) {
        const data = {
          ...edge,
          color: lineColors[edge.layer],
          lineStyle: ["supervision", "election", "control"].includes(edge.layer)
            ? "dashed"
            : "solid",
        };
        const existing = cy.getElementById(edge.id);
        if (existing.empty()) cy.add({ group: "edges", data });
        else existing.data(data);
      }
    });
    if (rearrange) {
      positionNodes(fitted);
      structureKey = nextKey;
    }
    $("empty-graph").hidden = view.nodes.length > 0;
    text(
      "graph-summary",
      `${displayed.nodes.filter((n) => n.kind === "service").length} services · ${displayed.nodes.filter((n) => n.kind === "queue").length} queues · ${view.nodes.length} visible nodes`,
    );
    if (!fitted && view.nodes.length) {
      cy.fit(undefined, 35);
      if (cy.zoom() < 0.75) {
        cy.zoom(0.75);
        const entry = cy
          .getElementById("g:classifier")
          .union(cy.getElementById("n:service:classifier_0"));
        if (entry.length) cy.center(entry);
      }
      fitted = true;
    }
    highlights();
    renderDetails();
  }
  function highlights() {
    cy.elements().removeClass("muted focus");
    let focus = cy.collection();
    if (selected?.type === "node")
      focus = cy.getElementById(`n:${selected.id}`);
    if (selected?.type === "group") {
      const ids = new Set(
        view.nodes
          .filter((n) => n.record.group === selected.id)
          .map((n) => n.id),
      );
      focus = cy.nodes().filter((n) => ids.has(n.id()));
    }
    if (selected?.type === "edge") focus = cy.getElementById(selected.id);
    if (focus.length) {
      const neighbors = focus.nodes().length
        ? focus.closedNeighborhood()
        : focus.union(focus.connectedNodes());
      cy.elements().addClass("muted");
      neighbors.removeClass("muted").addClass("focus");
    }
    if (query) {
      const matches = view.nodes.filter((n) =>
        `${n.record.id} ${n.record.label} ${n.record.group}`
          .toLowerCase()
          .includes(query),
      );
      text("search-count", `${matches.length} found`);
      if (!focus.length) {
        const ids = new Set(matches.map((n) => n.id)),
          matched = cy.nodes().filter((n) => ids.has(n.id()));
        cy.elements().addClass("muted");
        matched.closedNeighborhood().removeClass("muted");
        matched.addClass("focus");
      }
    } else text("search-count", "");
  }
  function row(list, key, value) {
    const item = el("div", undefined, "detail-row");
    item.append(el("dt", key), el("dd", value));
    list.append(item);
  }
  function updateGroupToggle() {
    text("group-toggle", instances ? "Group replicas" : "Show instances");
    $("group-toggle").setAttribute("aria-pressed", String(instances));
  }
  function collapseGroup(group) {
    if (instances) {
      instances = false;
      const counts = new Map();
      for (const node of displayed.nodes)
        counts.set(node.group, (counts.get(node.group) || 0) + 1);
      for (const [name, count] of counts)
        if (count > 1 && name !== group) expanded.add(name);
      updateGroupToggle();
    }
    expanded.delete(group);
    selected = { type: "group", id: group };
    renderGraph();
  }
  function renderDetails() {
    if (!selected || !displayed) return;
    const content = $("details-content");
    content.replaceChildren();
    let record;
    if (selected.type === "edge") {
      record = view.edges.find((e) => e.id === selected.id);
      if (record) {
        text("details-title", `${readable(record.layer)} connection`);
        const list = el("dl");
        row(list, "Configured routes", String(record.originals.length));
        content.append(
          list,
          el(
            "p",
            "Routes describe the architecture; they do not measure live traffic.",
            "inspector-empty",
          ),
        );
      }
    } else {
      if (selected.type === "group") {
        const children = displayed.nodes.filter((n) => n.group === selected.id);
        if (children.length) record = aggregate(selected.id, children);
      } else record = displayed.nodes.find((n) => n.id === selected.id);
      if (record) {
        text("details-title", record.label);
        const status = el("div", undefined, "detail-status"),
          dot = el("span", undefined, "legend-dot");
        dot.style.background = colors[nodeTone(record)][1];
        status.append(dot, el("span", readable(record.status)));
        content.append(status);
        if (
          (instances || expanded.has(record.group)) &&
          displayed.nodes.filter((node) => node.group === record.group).length >
            1
        ) {
          const collapse = el("button", "Collapse group", "button");
          collapse.type = "button";
          collapse.dataset.action = "collapse-group";
          collapse.addEventListener("click", () => collapseGroup(record.group));
          content.append(collapse);
        }
        const list = el("dl");
        row(
          list,
          "Type",
          record.children
            ? `${record.children.length} ${record.kind} instances`
            : record.kind,
        );
        row(list, "Group", readable(record.group));
        if (!record.children) row(list, "Identifier", record.id);
        if (record.statuses)
          for (const [s, v] of Object.entries(record.statuses))
            row(list, readable(s), String(v));
        content.append(list);
        if (record.kind === "queue") {
          const grid = el("div", undefined, "metric-grid");
          for (const [key, label] of [
            ["ready", "Ready"],
            ["unacknowledged", "Unacknowledged"],
            ["total", "Total messages"],
            ["consumers", "Consumers"],
          ]) {
            const cell = el("div", undefined, "metric");
            cell.append(
              el("strong", format(record.metrics?.[key])),
              el("span", label),
            );
            grid.append(cell);
          }
          content.append(grid);
        }
      }
    }
    if (!record) {
      text("details-title", "Element unavailable");
      content.append(
        el(
          "p",
          "This element is absent from the current view or latest snapshot.",
          "inspector-empty",
        ),
      );
      return;
    }
    const disclosure = el("details");
    disclosure.append(
      el("summary", "Observation details"),
      el("pre", JSON.stringify(record.details || record, null, 2)),
    );
    content.append(disclosure);
  }
  function renderSnapshot(snapshot) {
    displayed = snapshot;
    const observer = snapshot.observer || {};
    const headings = {
      leader: `Supervised by ${observer.leader || "the elected monitor"}`,
      electing: "Monitor election in progress",
      conflict: "Conflicting monitor leaders",
      unavailable: "Monitor observations unavailable",
      warming_up: "Waiting for fresh leader observations",
    };
    text(
      "observer-title",
      headings[observer.status] || "Waiting for monitor observations",
    );
    text(
      "observer-detail",
      observer.detail ||
        "Worker status comes from the existing monitor heartbeat cycle.",
    );
    text("observer-state", readable(observer.status).toUpperCase());
    $("observer-state").style.color = colors[tone(observer.status)][1];
    for (const name of ["docker", "monitors", "rabbitmq"]) {
      const source = snapshot.sources?.[name] || {};
      text(
        `${name}-source`,
        source.ok
          ? `Connected · ${Math.round(source.age_seconds || 0)}s`
          : "Unavailable / stale",
      );
      $(`${name}-source`).title = source.error || "";
      $(`${name}-dot`).style.background = source.ok ? "#70d5ad" : "#ee8a89";
    }
    const errors = Object.entries(snapshot.sources || {})
      .filter(([, s]) => s.error)
      .map(([name, s]) => `${name}: ${s.error}`);
    if (snapshot.config_error) errors.push(snapshot.config_error);
    $("connection-error").hidden = !errors.length;
    text("connection-error", errors.join(" · "));
    renderGraph();
    clock();
  }
  function clock() {
    if (!displayed) return;
    const seconds = Math.max(
      0,
      Math.floor((Date.now() - Date.parse(displayed.collected_at)) / 1000),
    );
    text("freshness", paused ? "View paused" : `Updated ${seconds}s ago`);
    $("live-dot").style.background = updateFailed
      ? "#ee8a89"
      : paused || seconds > 10
        ? "#ecc475"
        : "#70d5ad";
  }
  async function poll() {
    try {
      const response = await fetch("/api/snapshot", {
        cache: "no-store",
        signal: AbortSignal.timeout(10000),
      });
      if (!response.ok) throw new Error(`HTTP ${response.status}`);
      const snapshot = await response.json();
      if (!Array.isArray(snapshot.nodes) || !Array.isArray(snapshot.edges))
        throw new Error("Invalid snapshot");
      latest = snapshot;
      updateFailed = false;
      if (!paused) renderSnapshot(snapshot);
    } catch (error) {
      updateFailed = true;
      $("connection-error").hidden = false;
      text(
        "connection-error",
        `Live updates interrupted. Displayed observations may be stale. ${error.message}. Retrying automatically.`,
      );
      clock();
    } finally {
      window.setTimeout(poll, 2000);
    }
  }
  cy.on("tap", "node", (event) => {
    const item = view.nodes.find((n) => n.id === event.target.id());
    if (!item) return;
    if (item.record.children) {
      selected = { type: "group", id: item.record.group };
      expanded.add(item.record.group);
      renderGraph();
    } else {
      selected = { type: "node", id: item.record.id };
      highlights();
      renderDetails();
      if (cy.zoom() < 0.65) cy.fit(event.target.closedNeighborhood(), 70);
    }
  });
  cy.on("tap", "edge", (event) => {
    selected = { type: "edge", id: event.target.id() };
    highlights();
    renderDetails();
  });
  cy.on("tap", (event) => {
    if (event.target === cy) {
      selected = null;
      highlights();
    }
  });
  cy.on("grab", "node", (event) => event.target.stop(true, false));
  cy.on("dragfree", "node", (event) => {
    const base = basePositions.get(event.target.id());
    const at = event.target.position();
    const offset = { x: at.x - base.x, y: at.y - base.y };
    const item = view.nodes.find((node) => node.id === event.target.id());
    if (item?.record.children) {
      const previous = positions.get(item.id) || { x: 0, y: 0 };
      for (const child of item.record.children) {
        const childOffset = positions.get(`n:${child.id}`);
        if (childOffset)
          positions.set(`n:${child.id}`, {
            x: childOffset.x + offset.x - previous.x,
            y: childOffset.y + offset.y - previous.y,
          });
      }
    }
    positions.set(event.target.id(), offset);
  });
  $("fit").addEventListener("click", () => {
    positionNodes(false);
    const focus = cy.elements(".focus");
    cy.fit(focus.length ? focus : undefined, 50);
  });
  $("reset-layout").addEventListener("click", () => {
    positions.clear();
    renderGraph({ forceLayout: true });
  });
  for (const [id, factor] of [
    ["zoom-in", 1.25],
    ["zoom-out", 0.8],
  ])
    $(id).addEventListener("click", () =>
      cy.zoom({
        level: Math.max(
          cy.minZoom(),
          Math.min(cy.maxZoom(), cy.zoom() * factor),
        ),
        renderedPosition: { x: cy.width() / 2, y: cy.height() / 2 },
      }),
    );
  $("fullscreen").addEventListener("click", async () => {
    if (document.fullscreenElement) await document.exitFullscreen();
    else await document.querySelector(".graph-card").requestFullscreen();
  });
  $("group-toggle").addEventListener("click", () => {
    instances = !instances;
    expanded.clear();
    updateGroupToggle();
    renderGraph();
  });
  $("pause").addEventListener("click", () => {
    paused = !paused;
    $("pause").setAttribute("aria-pressed", String(paused));
    text("pause", paused ? "Resume view" : "Pause view");
    if (!paused && latest) renderSnapshot(latest);
    clock();
  });
  document.querySelectorAll(".layers input").forEach((input) =>
    input.addEventListener("change", () => {
      input.checked ? layers.add(input.value) : layers.delete(input.value);
      renderGraph();
    }),
  );
  $("search").addEventListener("input", (event) => {
    query = event.target.value.trim().toLowerCase();
    selected = null;
    highlights();
  });
  $("search").addEventListener("keydown", (event) => {
    if (event.key !== "Enter" || !query) return;
    const item = view.nodes.find((n) =>
      `${n.record.id} ${n.record.label} ${n.record.group}`
        .toLowerCase()
        .includes(query),
    );
    if (item) cy.fit(cy.getElementById(item.id).closedNeighborhood(), 80);
  });
  new ResizeObserver(() => cy.resize()).observe($("graph"));
  window.setInterval(clock, 1000);
  poll();
})();
